//! ADR-045 phase P2 writer commit, through the production routers:
//!
//! - after the scope's format-capability marker, a create records its
//!   principal as the owner on every protocol (native, Unity Catalog,
//!   Iceberg; managed Delta allocation is covered in
//!   `support/managed_delta_placement.rs`);
//! - before the marker, nothing new is written;
//! - a replay by a different principal is an idempotency conflict;
//! - recording owners changes no allow or deny decision.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]

use std::sync::Arc;

use arco_api::config::Config;
use arco_api::server::ServerBuilder;
use arco_catalog::CatalogReader;
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_core::{AuthorityScope, ScopedStorage};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const UC: &str = "/api/2.1/unity-catalog";
const ICEBERG: &str = "/iceberg/v1/arco";

fn router(backend: &Arc<dyn StorageBackend>) -> Router {
    router_with(
        backend,
        Config {
            debug: true,
            ..Config::default()
        },
    )
}

fn router_with(backend: &Arc<dyn StorageBackend>, mut config: Config) -> Router {
    config.unity_catalog.enabled = true;
    config.iceberg.enabled = true;
    config.iceberg.allow_write = true;
    config.iceberg.allow_namespace_crud = true;
    config.iceberg.allow_table_crud = true;
    ServerBuilder::new()
        .config(config)
        .storage_backend(Arc::clone(backend))
        .build()
        .test_router()
}

fn storage(backend: &Arc<dyn StorageBackend>) -> ScopedStorage {
    ScopedStorage::new(Arc::clone(backend), TENANT, WORKSPACE).expect("storage")
}

async fn publish_marker(backend: &Arc<dyn StorageBackend>) {
    let marker = FormatCapabilityMarkerV1::new(
        &AuthorityScope::workspace(TENANT, WORKSPACE).expect("scope"),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    publish_format_marker(&storage(backend), &marker)
        .await
        .expect("publish marker");
}

async fn post(
    router: &Router,
    uri: &str,
    principal: Option<&str>,
    key: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(principal) = principal {
        builder = builder.header("X-User-Id", principal);
    }
    if let Some(key) = key {
        builder = builder.header("Idempotency-Key", key);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

fn columns() -> Value {
    json!([{"name": "id", "data_type": "INT64", "nullable": false}])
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

/// Grants `creator` the table-create privileges on `native_cat.raw` (`USE_CATALOG`,
/// `USE_SCHEMA`, `CREATE_TABLE`) so the table protocols record it as the owner.
async fn seed_native_creator(backend: &Arc<dyn StorageBackend>, creator: &str) {
    arco_test_utils::seed_table_creator(&storage(backend), "native_cat", "raw", creator).await;
}

/// Registers administrators of the metastore, who may create any catalog and
/// schema.
async fn seed_admins(backend: &Arc<dyn StorageBackend>, principals: &[&str]) {
    for principal in principals {
        arco_test_utils::seed_metastore_admin(&storage(backend), principal).await;
    }
}

/// Creates one object per protocol as `principal` and returns their owners:
/// native catalog, schema and table; UC catalog and schema; Iceberg
/// namespace and table.
async fn create_on_every_protocol(
    backend: &Arc<dyn StorageBackend>,
    principal: Option<&str>,
) -> Vec<(&'static str, Option<String>)> {
    let router = router(backend);
    let created = |status: StatusCode, body: &Value, what: &str| {
        assert!(status.is_success(), "{what} failed with {status}: {body}");
    };

    let (status, body) = post(
        &router,
        "/api/v1/catalogs",
        principal,
        None,
        json!({"name": "native_cat"}),
    )
    .await;
    created(status, &body, "native catalog");
    let (status, body) = post(
        &router,
        "/api/v1/catalogs/native_cat/schemas",
        principal,
        None,
        json!({"name": "raw"}),
    )
    .await;
    created(status, &body, "native schema");
    let (status, body) = post(
        &router,
        "/api/v1/catalogs/native_cat/schemas/raw/tables",
        principal,
        None,
        json!({"name": "events", "format": "delta", "columns": columns()}),
    )
    .await;
    created(status, &body, "native table");

    let (status, body) = post(
        &router,
        &format!("{UC}/catalogs"),
        principal,
        None,
        json!({"name": "uc_cat"}),
    )
    .await;
    created(status, &body, "UC catalog");
    let (status, body) = post(
        &router,
        &format!("{UC}/schemas"),
        principal,
        None,
        json!({"name": "uc_schema", "catalog_name": "uc_cat"}),
    )
    .await;
    created(status, &body, "UC schema");

    let (status, body) = post(
        &router,
        &format!("{ICEBERG}/namespaces"),
        principal,
        Some("01941234-5678-7def-8abc-1234567890a1"),
        json!({"namespace": ["ice"], "properties": {}}),
    )
    .await;
    created(status, &body, "Iceberg namespace");
    let (status, body) = post(
        &router,
        &format!("{ICEBERG}/namespaces/ice/tables"),
        principal,
        Some("01941234-5678-7def-8abc-1234567890a2"),
        iceberg_table("ice_table"),
    )
    .await;
    created(status, &body, "Iceberg table");

    let reader = CatalogReader::new(storage(backend));
    vec![
        ("native catalog", catalog_owner(&reader, "native_cat").await),
        (
            "native schema",
            schema_owner(&reader, "native_cat", "raw").await,
        ),
        (
            "native table",
            table_owner(&reader, "native_cat", "raw", "events").await,
        ),
        ("uc catalog", catalog_owner(&reader, "uc_cat").await),
        (
            "uc schema",
            schema_owner(&reader, "uc_cat", "uc_schema").await,
        ),
        // The Iceberg namespace create bootstraps the implicit `default`
        // catalog on this fresh scope.
        (
            "implicit default catalog",
            catalog_owner(&reader, "default").await,
        ),
        (
            "iceberg namespace",
            schema_owner(&reader, "default", "ice").await,
        ),
        (
            "iceberg table",
            table_owner(&reader, "default", "ice", "ice_table").await,
        ),
    ]
}

async fn catalog_owner(reader: &CatalogReader, name: &str) -> Option<String> {
    reader
        .get_catalog(name)
        .await
        .expect("read")
        .expect("catalog")
        .owner_principal_id
}

async fn schema_owner(reader: &CatalogReader, catalog: &str, schema: &str) -> Option<String> {
    reader
        .list_schemas(catalog)
        .await
        .expect("read")
        .into_iter()
        .find(|candidate| candidate.name == schema)
        .expect("schema")
        .owner_principal_id
}

async fn table_owner(
    reader: &CatalogReader,
    catalog: &str,
    schema: &str,
    table: &str,
) -> Option<String> {
    reader
        .get_table_in_schema(catalog, schema, table)
        .await
        .expect("read")
        .expect("table")
        .owner_principal_id
}

/// Contract item 3: after the marker every protocol records the principal as
/// the owner of what it creates.
#[tokio::test]
async fn after_the_marker_every_protocol_records_the_creating_principal_as_owner() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    publish_marker(&backend).await;
    seed_native_creator(&backend, "alice").await;
    seed_admins(&backend, &["alice"]).await;
    for (object, owner) in create_on_every_protocol(&backend, Some("alice")).await {
        assert_eq!(owner.as_deref(), Some("alice"), "{object}");
    }
}

/// Contract item 2: before the marker no protocol records an owner.
#[tokio::test]
async fn before_the_marker_no_protocol_records_an_owner() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_native_creator(&backend, "alice").await;
    seed_admins(&backend, &["alice"]).await;
    for (object, owner) in create_on_every_protocol(&backend, Some("alice")).await {
        assert_eq!(owner, None, "{object}");
    }
}

/// A table create without an authenticated principal is refused before any
/// durable effect, so no unowned table is created. Table DDL is authorized
/// against the caller's grants, and an absent principal holds none.
#[tokio::test]
async fn after_the_marker_a_table_create_without_a_principal_is_refused() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    publish_marker(&backend).await;
    let router = router(&backend);
    let (status, body) = post(
        &router,
        "/api/v1/catalogs/native_cat/schemas/raw/tables",
        None,
        None,
        json!({"name": "events", "format": "delta", "columns": columns()}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

/// Contract item 4 through the native adapter claim: a replay by a
/// different administrator is the same conflict as a reused key with another
/// body, and one without a grant is refused before the claim is read.
#[tokio::test]
async fn a_native_replay_by_a_different_principal_is_an_idempotency_conflict() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    publish_marker(&backend).await;
    seed_admins(&backend, &["alice", "bob"]).await;
    let router = router(&backend);
    let key = Some("01941234-5678-7def-8abc-1234567890b1");
    let body = json!({"name": "sales"});
    let (first, created) = post(
        &router,
        "/api/v1/catalogs",
        Some("alice"),
        key,
        body.clone(),
    )
    .await;
    assert_eq!(first, StatusCode::CREATED, "{created}");
    let (replay, replayed) = post(
        &router,
        "/api/v1/catalogs",
        Some("alice"),
        key,
        body.clone(),
    )
    .await;
    assert_eq!(replay, StatusCode::CREATED, "{replayed}");
    assert_eq!(replayed["id"], created["id"]);

    let (different_body, body_conflict) = post(
        &router,
        "/api/v1/catalogs",
        Some("alice"),
        key,
        json!({"name": "other"}),
    )
    .await;
    assert_eq!(different_body, StatusCode::CONFLICT);
    let (status, conflict) =
        post(&router, "/api/v1/catalogs", Some("bob"), key, body.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["code"], body_conflict["code"]);
    assert_eq!(conflict["message"], body_conflict["message"]);
    for principal in [Some("carol"), None] {
        let (status, refused) =
            post(&router, "/api/v1/catalogs", principal, key, body.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{principal:?}: {refused}");
    }
}

/// Contract item 5: the writer commit changes no allow or deny decision.
///
/// The same requests get the same statuses before and after the marker, and
/// with or without a principal. In particular the owner of a UC schema still
/// cannot create a table in it without `CREATE_TABLE`: ownership stays
/// shadow-only in release 1.
#[tokio::test]
async fn recording_owners_changes_no_allow_or_deny_decision() {
    async fn statuses(marker: bool, principal: Option<&str>) -> Vec<StatusCode> {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        if marker {
            publish_marker(&backend).await;
        }
        // An administrator creates the catalogs. alice manages them, which lets
        // her create schemas and nothing below them.
        seed_admins(&backend, &["root"]).await;
        let scope = storage(&backend);
        arco_test_utils::seed_principal(&scope, "alice").await;
        for catalog in ["uc_cat", "native_cat"] {
            arco_test_utils::seed_securable_owner(&scope, catalog, "CATALOG", "root").await;
            arco_test_utils::seed_grant(&scope, catalog, "CATALOG", "alice", "MANAGE").await;
        }
        let router = router(&backend);
        let mut statuses = Vec::new();
        for (uri, body) in [
            (format!("{UC}/catalogs"), json!({"name": "uc_cat"})),
            (
                format!("{UC}/schemas"),
                json!({"name": "uc_schema", "catalog_name": "uc_cat"}),
            ),
            (
                format!("{UC}/tables"),
                json!({
                    "name": "denied",
                    "catalog_name": "uc_cat",
                    "schema_name": "uc_schema",
                    "table_type": "EXTERNAL",
                    "data_source_format": "DELTA",
                    "storage_location": "s3://bucket/denied",
                    "columns": []
                }),
            ),
            (
                "/api/v1/catalogs".to_string(),
                json!({"name": "native_cat"}),
            ),
            (
                "/api/v1/catalogs/native_cat/schemas".to_string(),
                json!({"name": "raw"}),
            ),
        ] {
            let caller = if uri.ends_with("/catalogs") {
                Some("root")
            } else {
                principal
            };
            statuses.push(post(&router, &uri, caller, None, body).await.0);
        }
        statuses
    }

    let baseline = statuses(false, Some("alice")).await;
    assert_eq!(baseline[1], StatusCode::OK, "alice creates the UC schema");
    assert_eq!(
        baseline[2],
        StatusCode::FORBIDDEN,
        "UC table create without CREATE_TABLE is denied today"
    );
    assert_eq!(statuses(true, Some("alice")).await, baseline);
    assert_eq!(statuses(false, None).await, statuses(true, None).await);
}

/// Blocker 3: on a fresh scope, the native namespace create bootstraps the
/// implicit `default` catalog for the caller. After the marker that catalog
/// is owned by the caller, inside its single create event, with the
/// principal as the event source. An anonymous caller may not bootstrap it.
#[tokio::test]
async fn a_fresh_scope_bootstraps_the_default_catalog_for_its_caller() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    publish_marker(&backend).await;
    seed_admins(&backend, &["alice"]).await;
    let router = router(&backend);
    let create = |principal| {
        post(
            &router,
            "/api/v1/namespaces",
            principal,
            None,
            json!({"name": "fresh"}),
        )
    };
    let (status, body) = create(None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let scope = storage(&backend);
    assert!(
        scope
            .list("ledger/catalog/")
            .await
            .expect("list")
            .is_empty()
    );

    let (status, body) = create(Some("alice")).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let reader = CatalogReader::new(storage(&backend));
    assert_eq!(
        catalog_owner(&reader, "default").await.as_deref(),
        Some("alice")
    );
    assert_eq!(
        schema_owner(&reader, "default", "fresh").await.as_deref(),
        Some("alice")
    );

    let mut default_events = Vec::new();
    for path in scope.list("ledger/catalog/").await.expect("list") {
        let event: Value =
            serde_json::from_slice(&scope.get_raw(path.as_str()).await.expect("event"))
                .expect("event json");
        if event["payload"]["catalog"]["name"] == "default" {
            default_events.push(event);
        }
    }
    assert_eq!(default_events.len(), 1);
    let event = &default_events[0];
    assert_eq!(
        event["payload"]["catalog"]["owner_principal_id"].as_str(),
        Some("alice")
    );
    assert_eq!(event["source"], "alice");
}

/// Posts `body` as alice, then replays it as alice, as bob and without a grant.
/// Alice's replay succeeds; that of bob, who may also create the object, gets
/// the same response as a reused key with a different body; the others are
/// refused.
async fn assert_replay_is_bound(router: &Router, uri: &str, key: &str, body: Value, other: Value) {
    let (status, created) = post(router, uri, Some("alice"), Some(key), body.clone()).await;
    assert!(status.is_success(), "{uri}: {status} {created}");
    let (replay, replayed) = post(router, uri, Some("alice"), Some(key), body.clone()).await;
    assert_eq!(replay, status, "{uri}: {replayed}");
    let (different, body_conflict) = post(router, uri, Some("alice"), Some(key), other).await;
    assert!(different.is_client_error(), "{uri}: {different}");
    let (status, conflict) = post(router, uri, Some("bob"), Some(key), body.clone()).await;
    assert_eq!(status, different, "{uri}: {conflict}");
    assert_eq!(
        without_request_ids(&conflict),
        without_request_ids(&body_conflict),
        "{uri}"
    );
    for principal in [Some("carol"), None] {
        let (status, refused) = post(router, uri, principal, Some(key), body.clone()).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{uri} as {principal:?}: {refused}"
        );
    }
}

/// An error body without its per-request correlation fields.
fn without_request_ids(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(key, _)| {
                    !key.to_ascii_lowercase()
                        .replace('_', "")
                        .contains("requestid")
                })
                .map(|(key, value)| (key.clone(), without_request_ids(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(without_request_ids).collect()),
        other => other.clone(),
    }
}

/// Contract item 4 across the applicable receipt stores reached over HTTP:
/// the legacy writer's idempotency marker (UC create, Iceberg namespace
/// create) and the `control/v1` receipt (native create on the pilot root).
/// The native adapter claim, the transaction claim and the Delta replay
/// index have their own route tests; the Iceberg multi-table record is
/// covered in `arco-iceberg/tests/commit_flow.rs`; Iceberg single-table
/// commits have no caller-bound replay (ADR-045 section 7.2).
#[tokio::test]
async fn every_applicable_receipt_store_binds_replays_to_their_principal() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    publish_marker(&backend).await;
    seed_admins(&backend, &["alice", "bob"]).await;
    let router = router(&backend);
    assert_replay_is_bound(
        &router,
        &format!("{UC}/catalogs"),
        "01941234-5678-7def-8abc-1234567890c1",
        json!({"name": "uc_bound"}),
        json!({"name": "uc_other"}),
    )
    .await;
    assert_replay_is_bound(
        &router,
        &format!("{ICEBERG}/namespaces"),
        "01941234-5678-7def-8abc-1234567890c2",
        json!({"namespace": ["ice_bound"], "properties": {}}),
        json!({"namespace": ["ice_other"], "properties": {}}),
    )
    .await;

    // The `control/v1` pilot root.
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    publish_marker(&backend).await;
    seed_admins(&backend, &["alice", "bob"]).await;
    let pilot = router_with(
        &backend,
        Config {
            debug: true,
            catalog_control_v1_root: Some(arco_api::config::ControlV1CatalogRootConfig {
                tenant_id: TENANT.to_string(),
                workspace_id: WORKSPACE.to_string(),
            }),
            catalog_control_v1_cursor_key: Some(arco_api::config::ControlV1CursorKeyConfig::new(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            )),
            ..Config::default()
        },
    );
    assert_replay_is_bound(
        &pilot,
        "/api/v1/catalogs",
        "01941234-5678-7def-8abc-1234567890c3",
        json!({"name": "control_bound"}),
        json!({"name": "control_other"}),
    )
    .await;
}
