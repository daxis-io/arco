//! Commit-time table identity binding for native table update and drop and UC
//! table delete, and keyed replay authorized on the original table (ADR-045
//! sections 7.1 and 7.3).
//!
//! Every refusal is checked against the whole store, on both catalog
//! authorities. Replay receipts for these operations exist only on the
//! `control/v1` authority.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used)]
#![allow(clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_api::server::{Server, ServerBuilder};
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::metastore::events::{
    CatalogObjectRecord, GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
    PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::state_store::projection_outbox_acks::ProjectionOutboxWorker;
use arco_catalog::{
    CATALOG_PARQUET_PROJECTION_CONSUMER_ID, CatalogAuthority, CatalogAuthorityBinding,
    CatalogAuthorityBindings, CatalogError, RegisterTableInSchemaRequest, StateScope,
    TableExpectation, TablePatch, Tier1Compactor, WriteOptions,
};
use arco_core::storage::{MemoryBackend, WritePrecondition};
use arco_core::{ControlPlaneScope, IcebergPaths, ScopedStorage};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const TENANT: &str = "tenant1";
const ADMIN: &str = "user_admin";
const READER: &str = "user_reader";
const OTHER: &str = "user_other";
/// A canonical `UUIDv7`, the only key shape the keyed mutations accept.
const KEY: &str = "018f2a6e-0000-7000-8000-000000000001";
const OTHER_KEY: &str = "018f2a6e-0000-7000-8000-000000000002";
const ORDERS: &str = "/api/v1/namespaces/sales/tables/orders";
const UC: &str = "/api/2.1/unity-catalog";
const UC_ORDERS: &str = "/api/2.1/unity-catalog/tables/default.sales.orders";
const ICEBERG_ORDERS: &str = "/iceberg/v1/arco/namespaces/sales/tables/orders";

/// Which durable catalog authority the deployed router and the direct
/// authority calls resolve to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Legacy,
    ControlV1,
}

const BACKENDS: [Backend; 2] = [Backend::Legacy, Backend::ControlV1];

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

/// Registers the scope's principals and its catalog and schema securables.
async fn seed_scope() -> ScopedStorage {
    // The default notifier shares a drain gate by authority root, even across backing stores.
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        TENANT,
        format!("identity-binding-{}", Uuid::new_v4()),
    )
    .expect("storage");
    seed_principal(&storage, ADMIN).await;
    seed_principal(&storage, READER).await;
    seed_principal(&storage, OTHER).await;
    let scope = ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())
        .expect("scope");
    grant(&storage, scope.metastore_id(), "METASTORE", ADMIN, "MANAGE").await;
    storage
}

fn router(storage: &ScopedStorage, kind: Backend) -> Router {
    server(storage, kind).test_router()
}

/// The deployed server for the fixture scope, bound to `kind`.
fn server(storage: &ScopedStorage, kind: Backend) -> Server {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    config.iceberg.enabled = true;
    config.iceberg.allow_write = true;
    config.iceberg.allow_table_crud = true;
    if kind == Backend::ControlV1 {
        config.catalog_control_v1_root = Some(ControlV1CatalogRootConfig {
            tenant_id: storage.tenant_id().to_string(),
            workspace_id: storage.workspace_id().to_string(),
        });
        config.catalog_control_v1_cursor_key = Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        ));
    }
    ServerBuilder::new()
        .config(config)
        .storage_backend(storage.backend().clone())
        .build()
}

async fn send(
    app: &Router,
    storage: &ScopedStorage,
    method: &str,
    uri: &str,
    user: Option<&str>,
    body: Option<Value>,
    idempotency_key: Option<&str>,
) -> (StatusCode, Value) {
    let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Tenant-Id", storage.tenant_id())
        .header("X-Workspace-Id", storage.workspace_id());
    if let Some(user) = user {
        builder = builder.header("X-User-Id", user);
    }
    if let Some(key) = idempotency_key {
        builder = builder.header("Idempotency-Key", key);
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
/// registers them as securables, and returns `(orders, returns)` IDs.
async fn create_sales(app: &Router, storage: &ScopedStorage) -> (String, String) {
    // The control/v1 authority does not create the implicit default catalog
    // on first use; the legacy authority does. An existing catalog is fine.
    let (status, body) = send(
        app,
        storage,
        "POST",
        "/api/v1/catalogs",
        Some(ADMIN),
        Some(json!({ "name": "default" })),
        None,
    )
    .await;
    assert!(
        status.is_success() || status == StatusCode::CONFLICT,
        "default catalog create: {status} {body}"
    );
    let (status, body) = send(
        app,
        storage,
        "POST",
        "/api/v1/namespaces",
        Some(ADMIN),
        Some(json!({ "name": "sales" })),
        None,
    )
    .await;
    assert!(status.is_success(), "namespace create: {status} {body}");
    for (name, object_type) in [("default", "CATALOG"), ("default.sales", "SCHEMA")] {
        let id = object_id(app, storage, name).await;
        seed_securable(storage, &id, object_type).await;
    }
    let orders = create_table(app, storage, "orders").await;
    let returns = create_table(app, storage, "returns").await;
    (orders, returns)
}

/// Registers `name` in `sales` as the admin and seeds its securable.
async fn create_table(app: &Router, storage: &ScopedStorage, name: &str) -> String {
    let (status, body) = send(
        app,
        storage,
        "POST",
        "/api/v1/namespaces/sales/tables",
        Some(ADMIN),
        Some(json!({
            "name": name,
            "format": "delta",
            "columns": [{ "name": "id", "data_type": "LONG", "nullable": false }],
        })),
        None,
    )
    .await;
    assert!(status.is_success(), "table create {name}: {status} {body}");
    let id = body
        .get("id")
        .and_then(Value::as_str)
        .expect("table id")
        .to_string();
    seed_securable(storage, &id, "TABLE").await;
    id
}

/// The stable ID of a catalog, `"catalog"`, or schema, `"catalog.schema"`, as the
/// native listings report it.
async fn object_id(app: &Router, storage: &ScopedStorage, name: &str) -> String {
    let (uri, list, name) = match name.split_once('.') {
        Some((catalog, schema)) => (
            format!("/api/v1/catalogs/{catalog}/schemas"),
            "schemas",
            schema,
        ),
        None => ("/api/v1/catalogs".to_string(), "catalogs", name),
    };
    let (status, body) = send(app, storage, "GET", &uri, Some(ADMIN), None, None).await;
    assert_eq!(status, StatusCode::OK, "{name}: {body}");
    let objects = body.get(list).and_then(Value::as_array).expect("objects");
    let id = objects
        .iter()
        .find(|object| object.get("name").and_then(Value::as_str) == Some(name))
        .and_then(|object| object.get("id")?.as_str());
    id.expect("object ID").to_string()
}

async fn grant_usage(app: &Router, storage: &ScopedStorage, principal: &str) {
    let catalog = object_id(app, storage, "default").await;
    let schema = object_id(app, storage, "default.sales").await;
    grant(storage, &catalog, "CATALOG", principal, "USE_CATALOG").await;
    grant(storage, &schema, "SCHEMA", principal, "USE_SCHEMA").await;
}

/// A direct handle on the authority `kind` resolves to for this scope, built
/// the way the routes build it.
async fn authority(storage: &ScopedStorage, kind: Backend) -> CatalogAuthority {
    match kind {
        Backend::Legacy => {
            let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
            CatalogAuthority::legacy(storage.clone(), compactor)
                .await
                .expect("legacy authority")
        }
        Backend::ControlV1 => {
            let bindings = CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(
                storage.tenant_id(),
                storage.workspace_id(),
            )])
            .expect("bindings");
            CatalogAuthority::control_v1_bound(
                storage.clone(),
                StateScope::new(storage.tenant_id(), storage.workspace_id(), "catalog"),
                &bindings,
            )
            .expect("control/v1 authority")
        }
    }
}

fn described(description: &str) -> TablePatch {
    TablePatch {
        description: Some(Some(description.to_string())),
        ..Default::default()
    }
}

fn request(name: &str, format: &str) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.to_string(),
        description: None,
        location: None,
        format: Some(format.to_string()),
        table_type: None,
        properties: None,
        columns: Vec::new(),
    }
}

/// Publishes the scope's format-capability marker, after which receipts are
/// bound to their caller and a drop receipt records the table it dropped.
async fn publish_marker(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    publish_format_marker(storage, &marker)
        .await
        .expect("publish marker");
}

type StoreCut = BTreeMap<String, Bytes>;

/// Every durable object except lock leases and access audit records: catalog
/// state, ledger events, receipts, projections and Iceberg pointers.
async fn store_cut(storage: &ScopedStorage) -> StoreCut {
    let backend = storage.backend();
    let mut cut = StoreCut::new();
    for object in backend.list("").await.expect("list") {
        if object.path.contains("/locks/") || object.path.contains("/audit/") {
            continue;
        }
        let bytes = backend.get(&object.path).await.expect("object");
        cut.insert(object.path, bytes);
    }
    cut
}

/// Takes the baseline once the awaited setup commits are fully projected.
async fn setup_cut(storage: &ScopedStorage, kind: Backend) -> StoreCut {
    if kind == Backend::ControlV1 {
        let worker = ProjectionOutboxWorker::new(
            storage.clone(),
            "catalog",
            CATALOG_PARQUET_PROJECTION_CONSUMER_ID,
        )
        .expect("catalog projection worker");
        let mut pending = None;
        let drained = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let backlog = worker.backlog().await.expect("catalog projection backlog");
                // Each ack follows the Parquet, audit and status writes. Any coalesced
                // wake still queued after this point has no setup work left to write.
                if backlog.committed_sequence.is_some()
                    && backlog.latest_projected_sequence == backlog.committed_sequence
                    && backlog.pending_record_ids.is_empty()
                {
                    break;
                }
                pending = Some(backlog);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "catalog projection did not acknowledge setup: {pending:?}"
        );
    }
    store_cut(storage).await
}

async fn assert_unchanged(storage: &ScopedStorage, before: &StoreCut, what: &str) {
    let after = store_cut(storage).await;
    let changed = after
        .iter()
        .filter(|(path, bytes)| before.get(*path) != Some(*bytes))
        .map(|(path, _)| path)
        .chain(before.keys().filter(|path| !after.contains_key(*path)))
        .collect::<Vec<_>>();
    assert!(changed.is_empty(), "{what}: changed objects {changed:?}");
}

async fn id_of(authority: &CatalogAuthority, name: &str) -> Option<String> {
    authority
        .get_native_table("sales", name)
        .await
        .expect("lookup")
        .map(|table| table.id)
}

/// Drops `sales.orders` and registers a new table under the same name.
async fn replace_orders(authority: &CatalogAuthority, format: &str) -> String {
    authority
        .drop_native_table("sales", "orders", WriteOptions::default())
        .await
        .expect("drop orders");
    authority
        .register_native_table("sales", request("orders", format), WriteOptions::default())
        .await
        .expect("register the replacement")
        .id
}

// ---------------------------------------------------------------------------
// Commit-time identity binding, on both authorities.
// ---------------------------------------------------------------------------

/// Runs an update and a drop of `sales.orders` that expect `expect`, and
/// requires both to be refused before any durable effect.
async fn assert_both_refused(
    storage: &ScopedStorage,
    kind: Backend,
    authority: &CatalogAuthority,
    expect: &TableExpectation,
    what: &str,
) {
    let before = setup_cut(storage, kind).await;
    let update = authority
        .update_native_table_expecting(
            "sales",
            "orders",
            described("changed"),
            expect.clone(),
            WriteOptions::default(),
        )
        .await
        .map(|_| ());
    let drop = authority
        .drop_native_table_expecting("sales", "orders", expect.clone(), WriteOptions::default())
        .await;
    for (operation, result) in [("update", update), ("drop", drop)] {
        assert!(
            matches!(&result, Err(CatalogError::PreconditionFailed { message })
                if message.contains("table identity changed")),
            "{what} {operation}: {result:?}"
        );
    }
    if matches!(expect, TableExpectation::Existing(_)) {
        let result = authority
            .drop_table_expecting(
                "default",
                "sales",
                "orders",
                expect.clone(),
                WriteOptions::default(),
            )
            .await;
        assert!(
            matches!(&result, Err(CatalogError::PreconditionFailed { .. })),
            "{what} drop by ID: {result:?}"
        );
    }
    assert_unchanged(storage, &before, what).await;
}

#[tokio::test]
async fn a_changed_identity_is_refused_at_commit_without_effect() {
    for kind in BACKENDS {
        let storage = seed_scope().await;
        let app = router(&storage, kind);
        let (orders, returns) = create_sales(&app, &storage).await;
        let authority = authority(&storage, kind).await;

        for (expect, what) in [
            (TableExpectation::Existing(returns), "another table's ID"),
            (TableExpectation::Absent, "absence of a present table"),
        ] {
            assert_both_refused(
                &storage,
                kind,
                &authority,
                &expect,
                &format!("{kind:?} {what}"),
            )
            .await;
        }

        let authorized = TableExpectation::Existing(orders.clone());
        let replacement = replace_orders(&authority, "delta").await;
        assert_ne!(replacement, orders, "IDs are never recycled");
        assert_both_refused(
            &storage,
            kind,
            &authority,
            &authorized,
            &format!("{kind:?} replaced table"),
        )
        .await;
        assert_eq!(id_of(&authority, "orders").await, Some(replacement));

        authority
            .drop_native_table("sales", "orders", WriteOptions::default())
            .await
            .expect("drop the replacement");
        assert_both_refused(
            &storage,
            kind,
            &authority,
            &authorized,
            &format!("{kind:?} dropped table"),
        )
        .await;
    }
}

#[tokio::test]
async fn a_matching_identity_commits_and_a_matching_absence_is_not_found() {
    for kind in BACKENDS {
        let storage = seed_scope().await;
        let app = router(&storage, kind);
        let (orders, returns) = create_sales(&app, &storage).await;
        let authority = authority(&storage, kind).await;

        let updated = authority
            .update_native_table_expecting(
                "sales",
                "orders",
                described("changed"),
                TableExpectation::Existing(orders.clone()),
                WriteOptions::default(),
            )
            .await
            .expect("matching update");
        assert_eq!(updated.id, orders);
        authority
            .drop_native_table_expecting(
                "sales",
                "orders",
                TableExpectation::Existing(orders),
                WriteOptions::default(),
            )
            .await
            .expect("matching drop");
        authority
            .drop_table_expecting(
                "default",
                "sales",
                "returns",
                TableExpectation::Existing(returns),
                WriteOptions::default(),
            )
            .await
            .expect("matching drop by ID");

        let before = setup_cut(&storage, kind).await;
        let result = authority
            .drop_native_table_expecting(
                "sales",
                "orders",
                TableExpectation::Absent,
                WriteOptions::default(),
            )
            .await;
        assert!(
            matches!(result, Err(CatalogError::NotFound { .. })),
            "{kind:?}: {result:?}"
        );
        assert_unchanged(&storage, &before, "an absent drop").await;
    }
}

// ---------------------------------------------------------------------------
// Keyed native replay on the deployed router (control/v1 receipts).
// ---------------------------------------------------------------------------

/// A `control/v1` scope whose reader has dropped `sales.orders` under `KEY`
/// with `MANAGE` on that table alone.
async fn dropped_orders(marker: bool) -> (ScopedStorage, Router, String) {
    let storage = seed_scope().await;
    if marker {
        publish_marker(&storage).await;
    }
    let app = router(&storage, Backend::ControlV1);
    let (orders, _returns) = create_sales(&app, &storage).await;
    grant_usage(&app, &storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "MANAGE").await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "first drop: {body}");
    (storage, app, orders)
}

async fn drop_orders(
    app: &Router,
    storage: &ScopedStorage,
    user: &str,
    key: &str,
) -> (StatusCode, Value) {
    send(app, storage, "DELETE", ORDERS, Some(user), None, Some(key)).await
}

#[tokio::test]
async fn keyed_drop_replays_for_its_table_scoped_caller_and_spares_a_replacement() {
    let (storage, app, _orders) = dropped_orders(true).await;

    let before = setup_cut(&storage, Backend::ControlV1).await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "replay: {body}");
    assert_unchanged(&storage, &before, "a replay").await;

    // The caller holds nothing on the replacement, and the replay needs
    // nothing on it.
    let authority = authority(&storage, Backend::ControlV1).await;
    let replacement = authority
        .register_native_table("sales", request("orders", "delta"), WriteOptions::default())
        .await
        .expect("replacement")
        .id;
    let before = setup_cut(&storage, Backend::ControlV1).await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "replay: {body}");
    assert_unchanged(&storage, &before, "a replay over a replacement").await;
    assert_eq!(id_of(&authority, "orders").await, Some(replacement));
}

#[tokio::test]
async fn keyed_drop_replay_is_refused_after_the_original_authority_is_revoked() {
    let (storage, app, orders) = dropped_orders(true).await;
    let authority = authority(&storage, Backend::ControlV1).await;
    let replacement = authority
        .register_native_table("sales", request("orders", "delta"), WriteOptions::default())
        .await
        .expect("replacement")
        .id;
    // MANAGE on the replacement is not authority over the original target.
    seed_securable(&storage, &replacement, "TABLE").await;
    grant(&storage, &replacement, "TABLE", READER, "MANAGE").await;
    revoke(&storage, &orders, "TABLE", READER, "MANAGE").await;

    let before = setup_cut(&storage, Backend::ControlV1).await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "revoked replay: {body}");
    assert_unchanged(&storage, &before, "a revoked replay").await;
}

#[tokio::test]
async fn keyed_drop_replay_is_bound_to_its_caller_and_key() {
    let (storage, app, orders) = dropped_orders(true).await;
    grant_usage(&app, &storage, OTHER).await;
    grant(&storage, &orders, "TABLE", OTHER, "MANAGE").await;

    let before = setup_cut(&storage, Backend::ControlV1).await;
    // Another principal with the same table grant learns nothing, and a fresh
    // key has no receipt. Both get the absent-table answer.
    for (user, key) in [(OTHER, KEY), (READER, OTHER_KEY)] {
        let (status, body) = drop_orders(&app, &storage, user, key).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{user} {key}: {body}");
    }
    // A schema administrator is authorized, and then meets the conflict.
    let (status, body) = drop_orders(&app, &storage, ADMIN, KEY).await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_unchanged(&storage, &before, "refused replays").await;
}

/// A receipt written before the scope's marker names neither its caller nor the
/// table, so only a metastore administrator can replay it.
#[tokio::test]
async fn an_unbound_drop_receipt_replays_only_for_an_administrator() {
    let (storage, app, _orders) = dropped_orders(false).await;
    let authority = authority(&storage, Backend::ControlV1).await;
    let replacement = authority
        .register_native_table("sales", request("orders", "delta"), WriteOptions::default())
        .await
        .expect("replacement")
        .id;
    // READER made the first attempt, and manages the replacement and its schema.
    seed_securable(&storage, &replacement, "TABLE").await;
    grant(&storage, &replacement, "TABLE", READER, "MANAGE").await;
    let schema = object_id(&app, &storage, "default.sales").await;
    grant(&storage, &schema, "SCHEMA", READER, "MANAGE").await;

    let before = setup_cut(&storage, Backend::ControlV1).await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "manager: {body}");
    let (status, body) = drop_orders(&app, &storage, ADMIN, KEY).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "administrator: {body}");
    assert_unchanged(&storage, &before, "an unbound replay").await;

    // The marker changes new receipts, not what this one needs.
    publish_marker(&storage).await;
    let before = setup_cut(&storage, Backend::ControlV1).await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "manager: {body}");
    let (status, body) = drop_orders(&app, &storage, ADMIN, KEY).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "administrator: {body}");
    assert_unchanged(&storage, &before, "an unbound replay after the marker").await;
}

/// Documented limit: the legacy authority keeps no receipt for a drop, so a
/// retry gets the ordinary absent-table answers.
#[tokio::test]
async fn legacy_keyed_drop_has_no_receipt_to_replay() {
    let storage = seed_scope().await;
    let app = router(&storage, Backend::Legacy);
    let (orders, _returns) = create_sales(&app, &storage).await;
    grant_usage(&app, &storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "MANAGE").await;
    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "first drop: {body}");

    let (status, body) = drop_orders(&app, &storage, READER, KEY).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = drop_orders(&app, &storage, ADMIN, KEY).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn keyed_update_replay_is_authorized_on_the_table_it_updated() {
    let storage = seed_scope().await;
    publish_marker(&storage).await;
    let app = router(&storage, Backend::ControlV1);
    let (orders, _returns) = create_sales(&app, &storage).await;
    grant_usage(&app, &storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "MANAGE").await;
    let patch = json!({ "description": "owned by reader" });
    let update = || {
        send(
            &app,
            &storage,
            "PUT",
            ORDERS,
            Some(READER),
            Some(patch.clone()),
            Some(KEY),
        )
    };

    let (status, body) = update().await;
    assert_eq!(status, StatusCode::OK, "first update: {body}");
    let authority = authority(&storage, Backend::ControlV1).await;
    replace_orders(&authority, "delta").await;

    let before = setup_cut(&storage, Backend::ControlV1).await;
    let (status, body) = update().await;
    assert_eq!(status, StatusCode::OK, "replayed update: {body}");
    assert_eq!(body["id"], json!(orders));
    revoke(&storage, &orders, "TABLE", READER, "MANAGE").await;
    let (status, body) = update().await;
    assert_eq!(status, StatusCode::FORBIDDEN, "revoked update: {body}");
    let after = store_cut(&storage).await;
    for (path, bytes) in before
        .iter()
        .filter(|(path, _)| path.contains("/control/v1/"))
    {
        assert_eq!(after.get(path), Some(bytes), "{path} changed");
    }
}

// ---------------------------------------------------------------------------
// UC delete: the pointer cleanup follows the table the commit dropped.
// ---------------------------------------------------------------------------

async fn put_pointer(storage: &ScopedStorage, table_id: &str) -> String {
    let path = IcebergPaths::pointer_path(&Uuid::parse_str(table_id).expect("table UUID"));
    storage
        .put_raw(&path, Bytes::from_static(b"{}"), WritePrecondition::None)
        .await
        .expect("put pointer");
    path
}

async fn exists(storage: &ScopedStorage, path: &str) -> bool {
    storage.head_raw(path).await.expect("head").is_some()
}

#[tokio::test]
async fn uc_delete_with_a_used_key_keeps_the_replacement_and_its_pointer() {
    for marker in [false, true] {
        let storage = seed_scope().await;
        if marker {
            publish_marker(&storage).await;
        }
        let app = router(&storage, Backend::ControlV1);
        create_sales(&app, &storage).await;
        let authority = authority(&storage, Backend::ControlV1).await;
        let original = replace_orders(&authority, "iceberg").await;
        let original_pointer = put_pointer(&storage, &original).await;

        let delete = || {
            send(
                &app,
                &storage,
                "DELETE",
                UC_ORDERS,
                Some(ADMIN),
                None,
                Some(KEY),
            )
        };
        let (status, body) = delete().await;
        assert_eq!(status, StatusCode::OK, "marker={marker}: {body}");
        assert!(!exists(&storage, &original_pointer).await);

        let replacement = authority
            .register_native_table(
                "sales",
                request("orders", "iceberg"),
                WriteOptions::default(),
            )
            .await
            .expect("replacement")
            .id;
        let pointer = put_pointer(&storage, &replacement).await;
        let before = setup_cut(&storage, Backend::ControlV1).await;
        let (status, body) = delete().await;
        assert_eq!(status, StatusCode::OK, "marker={marker}: {body}");
        assert_unchanged(&storage, &before, "a replayed UC delete").await;
        assert!(exists(&storage, &pointer).await);
        assert_eq!(id_of(&authority, "orders").await, Some(replacement));
    }
}

/// UC and Iceberg decide a keyed retry of a drop on the table that the first
/// attempt dropped, as the native route does.
#[tokio::test]
async fn uc_and_iceberg_drop_retries_are_authorized_on_the_table_they_dropped() {
    for (uri, success) in [
        (UC_ORDERS, StatusCode::OK),
        (ICEBERG_ORDERS, StatusCode::NO_CONTENT),
    ] {
        let storage = seed_scope().await;
        publish_marker(&storage).await;
        let app = router(&storage, Backend::ControlV1);
        create_sales(&app, &storage).await;
        let authority = authority(&storage, Backend::ControlV1).await;
        let orders = replace_orders(&authority, "iceberg").await;
        seed_securable(&storage, &orders, "TABLE").await;
        for user in [READER, OTHER] {
            grant_usage(&app, &storage, user).await;
            grant(&storage, &orders, "TABLE", user, "MANAGE").await;
        }
        let drop =
            |user: &'static str| send(&app, &storage, "DELETE", uri, Some(user), None, Some(KEY));
        let (status, body) = drop(READER).await;
        assert_eq!(status, success, "{uri}: {body}");

        // The first attempt may have stopped before it removed the pointer.
        let pointer = put_pointer(&storage, &orders).await;
        let (status, body) = drop(READER).await;
        assert_eq!(status, success, "{uri} retry: {body}");
        assert!(!exists(&storage, &pointer).await, "{uri}");

        let replacement = authority
            .register_native_table(
                "sales",
                request("orders", "iceberg"),
                WriteOptions::default(),
            )
            .await
            .expect("replacement")
            .id;
        put_pointer(&storage, &replacement).await;
        let before = setup_cut(&storage, Backend::ControlV1).await;
        let (status, body) = drop(READER).await;
        assert_eq!(status, success, "{uri} retry over a replacement: {body}");
        // The receipt is the other caller's, so it answers as if there were none.
        let (status, body) = drop(OTHER).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri} other caller: {body}");
        assert_unchanged(&storage, &before, uri).await;

        revoke(&storage, &orders, "TABLE", READER, "MANAGE").await;
        let before = setup_cut(&storage, Backend::ControlV1).await;
        let (status, body) = drop(READER).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri} revoked: {body}");
        assert_unchanged(&storage, &before, uri).await;
    }
}

/// Creates the catalog `lake` with the schema `bronze` as the admin.
async fn create_lake(app: &Router, storage: &ScopedStorage) {
    for (uri, body) in [
        ("/catalogs", json!({ "name": "lake" })),
        (
            "/schemas",
            json!({ "name": "bronze", "catalog_name": "lake" }),
        ),
    ] {
        let uri = format!("{UC}{uri}");
        let (status, reply) = send(app, storage, "POST", &uri, Some(ADMIN), Some(body), None).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
    }
}

/// A UC delete without `force` checks for children in its commit, so a keyed
/// retry finds its receipt instead of a missing object.
#[tokio::test]
async fn uc_catalog_and_schema_delete_retries_return_the_first_outcome() {
    let storage = seed_scope().await;
    publish_marker(&storage).await;
    let app = router(&storage, Backend::ControlV1);
    create_sales(&app, &storage).await;
    create_lake(&app, &storage).await;
    for (object, object_type) in [
        ("lake", "CATALOG"),
        ("lake.bronze", "SCHEMA"),
        ("default.sales", "SCHEMA"),
    ] {
        let id = object_id(&app, &storage, object).await;
        if object != "default.sales" {
            seed_securable(&storage, &id, object_type).await;
        }
        grant(&storage, &id, object_type, READER, "MANAGE").await;
    }
    let lake = object_id(&app, &storage, "lake").await;
    let bronze = object_id(&app, &storage, "lake.bronze").await;
    let default = object_id(&app, &storage, "default").await;
    grant(&storage, &default, "CATALOG", READER, "USE_CATALOG").await;

    for (path, key) in [("catalogs/lake", KEY), ("schemas/default.sales", OTHER_KEY)] {
        let uri = format!("{UC}/{path}");
        let (status, body) = send(
            &app,
            &storage,
            "DELETE",
            &uri,
            Some(READER),
            None,
            Some(key),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{path} has children: {body}");
    }
    for (path, object, object_type, key) in [
        ("schemas/lake.bronze", &bronze, "SCHEMA", KEY),
        ("catalogs/lake", &lake, "CATALOG", OTHER_KEY),
    ] {
        let uri = format!("{UC}/{path}");
        let delete =
            |user: &'static str| send(&app, &storage, "DELETE", &uri, Some(user), None, Some(key));
        let (status, body) = delete(READER).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        let before = setup_cut(&storage, Backend::ControlV1).await;
        let (status, body) = delete(READER).await;
        assert_eq!(status, StatusCode::OK, "{path} retry: {body}");
        let (status, body) = delete(OTHER).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path} other caller: {body}");
        assert_unchanged(&storage, &before, path).await;
        if object_type == "CATALOG" {
            revoke(&storage, object, object_type, READER, "MANAGE").await;
            let (status, body) = delete(READER).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{path} revoked: {body}");
        }
    }
}

/// The same for the metastore administrator, who needs no grant on the object.
#[tokio::test]
async fn an_administrator_can_retry_a_uc_catalog_or_schema_delete() {
    for marker in [false, true] {
        let storage = seed_scope().await;
        if marker {
            publish_marker(&storage).await;
        }
        let app = router(&storage, Backend::ControlV1);
        create_lake(&app, &storage).await;
        for (path, key) in [("schemas/lake.bronze", KEY), ("catalogs/lake", OTHER_KEY)] {
            let uri = format!("{UC}/{path}");
            let delete = |user: &'static str| {
                send(&app, &storage, "DELETE", &uri, Some(user), None, Some(key))
            };
            let (status, body) = delete(ADMIN).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            let before = setup_cut(&storage, Backend::ControlV1).await;
            let (status, body) = delete(ADMIN).await;
            assert_eq!(status, StatusCode::OK, "{path} retry: {body}");
            let (status, body) = delete(OTHER).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{path} other caller: {body}");
            assert_unchanged(&storage, &before, path).await;
        }
    }
}

/// Replaces the table between a route's authorization read and its commit.
#[cfg(feature = "test-utils")]
mod replaced_during_the_request {
    use std::sync::Mutex;

    use arco_catalog::authz::compiler::CompiledPermissionSet;
    use arco_uc::permissions::{CompiledPermissionSource, MetastorePermissionSource};

    use super::*;

    /// Resolves permissions like production, and replaces `sales.orders` on
    /// the first armed resolution. A route resolves permissions after it reads
    /// the table to authorize, so the replacement lands inside that window.
    struct ReplacingPermissions {
        inner: MetastorePermissionSource,
        storage: ScopedStorage,
        kind: Backend,
        armed: Mutex<bool>,
        cut: Mutex<Option<(String, StoreCut)>>,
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
                let authority = authority(&self.storage, self.kind).await;
                let replacement = replace_orders(&authority, "iceberg").await;
                put_pointer(&self.storage, &replacement).await;
                let cut = setup_cut(&self.storage, self.kind).await;
                *self.cut.lock().expect("cut") = Some((replacement, cut));
            }
            self.inner.compiled_permissions(tenant, workspace).await
        }
    }

    #[tokio::test]
    async fn no_route_applies_the_authorization_to_the_replacement() {
        for kind in BACKENDS {
            for (method, uri, refused) in [
                ("PUT", ORDERS, StatusCode::PRECONDITION_FAILED),
                ("DELETE", ORDERS, StatusCode::PRECONDITION_FAILED),
                ("DELETE", UC_ORDERS, StatusCode::CONFLICT),
            ] {
                let what = format!("{kind:?} {method} {uri}");
                let storage = seed_scope().await;
                create_sales(&router(&storage, kind), &storage).await;
                let authority = authority(&storage, kind).await;
                let original = replace_orders(&authority, "iceberg").await;
                let pointer = put_pointer(&storage, &original).await;

                let source = Arc::new(ReplacingPermissions {
                    inner: MetastorePermissionSource::new(storage.backend().clone()),
                    storage: storage.clone(),
                    kind,
                    armed: Mutex::new(true),
                    cut: Mutex::new(None),
                });
                let app =
                    server(&storage, kind).test_router_with_catalog_permissions(source.clone());
                let body = (method == "PUT").then(|| json!({ "description": "changed" }));
                let (status, body) =
                    send(&app, &storage, method, uri, Some(ADMIN), body, None).await;
                assert_eq!(status, refused, "{what}: {body}");

                let (replacement, cut) = source
                    .cut
                    .lock()
                    .expect("cut")
                    .take()
                    .expect("the table was replaced during the request");
                assert_unchanged(&storage, &cut, &what).await;
                assert_eq!(
                    id_of(&authority, "orders").await,
                    Some(replacement),
                    "{what}"
                );
                assert!(exists(&storage, &pointer).await, "{what}: original pointer");
            }
        }
    }
}
