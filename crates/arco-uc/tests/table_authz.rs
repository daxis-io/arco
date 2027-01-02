//! Table object authorization on the Unity Catalog facade (ADR-045 sections
//! 3.6, 10 and 10.3).
//!
//! These tests drive the router with the production [`MetastorePermissionSource`]
//! over the scope's real metastore ledger, so every grant, revoke and principal
//! change is recompiled from committed state on the next request.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::expect_used)]
#![allow(clippy::too_many_lines)]

#[path = "support/object_ids.rs"]
mod object_ids;
#[path = "../../arco-core/tests/support/spy_backend.rs"]
mod spy_backend;

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::metastore::events::{
    CatalogObjectRecord, GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
    PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::{
    CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, Tier1Compactor, WriteOptions,
};
use arco_core::storage::MemoryBackend;
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::permissions::{CompiledPermissionSource, MetastorePermissionSource};
use arco_uc::{UnityCatalogState, unity_catalog_router};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use futures::FutureExt as _;
use serde_json::{Value, json};
use spy_backend::{SpyBackend, SpyOp};
use tower::ServiceExt;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";

fn scoped(backend: &Arc<MemoryBackend>, tenant: &str) -> ScopedStorage {
    ScopedStorage::new(backend.clone(), tenant, WORKSPACE).expect("scoped storage")
}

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
            owner: "root".to_string(),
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

#[tokio::test]
async fn warm_permission_receipt_guard_fits_the_settled_request_budget() {
    use arco_catalog::metastore::ledger::bootstrap::BOOTSTRAP_RECEIPT_PATH;
    use arco_core::storage::WritePrecondition;

    let memory = Arc::new(MemoryBackend::new());
    let storage = scoped(&memory, TENANT);
    seed_principal(&storage, "alice").await;
    seed_securable(&storage, "orders", "TABLE").await;
    grant(&storage, "orders", "TABLE", "alice", "SELECT").await;
    let backend = Arc::new(SpyBackend::new(memory));
    let source = MetastorePermissionSource::new(backend.clone());
    let first = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("view");
    // The ledger cut does not change when a binding appears. Check both
    // absent and committed legacy receipts, then require a refusal for v2.
    for version in [0, 1, 2] {
        if version != 0 {
            storage
                .put_raw(
                    BOOTSTRAP_RECEIPT_PATH,
                    bytes::Bytes::from(json!({"version":version, "phase":"committed"}).to_string()),
                    WritePrecondition::None,
                )
                .await
                .expect("receipt");
        }
        backend.clear_ops();
        let view = source.compiled_permissions(TENANT, WORKSPACE).await;
        if version == 2 {
            assert!(matches!(view,
                Err(arco_catalog::CatalogError::PreconditionFailed { message })
                    if message == "bootstrap_tenant_identity_mismatch"
            ));
        } else {
            assert!(Arc::ptr_eq(&first, &view.expect("cache hit")));
        }
        // Previously 2 marker HEADs, 2 marker GETs and the event HEAD.
        let ops = backend.ops();
        assert_eq!(ops.len(), 4, "{ops:?}");
        for key in ["pending.json", "watermark.json", BOOTSTRAP_RECEIPT_PATH] {
            assert!(
                ops.iter().any(|op| matches!(op,
                    SpyOp::Get { path, .. } if path.ends_with(key)
                )),
                "{ops:?}"
            );
        }
        assert!(
            ops.iter().any(|op| matches!(op,
                SpyOp::Head { path } if path.ends_with("/grant_alice_TABLE_orders_SELECT.json")
            )),
            "{ops:?}"
        );
    }
}

#[tokio::test]
async fn warm_permission_refresh_settles_a_landed_revoke_before_reusing_a_grant() {
    const LATEST: &str = "ledger/metastore-latest/watermark.json";
    let memory = Arc::new(MemoryBackend::new());
    let storage = scoped(&memory, TENANT);
    seed_principal(&storage, "alice").await;
    seed_securable(&storage, "orders", "TABLE").await;
    grant(&storage, "orders", "TABLE", "alice", "SELECT").await;
    let source = MetastorePermissionSource::new(memory);
    let before = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("view");
    let latest = storage.get_raw(LATEST).await.expect("grant watermark");
    revoke(&storage, "orders", "TABLE", "alice", "SELECT").await;
    // Recreate the crash window after landing the event and before advancing latest.
    storage
        .put_raw(LATEST, latest, arco_core::storage::WritePrecondition::None)
        .await
        .expect("leave revoke pending");
    let after = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("settled revoke");
    assert_eq!(before.ledger_watermark, "grant_alice_TABLE_orders_SELECT");
    assert_eq!(after.ledger_watermark, "revoke_alice_TABLE_orders_SELECT");
    assert!(
        !after
            .rows()
            .iter()
            .any(|row| row.principal_id == "alice" && row.object_id == "orders")
    );
}

#[tokio::test(start_paused = true)]
async fn permission_refresh_burst_shares_one_successful_replay() {
    const REQUESTS: usize = 8;
    let memory = Arc::new(MemoryBackend::new());
    seed_principal(&scoped(&memory, TENANT), "alice").await;
    let backend = Arc::new(SpyBackend::new(memory));
    let source = MetastorePermissionSource::new(backend.clone());
    let listed = backend.hold_next_list();
    let mut burst = Box::pin(futures::future::join_all(
        (0..REQUESTS).map(|_| source.compiled_permissions(TENANT, WORKSPACE)),
    ));
    assert!(futures::poll!(&mut burst).is_pending());
    listed.send(Ok(())).expect("release leader");
    let views = burst
        .now_or_never()
        .expect("leader and waiters ready")
        .into_iter()
        .map(|view| view.expect("compiled view"))
        .collect::<Vec<_>>();
    let first = views.first().expect("first view");
    assert!(views.iter().all(|view| Arc::ptr_eq(first, view)));
    let ops = backend.ops();
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, SpyOp::List { .. }))
            .count(),
        1
    );
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, SpyOp::Get { path, .. } if path.ends_with("/watermark.json")))
            .count(),
        REQUESTS
    );
}

#[tokio::test(start_paused = true)]
async fn permission_refresh_isolates_workspaces_in_one_tenant() {
    const OTHER_WORKSPACE: &str = "workspace2";
    let memory = Arc::new(MemoryBackend::new());
    for (workspace, privilege) in [(WORKSPACE, "SELECT"), (OTHER_WORKSPACE, "MODIFY")] {
        let storage = ScopedStorage::new(memory.clone(), TENANT, workspace).expect("scope");
        seed_principal(&storage, "alice").await;
        seed_securable(&storage, "orders", "TABLE").await;
        // Give both workspaces the same watermark and different grants.
        append(
            &storage,
            "permission_cut",
            MetastoreMutation::GrantUpserted(grant_record(
                "orders",
                "TABLE",
                "alice",
                privilege,
                LifecycleState::Active,
            )),
        )
        .await;
    }
    let backend = Arc::new(SpyBackend::new(memory));
    let source = MetastorePermissionSource::new(backend.clone());
    let listed = backend.hold_next_list();
    let mut first = Box::pin(source.compiled_permissions(TENANT, WORKSPACE));
    assert!(futures::poll!(&mut first).is_pending());
    let second = source
        .compiled_permissions(TENANT, OTHER_WORKSPACE)
        .now_or_never()
        .expect("other workspace must progress with the first held")
        .expect("other workspace view");
    listed.send(Ok(())).expect("release first workspace");
    let first = first
        .now_or_never()
        .expect("first ready")
        .expect("first view");
    assert_eq!(first.ledger_watermark, second.ledger_watermark);
    for (view, expected) in [(&first, Privilege::Select), (&second, Privilege::Modify)] {
        let grants: Vec<_> = view
            .rows()
            .iter()
            .filter(|row| row.principal_id == "alice" && row.object_id == "orders")
            .map(|row| row.privilege)
            .collect();
        assert_eq!(grants, [expected]);
    }
}

#[tokio::test(start_paused = true)]
async fn permission_refresh_waiter_observing_a_revoke_replays_again() {
    let memory = Arc::new(MemoryBackend::new());
    let storage = scoped(&memory, TENANT);
    seed_principal(&storage, "alice").await;
    seed_securable(&storage, "orders", "TABLE").await;
    grant(&storage, "orders", "TABLE", "alice", "SELECT").await;
    let backend = Arc::new(SpyBackend::new(memory));
    let source = MetastorePermissionSource::new(backend.clone());
    let listed = backend.hold_next_list();
    let mut leader = Box::pin(source.compiled_permissions(TENANT, WORKSPACE));
    assert!(futures::poll!(&mut leader).is_pending());

    revoke(&storage, "orders", "TABLE", "alice", "SELECT").await;
    let current = source
        .compiled_permissions(TENANT, WORKSPACE)
        .now_or_never()
        .expect("post-revoke refresh must progress while the old refresh is held")
        .expect("revoked cut");
    listed.send(Ok(())).expect("release old LIST snapshot");
    let old = leader
        .now_or_never()
        .expect("leader ready")
        .expect("old cut");
    assert_eq!(old.ledger_watermark, "grant_alice_TABLE_orders_SELECT");
    assert_eq!(current.ledger_watermark, "revoke_alice_TABLE_orders_SELECT");
    let has_select = |view: &CompiledPermissionSet| {
        view.rows().iter().any(|row| {
            row.principal_id == "alice"
                && row.object_id == "orders"
                && row.privilege == Privilege::Select
        })
    };
    assert!(has_select(&old));
    assert!(!has_select(&current));
    let cached = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("current cached view");
    assert_eq!(current, cached);
}

#[tokio::test]
async fn permission_refresh_caches_a_restored_lower_sequence() {
    let memory = Arc::new(MemoryBackend::new());
    let storage = scoped(&memory, TENANT);
    seed_principal(&storage, "alice").await;
    seed_securable(&storage, "orders", "TABLE").await;
    let mut snapshot = Vec::new();
    for path in storage.list("ledger/").await.expect("list ledger snapshot") {
        let bytes = storage
            .get_raw(path.as_str())
            .await
            .expect("read snapshot object");
        snapshot.push((path, bytes));
    }

    grant(&storage, "orders", "TABLE", "alice", "SELECT").await;
    let backend = Arc::new(SpyBackend::new(memory));
    let source = MetastorePermissionSource::new(backend.clone());
    let higher = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("compile higher cut");
    assert_eq!(higher.ledger_watermark, "grant_alice_TABLE_orders_SELECT");
    for path in storage.list("ledger/").await.expect("list current ledger") {
        storage
            .delete(path.as_str())
            .await
            .expect("remove current object");
    }
    for (path, bytes) in snapshot {
        storage
            .put_raw(
                path.as_str(),
                bytes,
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("restore snapshot object");
    }
    backend.clear_ops();

    let restored = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("compile restored cut");
    assert_eq!(restored.ledger_watermark, "securable_TABLE_orders");
    let cached = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect("reuse restored cut");
    assert!(Arc::ptr_eq(&restored, &cached));
    assert_eq!(
        backend
            .ops()
            .iter()
            .filter(|op| matches!(op, SpyOp::List { .. }))
            .count(),
        1
    );
}

#[tokio::test]
async fn permission_refresh_waiter_retries_after_leader_failure_or_cancellation() {
    for cancel in [false, true] {
        let memory = Arc::new(MemoryBackend::new());
        seed_principal(&scoped(&memory, TENANT), "alice").await;
        let backend = Arc::new(SpyBackend::new(memory));
        let source = MetastorePermissionSource::new(backend.clone());
        let listed = backend.hold_next_list();
        let mut leader = Box::pin(source.compiled_permissions(TENANT, WORKSPACE));
        assert!(futures::poll!(&mut leader).is_pending());
        let mut waiter = Box::pin(source.compiled_permissions(TENANT, WORKSPACE));
        assert!(futures::poll!(&mut waiter).is_pending());

        if cancel {
            drop(leader);
            assert!(listed.is_closed());
        } else {
            listed
                .send(Err(arco_core::Error::storage(
                    "injected ledger LIST failure",
                )))
                .expect("fail the leader's LIST");
            assert!(matches!(
                leader.now_or_never().expect("leader ready"),
                Err(arco_catalog::CatalogError::Storage { .. })
            ));
        }
        let recovered = waiter
            .now_or_never()
            .expect("waiter ready")
            .expect("waiter replay");
        assert_eq!(recovered.ledger_watermark, "principal_alice");
        assert_eq!(
            backend
                .ops()
                .iter()
                .filter(|op| matches!(op, SpyOp::List { .. }))
                .count(),
            2
        );
    }
}

#[tokio::test(start_paused = true)]
async fn permission_refresh_success_burst_across_watermarks() {
    use std::io::Write as _;
    use std::time::Duration;
    use tokio::time::Instant;

    const REQUESTS: usize = 8;
    const DELAY: Duration = Duration::from_millis(22);
    let memory = Arc::new(MemoryBackend::new());
    let storage = scoped(&memory, TENANT);
    seed_principal(&storage, "alice").await;
    seed_securable(&storage, "orders", "TABLE").await;
    let backend = Arc::new(SpyBackend::new(memory).with_read_latency(DELAY));
    let source = MetastorePermissionSource::new(backend.clone());
    let listed = backend.hold_next_list();

    // Align the paused clock with a timer tick before measuring.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let started = Instant::now();
    let older = futures::future::join_all(
        (0..REQUESTS).map(|_| source.compiled_permissions(TENANT, WORKSPACE)),
    );
    let advance_watermark = async {
        // All older requests finish observing their cut and the leader captures its LIST.
        tokio::time::sleep(4 * DELAY).await;
        assert_eq!(
            backend
                .ops()
                .iter()
                .filter(|op| matches!(op, SpyOp::List { .. }))
                .count(),
            1
        );
        grant(&storage, "orders", "TABLE", "alice", "SELECT").await;
        let newer = source
            .compiled_permissions(TENANT, WORKSPACE)
            .await
            .expect("newer view must compile while the older LIST is held");
        listed.send(Ok(())).expect("release older LIST snapshot");
        newer
    };
    let (results, newer) = tokio::join!(older, advance_watermark);
    let elapsed = started.elapsed();
    let ops = backend.ops();
    let lists = ops
        .iter()
        .filter(|op| matches!(op, SpyOp::List { .. }))
        .count();
    let gets = ops
        .iter()
        .filter(|op| matches!(op, SpyOp::Get { .. }))
        .count();
    let heads = ops
        .iter()
        .filter(|op| matches!(op, SpyOp::Head { .. }))
        .count();
    let peak = backend.peak_reads_in_flight();
    let successes = results.iter().filter(|result| result.is_ok()).count();
    writeln!(
        std::io::stdout().lock(),
        "permission refresh across watermarks N={REQUESTS}: LIST={lists}, GET={gets}, HEAD={heads}, peak={peak}, older successes={successes}, elapsed={elapsed:?} (paused)"
    )
    .expect("write cost measurement");
    assert_eq!(lists, 2);
    assert_eq!(gets, 23);
    // Each of the two compiled views also checks for a bootstrap receipt.
    assert_eq!(heads, 29);
    assert_eq!(ops.len(), lists + gets + heads);
    assert_eq!(peak, REQUESTS);
    assert_eq!(elapsed, 9 * DELAY);
    assert_eq!(newer.ledger_watermark, "grant_alice_TABLE_orders_SELECT");
    assert_eq!(successes, REQUESTS);
    let mut older_views = results.into_iter().map(|result| result.expect("older cut"));
    let first = older_views.next().expect("first older view");
    assert_eq!(first.ledger_watermark, "securable_TABLE_orders");
    assert!(older_views.all(|view| Arc::ptr_eq(&first, &view)));
}

#[tokio::test(start_paused = true)]
async fn permission_refresh_failure_burst_cost() {
    use std::io::Write as _;
    use std::time::Duration;
    use tokio::time::Instant;

    const REQUESTS: u32 = 8;
    const DELAY: Duration = Duration::from_millis(22);
    const EVENT: &str = "ledger/metastore/principal_alice.json";
    for malformed in [true, false] {
        let memory = Arc::new(MemoryBackend::new());
        let storage = scoped(&memory, TENANT);
        seed_principal(&storage, "alice").await;
        let backend = Arc::new(SpyBackend::new(memory).with_read_latency(DELAY));
        let replay_time = if malformed {
            storage
                .put_raw(
                    EVENT,
                    bytes::Bytes::from_static(b"invalid JSON"),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("corrupt the event without changing its watermark");
            2 * DELAY
        } else {
            backend.add_fail_get_prefix(format!("{}/{EVENT}", storage.scope().prefix()));
            DELAY
        };
        let source = MetastorePermissionSource::new(backend.clone());
        // Align the paused clock with a timer tick before measuring.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let started = Instant::now();
        let results = futures::future::join_all(
            (0..REQUESTS).map(|_| source.compiled_permissions(TENANT, WORKSPACE)),
        )
        .await;
        let elapsed = started.elapsed();
        let ops = backend.ops();
        let lists = ops
            .iter()
            .filter(|op| matches!(op, SpyOp::List { .. }))
            .count();
        let gets = ops
            .iter()
            .filter(|op| matches!(op, SpyOp::Get { .. }))
            .count();
        let heads = ops
            .iter()
            .filter(|op| matches!(op, SpyOp::Head { .. }))
            .count();
        let peak = backend.peak_reads_in_flight();
        let fault = if malformed {
            "malformed event"
        } else {
            "failed GET"
        };
        writeln!(
            std::io::stdout().lock(),
            "permission refresh burst N={REQUESTS} ({fault}): LIST={lists}, GET={gets}, HEAD={heads}, peak={peak}, elapsed={elapsed:?} (paused)"
        )
        .expect("write cost measurement");
        assert_eq!(lists, REQUESTS as usize);
        assert_eq!(gets, 3 * REQUESTS as usize);
        assert_eq!(heads, 3 * REQUESTS as usize);
        assert_eq!(ops.len(), lists + gets + heads);
        assert_eq!(peak, REQUESTS as usize);
        assert_eq!(elapsed, 2 * DELAY + 2 * replay_time);
        assert!(results.into_iter().all(|result| match result {
            Err(arco_catalog::CatalogError::Serialization { .. }) => malformed,
            Err(arco_catalog::CatalogError::Storage { .. }) => !malformed,
            _ => false,
        }));
    }
}

/// Creates `analytics.sales` with tables `orders` and `returns` in one scope,
/// and registers the catalog, schema, and tables as securables. Returns the
/// two table IDs, in that order.
async fn seed_scope(backend: &Arc<MemoryBackend>, tenant: &str) -> (String, String) {
    let storage = scoped(backend, tenant);
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(compactor)
        .with_lock_policy(std::time::Duration::from_secs(5), 3);
    writer.initialize().await.expect("initialize");
    writer
        .create_catalog("analytics", Some("Analytics"), WriteOptions::default())
        .await
        .expect("create catalog");
    writer
        .create_schema("analytics", "sales", Some("Sales"), WriteOptions::default())
        .await
        .expect("create schema");
    let mut ids = Vec::new();
    for name in ["orders", "returns"] {
        let table = writer
            .register_table_in_schema(
                "analytics",
                "sales",
                RegisterTableInSchemaRequest {
                    name: name.to_string(),
                    description: None,
                    location: Some(format!("gs://arco-test/{tenant}/{WORKSPACE}/{name}")),
                    format: Some("delta".to_string()),
                    table_type: None,
                    properties: None,
                    columns: vec![ColumnDefinition {
                        name: "id".to_string(),
                        data_type: "LONG".to_string(),
                        is_nullable: false,
                        ordinal: 0,
                        description: None,
                    }],
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");
        ids.push(table.id);
    }

    seed_principal(&storage, "root").await;
    seed_principal(&storage, "alice").await;
    let scope = ControlPlaneScope::workspace_alias(tenant, WORKSPACE).expect("scope");
    grant(
        &storage,
        scope.metastore_id(),
        "METASTORE",
        "root",
        "MANAGE",
    )
    .await;
    let (catalog_id, schema_id) =
        object_ids::catalog_and_schema(&storage, "analytics", "sales").await;
    seed_securable(&storage, &catalog_id, "CATALOG").await;
    seed_securable(&storage, &schema_id, "SCHEMA").await;
    for id in &ids {
        seed_securable(&storage, id, "TABLE").await;
    }
    let pair: [String; 2] = ids.try_into().expect("two tables seeded");
    pair.into()
}

/// A router whose permissions come from the production source over the ledger.
fn production_app(backend: &Arc<MemoryBackend>) -> Router {
    let state = UnityCatalogState::new(backend.clone())
        .with_permission_source(Arc::new(MetastorePermissionSource::new(backend.clone())));
    unity_catalog_router(state)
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
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(body)
        .expect("request");
    request.extensions_mut().insert(UnityCatalogRequestContext {
        tenant: tenant.to_string(),
        workspace: WORKSPACE.to_string(),
        request_id: "req_table_authz".to_string(),
        user_id: user.map(str::to_string),
        idempotency_key: None,
    });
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

async fn grant_usage(storage: &ScopedStorage, principal: &str) {
    let (catalog_id, _) = object_ids::catalog_and_schema(storage, "analytics", "sales").await;
    grant(storage, &catalog_id, "CATALOG", principal, "USE_CATALOG").await;
    grant_on_schema(storage, principal, "USE_SCHEMA").await;
}

/// Grants `privilege` on the schema `analytics.sales`.
async fn grant_on_schema(storage: &ScopedStorage, principal: &str, privilege: &str) {
    let (_, schema_id) = object_ids::catalog_and_schema(storage, "analytics", "sales").await;
    grant(storage, &schema_id, "SCHEMA", principal, privilege).await;
}

fn table_path(name: &str) -> String {
    format!("/tables/analytics.sales.{name}")
}

#[tokio::test]
async fn get_table_needs_usage_and_a_table_grant() {
    let backend = Arc::new(MemoryBackend::new());
    let (orders, _returns) = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);

    // SELECT alone does not reveal a table: USE_CATALOG and USE_SCHEMA gate it.
    grant(&storage, &orders, "TABLE", "alice", "SELECT").await;
    let (status, _) = send(
        &app,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    grant_usage(&storage, "alice").await;
    let (status, body) = send(
        &app,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], "orders");
}

#[tokio::test]
async fn hidden_and_missing_tables_answer_the_same_not_found() {
    let backend = Arc::new(MemoryBackend::new());
    let (_orders, _returns) = seed_scope(&backend, TENANT).await;
    let app = production_app(&backend);

    // alice holds nothing on `orders`, so it is hidden from her.
    let (hidden_status, hidden) = send(
        &app,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    let (missing_status, missing) = send(
        &app,
        "GET",
        &table_path("absent"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;

    assert_eq!(hidden_status, StatusCode::NOT_FOUND);
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
    // The message echoes the requested name, so compare the two bodies with
    // only that name normalized: the shape, code and message must match.
    assert_eq!(
        hidden.to_string().replace("orders", "NAME"),
        missing.to_string().replace("absent", "NAME"),
        "a hidden table must be indistinguishable from a missing one"
    );
}

#[tokio::test]
async fn list_hides_an_unusable_schema_and_filters_each_table() {
    let backend = Arc::new(MemoryBackend::new());
    let (orders, _returns) = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);
    let list = "/tables?catalog_name=analytics&schema_name=sales";

    // No usage: the schema is not listed, the same answer as an absent schema.
    let (status, _) = send(&app, "GET", list, TENANT, Some("alice"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    grant_usage(&storage, "alice").await;
    grant(&storage, &orders, "TABLE", "alice", "SELECT").await;
    let (status, body) = send(&app, "GET", list, TENANT, Some("alice"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let names: Vec<&str> = body["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .filter_map(|table| table["name"].as_str())
        .collect();
    assert_eq!(names, vec!["orders"], "only the granted table is listed");
}

#[tokio::test]
async fn create_table_without_parent_usage_leaves_no_durable_effect() {
    let backend = Arc::new(MemoryBackend::new());
    let _ = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);
    let create = json!({
        "name": "staged",
        "catalog_name": "analytics",
        "schema_name": "sales",
        "table_type": "EXTERNAL",
        "data_source_format": "DELTA",
        "columns": [],
        "storage_location": format!("gs://arco-test/{TENANT}/{WORKSPACE}/staged"),
    });

    // CREATE_TABLE on the schema without USE_CATALOG and USE_SCHEMA is denied.
    grant_on_schema(&storage, "alice", "CREATE_TABLE").await;
    let (status, body) = send(
        &app,
        "POST",
        "/tables",
        TENANT,
        Some("alice"),
        Some(create.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    // Nothing was created, which an authorized reader confirms.
    grant_usage(&storage, "root").await;
    let (status, _) = send(
        &app,
        "GET",
        &table_path("staged"),
        TENANT,
        Some("root"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn create_table_with_usage_and_create_table_succeeds() {
    let backend = Arc::new(MemoryBackend::new());
    let _ = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);

    grant_usage(&storage, "alice").await;
    grant_on_schema(&storage, "alice", "CREATE_TABLE").await;
    let (status, body) = send(
        &app,
        "POST",
        "/tables",
        TENANT,
        Some("alice"),
        Some(json!({
            "name": "staged",
            "catalog_name": "analytics",
            "schema_name": "sales",
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "columns": [],
            "storage_location": format!("gs://arco-test/{TENANT}/{WORKSPACE}/staged"),
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn delete_needs_table_manage_and_a_denied_drop_keeps_the_table() {
    let backend = Arc::new(MemoryBackend::new());
    let (orders, _returns) = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);

    // SELECT and usage are not enough to drop.
    grant_usage(&storage, "alice").await;
    grant(&storage, &orders, "TABLE", "alice", "SELECT").await;
    let (status, _) = send(
        &app,
        "DELETE",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    grant_usage(&storage, "root").await;
    let (status, _) = send(
        &app,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("root"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a denied drop must leave the table");

    // MANAGE on the table, with usage, drops it.
    grant(&storage, &orders, "TABLE", "alice", "MANAGE").await;
    let (status, body) = send(
        &app,
        "DELETE",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn absent_table_delete_needs_schema_manage_not_a_not_found_oracle() {
    let backend = Arc::new(MemoryBackend::new());
    let _ = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);

    grant_usage(&storage, "alice").await;
    let (status, body) = send(
        &app,
        "DELETE",
        &table_path("absent"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "without schema MANAGE an absent table is a denial, not a not-found"
    );

    let existing = send(
        &app,
        "DELETE",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!((status, body), existing);

    grant_on_schema(&storage, "alice", "MANAGE").await;
    let (status, _) = send(
        &app,
        "DELETE",
        &table_path("absent"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_missing_or_stale_view_fails_closed_before_any_lookup() {
    let backend = Arc::new(MemoryBackend::new());
    let (orders, _returns) = seed_scope(&backend, TENANT).await;

    // No permission source and no pinned view: unavailable.
    let unpinned = unity_catalog_router(UnityCatalogState::new(backend.clone()));
    let (status, _) = send(
        &unpinned,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let (catalog_id, schema_id) =
        object_ids::catalog_and_schema(&scoped(&backend, TENANT), "analytics", "sales").await;
    // A pinned view that is not fresh: unavailable, even though the grant exists.
    let stale = CompiledPermissionSet::new(
        "event_1",
        "groups",
        false,
        vec![
            row("alice", &catalog_id, "CATALOG", Privilege::UseCatalog),
            row("alice", &schema_id, "SCHEMA", Privilege::UseSchema),
            row("alice", &orders, "TABLE", Privilege::Select),
        ],
    );
    let stale_app = unity_catalog_router(
        UnityCatalogState::new(backend.clone()).with_compiled_permissions(stale),
    );
    let (status, _) = send(
        &stale_app,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(
        &stale_app,
        "GET",
        "/tables?catalog_name=analytics&schema_name=sales",
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn a_missing_principal_is_denied_on_table_reads() {
    let backend = Arc::new(MemoryBackend::new());
    let _ = seed_scope(&backend, TENANT).await;
    let app = production_app(&backend);

    let (status, _) = send(&app, "GET", &table_path("orders"), TENANT, None, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_revoke_is_re_evaluated_on_the_next_lookup_and_listing() {
    let backend = Arc::new(MemoryBackend::new());
    let (orders, returns) = seed_scope(&backend, TENANT).await;
    let storage = scoped(&backend, TENANT);
    let app = production_app(&backend);
    let list = "/tables?catalog_name=analytics&schema_name=sales";

    grant_usage(&storage, "alice").await;
    grant(&storage, &orders, "TABLE", "alice", "SELECT").await;
    grant(&storage, &returns, "TABLE", "alice", "SELECT").await;
    let (status, _) = send(
        &app,
        "GET",
        &table_path("returns"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    revoke(&storage, &returns, "TABLE", "alice", "SELECT").await;

    let (status, _) = send(
        &app,
        "GET",
        &table_path("returns"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "the revoked lookup is hidden"
    );
    let (status, body) = send(&app, "GET", list, TENANT, Some("alice"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let names: Vec<&str> = body["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .filter_map(|table| table["name"].as_str())
        .collect();
    assert_eq!(
        names,
        vec!["orders"],
        "the revoked table leaves the listing"
    );
}

#[tokio::test]
async fn another_tenant_with_the_same_qualified_name_stays_isolated() {
    let backend = Arc::new(MemoryBackend::new());
    let (_tenant1_orders, _) = seed_scope(&backend, TENANT).await;
    let (tenant2_orders, _) = seed_scope(&backend, "tenant2").await;
    let tenant2 = scoped(&backend, "tenant2");
    let app = production_app(&backend);

    // alice is fully granted on the same qualified name in tenant2 only.
    grant_usage(&tenant2, "alice").await;
    grant(&tenant2, &tenant2_orders, "TABLE", "alice", "SELECT").await;

    let (status, body) = send(
        &app,
        "GET",
        &table_path("orders"),
        "tenant2",
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, _) = send(
        &app,
        "GET",
        &table_path("orders"),
        TENANT,
        Some("alice"),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "grants in another tenant must not reveal this tenant's table"
    );
}

fn row(
    principal: &str,
    object_id: &str,
    object_type: &str,
    privilege: Privilege,
) -> CompiledPermissionRow {
    CompiledPermissionRow {
        principal_id: principal.to_string(),
        object_id: object_id.to_string(),
        object_type: object_type.to_string(),
        privilege,
        source: "grant".to_string(),
        source_grant_id: Some(format!("grant_{principal}_{object_id}_{privilege}")),
        source_principal_id: principal.to_string(),
        source_object_id: object_id.to_string(),
        inheritance_path: object_id.to_string(),
        grant_option: false,
        group_snapshot_version: "groups".to_string(),
    }
}
