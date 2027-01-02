//! Retries, crashes and races of the Iceberg create-table (#902) and register
//! routes.
//!
//! Both write a catalog entry, a metadata file and a pointer. These tests
//! interrupt it at each write and check that a request never removes what
//! another request created.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::idempotency::{CatalogIdempotencyMarker, CatalogOperation, IdempotencyStatus};
use arco_catalog::write_options::WriteOptions;
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityBinding, CatalogAuthorityBindings,
    RegisterTableInSchemaRequest, StateScope, Tier1Compactor,
};
use arco_core::ScopedStorage;
use arco_core::error::{Error as CoreError, Result as CoreResult};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_iceberg::iceberg_router;
use arco_iceberg::pointer::{IcebergTablePointer, PointerStoreImpl};
use arco_iceberg::reconciler::{IcebergReconciler, Reconciler};
use arco_iceberg::state::{IcebergConfig, IcebergState, Tier1CompactorFactory};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tower::ServiceExt;
use uuid::Uuid;

const KEY: &str = "01924a7c-8d9f-7000-8000-0000000000a1";
const OTHER_KEY: &str = "01924a7c-8d9f-7000-8000-0000000000a2";
const METADATA: &str = "/orders/metadata/";
const POINTER: &str = "/_catalog/iceberg_pointers/";
const TABLES: &str = "/v1/arco/namespaces/sales/tables";
const ORDERS: &str = "/v1/arco/namespaces/sales/tables/orders";

/// What the next matching write does, after its optional pause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Effect {
    /// Write normally.
    Write,
    /// Fail without writing.
    Fail,
    /// Write, then report a failure.
    WriteThenFail,
    /// Another table's pointer lands on the path first.
    Occupied,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pause {
    No,
    Before,
    After,
}

struct Fault {
    path: &'static str,
    pause: Pause,
    effect: Effect,
}

/// Memory storage with one armed, single-use write fault.
struct FaultBackend {
    inner: MemoryBackend,
    fault: Mutex<Option<Fault>>,
    deletes: Mutex<Vec<String>>,
    reached: Notify,
    resume: Notify,
}

impl FaultBackend {
    fn new() -> Self {
        Self {
            inner: MemoryBackend::new(),
            fault: Mutex::new(None),
            deletes: Mutex::new(Vec::new()),
            reached: Notify::new(),
            resume: Notify::new(),
        }
    }

    fn arm(&self, path: &'static str, pause: Pause, effect: Effect) {
        *self.fault.lock().expect("fault lock") = Some(Fault {
            path,
            pause,
            effect,
        });
    }

    fn take(&self, path: &str) -> Option<Fault> {
        self.fault
            .lock()
            .expect("fault lock")
            .take_if(|fault| path.contains(fault.path))
    }

    async fn pause(&self) {
        self.reached.notify_one();
        self.resume.notified().await;
    }
}

#[async_trait]
impl StorageBackend for FaultBackend {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        let Some(fault) = self.take(path) else {
            return self.inner.put(path, data, precondition).await;
        };
        if fault.pause == Pause::Before {
            self.pause().await;
        }
        match fault.effect {
            Effect::Fail => return Err(CoreError::storage("injected write failure")),
            Effect::Occupied => {
                self.inner
                    .put(path, foreign_pointer(), WritePrecondition::None)
                    .await?;
            }
            Effect::Write | Effect::WriteThenFail => {}
        }
        let result = self.inner.put(path, data, precondition).await;
        if fault.pause == Pause::After {
            self.pause().await;
        }
        if fault.effect == Effect::WriteThenFail {
            return Err(CoreError::storage("injected lost response"));
        }
        result
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.deletes.lock().unwrap().push(path.to_string());
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// A well-formed pointer that belongs to some other table.
fn foreign_pointer() -> Bytes {
    let mut pointer = IcebergTablePointer::new(
        Uuid::from_u128(7),
        "tenant=acme/workspace=analytics/warehouse/other/metadata/00000.metadata.json".to_string(),
    );
    // Fixed, so that every copy has the same bytes.
    pointer.updated_at = chrono::DateTime::UNIX_EPOCH;
    Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer"))
}

type Reply = (StatusCode, Value);
type PendingReply = Pin<Box<dyn Future<Output = Reply> + Send>>;

struct Fixture {
    backend: Arc<FaultBackend>,
    storage: ScopedStorage,
    catalog: CatalogAuthority,
    router: Router,
}

impl Fixture {
    async fn new(control_v1: bool) -> Self {
        let backend = Arc::new(FaultBackend::new());
        let shared: Arc<dyn StorageBackend> = backend.clone();
        let storage =
            ScopedStorage::new(shared.clone(), "acme", "analytics").expect("scoped storage");
        let config = IcebergConfig {
            allow_table_crud: true,
            allow_write: true,
            ..Default::default()
        };
        let mut state = IcebergState::with_config(shared, config)
            .with_object_authorizer(Arc::new(arco_iceberg::state::UnrestrictedAccess))
            .with_compactor_factory(Arc::new(Tier1CompactorFactory));
        let catalog = if control_v1 {
            let bindings = Arc::new(
                CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(
                    "acme",
                    "analytics",
                )])
                .expect("bindings"),
            );
            let catalog = CatalogAuthority::control_v1_bound(
                storage.clone(),
                StateScope::new("acme", "analytics", "catalog"),
                &bindings,
            )
            .expect("control authority");
            state = state.with_catalog_authority_bindings(bindings);
            catalog
                .create_catalog_with_metadata("default", None, None, None, WriteOptions::default())
                .await
                .expect("create default catalog");
            catalog
        } else {
            CatalogAuthority::legacy(
                storage.clone(),
                Arc::new(Tier1Compactor::new(storage.clone())),
            )
            .await
            .expect("legacy authority")
        };
        catalog
            .create_native_namespace("sales", None, WriteOptions::default())
            .await
            .expect("create namespace");
        Self {
            backend,
            storage,
            catalog,
            router: iceberg_router(state),
        }
    }

    fn send(
        &self,
        method: &str,
        uri: &str,
        key: Option<&str>,
        body: Option<String>,
    ) -> PendingReply {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Tenant-Id", "acme")
            .header("X-Workspace-Id", "analytics")
            .header("Content-Type", "application/json");
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        let body = body.map_or_else(Body::empty, Body::from);
        let request = request.body(body).expect("request");
        let router = self.router.clone();
        Box::pin(async move {
            let response = router.oneshot(request).await.expect("response");
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let body = if bytes.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&bytes).expect("JSON body")
            };
            (status, body)
        })
    }

    fn create(&self, key: Option<&str>) -> PendingReply {
        self.create_with(key, orders().to_string())
    }

    fn create_with(&self, key: Option<&str>, body: String) -> PendingReply {
        self.send("POST", TABLES, key, Some(body))
    }

    async fn create_ok(&self, key: Option<&str>) -> Value {
        let (status, body) = self.create(key).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }

    async fn drop_ok(&self) {
        let (status, body) = self.send("DELETE", ORDERS, None, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    }

    async fn load_ok(&self) -> Value {
        let (status, body) = self.send("GET", ORDERS, None, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }

    /// Drives `request` until the armed fault pauses it.
    async fn run_to_pause(&self, request: &mut PendingReply) {
        tokio::select! {
            () = self.backend.reached.notified() => {}
            (status, body) = request => panic!("finished before the pause: {status} {body}"),
        }
    }

    async fn catalog_id(&self) -> Option<String> {
        self.catalog
            .get_native_table("sales", "orders")
            .await
            .expect("catalog lookup")
            .map(|table| table.id)
    }

    fn pointer_path(id: &str) -> String {
        IcebergTablePointer::storage_path(&id.parse().expect("UUID"))
    }

    /// Every pointer and metadata object of the workspace, with its bytes.
    async fn table_objects(&self) -> Vec<(String, Bytes)> {
        let mut objects = Vec::new();
        for prefix in ["_catalog/iceberg_pointers/", "warehouse/"] {
            for path in self.storage.list(prefix).await.expect("list") {
                let path = path.as_str().to_string();
                let bytes = self.storage.get_raw(&path).await.expect("get");
                objects.push((path, bytes));
            }
        }
        objects.sort();
        objects
    }
}

fn orders() -> Value {
    json!({
        "name": "orders",
        "schema": {
            "schema-id": 0,
            "type": "struct",
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        },
        "properties": {"owner": "data-team"}
    })
}

/// A create body with every optional part, and its properties in both orders.
fn detailed_orders() -> [String; 2] {
    [
        r#""owner": "data-team", "stage": "raw", "tier": "gold""#,
        r#""tier": "gold", "stage": "raw", "owner": "data-team""#,
    ]
    .map(|properties| {
        format!(
            r#"{{
                "name": "orders",
                "location": "tenant=acme/workspace=analytics/warehouse/custom/orders",
                "schema": {{
                    "schema-id": 3,
                    "type": "struct",
                    "identifier-field-ids": [1],
                    "fields": [
                        {{"id": 1, "name": "id", "required": true, "type": "long",
                          "initial-default": 9007199254740993}},
                        {{"id": 2, "name": "day", "required": false, "type": "date"}}
                    ]
                }},
                "partition-spec": {{
                    "spec-id": 4,
                    "fields": [{{"source-id": 2, "field-id": 1000, "name": "day",
                                 "transform": "identity"}}]
                }},
                "write-order": {{
                    "order-id": 5,
                    "fields": [{{"source-id": 1, "transform": "identity",
                                 "direction": "desc", "null-order": "nulls-last"}}]
                }},
                "properties": {{{properties}}}
            }}"#
        )
    })
}

/// Bodies that differ from [`orders`] in one part each.
fn changed_orders() -> Vec<(&'static str, String)> {
    let mut properties = orders();
    set_field(&mut properties, "/properties/owner", "someone-else");
    let mut schema = orders();
    set_field(&mut schema, "/schema/fields/0/type", "string");
    let with = |name: &str, value: Value| {
        let mut body = orders();
        body.as_object_mut()
            .expect("object body")
            .insert(name.to_string(), value);
        body
    };
    let spec = with(
        "partition-spec",
        json!({"spec-id": 0, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "id", "transform": "identity"}
        ]}),
    );
    let order = with(
        "write-order",
        json!({"order-id": 1, "fields": [
            {"source-id": 1, "transform": "identity", "direction": "asc",
             "null-order": "nulls-first"}
        ]}),
    );
    [
        ("properties", properties),
        ("schema", schema),
        ("partition spec", spec),
        ("sort order", order),
    ]
    .map(|(part, body)| (part, body.to_string()))
    .into()
}

fn field<'a>(body: &'a Value, pointer: &str) -> &'a Value {
    body.pointer(pointer).expect("JSON field")
}

fn set_field(body: &mut Value, pointer: &str, value: &str) {
    *body.pointer_mut(pointer).expect("JSON field") = json!(value);
}

fn table_uuid(body: &Value) -> &str {
    field(body, "/metadata/table-uuid")
        .as_str()
        .expect("table UUID")
}

fn assert_same_table(left: &Value, right: &Value) {
    for pointer in ["/metadata-location", "/metadata"] {
        assert_eq!(field(left, pointer), field(right, pointer));
    }
}

#[tokio::test]
async fn retried_create_returns_the_table_and_changes_nothing() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let first = fixture.create_ok(Some(KEY)).await;
        let objects = fixture.table_objects().await;

        let second = fixture.create_ok(Some(KEY)).await;

        assert_same_table(&second, &first);
        assert_same_table(&fixture.load_ok().await, &first);
        assert_eq!(fixture.table_objects().await, objects);
    }
}

// The control/v1 authority refuses Iceberg commits, so only the legacy
// authority can have one between two creates.
#[tokio::test]
async fn retried_create_after_a_commit_returns_current_metadata() {
    let fixture = Fixture::new(false).await;
    let first = fixture.create_ok(Some(KEY)).await;
    let commit = json!({
        "requirements": [{"type": "assert-table-uuid", "uuid": table_uuid(&first)}],
        "updates": [{"action": "set-properties", "updates": {"stage": "committed"}}]
    });
    let (status, body) = fixture
        .send("POST", ORDERS, Some(OTHER_KEY), Some(commit.to_string()))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let objects = fixture.table_objects().await;

    let second = fixture.create_ok(Some(KEY)).await;

    assert_eq!(field(&second, "/metadata/properties/stage"), "committed");
    assert_ne!(
        field(&second, "/metadata-location"),
        field(&first, "/metadata-location")
    );
    assert_same_table(&second, &fixture.load_ok().await);
    assert_eq!(fixture.table_objects().await, objects);
}

#[tokio::test]
async fn create_stopped_after_each_write_is_repaired_by_its_retry() {
    for control_v1 in [false, true] {
        for (stage, path, pause) in [
            ("catalog entry", METADATA, Pause::Before),
            ("metadata file", METADATA, Pause::After),
            ("pointer", POINTER, Pause::After),
        ] {
            let fixture = Fixture::new(control_v1).await;
            fixture.backend.arm(path, pause, Effect::Write);
            let mut stopped = fixture.create(Some(KEY));
            fixture.run_to_pause(&mut stopped).await;
            drop(stopped);
            let created = fixture.catalog_id().await.expect("catalog entry");
            let written = fixture.table_objects().await;

            let retried = fixture.create_ok(Some(KEY)).await;

            assert_eq!(table_uuid(&retried), created, "{control_v1} {stage}");
            assert_same_table(&fixture.load_ok().await, &retried);
            let after = fixture.table_objects().await;
            assert_eq!(after.len(), 2, "{control_v1} {stage}");
            for object in written {
                assert!(
                    after.contains(&object),
                    "{control_v1} {stage}: {}",
                    object.0
                );
            }
        }
    }
}

#[tokio::test]
async fn keyed_create_that_fails_a_write_is_repaired_by_its_retry() {
    for control_v1 in [false, true] {
        for path in [METADATA, POINTER] {
            for effect in [Effect::Fail, Effect::WriteThenFail] {
                let fixture = Fixture::new(control_v1).await;
                fixture.backend.arm(path, Pause::No, effect);
                let (status, body) = fixture.create(Some(KEY)).await;
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
                if (path, effect) == (POINTER, Effect::WriteThenFail) {
                    // The pointer landed, so the table loads despite the 500.
                    fixture.load_ok().await;
                }

                let retried = fixture.create_ok(Some(KEY)).await;
                assert_same_table(&fixture.load_ok().await, &retried);
            }
        }
    }
}

#[tokio::test]
async fn custom_location_rollback_only_deletes_its_own_create_only_write() {
    let location = "tables/0190f5d4-6a2b-7c3d-8e4f-0123456789ab/orders";
    let neighbors = [
        format!("{location}/_delta_log/00000000000000000000.json"),
        format!("{location}/part.parquet"),
        "retention/managed-delta-holds/v1/current.json".to_string(),
    ];
    for occupied in [false, true] {
        let fixture = Fixture::new(false).await;
        let original = Bytes::from_static(b"existing object");
        for path in &neighbors {
            fixture
                .storage
                .put_raw(path, original.clone(), WritePrecondition::DoesNotExist)
                .await
                .unwrap();
        }
        fixture.backend.arm(METADATA, Pause::Before, Effect::Write);
        let mut body = orders();
        body["location"] = json!(format!(
            "s3://bucket/tenant=acme/workspace=analytics/{location}"
        ));
        let mut create = fixture.create_with(None, body.to_string());
        fixture.run_to_pause(&mut create).await;
        let id = fixture.catalog_id().await.expect("registered table");
        let metadata = format!("{location}/metadata/00000-{id}.metadata.json");
        if occupied {
            fixture
                .storage
                .put_raw(&metadata, original.clone(), WritePrecondition::DoesNotExist)
                .await
                .unwrap();
        }
        fixture.backend.arm(POINTER, Pause::No, Effect::Fail);
        fixture.backend.resume.notify_one();
        let (status, response) = create.await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
        assert_eq!(fixture.catalog_id().await, None);
        let deletes = fixture.backend.deletes.lock().unwrap().clone();
        if occupied {
            assert!(deletes.is_empty());
            assert_eq!(fixture.storage.get_raw(&metadata).await.unwrap(), original);
        } else {
            assert_eq!(
                deletes,
                [format!("tenant=acme/workspace=analytics/{metadata}")]
            );
            assert!(fixture.storage.head_raw(&metadata).await.unwrap().is_none());
        }
        for path in &neighbors {
            assert_eq!(fixture.storage.get_raw(path).await.unwrap(), original);
        }
    }
}

#[tokio::test]
async fn unkeyed_create_that_fails_a_write_rolls_back() {
    for control_v1 in [false, true] {
        for path in [METADATA, POINTER] {
            let fixture = Fixture::new(control_v1).await;
            fixture.backend.arm(path, Pause::No, Effect::Fail);
            let (status, body) = fixture.create(None).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

            assert_eq!(fixture.catalog_id().await, None);
            assert_eq!(fixture.table_objects().await, Vec::new());
            fixture.create_ok(None).await;
        }
    }
}

#[tokio::test]
async fn new_create_that_meets_another_tables_pointer_rolls_back_its_own_entry() {
    for control_v1 in [false, true] {
        for key in [None, Some(KEY)] {
            let fixture = Fixture::new(control_v1).await;
            fixture.backend.arm(POINTER, Pause::No, Effect::Occupied);
            let (status, body) = fixture.create(key).await;

            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(field(&body, "/error/type"), "AlreadyExistsException");
            assert_eq!(fixture.catalog_id().await, None);
            let objects = fixture.table_objects().await;
            let remaining: Vec<_> = objects.into_iter().map(|(_, bytes)| bytes).collect();
            assert_eq!(remaining, [foreign_pointer()], "only the other pointer");
        }
    }
}

#[tokio::test]
async fn retried_create_that_meets_another_tables_pointer_removes_nothing() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let first = fixture.create_ok(Some(KEY)).await;
        let id = table_uuid(&first);
        fixture
            .storage
            .put_raw(
                &Fixture::pointer_path(id),
                foreign_pointer(),
                WritePrecondition::None,
            )
            .await
            .expect("replace pointer");
        let objects = fixture.table_objects().await;

        let (status, body) = fixture.create(Some(KEY)).await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.catalog_id().await.as_deref(), Some(id));
        assert_eq!(fixture.table_objects().await, objects);
    }
}

#[tokio::test]
async fn concurrent_creates_with_one_key_agree_on_one_table() {
    for control_v1 in [false, true] {
        for (path, pause) in [
            (METADATA, Pause::Before),
            (METADATA, Pause::After),
            (POINTER, Pause::After),
        ] {
            let fixture = Fixture::new(control_v1).await;
            fixture.backend.arm(path, pause, Effect::Write);
            let mut slow = fixture.create(Some(KEY));
            fixture.run_to_pause(&mut slow).await;

            let fast = fixture.create_ok(Some(KEY)).await;
            fixture.backend.resume.notify_one();
            let (status, slow) = slow.await;

            assert_eq!(status, StatusCode::OK, "{slow}");
            assert_same_table(&slow, &fast);
            assert_same_table(&fixture.load_ok().await, &fast);
        }
    }
}

#[tokio::test]
async fn failed_create_keeps_the_table_its_concurrent_retry_completed() {
    for control_v1 in [false, true] {
        for path in [METADATA, POINTER] {
            let fixture = Fixture::new(control_v1).await;
            fixture.backend.arm(path, Pause::Before, Effect::Fail);
            let mut slow = fixture.create(Some(KEY));
            fixture.run_to_pause(&mut slow).await;

            let fast = fixture.create_ok(Some(KEY)).await;
            fixture.backend.resume.notify_one();
            let (status, body) = slow.await;

            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
            assert_same_table(&fixture.load_ok().await, &fast);
        }
    }
}

#[tokio::test]
async fn retried_create_leaves_a_dropped_or_recreated_table_alone() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let first = fixture.create_ok(Some(KEY)).await;
        fixture.drop_ok().await;
        let objects = fixture.table_objects().await;

        let (status, body) = fixture.create(Some(KEY)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.catalog_id().await, None);
        assert_eq!(fixture.table_objects().await, objects);

        let newer = fixture.create_ok(Some(OTHER_KEY)).await;
        assert_ne!(table_uuid(&newer), table_uuid(&first));
        let objects = fixture.table_objects().await;

        let (status, body) = fixture.create(Some(KEY)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_same_table(&fixture.load_ok().await, &newer);
        assert_eq!(fixture.table_objects().await, objects);
    }
}

/// A create that stopped after its catalog entry. Returns the table ID.
async fn stop_after_catalog_entry(fixture: &Fixture) -> String {
    fixture.backend.arm(METADATA, Pause::Before, Effect::Write);
    let mut stopped = fixture.create(Some(KEY));
    fixture.run_to_pause(&mut stopped).await;
    drop(stopped);
    fixture.catalog_id().await.expect("catalog entry")
}

#[tokio::test]
async fn repair_that_races_a_drop_is_refused_and_its_orphan_is_harmless() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let id = stop_after_catalog_entry(&fixture).await;

        fixture.backend.arm(POINTER, Pause::Before, Effect::Write);
        let mut retry = fixture.create(Some(KEY));
        fixture.run_to_pause(&mut retry).await;
        fixture.drop_ok().await;
        fixture.backend.resume.notify_one();
        let (status, body) = retry.await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.catalog_id().await, None);
        let orphan = fixture
            .storage
            .get_raw(&Fixture::pointer_path(&id))
            .await
            .expect("the late pointer stays");

        // A replacement table does not see the orphan, and neither does the
        // reconciler fail on it.
        let newer = fixture.create_ok(Some(OTHER_KEY)).await;
        assert_ne!(table_uuid(&newer), id);
        let objects = fixture.table_objects().await;
        let storage = Arc::new(fixture.storage.clone());
        let pointers = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let report = IcebergReconciler::new(storage, pointers)
            .reconcile_all("acme", "analytics")
            .await
            .expect("reconcile");
        assert_eq!(report.tables_processed, 2);
        assert!(!report.has_errors());
        assert_eq!(fixture.table_objects().await, objects);
        assert!(objects.contains(&(Fixture::pointer_path(&id), orphan)));
        assert_same_table(&fixture.load_ok().await, &newer);
    }
}

#[tokio::test]
async fn repair_that_races_a_drop_keeps_a_pointer_it_did_not_write() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let id = stop_after_catalog_entry(&fixture).await;

        fixture.backend.arm(POINTER, Pause::After, Effect::Write);
        let mut retry = fixture.create(Some(KEY));
        fixture.run_to_pause(&mut retry).await;
        fixture.drop_ok().await;
        // Another retry, which saw the table before the drop, writes late too.
        let path = Fixture::pointer_path(&id);
        fixture
            .storage
            .put_raw(&path, foreign_pointer(), WritePrecondition::DoesNotExist)
            .await
            .expect("other pointer");
        fixture.backend.resume.notify_one();
        let (status, body) = retry.await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let pointer = fixture.storage.get_raw(&path).await.expect("other pointer");
        assert_eq!(pointer, foreign_pointer());
    }
}

#[tokio::test]
async fn abandoned_create_is_cleared_by_a_drop_and_a_new_key() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let id = stop_after_catalog_entry(&fixture).await;
        let (status, body) = fixture.create(Some(OTHER_KEY)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");

        fixture.drop_ok().await;

        let created = fixture
            .create_ok(Some("01924a7c-8d9f-7000-8000-0000000000a3"))
            .await;
        assert_ne!(table_uuid(&created), id);
        assert_same_table(&fixture.load_ok().await, &created);
    }
}

#[tokio::test]
async fn failed_create_does_not_roll_back_a_table_that_replaced_its_own() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        fixture.backend.arm(METADATA, Pause::Before, Effect::Fail);
        let mut slow = fixture.create(None);
        fixture.run_to_pause(&mut slow).await;

        fixture.drop_ok().await;
        let newer = fixture.create_ok(None).await;
        fixture.backend.resume.notify_one();
        let (status, body) = slow.await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_same_table(&fixture.load_ok().await, &newer);
    }
}

#[tokio::test]
async fn reused_key_with_a_different_body_is_refused_without_damage() {
    for control_v1 in [false, true] {
        for (part, changed) in changed_orders() {
            for (stage, pause) in [
                ("before the metadata file", Some((METADATA, Pause::Before))),
                ("after the metadata file", Some((METADATA, Pause::After))),
                ("after the create", None),
            ] {
                let case = format!("control_v1={control_v1}, {part}, {stage}");
                let fixture = Fixture::new(control_v1).await;
                let mut first = fixture.create(Some(KEY));
                let mut finished = None;
                if let Some((path, pause)) = pause {
                    fixture.backend.arm(path, pause, Effect::Write);
                    fixture.run_to_pause(&mut first).await;
                } else {
                    finished = Some((&mut first).await);
                }
                let objects = fixture.table_objects().await;

                let (status, body) = fixture.create_with(Some(KEY), changed.clone()).await;

                assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
                assert_eq!(fixture.table_objects().await, objects, "{case}");
                let (status, body) = if let Some(reply) = finished {
                    reply
                } else {
                    fixture.backend.resume.notify_one();
                    first.await
                };
                assert_eq!(status, StatusCode::OK, "{case}: {body}");
                assert_same_table(&fixture.load_ok().await, &body);
            }
        }
    }
}

#[tokio::test]
async fn identical_detailed_retry_matches_in_any_property_order() {
    let [body, reordered] = detailed_orders();
    for control_v1 in [false, true] {
        for interrupted in [true, false] {
            let fixture = Fixture::new(control_v1).await;
            if interrupted {
                fixture.backend.arm(METADATA, Pause::Before, Effect::Write);
                let mut stopped = fixture.create_with(Some(KEY), body.clone());
                fixture.run_to_pause(&mut stopped).await;
                drop(stopped);
            } else {
                let (status, reply) = fixture.create_with(Some(KEY), body.clone()).await;
                assert_eq!(status, StatusCode::OK, "{reply}");
            }

            for retry in [&reordered, &body] {
                let (status, reply) = fixture.create_with(Some(KEY), retry.clone()).await;
                assert_eq!(status, StatusCode::OK, "{reply}");
                assert_eq!(field(&reply, "/metadata/default-spec-id"), 4);
                assert_eq!(field(&reply, "/metadata/default-sort-order-id"), 5);
                assert_same_table(&fixture.load_ok().await, &reply);
            }
        }
    }
}

#[tokio::test]
async fn unkeyed_create_of_an_existing_table_is_refused_without_damage() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let first = fixture.create_ok(None).await;

        let (status, body) = fixture.create(None).await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_same_table(&fixture.load_ok().await, &first);
    }
}

#[tokio::test]
async fn catalog_reports_whether_the_request_created_the_table() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        let register = |name: &str, key: Option<&str>| {
            let mut options = WriteOptions::default();
            if let Some(key) = key {
                options = options.with_idempotency_key(key);
            }
            let request = RegisterTableInSchemaRequest {
                name: name.to_string(),
                description: None,
                location: None,
                format: Some("iceberg".to_string()),
                table_type: None,
                properties: None,
                columns: Vec::new(),
            };
            fixture
                .catalog
                .register_native_table_reporting("sales", request, options)
        };

        let unkeyed = register("unkeyed", None).await.expect("unkeyed");
        assert!(!unkeyed.replayed && !unkeyed.key_recorded);
        let created = register("keyed", Some(KEY)).await.expect("created");
        assert!(!created.replayed && created.key_recorded);
        let replayed = register("keyed", Some(KEY)).await.expect("replayed");
        assert!(replayed.replayed && replayed.key_recorded);
        assert_eq!(replayed.table.id, created.table.id);
    }
}

#[tokio::test]
async fn key_recorded_before_the_body_digest_is_refused_without_damage() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        // What an older server recorded for the same create.
        let request = RegisterTableInSchemaRequest {
            name: "orders".to_string(),
            description: None,
            location: Some("tenant=acme/workspace=analytics/warehouse/sales/orders".to_string()),
            format: Some("iceberg".to_string()),
            table_type: None,
            properties: Some([("owner".to_string(), "data-team".to_string())].into()),
            columns: Vec::new(),
        };
        let options = WriteOptions::default().with_idempotency_key(KEY);
        let recorded = fixture
            .catalog
            .register_native_table("sales", request, options)
            .await
            .expect("older create");

        let (status, body) = fixture.create(Some(KEY)).await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.catalog_id().await, Some(recorded.id));
        assert_eq!(fixture.table_objects().await, Vec::new());
    }
}

const REGISTER: &str = "/v1/arco/namespaces/sales/register";
const IMPORTED: &str = "warehouse/orders/metadata/v1.metadata.json";

impl Fixture {
    /// [`Self::new`] with the metadata file that [`Self::register`] imports.
    async fn with_import(control_v1: bool) -> Self {
        let fixture = Self::new(control_v1).await;
        let metadata = json!({
            "format-version": 2,
            "table-uuid": "550e8400-e29b-41d4-a716-446655440000",
            "location": "tenant=acme/workspace=analytics/warehouse/orders",
            "last-sequence-number": 0,
            "last-updated-ms": 1_700_000_000_000_i64,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [field(&orders(), "/schema")],
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": [],
            "properties": {},
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 0,
            "refs": {},
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}]
        });
        fixture.import(IMPORTED, &metadata).await;
        fixture
    }

    async fn import(&self, path: &str, metadata: &Value) {
        self.storage
            .put_raw(
                path,
                Bytes::from(metadata.to_string()),
                WritePrecondition::None,
            )
            .await
            .expect("stage metadata");
    }

    fn register(&self, key: Option<&str>, overwrite: bool) -> PendingReply {
        let body = json!({
            "name": "orders", "metadata-location": IMPORTED, "overwrite": overwrite
        });
        self.send("POST", REGISTER, key, Some(body.to_string()))
    }

    async fn register_ok(&self, key: Option<&str>, overwrite: bool) -> Value {
        let (status, body) = self.register(key, overwrite).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }

    /// Registers `sales.orders` in the catalog alone, as another writer does.
    async fn orders_by_another_writer(&self, format: &str) -> String {
        let request = RegisterTableInSchemaRequest {
            name: "orders".to_string(),
            description: None,
            location: None,
            format: Some(format.to_string()),
            table_type: None,
            properties: None,
            columns: Vec::new(),
        };
        self.catalog
            .register_native_table("sales", request, WriteOptions::default())
            .await
            .expect("other writer")
            .id
    }

    async fn drop_by_another_writer(&self) {
        self.catalog
            .drop_native_table("sales", "orders", WriteOptions::default())
            .await
            .expect("other writer");
    }
}

#[tokio::test]
async fn failed_register_does_not_roll_back_a_table_that_replaced_its_own() {
    for control_v1 in [false, true] {
        for (path, effect, answer) in [
            (METADATA, Effect::Fail, StatusCode::INTERNAL_SERVER_ERROR),
            (POINTER, Effect::Fail, StatusCode::INTERNAL_SERVER_ERROR),
            (POINTER, Effect::Occupied, StatusCode::CONFLICT),
        ] {
            let case = format!("control_v1={control_v1}, {path} {effect:?}");
            let fixture = Fixture::with_import(control_v1).await;
            fixture.backend.arm(path, Pause::Before, effect);
            let mut slow = fixture.register(None, false);
            fixture.run_to_pause(&mut slow).await;

            fixture.drop_by_another_writer().await;
            let newer = fixture.orders_by_another_writer("iceberg").await;
            fixture.backend.resume.notify_one();
            let (status, body) = slow.await;

            assert_eq!(status, answer, "{case}: {body}");
            assert_eq!(fixture.catalog_id().await, Some(newer), "{case}");
        }
    }
}

#[tokio::test]
async fn unkeyed_register_that_fails_a_write_rolls_back() {
    for control_v1 in [false, true] {
        for path in [METADATA, POINTER] {
            let fixture = Fixture::with_import(control_v1).await;
            let before = fixture.table_objects().await;
            fixture.backend.arm(path, Pause::No, Effect::Fail);
            let (status, body) = fixture.register(None, false).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

            assert_eq!(fixture.catalog_id().await, None);
            assert_eq!(fixture.table_objects().await, before);
            fixture.register_ok(None, false).await;
        }
    }
}

#[tokio::test]
async fn retried_register_returns_the_table_and_changes_nothing() {
    for control_v1 in [false, true] {
        for (overwrite, existing) in [(false, false), (true, false), (true, true)] {
            let case = format!("control_v1={control_v1}, {overwrite}, {existing}");
            let fixture = Fixture::with_import(control_v1).await;
            let replaced = if existing {
                Some(fixture.orders_by_another_writer("iceberg").await)
            } else {
                None
            };
            let first = fixture.register_ok(Some(KEY), overwrite).await;
            assert_ne!(replaced.as_deref(), Some(table_uuid(&first)), "{case}");
            let objects = fixture.table_objects().await;

            let (status, second) = fixture.register(Some(KEY), overwrite).await;

            assert_eq!(status, StatusCode::OK, "{case}: {second}");
            assert_same_table(&second, &first);
            assert_eq!(
                fixture.catalog_id().await.as_deref(),
                Some(table_uuid(&first)),
                "{case}"
            );
            assert_eq!(fixture.table_objects().await, objects, "{case}");
        }
    }
}

#[tokio::test]
async fn keyed_register_that_fails_a_write_is_repaired_by_its_retry() {
    for control_v1 in [false, true] {
        for path in [METADATA, POINTER] {
            for effect in [Effect::Fail, Effect::WriteThenFail] {
                let case = format!("control_v1={control_v1}, {path} {effect:?}");
                let fixture = Fixture::with_import(control_v1).await;
                fixture.orders_by_another_writer("iceberg").await;
                fixture.backend.arm(path, Pause::No, effect);
                let (status, body) = fixture.register(Some(KEY), true).await;
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");

                let (status, retried) = fixture.register(Some(KEY), true).await;

                assert_eq!(status, StatusCode::OK, "{case}: {retried}");
                assert_same_table(&fixture.load_ok().await, &retried);
            }
        }
    }
}

#[tokio::test]
async fn retried_register_leaves_a_recreated_table_alone() {
    for control_v1 in [false, true] {
        for overwrite in [false, true] {
            let fixture = Fixture::with_import(control_v1).await;
            fixture.register_ok(Some(KEY), overwrite).await;
            fixture.drop_by_another_writer().await;
            let newer = fixture.orders_by_another_writer("iceberg").await;

            let (status, body) = fixture.register(Some(KEY), overwrite).await;

            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(
                fixture.catalog_id().await,
                Some(newer),
                "control_v1={control_v1}, {overwrite}"
            );
        }
    }
}

#[tokio::test]
async fn register_with_a_key_of_another_request_drops_nothing() {
    for control_v1 in [false, true] {
        let fixture = Fixture::with_import(control_v1).await;
        let other = json!({
            "name": "returns", "metadata-location": IMPORTED, "overwrite": false
        });
        let (status, body) = fixture
            .send("POST", REGISTER, Some(KEY), Some(other.to_string()))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // Otherwise its files would already refuse the second request.
        fixture
            .catalog
            .drop_native_table("sales", "returns", WriteOptions::default())
            .await
            .expect("drop returns");
        let existing = fixture.orders_by_another_writer("iceberg").await;

        let (status, body) = fixture.register(Some(KEY), true).await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.catalog_id().await, Some(existing), "{control_v1}");
    }
}

/// Turns the registration marker of [`KEY`] back into a claim of an attempt
/// that started `age` ago and has not finished.
async fn unfinished_registration(fixture: &Fixture, age: chrono::Duration, reserved: bool) {
    let hash = CatalogIdempotencyMarker::hash_key(KEY);
    let path =
        CatalogIdempotencyMarker::storage_path(CatalogOperation::RegisterTableInSchema, &hash);
    let stored = fixture.storage.get_raw(&path).await.expect("marker");
    let mut marker: CatalogIdempotencyMarker = serde_json::from_slice(&stored).expect("marker");
    marker.status = IdempotencyStatus::InProgress;
    marker.committed_at = None;
    marker.started_at = chrono::Utc::now() - age;
    if !reserved {
        marker.entity_id = None;
        marker.entity_name = None;
    }
    let bytes = serde_json::to_vec(&marker).expect("marker");
    fixture
        .storage
        .put_raw(&path, Bytes::from(bytes), WritePrecondition::None)
        .await
        .expect("store marker");
}

/// Only the legacy authority has unfinished claims: `control/v1` writes its
/// receipt in the transaction that registers the table.
#[tokio::test]
async fn overwrite_with_a_key_the_registration_refuses_drops_nothing() {
    let fresh = chrono::Duration::zero();
    let stale = chrono::Duration::hours(1);
    for (first, age, answer) in [
        ("returns", fresh, StatusCode::CONFLICT),
        ("returns", stale, StatusCode::CONFLICT),
        ("orders", fresh, StatusCode::CONFLICT),
        ("orders", stale, StatusCode::OK),
    ] {
        for reserved in [false, true] {
            let case = format!("{first}, {age}, reserved={reserved}");
            let fixture = Fixture::with_import(false).await;
            let body = json!({
                "name": first, "metadata-location": IMPORTED, "overwrite": true
            });
            let (status, body) = fixture
                .send("POST", REGISTER, Some(KEY), Some(body.to_string()))
                .await;
            assert_eq!(status, StatusCode::OK, "{case}: {body}");
            fixture
                .catalog
                .drop_native_table("sales", first, WriteOptions::default())
                .await
                .expect("drop the first table");
            unfinished_registration(&fixture, age, reserved).await;
            let existing = fixture.orders_by_another_writer("iceberg").await;

            let (status, body) = fixture.register(Some(KEY), true).await;

            assert_eq!(status, answer, "{case}: {body}");
            let kept = fixture.catalog_id().await == Some(existing);
            assert_eq!(kept, answer == StatusCode::CONFLICT, "{case}");
        }
    }
}

#[tokio::test]
async fn overwrite_with_an_invalid_key_drops_nothing() {
    for control_v1 in [false, true] {
        let fixture = Fixture::with_import(control_v1).await;
        let existing = fixture.orders_by_another_writer("iceberg").await;

        let (status, body) = fixture.register(Some("not-a-uuid"), true).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{control_v1}: {body}");
        assert_eq!(fixture.catalog_id().await, Some(existing), "{control_v1}");
    }
}

#[tokio::test]
async fn overwrite_keeps_a_table_of_another_format() {
    for control_v1 in [false, true] {
        for key in [None, Some(KEY)] {
            let fixture = Fixture::with_import(control_v1).await;
            let delta = fixture.orders_by_another_writer("delta").await;

            let (status, body) = fixture.register(key, true).await;

            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(field(&body, "/error/type"), "AlreadyExistsException");
            assert_eq!(
                fixture.catalog_id().await,
                Some(delta),
                "control_v1={control_v1}, {key:?}"
            );
        }
    }
}
