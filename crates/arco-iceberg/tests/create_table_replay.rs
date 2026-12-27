//! Retries, crashes and races of the Iceberg create-table route (#902).
//!
//! A create writes a catalog entry, a metadata file and a pointer. These tests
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
use arco_iceberg::pointer::IcebergTablePointer;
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
const METADATA: &str = "/warehouse/sales/orders/metadata/";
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
    reached: Notify,
    resume: Notify,
}

impl FaultBackend {
    fn new() -> Self {
        Self {
            inner: MemoryBackend::new(),
            fault: Mutex::new(None),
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
        body: Option<&Value>,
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
        let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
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
        self.send("POST", TABLES, key, Some(&orders()))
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
        .send("POST", ORDERS, Some(OTHER_KEY), Some(&commit))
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

                let retried = fixture.create_ok(Some(KEY)).await;
                assert_same_table(&fixture.load_ok().await, &retried);
            }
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

#[tokio::test]
async fn repair_that_races_a_drop_does_not_leave_a_pointer() {
    for control_v1 in [false, true] {
        let fixture = Fixture::new(control_v1).await;
        fixture.backend.arm(METADATA, Pause::Before, Effect::Write);
        let mut stopped = fixture.create(Some(KEY));
        fixture.run_to_pause(&mut stopped).await;
        drop(stopped);
        let id = fixture.catalog_id().await.expect("catalog entry");

        fixture.backend.arm(POINTER, Pause::Before, Effect::Write);
        let mut retry = fixture.create(Some(KEY));
        fixture.run_to_pause(&mut retry).await;
        fixture.drop_ok().await;
        fixture.backend.resume.notify_one();
        let (status, body) = retry.await;

        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.catalog_id().await, None);
        let pointer = fixture
            .storage
            .head_raw(&Fixture::pointer_path(&id))
            .await
            .expect("pointer HEAD");
        assert!(pointer.is_none(), "the dropped table has no pointer");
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
    let mut other_properties = orders();
    set_field(&mut other_properties, "/properties/owner", "someone-else");
    // The catalog entry does not record the schema, so the catalog step alone
    // cannot tell this body from the first one.
    let mut other_schema = orders();
    set_field(&mut other_schema, "/schema/fields/0/type", "string");

    for control_v1 in [false, true] {
        for body in [&other_properties, &other_schema] {
            let fixture = Fixture::new(control_v1).await;
            let first = fixture.create_ok(Some(KEY)).await;
            let objects = fixture.table_objects().await;

            let (status, reply) = fixture.send("POST", TABLES, Some(KEY), Some(body)).await;

            assert_eq!(status, StatusCode::CONFLICT, "{reply}");
            assert_same_table(&fixture.load_ok().await, &first);
            assert_eq!(fixture.table_objects().await, objects);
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
