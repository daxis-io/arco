//! Storage cost and snapshot consistency of the native table list and get.
//!
//! Counts, peak concurrency and sequential round trips come from an in-memory
//! backend with a fixed virtual delay per call. They are not S3 latency.

use std::cell::Cell;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_api::server::Server;
use arco_catalog::catalog_authority::AFTER_TABLE_RESOLVED;
use arco_catalog::{CatalogAuthority, CatalogListRequest, StateScope};
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_test_utils::{StorageOp, TracingMemoryBackend};
use axum::body::Bytes;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::*;

const LATENCY: Duration = Duration::from_millis(22);
const TABLES: &str = "/api/v1/namespaces/sales/tables";
const CATALOG_POINTER: &str = "/manifests/catalog.pointer.json";

type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// Tracks read concurrency and can hold one catalog pointer read after its
/// bytes are captured, so a write can commit in the middle of a request.
struct ObservedReads {
    inner: TracingMemoryBackend,
    active: AtomicUsize,
    peak: AtomicUsize,
    pause: Mutex<Option<Pause>>,
}

struct ActiveRead<'a>(&'a AtomicUsize);

impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Cost {
    head: usize,
    get: usize,
    other: usize,
    peak: usize,
    round_trips: u128,
}

impl ObservedReads {
    async fn copy_of(source: &MemoryBackend, inner: TracingMemoryBackend) -> Arc<Self> {
        for object in source.list("").await.expect("list fixture") {
            let bytes = source.get(&object.path).await.expect("read fixture");
            inner
                .put(&object.path, bytes, WritePrecondition::DoesNotExist)
                .await
                .expect("copy fixture");
        }
        Arc::new(Self {
            inner,
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            pause: Mutex::new(None),
        })
    }

    fn router(self: &Arc<Self>) -> Router {
        ServerBuilder::new()
            .debug(true)
            .storage_backend(self.clone())
            .build()
            .test_router()
    }

    fn enter(&self) -> ActiveRead<'_> {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        ActiveRead(&self.active)
    }

    fn reset(&self) {
        self.inner.clear_operations();
        self.peak.store(0, Ordering::SeqCst);
    }

    fn cost_since(&self, started: Instant) -> Cost {
        let round_trips = started.elapsed().as_nanos() / LATENCY.as_nanos();
        let operations = self.inner.operations();
        let head = operations
            .iter()
            .filter(|op| matches!(op, StorageOp::Head { .. }))
            .count();
        let get = operations
            .iter()
            .filter(|op| matches!(op, StorageOp::Get { .. }))
            .count();
        Cost {
            head,
            get,
            other: operations.len() - head - get,
            peak: self.peak.load(Ordering::SeqCst),
            round_trips,
        }
    }

    fn pause_next_catalog_pointer_read(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (captured, wait_captured) = oneshot::channel();
        let (resume, wait_resume) = oneshot::channel();
        *self.pause.lock().expect("pause") = Some((captured, wait_resume));
        (wait_captured, resume)
    }
}

#[async_trait::async_trait]
impl StorageBackend for ObservedReads {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let _active = self.enter();
        let result = self.inner.get(path).await;
        if path.ends_with(CATALOG_POINTER) {
            let pause = self.pause.lock().expect("pause").take();
            if let Some((captured, resume)) = pause {
                captured.send(()).expect("writer waits for the read");
                resume.await.expect("writer resumes the read");
            }
        }
        result
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        let _active = self.enter();
        self.inner.get_range(path, range).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let _active = self.enter();
        self.inner.head(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        let _active = self.enter();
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

async fn get(app: &Router, uri: &str, user: Option<&str>) -> (StatusCode, Value) {
    send(app, "GET", uri, TENANT, user, None).await
}

async fn create(app: &Router, uri: &str, body: Value) -> Value {
    let (status, created) = send(app, "POST", uri, TENANT, Some(ADMIN), Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    created
}

/// Creates `count` tables whose names sort in creation order, each with two
/// columns that identify the table, and returns the create responses.
async fn create_tables(app: &Router, count: usize) -> Vec<Value> {
    let mut created = Vec::with_capacity(count);
    for index in 0..count {
        let table = json!({
            "name": format!("table_{index:03}"),
            "description": format!("Table {index}"),
            "format": "delta",
            "columns": [
                { "name": "id", "data_type": "LONG", "nullable": false },
                { "name": format!("value_{index:03}"), "data_type": "STRING" },
            ],
        });
        created.push(create(app, TABLES, table).await);
    }
    created
}

async fn measure(app: &Router, backend: &ObservedReads, uri: &str) -> (Value, Cost) {
    backend.reset();
    let started = Instant::now();
    let (status, body) = get(app, uri, Some(ADMIN)).await;
    let cost = backend.cost_since(started);
    assert_eq!(status, StatusCode::OK, "{body}");
    (body, cost)
}

/// Permission watermark and receipt (1 HEAD, 3 GET), format gate (1 HEAD), catalog pointer
/// and manifest (2 GET), then four concurrent snapshot files. Tables and columns
/// share that snapshot, so the cost does not depend on the rows returned.
const fn legacy_cost() -> Cost {
    Cost {
        head: 2,
        get: 9,
        other: 0,
        peak: 4,
        round_trips: 8,
    }
}

#[tokio::test(start_paused = true)]
async fn legacy_table_reads_storage_cost_by_rows() {
    let source = Arc::new(MemoryBackend::new());
    seed_scope(&source, TENANT).await;
    // One hundred setup creates exceed the default per-tenant burst.
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.rate_limit.enabled = false;
    let seed = Server::with_storage_backend(config, source.clone()).test_router();
    create(&seed, "/api/v1/namespaces", json!({ "name": "sales" })).await;
    let created = create_tables(&seed, 100).await;
    let backend =
        ObservedReads::copy_of(&source, TracingMemoryBackend::with_latency(LATENCY)).await;
    let app = backend.router();
    // Compile the permission view once; every measured request then reuses it.
    measure(&app, &backend, TABLES).await;

    for rows in [1, 10, 100] {
        let (body, cost) = measure(&app, &backend, &format!("{TABLES}?limit={rows}")).await;
        let expected = created.iter().take(rows).cloned().collect::<Vec<_>>();
        assert_eq!(body["tables"], Value::from(expected), "{rows} rows");
        assert_eq!(body["next_cursor"].is_string(), rows < 100, "{rows} rows");
        assert_eq!(cost, legacy_cost(), "{rows} rows");
    }

    let (first, _) = measure(&app, &backend, &format!("{TABLES}?limit=10")).await;
    let cursor = first["next_cursor"].as_str().expect("next cursor");
    let uri = format!("{TABLES}?limit=10&cursor={cursor}");
    let (second, cost) = measure(&app, &backend, &uri).await;
    let expected = created
        .iter()
        .skip(10)
        .take(10)
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(second["tables"], Value::from(expected));
    assert_eq!(cost, legacy_cost(), "continuation page");

    let (table, cost) = measure(&app, &backend, &format!("{TABLES}/table_042")).await;
    assert_eq!(Some(&table), created.get(42));
    assert_eq!(cost, legacy_cost(), "point read");
}

/// Drops `orders` after a request has captured the catalog pointer. The
/// response still describes `orders`, so its columns must be the ones from
/// that same snapshot.
#[tokio::test]
async fn legacy_table_reads_during_a_concurrent_drop() {
    for uri in [TABLES.to_string(), format!("{TABLES}/orders")] {
        let source = Arc::new(MemoryBackend::new());
        let storage = seed_scope(&source, TENANT).await;
        create_sales(&router(&source), &storage, TENANT).await;
        let backend = ObservedReads::copy_of(&source, TracingMemoryBackend::new()).await;
        let app = backend.router();
        let (status, expected) = get(&app, &uri, Some(ADMIN)).await;
        assert_eq!(status, StatusCode::OK, "{expected}");

        let (captured, resume) = backend.pause_next_catalog_pointer_read();
        let read = get(&app, &uri, Some(ADMIN));
        tokio::pin!(read);
        // A request that never reaches the hook must fail here, not hang.
        let early = tokio::select! {
            response = &mut read => Some(response),
            signal = captured => {
                signal.expect("pointer hook");
                None
            }
        };
        assert!(
            early.is_none(),
            "finished before the pointer hook: {early:?}"
        );
        let orders = format!("{TABLES}/orders");
        let (status, body) = send(&app, "DELETE", &orders, TENANT, Some(ADMIN), None).await;
        assert!(status.is_success(), "drop: {status} {body}");
        resume.send(()).expect("request is paused");
        let (status, during) = read.await;
        assert_eq!(status, StatusCode::OK, "{during}");

        assert_eq!(during, expected, "{uri}");

        let (status, after) = get(&app, &uri, Some(ADMIN)).await;
        if uri == TABLES {
            assert_eq!(names(&after), ["returns"]);
        } else {
            assert_eq!(status, StatusCode::NOT_FOUND, "{after}");
        }
    }
}

#[tokio::test]
async fn legacy_table_reads_keep_authorization_and_error_precedence() {
    let source = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&source, TENANT).await;
    let (orders, returns) = create_sales(&router(&source), &storage, TENANT).await;
    grant_usage(&storage, READER).await;
    grant(&storage, &orders, "TABLE", READER, "SELECT").await;
    let backend = ObservedReads::copy_of(&source, TracingMemoryBackend::new()).await;
    let app = backend.router();
    let point = format!("{TABLES}/orders");

    let (status, body) = get(&app, TABLES, Some(READER)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(names(&body), ["orders"]);
    assert_eq!(body["tables"][0]["columns"][0]["name"], "id");
    assert!(!body.to_string().contains(&returns), "hidden table: {body}");

    // A caller without a principal is refused before any storage read.
    for uri in [TABLES, &point] {
        backend.reset();
        let (status, body) = get(&app, uri, None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(backend.inner.operations().is_empty(), "{uri}");
    }

    // An unreadable snapshot is a catalog error for both reads.
    for path in backend.inner.paths() {
        if path.ends_with("/columns.parquet") {
            backend.inner.inject_failure(path);
        }
    }
    for uri in [TABLES, &point] {
        let (status, body) = get(&app, uri, Some(READER)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "CATALOG_AUTHORITY_CORRUPT", "{uri}");
    }

    // An unavailable permission view still wins over that catalog error.
    backend
        .inner
        .inject_failure(format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/"));
    for uri in [TABLES, &point] {
        let (status, body) = get(&app, uri, Some(READER)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "TABLE_AUTHORIZATION_UNAVAILABLE", "{uri}");
    }
}

fn control_config() -> Config {
    Config {
        debug: true,
        catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
            tenant_id: TENANT.to_string(),
            workspace_id: WORKSPACE.to_string(),
        }),
        catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )),
        ..Config::default()
    }
}

async fn control_tables() -> (Router, Arc<MemoryBackend>, Vec<Value>) {
    let config = control_config();
    let source = Arc::new(MemoryBackend::new());
    seed_scope(&source, TENANT).await;
    let seed = Server::with_storage_backend(config, source.clone()).test_router();
    create(&seed, "/api/v1/catalogs", json!({ "name": "default" })).await;
    let schemas = "/api/v1/catalogs/default/schemas";
    create(&seed, schemas, json!({ "name": "sales" })).await;
    let created = create_tables(&seed, 3).await;
    (seed, source, created)
}

#[tokio::test]
async fn control_v1_cursor_keeps_original_columns_after_drop_and_recreate() {
    let (app, source, created) = control_tables().await;
    let original = created.get(1).expect("second table");
    let (status, first) = get(&app, &format!("{TABLES}?limit=1"), Some(ADMIN)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(names(&first), ["table_000"]);
    let cursor = first["next_cursor"].as_str().expect("continuation");
    let next = format!("{TABLES}?limit=1&cursor={cursor}");

    let point = format!("{TABLES}/table_001");
    let (status, body) = send(&app, "DELETE", &point, TENANT, Some(ADMIN), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let replacement = create(
        &app,
        TABLES,
        json!({
            "name": "table_001",
            "format": "delta",
            "columns": [{"name": "replacement", "data_type": "STRING"}],
        }),
    )
    .await;
    assert_ne!(original["id"], replacement["id"]);

    // Use a fresh server to rule out a request or response cache. The cursor
    // selects a catalog revision, never a previous request's permissions.
    let fresh = Server::with_storage_backend(control_config(), source).test_router();
    assert_eq!(get(&fresh, &next, None).await.0, StatusCode::FORBIDDEN);
    let (status, second) = get(&fresh, &next, Some(ADMIN)).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["tables"], json!([original]));
    let (status, current) = get(&fresh, &point, Some(ADMIN)).await;
    assert_eq!(status, StatusCode::OK, "{current}");
    assert_eq!(current, replacement);
}

#[tokio::test]
async fn control_v1_cursor_rechecks_table_access_after_revocation() {
    let (app, source, created) = control_tables().await;
    let storage = ScopedStorage::new(source, TENANT, WORKSPACE).expect("storage");
    let (_, catalogs) = get(&app, "/api/v1/catalogs", Some(ADMIN)).await;
    let catalog = catalogs["catalogs"][0]["id"].as_str().expect("catalog ID");
    let (_, schemas) = get(&app, "/api/v1/catalogs/default/schemas", Some(ADMIN)).await;
    let schema = schemas["schemas"][0]["id"].as_str().expect("schema ID");
    for (id, object_type) in [(catalog, "CATALOG"), (schema, "SCHEMA")] {
        seed_securable(&storage, id, object_type).await;
    }
    grant_usage_on(&storage, READER, catalog, schema).await;
    for table in &created {
        let id = table["id"].as_str().expect("table ID");
        seed_securable(&storage, id, "TABLE").await;
        grant(&storage, id, "TABLE", READER, "SELECT").await;
    }

    let (status, first) = get(&app, &format!("{TABLES}?limit=1"), Some(READER)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(names(&first), ["table_000"]);
    let cursor = first["next_cursor"].as_str().expect("continuation");
    let next = format!("{TABLES}?limit=1&cursor={cursor}");
    let (status, before) = get(&app, &next, Some(READER)).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert_eq!(names(&before), ["table_001"]);

    let id = before["tables"][0]["id"].as_str().expect("table ID");
    revoke(&storage, id, "TABLE", READER, "SELECT").await;
    let (status, after) = get(&app, &next, Some(READER)).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after["tables"], json!([]));
    let point = format!("{TABLES}/table_001");
    assert_eq!(
        get(&app, &point, Some(READER)).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn control_v1_point_keeps_original_columns_during_drop() {
    let (app, _, created) = control_tables().await;
    let original = created.get(1).expect("second table");
    let point = format!("{TABLES}/table_001");
    let (resolved, captured) = oneshot::channel();
    let (resume, wait) = oneshot::channel();
    let read = AFTER_TABLE_RESOLVED.scope(
        Cell::new(Some((resolved, wait))),
        get(&app, &point, Some(ADMIN)),
    );
    let write = async {
        let id = captured.await.expect("table resolved");
        assert_eq!(id, original["id"].as_str().expect("table ID"));
        let (status, body) = send(&app, "DELETE", &point, TENANT, Some(ADMIN), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        resume.send(()).expect("request is paused");
    };
    let ((status, during), ()) = tokio::join!(read, write);
    assert_eq!(status, StatusCode::OK, "{during}");
    assert_eq!(&during, original);
    assert_eq!(
        get(&app, &point, Some(ADMIN)).await.0,
        StatusCode::NOT_FOUND
    );
}

/// The native API adds permission and format checks to the pinned lookup.
#[tokio::test]
async fn control_v1_table_reads_cost_one_pinned_lookup_plus_authorization() {
    let config = control_config();
    let (_, source, _) = control_tables().await;
    let backend = ObservedReads::copy_of(&source, TracingMemoryBackend::new()).await;
    let bindings = config.catalog_authority_bindings().expect("bindings");
    let app = Server::with_storage_backend(config, backend.clone()).test_router();
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("storage");
    let scope = StateScope::new(TENANT, WORKSPACE, "catalog");

    // `None` is the point read.
    for limit in [Some(1), Some(3), None] {
        let uri = limit.map_or_else(
            || format!("{TABLES}/table_001"),
            |rows| format!("{TABLES}?limit={rows}"),
        );
        // The first round fills each side's read cache.
        for warm in [false, true] {
            let (body, http) = measure(&app, &backend, &uri).await;
            match limit {
                Some(rows) => assert_eq!(names(&body).len(), rows),
                None => assert_eq!(body["name"], "table_001"),
            }

            backend.reset();
            let started = Instant::now();
            let authority =
                CatalogAuthority::control_v1_bound(storage.clone(), scope.clone(), &bindings)
                    .expect("authority");
            let (tables, reader) = if let Some(rows) = limit {
                let request = CatalogListRequest::new(rows).expect("page request");
                let (page, _, reader) = authority
                    .list_native_tables_page_with_reader("sales", request)
                    .await
                    .expect("authority page");
                (page.into_items(), reader)
            } else {
                let (table, _, reader) = authority
                    .get_native_table_with_reader("sales", "table_001")
                    .await
                    .expect("authority read")
                    .expect("table");
                (vec![table], reader)
            };
            for table in tables {
                let columns = reader.get_columns(&table.id).await.expect("columns");
                assert_eq!(columns.len(), 2);
            }
            let direct = backend.cost_since(started);
            if warm {
                assert_eq!(http.head, direct.head + 2, "{uri}");
                assert_eq!(http.get, direct.get + 3, "{uri}");
                assert_eq!(http.other, direct.other, "{uri}");
            }
        }
    }
}
