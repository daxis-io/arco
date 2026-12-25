//! Storage cost and snapshot consistency of the native table list and get.
//!
//! Counts, peak concurrency and sequential round trips come from an in-memory
//! backend with a fixed virtual delay per call. They are not S3 latency.

use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_api::server::Server;
use arco_catalog::{
    CatalogAuthority, CatalogDomainManifest, CatalogListRequest, DomainManifestPointer, StateScope,
};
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

/// Permission watermark (3 HEAD, 2 GET), format gate (1 HEAD), catalog pointer
/// and manifest (2 GET), then four concurrent snapshot files. Tables and columns
/// share that snapshot, so the cost does not depend on the rows returned. This
/// is the first read of a snapshot in the process.
const fn legacy_cost() -> Cost {
    Cost {
        head: 4,
        get: 8,
        other: 0,
        peak: 4,
        round_trips: 9,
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
    // Compile the permission view and decode the snapshot once; every measured
    // request then reuses both.
    measure(&app, &backend, TABLES).await;

    for rows in [1, 10, 100] {
        let (body, cost) = measure(&app, &backend, &format!("{TABLES}?limit={rows}")).await;
        let expected = created.iter().take(rows).cloned().collect::<Vec<_>>();
        assert_eq!(body["tables"], Value::from(expected), "{rows} rows");
        assert_eq!(body["next_cursor"].is_string(), rows < 100, "{rows} rows");
        assert_eq!(cost, legacy_warm_cost(), "{rows} rows");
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
    assert_eq!(cost, legacy_warm_cost(), "continuation page");

    let (table, cost) = measure(&app, &backend, &format!("{TABLES}/table_042")).await;
    assert_eq!(Some(&table), created.get(42));
    assert_eq!(cost, legacy_warm_cost(), "point read");
}

/// Republishes the current catalog manifest with a new timestamp, so the next
/// read selects a snapshot identity that no earlier request has seen. The
/// permission ledger does not change, so only the catalog read is cold.
async fn republish_catalog_manifest(backend: &ObservedReads) {
    let scoped = |path: &str| format!("tenant={TENANT}/workspace={WORKSPACE}/{path}");
    let pointer_path = scoped(CATALOG_POINTER.trim_start_matches('/'));
    let bytes = backend.inner.get(&pointer_path).await.expect("pointer");
    let mut pointer: DomainManifestPointer = serde_json::from_slice(&bytes).expect("pointer JSON");
    let bytes = backend.inner.get(&scoped(&pointer.manifest_path)).await;
    let mut manifest: CatalogDomainManifest =
        serde_json::from_slice(&bytes.expect("manifest")).expect("manifest JSON");
    manifest.updated_at += Duration::from_secs(1);
    pointer.manifest_path = pointer.manifest_path.replace(".json", "-republished.json");
    for (path, bytes) in [
        (
            scoped(&pointer.manifest_path),
            serde_json::to_vec(&manifest),
        ),
        (pointer_path, serde_json::to_vec(&pointer)),
    ] {
        let bytes = Bytes::from(bytes.expect("encode"));
        backend
            .inner
            .put(&path, bytes, WritePrecondition::None)
            .await
            .expect("republish");
    }
}

/// A repeated read of an unchanged catalog still reads the permission watermark,
/// the format gate, the catalog pointer and the manifest. Only the four
/// immutable snapshot files come from an earlier request.
const fn legacy_warm_cost() -> Cost {
    Cost {
        head: 4,
        get: 4,
        other: 0,
        peak: 1,
        round_trips: 8,
    }
}

/// Each HTTP request builds its own authority and reader. The permission view
/// is compiled beforehand, so `cold` and `warm` differ only in whether an
/// earlier request has already read this catalog snapshot.
#[allow(clippy::print_stdout)] // The log is the before/after record.
#[tokio::test(start_paused = true)]
async fn legacy_table_reads_storage_cost_cold_and_warm() {
    let source = Arc::new(MemoryBackend::new());
    let storage = seed_scope(&source, TENANT).await;
    create_sales(&router(&source), &storage, TENANT).await;

    for uri in [TABLES.to_string(), format!("{TABLES}/orders")] {
        let backend =
            ObservedReads::copy_of(&source, TracingMemoryBackend::with_latency(LATENCY)).await;
        let app = backend.router();
        let (expected, _) = measure(&app, &backend, &uri).await;
        republish_catalog_manifest(&backend).await;
        for (round, expected_cost) in [("cold", legacy_cost()), ("warm", legacy_warm_cost())] {
            let (body, cost) = measure(&app, &backend, &uri).await;
            println!("legacy_table_read_cost {round} {uri}: {cost:?}");
            assert_eq!(body, expected, "{round} {uri}");
            assert_eq!(cost, expected_cost, "{round} {uri}");
        }
    }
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

    // An unreadable snapshot is a catalog error for both reads. The reads above
    // left the current one decoded in memory, so publish one no request has read.
    republish_catalog_manifest(&backend).await;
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

/// `control/v1` still costs one authority page or point read plus one column
/// scan per table, on top of the same permission and format checks.
#[tokio::test]
async fn control_v1_table_reads_storage_cost_is_unchanged() {
    let config = Config {
        debug: true,
        catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
            tenant_id: TENANT.to_string(),
            workspace_id: WORKSPACE.to_string(),
        }),
        catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )),
        ..Config::default()
    };
    let source = Arc::new(MemoryBackend::new());
    seed_scope(&source, TENANT).await;
    let seed = Server::with_storage_backend(config.clone(), source.clone()).test_router();
    create(&seed, "/api/v1/catalogs", json!({ "name": "default" })).await;
    let schemas = "/api/v1/catalogs/default/schemas";
    create(&seed, schemas, json!({ "name": "sales" })).await;
    create_tables(&seed, 3).await;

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
            let tables = if let Some(rows) = limit {
                let request = CatalogListRequest::new(rows).expect("page request");
                let page = authority.list_native_tables_page("sales", request).await;
                page.expect("authority page").into_items()
            } else {
                let table = authority.get_native_table("sales", "table_001").await;
                vec![table.expect("authority read").expect("table")]
            };
            for table in tables {
                let columns = authority.get_columns(&table.id).await.expect("columns");
                assert_eq!(columns.len(), 2);
            }
            let direct = backend.cost_since(started);
            if warm {
                assert_eq!(http.head, direct.head + 4, "{uri}");
                assert_eq!(http.get, direct.get + 2, "{uri}");
                assert_eq!(http.other, direct.other, "{uri}");
            }
        }
    }
}
