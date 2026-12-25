//! The catalog table lifecycle through the S3 adapter's R2 branch.
//!
//! The storage behind these cases is an EMULATION of the R2 S3 API, not R2.
//! `scripts/storage-emulators/r2_governed_range.py` runs them next to the
//! `r2_governed_range` cases, on the same origin, request log and receipts.
//! Like R2, the origin has no object versions: a version-addressed request gets
//! 501, and a plain delete is permanent. Every case therefore ends by checking
//! its full request log, and the driver checks the log again after the process
//! has ended.
//!
//! A crash is a cut at the origin: storage goes away just before or just after
//! one exact PUT lands, the client is dropped, and new backends and routers take
//! over. No production code has a hook for this.
//!
//! Nothing here deletes table data, reuses a root, or decides drop, drain or
//! cutover policy.

#![allow(
    clippy::indexing_slicing,
    clippy::panic,
    clippy::too_many_lines,
    reason = "integration tests assert concrete JSON wire shapes and multi-step flows"
)]

use std::path::PathBuf;

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::catalog_authority::CatalogAuthorityBindings;
use arco_catalog::idempotency::{CATALOG_IDEMPOTENCY_PREFIX, CatalogIdempotencyMarker};
use arco_catalog::managed_delta::retirement::{
    HoldObservations, RetirementEvidence, UnresolvedRetirementEvidence, collect_retirement_evidence,
};
use arco_catalog::managed_delta::{
    CATALOG, ManagedDeltaAllocation, ManagedDeltaStorage, SCHEMA, TABLE,
};
use arco_catalog::managed_delta_snapshot::{
    R2DeletionBoundaryAttestation, R2ReaderHoldProfile, retain_verified_snapshot,
};
use arco_catalog::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};
use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
use arco_catalog::{CatalogError, CatalogReader, TableExpectation, TablePatch};
use arco_core::audit::{AuditAction, AuditEmitter, TestAuditSink};
use arco_core::canonical_json::to_canonical_bytes;
use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotObject;
use arco_core::{CatalogDomain, CatalogPaths};
use arco_uc::{CompiledPermissionSource, MetastorePermissionSource};
use axum::http::Method;
use chrono::Utc;

use super::managed_delta_placement as managed;
use super::r2_governed_range::{
    StorageRequest, assert_has_no_secret, open_r2, storage_requests, variable, write_case_evidence,
};
use super::table_securable_lifecycle::{
    ADMIN, activate_owned_ledger, append, assert_retired_grant_is_inert, create, explicit_grant,
    open, selected_event,
};
use super::*;

const TABLES: &str = "/api/v1/namespaces/analytics/tables";
const ORDERS: &str = "/api/v1/namespaces/analytics/tables/orders";
const UC_ORDERS: &str = "/api/2.1/unity-catalog/tables/default.analytics.orders";
/// Holds MANAGE on one table ID and on nothing above it.
const TABLE_MANAGER: &str = "user_table_manager";
const WATERMARK: &str = "ledger/metastore-latest/watermark.json";

/// Every object of one scope: path, `ETag` and size.
type Objects = Vec<(String, Option<String>, u64)>;

struct R2 {
    bucket: String,
    managed_root: String,
    analytics: String,
    profile: String,
    log: PathBuf,
    hold: PathBuf,
    sink: Arc<TestAuditSink>,
}

impl R2 {
    #[allow(
        clippy::print_stdout,
        reason = "names the profile in the hosted job log"
    )]
    fn open() -> Self {
        let analytics = variable("ARCO_R2_RANGE_ANALYTICAL_BUCKET");
        let profile = variable("ARCO_R2_RANGE_PROFILE");
        println!("R2 emulation profile: {profile}");
        Self {
            bucket: variable("ARCO_R2_RANGE_BUCKET"),
            managed_root: format!("{analytics}/{}", managed::PREFIX),
            analytics,
            profile,
            log: variable("ARCO_R2_RANGE_STORAGE_LOG").into(),
            hold: variable("ARCO_R2_RANGE_HOLD").into(),
            sink: Arc::new(TestAuditSink::new()),
        }
    }

    /// A catalog scope on a new backend, as a restarted process opens it.
    fn catalog(&self) -> ScopedStorage {
        ScopedStorage::new(open_r2(&self.bucket), TENANT, WORKSPACE).unwrap()
    }

    fn data(&self) -> ScopedStorage {
        managed::analytical_scope(&open_r2(&self.analytics), TENANT, WORKSPACE)
    }

    /// A new server on new backends. It shares nothing with earlier ones but the audit sink.
    fn router(&self) -> Router {
        let mut config = production_rs256_config(&self.bucket);
        config.storage.managed_delta_root = Some(self.managed_root.clone());
        config.rate_limit.burst_size = 256;
        ServerBuilder::new()
            .config(config)
            .storage_backend(open_r2(&self.bucket))
            .audit_emitter(Arc::new(AuditEmitter::with_test_sink(Arc::clone(
                &self.sink,
            ))))
            .build()
            .test_router()
    }

    fn requests(&self) -> Vec<StorageRequest> {
        storage_requests(&self.log, 0).0
    }

    /// Successful PUTs of one key over the whole case.
    fn writes_of(&self, key: &str) -> usize {
        self.requests()
            .iter()
            .filter(|request| {
                request.operation == "PUT" && request.key == key && request.status == Some(200)
            })
            .count()
    }

    /// Arms one origin fault for the next PUT of `key`.
    fn arm(&self, action: &str, key: &str) {
        let draft = self.hold.join("fault.draft");
        let fault = json!({"action": action, "key": key});
        std::fs::write(&draft, fault.to_string()).unwrap();
        std::fs::rename(draft, self.hold.join("fault.json")).unwrap();
    }

    async fn appears(&self, name: &str) {
        let marker = self.hold.join(name);
        tokio::time::timeout(Duration::from_mins(1), async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the origin never reported {name}"));
    }

    /// Runs `other` while the origin holds a PUT, and then lets the PUT through.
    ///
    /// Fails if the origin stopped holding it first, because nothing was overtaken then. The
    /// driver fails the case on that marker too.
    async fn while_parked<T>(&self, other: impl Future<Output = T>) -> T {
        self.appears("fault-taken").await;
        let result = tokio::select! {
            result = other => result,
            () = self.appears("park-expired") => panic!("the parked PUT expired"),
        };
        std::fs::write(self.hold.join("release"), "").unwrap();
        result
    }

    fn assert_park_held(&self) {
        let expired = self.hold.join("park-expired").exists();
        assert!(!expired, "the parked PUT expired before its release");
    }

    fn clear(&self, names: &[&str]) {
        for name in names {
            std::fs::remove_file(self.hold.join(name)).unwrap();
        }
    }

    /// Runs `work` until storage is cut off at the PUT of `key`, then drops it.
    async fn crash<T>(&self, action: &str, key: &str, work: impl Future<Output = T>) {
        self.arm(action, key);
        self.until_cut(key, work).await;
    }

    async fn until_cut<T>(&self, key: &str, work: impl Future<Output = T>) {
        tokio::select! {
            _ = work => {}
            () = self.appears("cut") => {}
        }
        assert!(
            self.hold.join("cut").exists(),
            "the work ended without a PUT of {key}"
        );
        self.clear(&["cut", "fault-taken"]);
    }

    /// Runs `work` until its ledger event for `slot` has landed and nothing after it, then
    /// drops it. Returns the slot's intent, which names the event.
    ///
    /// The writer picks the event ID itself. Its reservation PUT is held, because the durable
    /// intent already names the event by then. The cut is armed at that exact event key, and
    /// the reservation is let through.
    async fn crash_after_event<T>(
        &self,
        storage: &ScopedStorage,
        slot: u64,
        work: impl Future<Output = T>,
    ) -> MetastoreSlotIntentV1 {
        let mut work = Box::pin(work);
        let head = storage.get_raw(WATERMARK).await.unwrap();
        self.arm("park", &key_in(storage, &reservation_path(slot)));
        let arm_the_cut = self.while_parked(async {
            let intent = storage
                .get_raw(&metastore_slot_intent_path(slot))
                .await
                .unwrap();
            let intent = MetastoreSlotIntentV1::decode(&intent, storage.scope(), slot).unwrap();
            let event = event_path(&intent.event_id);
            assert!(storage.head_raw(&event).await.unwrap().is_none());
            self.arm("cut-after", &key_in(storage, &event));
            (intent, event)
        });
        let (intent, event) = tokio::select! {
            _ = &mut work => {
                self.assert_park_held();
                panic!("the work ended without reserving slot {slot}")
            }
            armed = arm_the_cut => armed,
        };
        self.until_cut(&key_in(storage, &event), work).await;
        self.assert_park_held();
        self.clear(&["release"]);

        // The markers are read as bytes: the ledger's own reader would settle the slot.
        assert_eq!(storage.get_raw(&event).await.unwrap(), intent.event_json);
        assert_eq!(storage.get_raw(WATERMARK).await.unwrap(), head);
        intent
    }

    /// Runs `work`, holds its first PUT of `key` at the origin while `other`
    /// runs to its end, and then lets that PUT through.
    async fn overtake<T, U>(
        &self,
        key: &str,
        work: impl Future<Output = T>,
        other: impl Future<Output = U>,
    ) -> (T, U) {
        self.arm("park", key);
        let result = tokio::join!(work, self.while_parked(other));
        self.assert_park_held();
        self.clear(&["fault-taken", "release"]);
        result
    }

    /// Checks the whole request log and records the evidence of the case.
    ///
    /// `probes` holds the exact keys the case may delete. Each is the temporary
    /// object of the managed storage probe, in the analytical bucket.
    fn finish(&self, probes: &[String], mut evidence: Value) {
        let requests = self.requests();
        let served = |operation: &str| {
            requests
                .iter()
                .any(|request| request.operation == operation && request.status == Some(200))
        };
        for operation in ["PUT", "GET", "HEAD", "LIST"] {
            assert!(served(operation), "the log records no {operation}");
        }
        let versioned: Vec<_> = requests.iter().filter(|r| r.version_addressed).collect();
        assert!(versioned.is_empty(), "{versioned:?}");
        let analytics = self.analytics.strip_prefix("s3://").unwrap();
        let mut deleted = Vec::new();
        for request in &requests {
            match request.operation.as_str() {
                "PUT" | "GET" | "HEAD" | "LIST" => {}
                "DELETE" if request.bucket == analytics && probes.contains(&request.key) => {
                    deleted.push(request.key.clone());
                }
                _ => panic!("the request is on no allowlist: {request:?}"),
            }
        }
        assert_eq!(deleted, probes, "each allowed delete happens once");
        evidence["control_deletes"] = json!(deleted);
        write_case_evidence(&self.profile, "lifecycle.json", &evidence);
    }
}

fn key_in(storage: &ScopedStorage, path: &str) -> String {
    format!("{}/{path}", storage.scope().prefix())
}

fn reservation_path(slot: u64) -> String {
    format!("ledger/metastore-sequences/{slot:020}.event_id")
}

fn event_path(event_id: &str) -> String {
    format!("ledger/metastore/{event_id}.json")
}

/// The one durable claim of an idempotency key.
async fn key_claim(storage: &ScopedStorage, key: &str) -> Value {
    let name = format!("/{}.json", CatalogIdempotencyMarker::hash_key(key));
    let claims = storage.list(CATALOG_IDEMPOTENCY_PREFIX).await.unwrap();
    let paths: Vec<_> = claims
        .iter()
        .filter(|path| path.as_str().ends_with(&name))
        .collect();
    assert_eq!(paths.len(), 1, "{paths:?}");
    serde_json::from_slice(&storage.get_raw(paths[0].as_str()).await.unwrap()).unwrap()
}

fn new_key() -> String {
    Uuid::now_v7().to_string()
}

async fn send(
    router: &Router,
    (method, uri): (Method, &str),
    token: &str,
    key: Option<&str>,
    body: Option<&Value>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    if body.is_some() {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = router
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn table_body(name: &str, description: &str) -> Value {
    json!({
        "name": name,
        "description": description,
        "format": "parquet",
        "columns": [{"name": "revenue", "data_type": "INT64", "nullable": false}],
    })
}

fn principal(id: &str) -> MetastoreMutation {
    MetastoreMutation::PrincipalUpserted(PrincipalRecord {
        principal_id: id.into(),
        name: id.into(),
        principal_kind: PrincipalKind::User,
        owner: String::new(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
    })
}

async fn publish(storage: &ScopedStorage) {
    publish_current_metastore_projection(storage, &ProjectionRegistry::default())
        .await
        .unwrap();
}

/// `default.analytics` with an owned ledger. `ADMIN` administers the metastore.
/// `READER` and `TABLE_MANAGER` may use the schema and have no table.
async fn native_scope(r2: &R2) -> ScopedStorage {
    let storage = r2.catalog();
    activate_owned_ledger(&storage).await;
    table_read_catalog(&storage).await;
    append(
        &storage,
        [
            principal(ADMIN),
            principal(READER),
            principal(TABLE_MANAGER),
            managed::object(WORKSPACE, "METASTORE", WORKSPACE),
            managed::object("default", "CATALOG", "default"),
            managed::object("default.analytics", "SCHEMA", "default.analytics"),
            explicit_grant(WORKSPACE, "METASTORE", ADMIN, "MANAGE"),
            explicit_grant("default", "CATALOG", READER, "USE_CATALOG"),
            explicit_grant("default.analytics", "SCHEMA", READER, "USE_SCHEMA"),
            explicit_grant("default", "CATALOG", TABLE_MANAGER, "USE_CATALOG"),
            explicit_grant("default.analytics", "SCHEMA", TABLE_MANAGER, "USE_SCHEMA"),
        ],
    )
    .await;
    publish(&storage).await;
    storage
}

/// Catalog ledger events of one kind, as `(event ID, envelope)`.
async fn catalog_events(storage: &ScopedStorage, kind: &str) -> Vec<(String, Value)> {
    let directory = CatalogPaths::ledger_dir(CatalogDomain::Catalog);
    let mut events = Vec::new();
    for path in storage.list(&directory).await.unwrap() {
        let bytes = storage.get_raw(path.as_str()).await.unwrap();
        let event: Value = serde_json::from_slice(&bytes).unwrap();
        if event["payload"]["kind"] == kind {
            let file = path.as_str().rsplit('/').next().unwrap();
            events.push((file.trim_end_matches(".json").to_owned(), event));
        }
    }
    events
}

async fn table_ids(storage: &ScopedStorage, name: &str) -> Vec<String> {
    CatalogReader::new(storage.clone())
        .list_tables_in_schema("default", "analytics")
        .await
        .unwrap()
        .into_iter()
        .filter(|table| table.name == name)
        .map(|table| table.id)
        .collect()
}

async fn ledger_head(storage: &ScopedStorage) -> u64 {
    MetastoreLedger::new(storage.clone())
        .unwrap()
        .latest_watermark()
        .await
        .unwrap()
        .unwrap()
        .sequence
}

/// Active SELECT grants on one table for `READER`, by replaying the ledger.
async fn reader_grants(storage: &ScopedStorage, table: &str) -> usize {
    let state = MetastoreLedger::new(storage.clone())
        .unwrap()
        .replay()
        .await
        .unwrap();
    state
        .grants
        .values()
        .filter(|grant| {
            grant.object_id == table
                && grant.principal_id == READER
                && grant.privilege.eq_ignore_ascii_case("SELECT")
                && grant.lifecycle_state == LifecycleState::Active
        })
        .count()
}

async fn objects(storage: &ScopedStorage) -> Objects {
    storage
        .list_meta("")
        .await
        .unwrap()
        .into_iter()
        .map(|meta| (meta.path.as_str().to_owned(), meta.etag, meta.size))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn keyed_create_replays_one_table_and_refuses_a_changed_body() {
    let r2 = R2::open();
    let storage = native_scope(&r2).await;
    let admin = table_read_rs256_jwt(TENANT, WORKSPACE, ADMIN);
    let router = r2.router();
    let post = (Method::POST, TABLES);

    let (key, body) = (new_key(), table_body("orders", "first"));
    let (status, created) = send(&router, post.clone(), &admin, Some(&key), Some(&body)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let table_id = created["id"].as_str().unwrap();
    // The replay finds the receipt in storage, not in the first server's memory.
    for server in [&router, &r2.router()] {
        let (status, replay) = send(server, post.clone(), &admin, Some(&key), Some(&body)).await;
        assert_eq!(status, StatusCode::CREATED, "{replay}");
        assert_eq!(replay["id"], table_id);
    }
    for changed in [
        table_body("orders", "second"),
        table_body("other", "first"),
        json!({"name": "orders", "description": "first", "format": "parquet", "columns": []}),
    ] {
        let (status, error) = send(&router, post.clone(), &admin, Some(&key), Some(&changed)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
    }

    // The first request is held at the catalog lock, after its key claim is durable. Every
    // contender gets its answer before the first request goes on.
    let lock = key_in(&storage, &CatalogPaths::domain_lock(CatalogDomain::Catalog));
    let (first, second, third) = (r2.router(), r2.router(), r2.router());
    let claimed = async |key: &str, name: &str| {
        let claim = key_claim(&storage, key).await;
        assert_eq!(claim["status"], "IN_PROGRESS", "{claim}");
        assert!(table_ids(&storage, name).await.is_empty());
        claim["entity_id"].as_str().unwrap().to_owned()
    };

    let same = new_key();
    let body = table_body("same_key", "raced");
    let (holder, (reserved, contenders)) = Box::pin(r2.overtake(
        &lock,
        send(&first, post.clone(), &admin, Some(&same), Some(&body)),
        async {
            let reserved = claimed(&same, "same_key").await;
            let contenders: [_; 2] = tokio::join!(
                send(&second, post.clone(), &admin, Some(&same), Some(&body)),
                send(&third, post.clone(), &admin, Some(&same), Some(&body)),
            )
            .into();
            assert!(table_ids(&storage, "same_key").await.is_empty());
            (reserved, contenders)
        },
    ))
    .await;
    for (status, error) in &contenders {
        assert_eq!(*status, StatusCode::CONFLICT, "{error}");
    }
    // The held request itself creates the table that its claim reserved.
    assert_eq!(holder.0, StatusCode::CREATED, "{}", holder.1);
    assert_eq!(holder.1["id"], reserved);
    let (status, replay) = send(&second, post.clone(), &admin, Some(&same), Some(&body)).await;
    assert_eq!(
        (status, &replay["id"]),
        (StatusCode::CREATED, &holder.1["id"])
    );

    // With keys of their own, the overtaking request creates the table and the held one loses.
    let (slow, fast) = (new_key(), new_key());
    let body = table_body("own_keys", "raced");
    let (loser, (unused, winner)) = Box::pin(r2.overtake(
        &lock,
        send(&first, post.clone(), &admin, Some(&slow), Some(&body)),
        async {
            let unused = claimed(&slow, "own_keys").await;
            let winner = send(&second, post.clone(), &admin, Some(&fast), Some(&body)).await;
            (unused, winner)
        },
    ))
    .await;
    assert_eq!(winner.0, StatusCode::CREATED, "{}", winner.1);
    assert_eq!(loser.0, StatusCode::CONFLICT, "{}", loser.1);
    assert_ne!(winner.1["id"], unused);

    let registered = catalog_events(&storage, "table_registered").await;
    for (name, id) in [
        ("orders", &created["id"]),
        ("same_key", &holder.1["id"]),
        ("own_keys", &winner.1["id"]),
    ] {
        assert_eq!(table_ids(&r2.catalog(), name).await, [id.as_str().unwrap()]);
        let events = registered
            .iter()
            .filter(|(_, event)| event["payload"]["table"]["name"] == name);
        assert_eq!(events.count(), 1, "{name}");
    }
    assert!(table_ids(&storage, "other").await.is_empty());
    r2.finish(
        &[],
        json!({
            "table_id": table_id,
            "refused_statuses": [409, 409, 409],
            "concurrent_statuses": {
                "same_key": [
                    holder.0.as_u16(), contenders[0].0.as_u16(), contenders[1].0.as_u16(),
                ],
                "own_keys": [loser.0.as_u16(), winner.0.as_u16()],
            },
        }),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn update_drop_and_grant_bind_the_authorized_table_id() {
    let r2 = R2::open();
    let storage = native_scope(&r2).await;
    let authority = open(&storage);
    let admin = table_read_rs256_jwt(TENANT, WORKSPACE, ADMIN);
    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let manager = table_read_rs256_jwt(TENANT, WORKSPACE, TABLE_MANAGER);
    let router = r2.router();
    let grant_path = |id: &str| format!("{}/{READER}", extension_path("table-select-grants", id));
    let read = async || send(&router, (Method::GET, ORDERS), &reader, None, None).await;
    // Registers the newest table's securable and gives `ADMIN` the exact MANAGE a grant needs.
    let table_manage = async |id: &str| {
        authority
            .reconcile_table_securable(selected_event(&storage).await)
            .await
            .unwrap();
        append(&storage, [explicit_grant(id, "TABLE", ADMIN, "MANAGE")]).await;
        publish(&storage).await;
    };

    let body = table_body("orders", "first");
    let create_orders = async || {
        let key = new_key();
        let post = (Method::POST, TABLES);
        let (status, table) = send(&router, post, &admin, Some(&key), Some(&body)).await;
        assert_eq!(status, StatusCode::CREATED, "{table}");
        table["id"].as_str().unwrap().to_owned()
    };
    let old = create_orders().await;
    table_manage(&old).await;
    let (status, error) = send(
        &router,
        (Method::PUT, &grant_path(&old)),
        &admin,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    let (status, visible) = read().await;
    assert_eq!((status, &visible["id"]), (StatusCode::OK, &json!(old)));
    let changed = json!({"description": "changed"});
    let (status, updated) =
        send(&router, (Method::PUT, ORDERS), &admin, None, Some(&changed)).await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(
        (&updated["id"], &updated["description"]),
        (&json!(old), &json!("changed"))
    );

    // MANAGE on this table ID alone is enough to grant, update and drop the table.
    append(
        &storage,
        [explicit_grant(&old, "TABLE", TABLE_MANAGER, "MANAGE")],
    )
    .await;
    publish(&storage).await;
    let mine = json!({"description": "managed"});
    let (status, updated) = send(&router, (Method::PUT, ORDERS), &manager, None, Some(&mine)).await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(
        (&updated["id"], &updated["description"]),
        (&json!(old), &json!("managed"))
    );
    let path = grant_path(&old);
    let (status, error) = send(&router, (Method::PUT, &path), &manager, None, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    let (status, error) = send(&router, (Method::DELETE, ORDERS), &manager, None, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    let head = ledger_head(&storage).await;
    let (status, error) = send(
        &router,
        (Method::PUT, &grant_path(&old)),
        &admin,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    assert_eq!(
        ledger_head(&storage).await,
        head,
        "a refused grant writes nothing"
    );

    // The name now belongs to another table. New requests of the old table's manager resolve to
    // it and are refused at every point of the two tables' securable deliveries.
    let new = create_orders().await;
    assert_ne!(new, old);
    let manager_is_refused = async |when: &str, id: &str| {
        let new_grant = grant_path(id);
        let table = async || {
            let table = authority.get_native_table("analytics", "orders").await;
            format!("{:?}", table.unwrap().unwrap())
        };
        let before = (table().await, ledger_head(&storage).await);
        for (method, uri, body) in [
            (Method::PUT, ORDERS, Some(&mine)),
            (Method::DELETE, ORDERS, None),
            (Method::DELETE, UC_ORDERS, None),
            (Method::PUT, new_grant.as_str(), None),
        ] {
            let what = format!("{when}: {method} {uri}");
            let (status, error) = send(&router, (method, uri), &manager, None, body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{what}: {error}");
            let reason = error.to_string();
            assert!(
                !reason.contains("permissions_unavailable"),
                "{what}: {reason}"
            );
            let after = (table().await, ledger_head(&storage).await);
            assert_eq!(after, before, "{what}");
        }
        assert_eq!(table_ids(&storage, "orders").await, [id], "{when}");
    };
    let state = MetastoreLedger::new(storage.clone()).unwrap();
    let state = state.replay().await.unwrap();
    assert!(
        state.grants.values().any(|grant| {
            grant.object_id == old
                && grant.principal_id == TABLE_MANAGER
                && grant.lifecycle_state == LifecycleState::Active
        }) && !state.table_securables[&old].retired
    );
    Box::pin(manager_is_refused("before retirement", &new)).await;
    let report =
        deliver_selected_table_securables(&storage, &CatalogAuthorityBindings::default(), 32)
            .await
            .unwrap();
    assert_eq!(report.retired, 1);
    Box::pin(manager_is_refused("after retirement", &new)).await;
    table_manage(&new).await;
    Box::pin(manager_is_refused("after registration", &new)).await;

    // The same again with the replacement registered before the old table is retired. Both IDs
    // are now in the compiled view and the old grant is effective there, so only the table ID
    // tells the manager's own table from the replacement.
    append(
        &storage,
        [explicit_grant(&new, "TABLE", TABLE_MANAGER, "MANAGE")],
    )
    .await;
    publish(&storage).await;
    let (status, updated) = send(&router, (Method::PUT, ORDERS), &manager, None, Some(&mine)).await;
    assert_eq!((status, &updated["id"]), (StatusCode::OK, &json!(new)));
    let (status, error) = send(&router, (Method::DELETE, ORDERS), &manager, None, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    let next = create_orders().await;
    assert_ne!(next, new);
    table_manage(&next).await;
    let manage_rows = async |principal: &str, id: &str| {
        MetastorePermissionSource::new(open_r2(&r2.bucket))
            .compiled_permissions(TENANT, WORKSPACE)
            .await
            .unwrap()
            .rows_for_principal_object_privilege(principal, id, "TABLE", Privilege::Manage)
            .count()
    };
    let securables = MetastoreLedger::new(storage.clone()).unwrap();
    let securables = securables.replay().await.unwrap().table_securables;
    assert!(!securables[&new].retired && !securables[&next].retired);
    assert_eq!(manage_rows(TABLE_MANAGER, &new).await, 1);
    assert_eq!(manage_rows(TABLE_MANAGER, &next).await, 0);
    assert_eq!(manage_rows(ADMIN, &next).await, 1);
    // MANAGE on the replacement's ID is enough for the grant that the manager is refused below.
    for method in [Method::PUT, Method::DELETE] {
        let (status, error) = send(&router, (method, &grant_path(&next)), &admin, None, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    }
    // The route checks MANAGE before it looks the table up. On the old ID the manager passes
    // that check and finds the table gone.
    let path = grant_path(&new);
    let (status, error) = send(&router, (Method::PUT, &path), &manager, None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    Box::pin(manager_is_refused("beside the effective old grant", &next)).await;
    assert_eq!(manage_rows(TABLE_MANAGER, &new).await, 1);
    let report =
        deliver_selected_table_securables(&storage, &CatalogAuthorityBindings::default(), 32)
            .await
            .unwrap();
    assert_eq!(report.retired, 1);
    assert_eq!(manage_rows(TABLE_MANAGER, &new).await, 0);
    Box::pin(manager_is_refused("after the old grant lapsed", &next)).await;
    let new = next;

    // Everything that still names the old ID is refused.
    let head = ledger_head(&storage).await;
    let expect = || TableExpectation::Existing(old.clone());
    let stale_patch = TablePatch {
        description: Some(Some("stale".into())),
        ..TablePatch::default()
    };
    let opts = WriteOptions::default;
    let refusals = [
        authority
            .update_native_table_expecting("analytics", "orders", stale_patch, expect(), opts())
            .await
            .map(|_| ()),
        authority
            .drop_native_table_expecting("analytics", "orders", expect(), opts())
            .await,
        authority
            .drop_table_by_id("default", "analytics", "orders", &old, opts())
            .await,
    ];
    for refusal in refusals {
        assert!(
            matches!(refusal, Err(CatalogError::PreconditionFailed { .. })),
            "{refusal:?}"
        );
    }
    let (status, error) = send(
        &router,
        (Method::PUT, &grant_path(&old)),
        &admin,
        None,
        None,
    )
    .await;
    assert!(
        [StatusCode::FORBIDDEN, StatusCode::NOT_FOUND].contains(&status),
        "{status} {error}"
    );
    assert_eq!(
        ledger_head(&storage).await,
        head,
        "a refused grant writes nothing"
    );
    let mut refused = vec![status.as_u16()];
    assert_eq!(table_ids(&storage, "orders").await, [new.as_str()]);
    let (status, hidden) = read().await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "the old grant shows nothing: {hidden}"
    );

    // The table is replaced after the route authorized its ID and before it holds the lock.
    let lock = key_in(&storage, &CatalogPaths::domain_lock(CatalogDomain::Catalog));
    let replace = async || {
        authority
            .drop_native_table("analytics", "orders", opts())
            .await
            .unwrap();
        create(&authority, "orders", opts()).await.id
    };
    let mut current = new.clone();
    for (method, uri, expected) in [
        (Method::PUT, ORDERS, StatusCode::PRECONDITION_FAILED),
        (Method::DELETE, ORDERS, StatusCode::PRECONDITION_FAILED),
        (Method::DELETE, UC_ORDERS, StatusCode::CONFLICT),
    ] {
        let what = format!("{method} {uri}");
        let body = (method == Method::PUT).then_some(&changed);
        let ((status, error), replacement) = Box::pin(r2.overtake(
            &lock,
            send(&router, (method, uri), &admin, None, body),
            replace(),
        ))
        .await;
        assert_eq!(status, expected, "{what}: {error}");
        assert_ne!(replacement, current, "{what}");
        assert_eq!(
            table_ids(&storage, "orders").await,
            [replacement.as_str()],
            "{what}"
        );
        let table = authority
            .get_native_table("analytics", "orders")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(table.description, None, "{what}");
        refused.push(status.as_u16());
        current = replacement;
    }

    // A grant authorized for one ID and overtaken by a replacement stays on that ID.
    table_manage(&current).await;
    let intent = metastore_slot_intent_path(ledger_head(&storage).await + 1);
    let path = grant_path(&current);
    let ((status, error), replacement) = Box::pin(r2.overtake(
        &key_in(&storage, &intent),
        send(&router, (Method::PUT, &path), &admin, None, None),
        replace(),
    ))
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    assert_eq!(reader_grants(&storage, &current).await, 1);
    assert_eq!(reader_grants(&storage, &replacement).await, 0);
    let (status, hidden) = read().await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{hidden}");

    r2.finish(
        &[],
        json!({
            "table_id": old, "replacement_table_id": new, "refused_statuses": refused,
        }),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn interrupted_registration_and_retirement_recover_once_after_a_restart() {
    let r2 = R2::open();
    let storage = native_scope(&r2).await;
    let authority = open(&storage);
    let admin = table_read_rs256_jwt(TENANT, WORKSPACE, ADMIN);
    let bindings = CatalogAuthorityBindings::default();
    let unaffected = create(&authority, "unaffected", WriteOptions::default()).await;
    authority
        .reconcile_table_securable(selected_event(&storage).await)
        .await
        .unwrap();
    append(
        &storage,
        [explicit_grant(&unaffected.id, "TABLE", READER, "SELECT")],
    )
    .await;

    let mut recoveries = Vec::new();
    // The durable steps of one ledger append, in order.
    for (action, step) in [
        ("cut-before", "intent"),
        ("cut-after", "intent"),
        ("cut-after", "reservation"),
        ("cut-after", "event"),
        ("cut-after", "watermark"),
    ] {
        let what = format!("{action} {step}");
        let key = |slot: u64, securable: &str| {
            let path = match step {
                "intent" => metastore_slot_intent_path(slot),
                "reservation" => reservation_path(slot),
                "event" => event_path(&format!("catalog-table-{securable}")),
                "watermark" => WATERMARK.to_owned(),
                _ => panic!("unknown step {step}"),
            };
            key_in(&storage, &path)
        };

        let table = create(&authority, "orders", WriteOptions::default()).await;
        let created = selected_event(&storage).await;
        let slot = ledger_head(&storage).await + 1;
        r2.crash(
            action,
            &key(slot, &created.to_string()),
            authority.reconcile_table_securable(created),
        )
        .await;
        let restarted = r2.catalog();
        for _ in 0..2 {
            open(&restarted)
                .reconcile_table_securable(created)
                .await
                .unwrap();
            assert_eq!(ledger_head(&restarted).await, slot, "{what}: registration");
        }

        append(
            &restarted,
            [explicit_grant(&table.id, "TABLE", ADMIN, "MANAGE")],
        )
        .await;
        publish(&restarted).await;
        let path = format!(
            "{}/{READER}",
            extension_path("table-select-grants", &table.id)
        );
        let put = (Method::PUT, path.as_str());
        let router = r2.router();
        let grant = send(&router, put.clone(), &admin, None, None);
        // The route picks the ID of a grant event itself, so its key comes from the intent.
        let interrupted = if step == "event" {
            Some(Box::pin(r2.crash_after_event(&storage, slot + 2, grant)).await)
        } else {
            r2.crash(action, &key(slot + 2, ""), grant).await;
            None
        };
        let router = r2.router();
        for _ in 0..2 {
            let (status, error) = send(&router, put.clone(), &admin, None, None).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{what}: {error}");
            assert_eq!(ledger_head(&storage).await, slot + 2, "{what}: grant");
            assert_eq!(reader_grants(&storage, &table.id).await, 1, "{what}");
        }
        if let Some(intent) = interrupted {
            // Recovery selected the interrupted event itself, once. The retries added no other.
            let ledger = MetastoreLedger::new(storage.clone()).unwrap();
            let head = ledger.latest_watermark().await.unwrap().unwrap();
            assert_eq!(head.event_id, intent.event_id, "{what}");
            let reserved = storage.get_raw(&reservation_path(slot + 2)).await.unwrap();
            assert_eq!(reserved, intent.event_id, "{what}");
            let event = key_in(&storage, &event_path(&intent.event_id));
            assert_eq!(r2.writes_of(&event), 1, "{what}");
            let events = storage.list("ledger/metastore/").await.unwrap();
            assert_eq!(events.len() as u64, slot + 2, "{what}: one event per slot");
            let MetastoreMutation::GrantUpserted(grant) = intent.event().unwrap().mutation else {
                panic!("the slot holds no grant");
            };
            let state = ledger.replay().await.unwrap();
            assert_eq!(state.grants.get(&grant.grant_id), Some(&grant), "{what}");
        }

        authority
            .drop_table("default", "analytics", "orders", WriteOptions::default())
            .await
            .unwrap();
        let dropped = selected_event(&storage).await;
        r2.crash(
            action,
            &key(slot + 3, &dropped.to_string()),
            deliver_selected_table_securables(&storage, &bindings, 32),
        )
        .await;
        let restarted = r2.catalog();
        for retired in [1, 0] {
            let report = deliver_selected_table_securables(&restarted, &bindings, 32)
                .await
                .unwrap();
            assert_eq!(report.retired, retired, "{what}");
            assert_eq!(
                ledger_head(&restarted).await,
                slot + 3,
                "{what}: retirement"
            );
        }
        // A late delivery of the registration does not revive the table.
        open(&restarted)
            .reconcile_table_securable(created)
            .await
            .unwrap();

        let ledger = MetastoreLedger::new(restarted.clone()).unwrap();
        let state = ledger.replay().await.unwrap();
        let record = &state.table_securables[&table.id];
        assert!(record.retired, "{what}");
        assert_eq!(record.catalog_event_id, dropped, "{what}");
        let events = restarted.list("ledger/metastore/").await.unwrap();
        assert_eq!(events.len() as u64, slot + 3, "{what}: one event per slot");
        assert_eq!(reader_grants(&restarted, &table.id).await, 1, "{what}");
        assert_eq!(reader_grants(&restarted, &unaffected.id).await, 1, "{what}");
        assert_retired_grant_is_inert(
            &ledger,
            restarted.backend().clone(),
            &table.id,
            &unaffected.id,
        )
        .await;
        for transition in ["registration", "grant", "retirement"] {
            recoveries.push(format!("{transition}: {what}"));
        }
    }
    r2.finish(
        &[],
        json!({"table_id": unaffected.id, "recoveries": recoveries}),
    );
}

/// The managed table of one case, allocated through the production route.
struct Managed {
    r2: R2,
    catalog: ScopedStorage,
    data: ScopedStorage,
    token: String,
    id: String,
    paths: DeltaPaths,
}

impl Managed {
    async fn allocate() -> Self {
        let r2 = R2::open();
        let catalog = managed::seed_scope(
            &open_r2(&r2.bucket),
            TENANT,
            WORKSPACE,
            Some(&r2.managed_root),
        )
        .await;
        managed::seed_root_admin(&catalog).await;
        let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
        let intent = json!({
            "operation_id": new_key(),
            "owner": READER,
            "provisioning_fingerprint": "r2-emulation-lifecycle",
        });
        // Two overlapping requests, a denied owner, the placement record and the grants.
        let receipt = managed::allocate(
            &r2.router(),
            &catalog,
            &token,
            &r2.managed_root,
            &intent,
            Path::new(&variable("ARCO_R2_RANGE_EVIDENCE")),
        )
        .await;
        let (status, replay) = post_json(&r2.router(), managed::ENSURE, &token, intent).await;
        assert_eq!((status, &replay), (StatusCode::OK, &receipt));
        let id = receipt["id"].as_str().unwrap().to_owned();
        Self {
            data: r2.data(),
            paths: DeltaPaths::legacy(id.parse().unwrap()),
            r2,
            catalog,
            token,
            id,
        }
    }

    /// Commits one real data file as version 0.
    async fn commit_data(&self) {
        let log = delta_fixture_commit(
            &self.data,
            &self.paths,
            0,
            managed::data_file(1, &[1_000, -200]),
            &[("id", "long"), ("amount", "long")],
            None,
        )
        .await;
        commit_delta(&self.r2.router(), &self.id, &self.token, 0, &log).await;
    }

    fn commits(&self) -> String {
        format!("/api/v1/delta/tables/{}/commits", self.id)
    }

    /// Stages a small log for a client that read `read_version`.
    async fn stage(&self, read_version: i64, label: u32) -> (String, Value) {
        let log = format!("{}\n", json!({"commitInfo": {"timestamp": label}}));
        let path = format!("{}/stage", self.commits());
        let (status, staged) = post_json(
            &self.r2.router(),
            &path,
            &self.token,
            json!({"payload": log}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{staged}");
        let commit = json!({
            "read_version": read_version,
            "staged_path": staged["staged_path"],
            "staged_version": staged["staged_version"],
        });
        (log, commit)
    }

    async fn commit(&self, router: &Router, key: &str, body: &Value) -> (StatusCode, Value) {
        managed::keyed_commit(router, &self.commits(), &self.token, key, body).await
    }

    fn log_key(&self, version: i64) -> String {
        let log = self.paths.delta_log_json(version).unwrap();
        format!("{}/{}", managed::PREFIX, key_in(&self.data, &log))
    }

    fn drop_path() -> String {
        format!("/api/2.1/unity-catalog/tables/{CATALOG}.{SCHEMA}.{TABLE}")
    }

    /// Drops the table through the UC route and returns the witnessed event.
    async fn drop_table(&self) -> arco_core::EventId {
        let path = Self::drop_path();
        let delete = (Method::DELETE, path.as_str());
        let (status, error) = send(&self.r2.router(), delete, &self.token, None, None).await;
        assert_eq!(status, StatusCode::OK, "{error}");
        selected_event(&self.catalog).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn managed_commits_are_fenced_by_etag_and_lost_responses_are_recovered() {
    let table = Managed::allocate().await;
    let r2 = &table.r2;
    table.commit_data().await;

    // Both writers read version 0. The slower one sends its reservation after the other committed.
    let (_, stale) = table.stage(0, 1).await;
    let (winning_log, winner) = table.stage(0, 2).await;
    let coordinator = key_in(&table.catalog, &table.paths.coordinator_state());
    let (router, stale_key, winner_key) = (r2.router(), new_key(), new_key());
    let (lost, won) = Box::pin(r2.overtake(
        &coordinator,
        table.commit(&router, &stale_key, &stale),
        table.commit(&router, &winner_key, &winner),
    ))
    .await;
    assert_eq!((won.0, &won.1["version"]), (StatusCode::OK, &json!(1)));
    assert_eq!(lost.0, StatusCode::CONFLICT, "{}", lost.1);
    let requests = r2.requests();
    let fenced: Vec<_> = requests
        .iter()
        .filter(|request| {
            request.operation == "PUT" && request.key == coordinator && request.status == Some(412)
        })
        .collect();
    assert_eq!(fenced.len(), 1, "{fenced:?}");
    assert!(fenced[0].if_match.is_some(), "{fenced:?}");
    let (status, error) = table.commit(&r2.router(), &stale_key, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT, "a retry stays stale: {error}");
    let first = table.paths.delta_log_json(1).unwrap();
    assert_eq!(table.data.get_raw(&first).await.unwrap(), winning_log);

    // The client loses the response at each durable step, and once after the last one.
    let mut recoveries = Vec::new();
    for (version, step) in (2_i64..).zip(["reservation", "log", "receipt", "response"]) {
        let label = u32::try_from(version).unwrap() + 1;
        let (log, body) = table.stage(version - 1, label).await;
        let key = new_key();
        let router = r2.router();
        let receipt = key_in(&table.catalog, &table.paths.idempotency_marker(&key));
        let commit = table.commit(&router, &key, &body);
        match step {
            "reservation" => r2.crash("cut-after", &coordinator, commit).await,
            "log" => r2.crash("cut-after", &table.log_key(version), commit).await,
            "receipt" => r2.crash("cut-after", &receipt, commit).await,
            _ => {
                // The commit succeeds, and only its response is thrown away.
                let (status, unseen) = commit.await;
                assert_eq!(status, StatusCode::OK, "{unseen}");
                assert_eq!(unseen["version"], version);
            }
        }
        for _ in 0..2 {
            let (status, recovered) = table.commit(&r2.router(), &key, &body).await;
            assert_eq!(status, StatusCode::OK, "{step}: {recovered}");
            assert_eq!(recovered["version"], version, "{step}");
        }
        let path = table.paths.delta_log_json(version).unwrap();
        assert_eq!(table.data.get_raw(&path).await.unwrap(), log, "{step}");
        assert_eq!(r2.writes_of(&table.log_key(version)), 1, "{step}");
        recoveries.push(step);
    }
    let logs: Vec<_> = table
        .data
        .list(&table.paths.delta_log_prefix())
        .await
        .unwrap()
        .iter()
        .map(|path| path.as_str().to_owned())
        .collect();
    let expected: Vec<_> = (0..=5)
        .map(|version| table.paths.delta_log_json(version).unwrap())
        .collect();
    assert_eq!(logs, expected, "no second commit");

    let before = objects(&table.data).await;
    table.drop_table().await;
    let mut late = winner;
    late["read_version"] = json!(5);
    let (status, error) = table.commit(&r2.router(), &new_key(), &late).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    assert_eq!(objects(&table.data).await, before, "a drop keeps the data");
    table.r2.finish(
        &[],
        json!({
            "table_id": table.id,
            "stale_commit": {"status": 409, "conditional_put_status": 412},
            "recoveries": recoveries,
            "data_objects_unchanged": before.len(),
        }),
    );
}

/// Selects a real reader hold on `table` in the catalog's own unprefixed store.
///
/// Production selects holds only there, on data it can read there, so this
/// copies the one log object that the hold names.
async fn hold(
    storage: &ScopedStorage,
    profile: &R2ReaderHoldProfile,
    table: Uuid,
    log: Bytes,
) -> arco_catalog::Result<String> {
    let path = "_delta_log/00000000000000000000.json";
    let source = format!("{}/{path}", DeltaPaths::legacy(table).table_root());
    let objects = vec![ManagedDeltaSnapshotObject {
        path: path.into(),
        byte_size: log.len() as u64,
        sha256: hex::encode(Sha256::digest(&log)),
    }];
    let mut identity = json!({
        "tenant": TENANT, "workspace": WORKSPACE, "table_id": table, "format": "delta",
        "bundle_version": 1, "delta_version": 0, "byte_size": log.len(),
        "manifest_sha256": hex::encode(Sha256::digest(to_canonical_bytes(&objects).unwrap())),
    });
    let snapshot = hex::encode(Sha256::digest(to_canonical_bytes(&identity).unwrap()));
    identity["snapshot_id"] = json!(snapshot);
    if storage.head_raw(&source).await.unwrap().is_none() {
        storage
            .put_raw(&source, log, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    retain_verified_snapshot(
        storage,
        "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        Uuid::now_v7(),
        identity,
        objects,
        Some(profile),
    )
    .await
    .map(|(_, pin)| pin)
}

fn assert_no_authority(evidence: &RetirementEvidence) {
    let unresolved = evidence.unresolved();
    assert_eq!(unresolved.len(), 4);
    assert!(unresolved.contains(&UnresolvedRetirementEvidence::NoDeletionAuthority));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn retirement_evidence_with_hold_records_copied_to_a_co_located_store_deletes_nothing() {
    let table = Managed::allocate().await;
    let r2 = &table.r2;
    table.commit_data().await;
    let log = table
        .data
        .get_raw(&table.paths.delta_log_json(0).unwrap())
        .await
        .unwrap();
    let backend = table.catalog.backend().clone();
    let profile = R2ReaderHoldProfile::from_operator_attestation(
        backend.clone(),
        &format!("https://{SYNTHETIC_R2_ACCOUNT}.r2.cloudflarestorage.com"),
        r2.bucket.strip_prefix("s3://").unwrap(),
        TENANT,
        WORKSPACE,
        &R2DeletionBoundaryAttestation {
            private_isolated_bucket: true,
            evidence_ref: "synthetic-emulation-attestation".into(),
        },
    )
    .unwrap();
    let bindings = CatalogAuthorityBindings::default();

    // The shape the server deploys: data in its own bucket, so the hold is not observable there.
    let placed = table.id.parse().unwrap();
    hold(&table.catalog, &profile, placed, log.clone())
        .await
        .unwrap();
    let refused = hold(&table.data, &profile, placed, log.clone()).await;
    assert!(
        matches!(refused, Err(CatalogError::UnsupportedOperation { .. })),
        "{refused:?}"
    );
    let dropped = table.drop_table().await;
    let root = ManagedDeltaStorage::open(&r2.managed_root, |_| Ok(open_r2(&r2.analytics))).unwrap();

    // The co-located shape: catalog and data share one prefixed store.
    let shared = table
        .catalog
        .clone()
        .with_storage_prefix(managed::PREFIX)
        .unwrap();
    let shared_uri = format!("{}/{}", r2.bucket, managed::PREFIX);
    managed::seed_catalog(&shared, Some(&shared_uri)).await;
    let shared_root = ManagedDeltaStorage::open(&shared_uri, |_| Ok(backend.clone())).unwrap();
    let writer = CatalogWriter::new(shared.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(shared.clone())));
    let placement = writer
        .allocate_managed_delta(
            &shared_root,
            &ManagedDeltaAllocation {
                operation_id: Uuid::now_v7(),
                owner: READER.into(),
                provisioning_fingerprint: "r2-emulation-co-located".into(),
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    let refused = hold(&shared, &profile, placement.table_id, log.clone()).await;
    assert!(
        matches!(refused, Err(CatalogError::UnsupportedOperation { .. })),
        "{refused:?}"
    );
    // Production refuses to select a hold in a prefixed store. The observer can still read one,
    // so the records of a real hold are copied there byte for byte.
    let pin = hold(&table.catalog, &profile, placement.table_id, log)
        .await
        .unwrap();
    for record in table.catalog.list("retention/").await.unwrap() {
        let bytes = table.catalog.get_raw(record.as_str()).await.unwrap();
        shared
            .put_raw(record.as_str(), bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    writer
        .drop_table_in_schema_transaction(CATALOG, SCHEMA, TABLE, WriteOptions::default())
        .await
        .unwrap();
    let shared_drop = selected_event(&shared).await;

    let before = [objects(&table.catalog).await, objects(&table.data).await];
    let shared_before = objects(&shared).await;
    let (_, seen) = storage_requests(&r2.log, 0);
    let separate =
        collect_retirement_evidence(&bindings, &table.catalog, &root, dropped, Utc::now())
            .await
            .unwrap();
    let co_located =
        collect_retirement_evidence(&bindings, &shared, &shared_root, shared_drop, Utc::now())
            .await
            .unwrap();
    let (collection, _) = storage_requests(&r2.log, seen);
    assert!(!collection.is_empty());
    for request in &collection {
        assert!(
            ["GET", "HEAD", "LIST"].contains(&request.operation.as_str()),
            "collection only reads: {request:?}"
        );
        // It never opens table data.
        assert!(!request.key.contains("/tables/"), "{request:?}");
    }
    assert_eq!(
        before,
        [objects(&table.catalog).await, objects(&table.data).await]
    );
    assert_eq!(shared_before, objects(&shared).await);

    assert_eq!(separate.placement.table_id, placed);
    assert_eq!(separate.holds, HoldObservations::SeparateStorage);
    assert_no_authority(&separate);
    assert_eq!(co_located.placement.table_id, placement.table_id);
    let HoldObservations::AtRetentionRevision { active, .. } = &co_located.holds else {
        panic!("expected a settled observation: {:?}", co_located.holds);
    };
    let pins: Vec<_> = active.iter().map(|hold| hold.pin_id.as_str()).collect();
    assert_eq!(pins, [pin.as_str()], "only the hold on this table");
    assert!(active[0].retained_until > co_located.evaluated_at);
    assert_no_authority(&co_located);

    table.r2.finish(
        &[],
        json!({
            "table_id": table.id,
            "evidence": {
                "server_placement_holds": "separate_storage",
                "co_located_active_holds": pins.len(),
                "deletion_authority": false,
                "collection_requests": collection.len(),
            },
            "data_objects_unchanged": before[1].len(),
        }),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn full_request_log_has_no_version_request_and_only_allowed_deletes() {
    let table = Managed::allocate().await;
    let r2 = &table.r2;
    let probe = new_key();
    let (status, passed) = post_json(
        &r2.router(),
        managed::STORAGE,
        &table.token,
        json!({"operation_id": probe}),
    )
    .await;
    assert_eq!(
        (status, passed),
        (StatusCode::OK, json!({"state": "passed"}))
    );
    let probe = format!(
        "{}/{}",
        managed::PREFIX,
        key_in(&table.data, &format!("managed-delta/probes/{probe}"))
    );

    table.commit_data().await;
    let (_, body) = table.stage(0, 1).await;
    let (status, committed) = table.commit(&r2.router(), &new_key(), &body).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    let (status, described) = post_json(
        &r2.router(),
        &extension_path("table-descriptors", &table.id),
        &table.token,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{described}");
    let before = objects(&table.data).await;
    let dropped = table.drop_table().await;
    let root = ManagedDeltaStorage::open(&r2.managed_root, |_| Ok(open_r2(&r2.analytics))).unwrap();
    let evidence = collect_retirement_evidence(
        &CatalogAuthorityBindings::default(),
        &table.catalog,
        &root,
        dropped,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_no_authority(&evidence);

    // Two versions and one data file survive the drop, and the probe object is gone.
    assert_eq!(before.len(), 3, "{before:?}");
    assert_eq!(objects(&table.data).await, before);
    table.r2.finish(
        &[probe],
        json!({"table_id": table.id, "data_objects_unchanged": before.len()}),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn audit_evidence_covers_allow_deny_create_and_drop_without_secrets() {
    let table = Managed::allocate().await;
    let r2 = &table.r2;
    table.commit_data().await;
    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    let descriptor = extension_path("table-descriptors", &table.id);
    let version = json!({"delta_version": 0});
    let router = r2.router();
    let (status, body) = post_json(&router, &descriptor, &table.token, version.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = post_json(&router, &descriptor, &intruder, version).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    // A denied drop changes nothing.
    let path = Managed::drop_path();
    let delete = (Method::DELETE, path.as_str());
    let (status, body) = send(&router, delete.clone(), &intruder, None, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        catalog_events(&table.catalog, "table_dropped")
            .await
            .is_empty()
    );
    let (status, body) = send(&router, delete, "not-a-token", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let dropped = table.drop_table().await;

    // Every authenticated request leaves an allow with its path below the mount, and half the
    // actor digest. A table read decision has the whole digest.
    let actor = |principal: &str| format!("user:{}", hex::encode(Sha256::digest(principal)));
    let route_actor = actor(READER)[.."user:".len() + 32].to_owned();
    let below = |path: &str, mount: &str| path.strip_prefix(mount).unwrap().to_owned();
    let ensure = below(managed::ENSURE, "/api/v1");
    let table_path = below(&path, "/api/2.1/unity-catalog");
    let allowed = r2.sink.find_by_action(AuditAction::AuthAllow);
    for resource in [&ensure, &table_path] {
        assert!(
            allowed
                .iter()
                .any(|event| event.resource == *resource && event.actor == route_actor),
            "no allow event for {resource}"
        );
    }
    let read = format!("uc_table_read:{}:", table.id);
    let allow: Vec<_> = allowed
        .iter()
        .filter(|event| event.resource.starts_with(&read))
        .collect();
    assert_eq!(allow.len(), 1, "{allow:?}");
    assert_eq!(allow[0].actor, actor(READER));
    let deny = r2.sink.find_by_action(AuditAction::CredVendDeny);
    assert_eq!(deny.len(), 1, "{deny:?}");
    assert_eq!(
        (deny[0].resource.as_str(), deny[0].decision_reason.as_str()),
        (table.id.as_str(), "authz_absence_of_allow")
    );
    assert_eq!(deny[0].actor, actor(INTRUDER));
    let unauthenticated = r2.sink.find_by_action(AuditAction::AuthDeny);
    assert_eq!(unauthenticated.len(), 1, "{unauthenticated:?}");
    assert_eq!(unauthenticated[0].resource, table_path);

    // Create and drop are durable: one catalog event each, naming its principal.
    let creates = catalog_events(&table.catalog, "table_registered").await;
    let drops = catalog_events(&table.catalog, "table_dropped").await;
    assert_eq!((creates.len(), drops.len()), (1, 1));
    let (create, removal) = (&creates[0], &drops[0]);
    assert_eq!(create.1["payload"]["table"]["id"], table.id);
    assert_eq!(create.1["source"], READER);
    assert_eq!(removal.1["payload"]["table_id"], table.id);
    assert_eq!(removal.0, dropped.to_string());
    assert_eq!(removal.1["source"], READER);

    let tokens = [table.token.as_str(), &intruder];
    let events = serde_json::to_string(&r2.sink.events()).unwrap();
    assert_has_no_secret(&events, &tokens);
    assert!(!events.contains(READER) && !events.contains(INTRUDER));
    assert_has_no_secret(&json!([create.1, removal.1]).to_string(), &tokens);

    let change = |(id, event): &(String, Value)| {
        json!({
            "event_id": id, "kind": event["payload"]["kind"], "table_id": table.id,
            "source": event["source"],
        })
    };
    write_case_evidence(
        &r2.profile,
        "audit.json",
        &json!({
            "allow": allow,
            "deny": deny.iter().chain(&unauthenticated).collect::<Vec<_>>(),
            "create": [change(create)],
            "drop": [change(removal)],
        }),
    );
    table.r2.finish(&[], json!({"table_id": table.id}));
}
