//! Indexed catalog create and get through the mounted HTTP router.
//!
//! Every case uses real provisioning, a ledger that `bootstrap_metastore`
//! wrote, signed tokens and the server's own configuration checks. Faults are
//! injected only at the conditional write of the selected HEAD.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::BTreeMap;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use arco_api::config::{Config, IndexedCatalogConfig, Posture};
use arco_api::server::Server;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::ledger::bootstrap::BootstrapSpec;
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_catalog::storage_allocation::{
    ALLOCATION_RECORD, CatalogStorageProvisioner, IDENTITY_CLAIM,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_indexed_state::{Allocation, Authority, FIRST_INCARNATION};
use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tower::ServiceExt;
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const ISSUER: &str = "https://issuer.example";
const AUDIENCE: &str = "arco";
const KEY: &str = "indexed-catalog-http-test-signing-key";
const ADMIN: &str = "admin";
const HEAD: &str = "/indexed/head";

// ============================================================================
// Storage with counted requests and faults at the HEAD write
// ============================================================================

enum Fault {
    /// The write lands and its answer is lost.
    LostAnswer,
    /// The write does not land and the answer is an error.
    NotLanded,
    /// Waits for the test, then writes.
    Delay(Pause),
    /// Waits for the test, then reports a conflict without writing.
    Conflict(Pause),
    /// Writes, waits for the test, then loses the answer.
    LostAnswerAfter(Pause),
}

struct Pause {
    arrived: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl Pause {
    async fn wait(self) {
        self.arrived.send(()).unwrap();
        self.release.await.unwrap();
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    get: u32,
    get_with_meta: u32,
    get_range: u32,
    head: u32,
    put: u32,
    list: u32,
}

/// Reads of the indexed root so far, and a pause after one of them.
#[derive(Default)]
struct RootReads {
    seen: u32,
    pause: Option<(u32, Pause)>,
}

/// The longest chain of requests that had to wait for each other. Backends that
/// serve one request share it.
#[derive(Default)]
struct Steps(Mutex<u32>);

impl Steps {
    /// Runs one request. Requests that start together see the same earlier ones.
    async fn run<T>(&self, request: impl Future<Output = T>) -> T {
        let step = *self.0.lock().unwrap() + 1;
        tokio::task::yield_now().await;
        let result = request.await;
        let mut longest = self.0.lock().unwrap();
        *longest = step.max(*longest);
        result
    }

    fn take(&self) -> u32 {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

#[derive(Default)]
struct Backend {
    steps: Arc<Steps>,
    inner: MemoryBackend,
    counts: Mutex<Counts>,
    fault: Mutex<Option<Fault>>,
    root_reads: Mutex<RootReads>,
    fail_readiness: AtomicBool,
}

impl Backend {
    fn count(&self, add: impl FnOnce(&mut Counts)) {
        add(&mut self.counts.lock().unwrap());
    }

    fn take_counts(&self) -> Counts {
        std::mem::take(&mut *self.counts.lock().unwrap())
    }

    fn arm(&self, fault: Fault) {
        *self.fault.lock().unwrap() = Some(fault);
    }

    fn arm_paused(
        &self,
        fault: impl FnOnce(Pause) -> Fault,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        self.arm(fault(Pause { arrived, release }));
        (reached, resume)
    }

    /// Counts reads of the indexed root from zero, and pauses after read `at`.
    fn pause_after_root_read(&self, at: u32) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        *self.root_reads.lock().unwrap() = RootReads {
            seen: 0,
            pause: Some((at, Pause { arrived, release })),
        };
        (reached, resume)
    }

    fn take_root_reads(&self) -> u32 {
        std::mem::take(&mut *self.root_reads.lock().unwrap()).seen
    }

    fn root_read(&self) -> Option<Pause> {
        let mut reads = self.root_reads.lock().unwrap();
        reads.seen += 1;
        let seen = reads.seen;
        let pause = reads.pause.take_if(|(at, _)| *at == seen);
        drop(reads);
        pause.map(|(_, pause)| pause)
    }

    async fn after_read(&self, path: &str) {
        if path.contains(&format!("/metastore={WORKSPACE}/"))
            && let Some(pause) = self.root_read()
        {
            pause.wait().await;
        }
    }

    /// Every stored object and its version.
    async fn objects(&self, prefix: &str) -> BTreeMap<String, String> {
        self.inner
            .list(prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|meta| (meta.path.as_str().to_string(), meta.version))
            .collect()
    }
}

#[async_trait]
impl StorageBackend for Backend {
    fn has_non_reusable_version_cas(&self) -> bool {
        true
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.count(|counts| counts.get += 1);
        let result = self.steps.run(self.inner.get(path)).await;
        self.after_read(path).await;
        result
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.count(|counts| counts.get_with_meta += 1);
        let result = self.steps.run(self.inner.get_bounded_with_meta(path, max_bytes)).await;
        self.after_read(path).await;
        result
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.count(|counts| counts.get_range += 1);
        let result = self.steps.run(self.inner.get_range(path, range)).await;
        self.after_read(path).await;
        result
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.count(|counts| counts.put += 1);
        let fault = if path.ends_with(HEAD) {
            self.fault.lock().unwrap().take()
        } else {
            None
        };
        let lost = || Err(arco_core::Error::storage("injected: no answer"));
        match fault {
            None => self.steps.run(self.inner.put(path, data, precondition)).await,
            Some(Fault::NotLanded) => lost(),
            Some(Fault::LostAnswer) => {
                self.inner.put(path, data, precondition).await?;
                lost()
            }
            Some(Fault::LostAnswerAfter(pause)) => {
                self.inner.put(path, data, precondition).await?;
                pause.wait().await;
                lost()
            }
            Some(Fault::Delay(pause)) => {
                pause.wait().await;
                self.inner.put(path, data, precondition).await
            }
            Some(Fault::Conflict(pause)) => {
                pause.wait().await;
                Ok(WriteResult::PreconditionFailed {
                    current_version: String::new(),
                })
            }
        }
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.count(|counts| counts.list += 1);
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.count(|counts| counts.head += 1);
        if path.ends_with("ready-check") && self.fail_readiness.load(Ordering::Relaxed) {
            return Err(arco_core::Error::storage("denied for s3://catalog"));
        }
        let result = self.steps.run(self.inner.head(path)).await;
        self.after_read(path).await;
        result
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

// ============================================================================
// Fixture
// ============================================================================

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap()
}

fn attestation() -> MarkerAttestation {
    MarkerAttestation {
        attested_by: "operator".into(),
        drain_attestation: "new root without writers".into(),
        attested_at_ms: 1,
    }
}

async fn mark(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(storage.scope(), attestation()).unwrap();
    publish_format_marker(storage, &marker).await.unwrap();
}

struct Metastore {
    data: Arc<Backend>,
    registry: Arc<Backend>,
    ledger: MetastoreLedger,
    indexed: ScopedStorage,
    operation_id: Uuid,
}

impl Metastore {
    fn allocation(&self) -> Allocation {
        Allocation::new(self.operation_id, FIRST_INCARNATION)
    }

    /// Puts an empty root of `other` in the place of HEAD and returns the old bytes.
    /// The allocation record and the claim stay as they are.
    async fn replace_root(&self, other: Allocation) -> Bytes {
        let head = self.indexed.get_raw(arco_indexed_state::HEAD).await;
        self.indexed.delete(arco_indexed_state::HEAD).await.unwrap();
        Authority::new(self.indexed.clone(), other)
            .initialize_empty()
            .await
            .unwrap();
        head.unwrap()
    }

    async fn restore_root(&self, head: Bytes) {
        self.indexed
            .put_raw(arco_indexed_state::HEAD, head, WritePrecondition::None)
            .await
            .unwrap();
    }

    /// Another operation, and this one in a later incarnation.
    fn other_allocations(&self) -> [Allocation; 2] {
        [
            Allocation::new(Uuid::new_v4(), FIRST_INCARNATION),
            Allocation::new(self.operation_id, FIRST_INCARNATION + 1),
        ]
    }

    /// A provisioned indexed root without a marker or permissions.
    async fn provisioned() -> Self {
        let data = Arc::new(Backend::default());
        let registry = Arc::new(Backend { steps: Arc::clone(&data.steps), ..Backend::default() });
        let operation_id = Uuid::new_v4();
        CatalogStorageProvisioner::new_indexed_metastore(
            registry.clone(),
            data.clone(),
            &scope(),
            "s3://catalog",
            operation_id,
        )
        .unwrap()
        .provision()
        .await
        .unwrap();
        let workspace = ScopedStorage::new(data.clone(), TENANT, WORKSPACE).unwrap();
        Self {
            ledger: MetastoreLedger::new(workspace).unwrap(),
            indexed: ScopedStorage::new_metastore_scoped(data.clone(), &scope()).unwrap(),
            data,
            registry,
            operation_id,
        }
    }

    /// Bootstraps the permission ledger with one bound administrator.
    async fn bootstrap(&self) {
        let workspace = ScopedStorage::new(self.data.clone(), TENANT, WORKSPACE).unwrap();
        activate_ledger_protocol(
            &workspace,
            LedgerDrainAttestation {
                attested_by: "operator".into(),
                deployment_id: "deployment-1".into(),
                statement: "new root without writers".into(),
                attested_at_ms: 1,
            },
        )
        .await
        .unwrap();
        mark(&workspace).await;
        self.ledger
            .bootstrap_metastore(
                &BootstrapSpec {
                    principal: ADMIN.into(),
                    break_glass: Vec::new(),
                    probe_principals: Vec::new(),
                    starter_grants: Vec::new(),
                    identity_cut: None,
                    binding: Some(IdentityBinding::new(ISSUER, "sub")),
                },
                "operator",
                false,
            )
            .await
            .unwrap();
    }

    async fn ready() -> Self {
        let metastore = Self::provisioned().await;
        mark(&metastore.indexed).await;
        metastore.bootstrap().await;
        metastore
    }

    async fn append(&self, mutation: MetastoreMutation) {
        let sequence = self
            .ledger
            .latest_watermark()
            .await
            .unwrap()
            .unwrap()
            .sequence
            + 1;
        let event =
            MetastoreEvent::new_scoped(&scope(), Uuid::new_v4().to_string(), sequence, mutation);
        self.ledger.append_owned(&event).await.unwrap();
    }

    /// Adds a bound principal that may create catalogs.
    async fn creator(&self, id: &str) {
        self.principal(id, LifecycleState::Active).await;
        self.append(MetastoreMutation::PrincipalIdentityBound {
            principal_id: id.into(),
            binding: IdentityBinding::new(ISSUER, "sub"),
        })
        .await;
        self.create_catalog_grant(id, LifecycleState::Active).await;
    }

    async fn principal(&self, id: &str, lifecycle_state: LifecycleState) {
        self.append(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: id.into(),
            name: id.into(),
            principal_kind: PrincipalKind::User,
            owner: ADMIN.into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }))
        .await;
    }

    async fn create_catalog_grant(&self, id: &str, lifecycle_state: LifecycleState) {
        self.append(MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: "create-catalog".into(),
            object_id: WORKSPACE.into(),
            object_type: "METASTORE".into(),
            principal_id: id.into(),
            privilege: "CREATE_CATALOG".into(),
            owner: ADMIN.into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            identity_cut: None,
        }))
        .await;
    }

    fn config(&self) -> Config {
        let mut config = Config {
            debug: false,
            posture: Posture::Private,
            indexed_catalog: Some(IndexedCatalogConfig {
                tenant_id: TENANT.into(),
                workspace_id: WORKSPACE.into(),
                metastore_id: WORKSPACE.into(),
                registry_bucket: "s3://registry".into(),
                operation_id: self.operation_id,
            }),
            ..Config::default()
        };
        config.storage.bucket = Some("s3://catalog".into());
        config.jwt.hs256_secret = Some(KEY.into());
        config.jwt.issuer = Some(ISSUER.into());
        config.jwt.audience = Some(AUDIENCE.into());
        config
    }

    async fn open(&self, config: Config) -> arco_core::Result<Server> {
        Server::with_storage_backend(config, self.data.clone())
            .open_indexed_catalog(self.registry.clone())
            .await
    }

    /// A new server process over the same storage.
    async fn server(&self) -> Router {
        self.open(self.config()).await.unwrap().test_router()
    }

    async fn head_version(&self) -> String {
        self.data
            .objects(&format!("tenant={TENANT}/metastore={WORKSPACE}/"))
            .await
            .into_iter()
            .find(|(path, _)| path.ends_with(HEAD))
            .unwrap()
            .1
    }

    fn engine(&self) -> Authority {
        Authority::new(self.indexed.clone(), self.allocation())
    }

    /// Every cell of the selected revision.
    async fn cells(&self) -> BTreeMap<String, Value> {
        let authority = self.engine();
        let current = authority.capture_current().await.unwrap();
        let mut cells = BTreeMap::new();
        for (from, to) in [("a", "kv/"), ("kv/", "kv0"), ("kv0", "z")] {
            let rows = authority.scan_at(current.token(), from, to, 128).await;
            let rows = rows.unwrap();
            assert!(rows.complete);
            for (key, bytes) in rows.entries {
                cells.insert(key, serde_json::from_slice(&bytes).unwrap_or(Value::Null));
            }
        }
        cells
    }

    /// Selected audit rows, and the number of selected receipts.
    async fn selected(&self) -> (Vec<Value>, usize) {
        let cells = self.cells().await;
        let family = |prefix: &str| {
            let rows = cells.iter().filter(|(key, _)| key.starts_with(prefix));
            rows.map(|(_, row)| row.clone()).collect::<Vec<_>>()
        };
        (family("audit/"), family("receipt/").len())
    }

    /// Replaces the guard of a catalog, or removes it, as a later command would.
    async fn set_guard(&self, id: &str, guard: Option<(&str, &str)>) {
        let key = format!("guard/1/{id}");
        let mut txn = self.engine().begin_points().await.unwrap();
        if let Some((owner, state)) = guard {
            let row = format!(r#"{{"version":1,"owner":"{owner}","state":"{state}"}}"#);
            txn.put(&key, row.into_bytes()).await.unwrap();
        } else {
            assert!(txn.remove(&key).await.unwrap());
        }
        txn.publish().await.unwrap();
    }
}

// ============================================================================
// Requests
// ============================================================================

#[derive(Debug, PartialEq)]
struct Answer {
    status: StatusCode,
    retry_after: bool,
    /// Every header, in one order.
    headers: Vec<(String, String)>,
    /// The body as it was sent, and what it says.
    raw: String,
    body: Value,
}

impl Answer {
    /// Everything a caller sees, with the name they asked for left out.
    fn without(&self, name: &str) -> (StatusCode, Vec<(String, String)>, String) {
        let raw = self.raw.replace(name, "NAME");
        (self.status, self.headers.clone(), raw)
    }
}

/// A fresh `UUIDv7` at `ms`, always the same for one label.
fn key_at(label: &str, ms: u64) -> String {
    let mut hasher = std::hash::DefaultHasher::new();
    label.hash(&mut hasher);
    let mut random = [0; 10];
    random[..8].copy_from_slice(&hasher.finish().to_be_bytes());
    uuid::Builder::from_unix_timestamp_millis(ms, &random)
        .into_uuid()
        .to_string()
}

static START_MS: LazyLock<u64> =
    LazyLock::new(|| Utc::now().timestamp_millis().try_into().unwrap());

fn key(label: &str) -> String {
    key_at(label, *START_MS)
}

async fn send(
    server: &Router,
    method: &str,
    path: &str,
    who: &str,
    key: &str,
    body: Value,
) -> Answer {
    send_as(server, method, path, (TENANT, WORKSPACE, who), key, body).await
}

async fn send_as(
    server: &Router,
    method: &str,
    path: &str,
    (tenant, workspace, who): (&str, &str, &str),
    key: &str,
    body: Value,
) -> Answer {
    let token = encode(
        &Header::default(),
        &json!({
            "iss": ISSUER, "aud": AUDIENCE, "sub": who, "tenant": tenant,
            "workspace": workspace, "exp": Utc::now().timestamp() + 600,
        }),
        &EncodingKey::from_secret(KEY.as_bytes()),
    )
    .unwrap();
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("x-request-id", "test-request");
    if !key.is_empty() {
        request = request.header("idempotency-key", key);
    }
    let response = server
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let retry_after = response.headers().contains_key("retry-after");
    let mut headers: Vec<_> = response
        .headers()
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
        .collect();
    headers.sort();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Answer {
        status,
        retry_after,
        headers,
        raw: String::from_utf8(bytes.to_vec()).unwrap(),
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

async fn create(server: &Router, who: &str, label: &str, name: &str) -> Answer {
    send(
        server,
        "POST",
        "/api/v1/catalogs",
        who,
        &key(label),
        json!({"name": name}),
    )
    .await
}

async fn get(server: &Router, who: &str, name: &str) -> Answer {
    send(
        server,
        "GET",
        &format!("/api/v1/catalogs/{name}"),
        who,
        "",
        Value::Null,
    )
    .await
}

// ============================================================================
// Cases
// ============================================================================

#[tokio::test]
async fn create_and_get_return_the_same_catalog_and_write_no_legacy_object() {
    let metastore = Metastore::ready().await;
    let legacy_root = format!("tenant={TENANT}/workspace={WORKSPACE}/");
    let before = metastore.data.objects(&legacy_root).await;
    let server = metastore.server().await;

    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    let fields: Vec<_> = created.body.as_object().unwrap().keys().cloned().collect();
    assert_eq!(fields, ["created_at", "id", "name", "updated_at"]);
    assert_eq!(created.body["name"], "sales");

    for server in [&server, &metastore.server().await] {
        let read = get(server, ADMIN, "sales").await;
        assert_eq!(read.status, StatusCode::OK);
        assert_eq!(read.raw, created.raw);
    }
    assert_eq!(metastore.data.objects(&legacy_root).await, before);

    // Exactly five cells: audit row, guard, catalog, name and receipt.
    let cells = metastore.cells().await;
    let id = created.body["id"].as_str().unwrap();
    let prefixes = [
        "audit/00000000000000000001/00".to_owned(),
        format!("guard/1/{id}"),
        "kv/0101".into(),
        "kv/0201".into(),
        format!("receipt/{}/", key("k1").replace('-', "")),
    ];
    assert_eq!(cells.len(), prefixes.len());
    for ((cell, row), prefix) in cells.iter().zip(&prefixes) {
        assert!(cell.starts_with(prefix), "{cell} {prefix}");
        assert!(row["version"].is_u64(), "{cell}");
    }
    let rows: Vec<_> = cells.values().collect();
    assert_eq!(
        *rows[1],
        json!({"version": 1, "owner": ADMIN, "state": "active"})
    );
    assert_eq!(*rows[3], json!({"version": 1, "id": id}));
    assert_eq!(rows[4]["target"], format!("METASTORE:{WORKSPACE}"));
    assert_eq!(rows[4]["result"]["type"], "catalog.v1");
    assert_eq!(rows[4]["result"]["body"], created.body);
    let audit = rows[0];
    assert_eq!(audit["principal"], ADMIN);
    assert_eq!(audit["family"], "create_catalog");
    assert_eq!(audit["receipt"], key("k1"));
    assert_eq!(audit["identity"], "unchecked");
    let latest = metastore.ledger.latest_watermark().await.unwrap().unwrap();
    assert_eq!(
        audit["permissions"],
        json!({"sequence": latest.sequence, "event_id": latest.event_id})
    );
    assert_eq!(audit["decisions"].as_array().unwrap().len(), 1);
    assert_eq!(audit["decisions"][0]["privilege"], "CREATE_CATALOG");
}

#[tokio::test]
async fn invalid_requests_publish_nothing() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let head = metastore.head_version().await;
    for body in [
        json!({"name": "sales", "description": "not supported yet"}),
        json!({"name": " "}),
        json!({"name": "n".repeat(256)}),
        json!({}),
    ] {
        let answer = send(&server, "POST", "/api/v1/catalogs", ADMIN, &key("k1"), body).await;
        assert!(answer.status.is_client_error(), "{}", answer.status);
    }
    // The caller's ID is stored in each record, so its length has a limit.
    let long = "p".repeat(900);
    metastore.creator(&long).await;
    let answer = create(&server, &long, "k1", "sales").await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{}", answer.body);
    assert_eq!(metastore.head_version().await, head);
    // The longest valid name still fits.
    let answer = create(&server, ADMIN, "k2", &"\"".repeat(255)).await;
    assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);
}

#[tokio::test]
async fn a_lost_answer_is_recovered_and_replays_on_a_new_server() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.arm(Fault::LostAnswer);
    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);

    let head = metastore.head_version().await;
    for server in [server, metastore.server().await] {
        let replay = create(&server, ADMIN, "k1", "sales").await;
        assert_eq!(replay.status, StatusCode::CREATED);
        assert_eq!(replay, created);
    }
    assert_eq!(metastore.head_version().await, head, "a replay wrote");
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

#[tokio::test]
async fn an_unproved_write_is_reported_as_unknown_and_can_be_retried() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.take_counts();
    metastore.data.arm(Fault::NotLanded);
    let unknown = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(
        metastore.data.take_counts().put,
        1,
        "HEAD was written again"
    );
    assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    assert!(unknown.retry_after);
    assert_eq!(
        get(&server, ADMIN, "sales").await.status,
        StatusCode::NOT_FOUND
    );
    let retried = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(retried.status, StatusCode::CREATED);
}

#[tokio::test]
async fn a_revoked_caller_learns_nothing_from_a_retry_a_replay_or_a_lost_answer() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;

    // Revoked between two attempts of one request.
    let head = metastore.head_version().await;
    let (reached, resume) = metastore.data.arm_paused(Fault::Conflict);
    let task = tokio::spawn({
        let server = server.clone();
        async move { create(&server, "bob", "k1", "sales").await }
    });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    resume.send(()).unwrap();
    assert_eq!(task.await.unwrap().status, StatusCode::FORBIDDEN);
    assert_eq!(metastore.head_version().await, head);

    // Revoked after the write landed and before its answer was recovered.
    metastore
        .create_catalog_grant("bob", LifecycleState::Active)
        .await;
    let (reached, resume) = metastore.data.arm_paused(Fault::LostAnswerAfter);
    let task = tokio::spawn({
        let server = server.clone();
        async move { create(&server, "bob", "k1", "sales").await }
    });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    resume.send(()).unwrap();
    let unknown = task.await.unwrap();
    assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");

    // Revoked before a replay: an existing receipt, an existing name and a
    // new name all get the same answer.
    for (key, name) in [("k1", "sales"), ("k2", "sales"), ("k3", "new")] {
        let refused = create(&server, "bob", key, name).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
        assert_eq!(refused.body["message"], "catalog creation is forbidden");
    }
    metastore
        .create_catalog_grant("bob", LifecycleState::Active)
        .await;
    let replay = create(&server, "bob", "k1", "sales").await;
    assert_eq!(replay.status, StatusCode::CREATED);
    assert_eq!(metastore.selected().await.0.len(), 1);
}

/// The answer uses permissions that are checked after the last read of the
/// indexed root, for a read and for a stored result.
#[tokio::test]
async fn a_revoke_after_the_last_indexed_read_hides_the_result() {
    async fn request(server: Router, replay: bool) -> Answer {
        if replay {
            create(&server, "bob", "k1", "sales").await
        } else {
            get(&server, "bob", "sales").await
        }
    }
    for (replay, allowed, refused) in [
        (false, StatusCode::OK, StatusCode::NOT_FOUND),
        (true, StatusCode::CREATED, StatusCode::FORBIDDEN),
    ] {
        let metastore = Metastore::ready().await;
        metastore.creator("bob").await;
        let created = create(&metastore.server().await, "bob", "k1", "sales").await;
        assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
        // A new server must read packed records from immutable objects.
        Authority::new(metastore.indexed.clone(), metastore.allocation())
            .pack()
            .await
            .unwrap();

        let server = metastore.server().await;
        metastore.data.take_counts();
        metastore.data.take_root_reads();
        let answer = request(server, replay).await;
        assert_eq!((answer.status, &answer.body), (allowed, &created.body));
        let reads = metastore.data.take_root_reads();
        assert!(metastore.data.take_counts().get_range > 0);

        let server = metastore.server().await;
        let (reached, resume) = metastore.data.pause_after_root_read(reads);
        let task = tokio::spawn(request(server, replay));
        reached.await.unwrap();
        metastore.principal("bob", LifecycleState::Disabled).await;
        resume.send(()).unwrap();
        let answer = task.await.unwrap();
        assert_eq!(answer.status, refused, "{}", answer.body);
        // Nothing of the indexed root was read after the permissions.
        assert_eq!(metastore.data.take_root_reads(), reads);
    }
}

/// The same, for a result that is recovered after a lost answer.
#[tokio::test]
async fn a_revoke_after_the_last_recovery_read_leaves_the_outcome_unknown() {
    let mut reads = 0;
    for revoke in [false, true] {
        let metastore = Metastore::ready().await;
        metastore.creator("bob").await;
        let server = metastore.server().await;
        metastore.data.take_root_reads();
        // The first round only counts the reads.
        let pause = revoke.then(|| metastore.data.pause_after_root_read(reads));
        metastore.data.arm(Fault::LostAnswer);
        let task = tokio::spawn(async move { create(&server, "bob", "k1", "sales").await });
        if let Some((reached, resume)) = pause {
            reached.await.unwrap();
            metastore.principal("bob", LifecycleState::Disabled).await;
            resume.send(()).unwrap();
            let unknown = task.await.unwrap();
            assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
            assert_eq!(metastore.data.take_root_reads(), reads);
        } else {
            assert_eq!(task.await.unwrap().status, StatusCode::CREATED);
            reads = metastore.data.take_root_reads();
        }
        // The create was published in both rounds.
        assert_eq!(metastore.selected().await.0.len(), 1);
    }
}

/// A refused create never reads the indexed root, so neither the answer nor
/// the work shows whether a receipt or a name exists.
#[tokio::test]
async fn a_refused_create_does_the_same_work_whatever_is_stored() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, "bob", "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    // Load the new permissions once, so that each measured request is warm.
    get(&server, ADMIN, "sales").await;

    let mut seen = Vec::new();
    for packed in [false, true] {
        if packed {
            Authority::new(metastore.indexed.clone(), metastore.allocation())
                .pack()
                .await
                .unwrap();
        }
        for (label, name) in [("k1", "sales"), ("k2", "sales"), ("k3", "new")] {
            metastore.data.take_counts();
            metastore.registry.take_counts();
            metastore.data.take_root_reads();
            metastore.data.steps.take();
            let answer = create(&server, "bob", label, name).await;
            println!("refused create, packed {packed}: {} steps", metastore.data.steps.take());
            assert_eq!(answer.status, StatusCode::FORBIDDEN);
            assert_eq!(metastore.data.take_root_reads(), 0, "{label} {name}");
            seen.push((
                answer,
                metastore.data.take_counts(),
                metastore.registry.take_counts(),
            ));
        }
    }
    println!("refused create: {:?} {:?}", seen[0].1, seen[0].2);
    assert!(seen.iter().all(|one| *one == seen[0]), "{seen:?}");
}

#[tokio::test]
async fn before_numbers_of_the_ledger() {
    let metastore = Metastore::ready().await;
    for entries in [10, 100] {
        while metastore.ledger.latest_watermark().await.unwrap().unwrap().sequence < entries {
            let id = format!("p{}", Uuid::new_v4());
            metastore.principal(&id, LifecycleState::Active).await;
        }
        let server = metastore.server().await;
        for load in ["cold", "same position", "one more entry"] {
            if load == "one more entry" {
                metastore.data.take_counts();
                metastore.data.steps.take();
                metastore.principal("one", LifecycleState::Active).await;
                println!("{entries} entries, append one: {:?} in {} steps",
                    metastore.data.take_counts(), metastore.data.steps.take());
            }
            metastore.data.take_counts();
            metastore.data.steps.take();
            create(&server, "stranger", "k", "sales").await;
            println!("{entries} entries, {load}: {:?} in {} steps",
                metastore.data.take_counts(), metastore.data.steps.take());
        }
    }
}

#[tokio::test]
async fn one_key_sent_to_two_servers_at_once_creates_one_catalog() {
    let metastore = Metastore::ready().await;
    let (first, second) = (metastore.server().await, metastore.server().await);
    let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
    let task = tokio::spawn(async move { create(&first, ADMIN, "k1", "sales").await });
    reached.await.unwrap();
    let winner = create(&second, ADMIN, "k1", "sales").await;
    assert_eq!(winner.status, StatusCode::CREATED);
    resume.send(()).unwrap();
    let other = task.await.unwrap();
    assert_eq!(other.status, StatusCode::CREATED, "{}", other.body);
    assert_eq!(other.body, winner.body);
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// A running server checks the allocation record and the bucket's own claim
/// again for each request.
#[tokio::test]
async fn a_running_server_refuses_a_replaced_or_removed_claim() {
    let metastore = Metastore::ready().await;
    let other = Metastore::provisioned().await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let head = metastore.head_version().await;
    for (backend, foreign, name) in [
        (&metastore.registry, &other.registry, ALLOCATION_RECORD),
        (&metastore.data, &other.data, IDENTITY_CLAIM),
    ] {
        let path = backend
            .objects("")
            .await
            .into_keys()
            .find(|path| path.ends_with(name))
            .unwrap();
        let original = backend.inner.get(&path).await.unwrap();
        let replacement = foreign.inner.get(&path).await.unwrap();
        assert_ne!(original, replacement);
        for stored in [None, Some(replacement)] {
            backend.inner.delete(&path).await.unwrap();
            let state = stored.is_some();
            if let Some(bytes) = stored {
                let put = backend.inner.put(&path, bytes, WritePrecondition::None);
                put.await.unwrap();
            }
            for answer in [
                get(&server, ADMIN, "sales").await,
                create(&server, ADMIN, "k1", "sales").await,
                create(&server, ADMIN, "k2", "new").await,
            ] {
                assert!(
                    answer.status.is_server_error(),
                    "{name}, replaced {state}: {} {}",
                    answer.status,
                    answer.body
                );
            }
            assert_eq!(metastore.head_version().await, head);
        }
        let put = backend.inner.put(&path, original, WritePrecondition::None);
        put.await.unwrap();
        assert_eq!(get(&server, ADMIN, "sales").await.body, created.body);
    }
}

#[tokio::test]
async fn a_running_server_refuses_a_root_of_another_allocation() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    for other in metastore.other_allocations() {
        let original = metastore.replace_root(other).await;
        let head = metastore.head_version().await;
        for answer in [
            get(&server, ADMIN, "sales").await,
            create(&server, ADMIN, "k1", "sales").await,
            create(&server, ADMIN, "k2", "new").await,
        ] {
            assert!(
                answer.status.is_server_error(),
                "{other:?}: {} {}",
                answer.status,
                answer.body
            );
        }
        assert!(metastore.open(metastore.config()).await.is_err());
        assert_eq!(metastore.head_version().await, head);
        metastore.restore_root(original).await;
        assert_eq!(get(&server, ADMIN, "sales").await.body, created.body);
    }
}

#[tokio::test]
async fn a_lost_answer_is_not_settled_by_a_root_of_another_allocation() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    for (number, other) in metastore.other_allocations().into_iter().enumerate() {
        let (label, name) = (format!("k{number}"), format!("c{number}"));
        let (reached, resume) = metastore.data.arm_paused(Fault::LostAnswerAfter);
        let task = tokio::spawn({
            let (server, label, name) = (server.clone(), label.clone(), name.clone());
            async move { create(&server, ADMIN, &label, &name).await }
        });
        reached.await.unwrap();
        let landed = metastore.replace_root(other).await;
        let head = metastore.head_version().await;
        resume.send(()).unwrap();
        let unknown = task.await.unwrap();
        assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
        assert_eq!(metastore.head_version().await, head);
        metastore.restore_root(landed).await;
        let replayed = create(&server, ADMIN, &label, &name).await;
        assert_eq!(replayed.status, StatusCode::CREATED, "{}", replayed.body);
        assert_eq!(metastore.selected().await.0.len(), number + 1);
    }
}

#[tokio::test]
async fn readiness_does_not_return_the_storage_error() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let ready = send(&server, "GET", "/ready", ADMIN, "", Value::Null).await;
    assert_eq!(ready.status, StatusCode::OK);
    metastore.data.fail_readiness.store(true, Ordering::Relaxed);
    let failed = send(&server, "GET", "/ready", ADMIN, "", Value::Null).await;
    assert_eq!(failed.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(failed.body["message"], "storage check failed");
}

/// A binding that is set but unusable must not start the default catalog.
#[test]
fn the_server_does_not_start_with_an_unusable_binding_value() {
    for value in [&b""[..], b" \n", b"{}", b"\xff"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_arco-api"))
            .env("ARCO_ENVIRONMENT", "prod")
            .env("ARCO_API_PUBLIC", "false")
            .env("ARCO_INDEXED_CATALOG", std::ffi::OsStr::from_bytes(value))
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{value:?} started");
        assert!(
            stderr.contains("ARCO_INDEXED_CATALOG"),
            "{value:?}: {stderr}"
        );
    }
}

#[tokio::test]
async fn a_key_belongs_to_one_caller_and_one_body() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    let head = metastore.head_version().await;
    let conflict = create(&server, ADMIN, "k1", "other").await;
    assert_eq!(conflict.status, StatusCode::PRECONDITION_FAILED);
    let id = created.body["id"].as_str().unwrap();
    assert!(!conflict.body.to_string().contains(id));
    // The same key of another caller is another request. It neither finds the
    // first result nor is stopped by it.
    let taken = create(&server, "bob", "k1", "sales").await;
    assert_eq!(taken.status, StatusCode::CONFLICT, "{}", taken.body);
    assert_eq!(metastore.head_version().await, head);
    let other = create(&server, "bob", "k1", "other").await;
    assert_eq!(other.status, StatusCode::CREATED, "{}", other.body);
    assert_eq!(metastore.selected().await.1, 2);
    for (who, name, first) in [(ADMIN, "sales", created), ("bob", "other", other)] {
        assert_eq!(create(&server, who, "k1", name).await, first);
    }
}

#[tokio::test]
async fn visibility_follows_the_current_guard() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    let id = created.body["id"].as_str().unwrap();
    let absent = get(&server, "bob", "ghost").await;
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    let is_absent = |answer: Answer| {
        assert_eq!(answer.without("sales"), absent.without("ghost"));
    };
    is_absent(get(&server, "bob", "sales").await);
    metastore.set_guard(id, Some(("bob", "active"))).await;
    assert_eq!(get(&server, "bob", "sales").await.raw, created.raw);
    // The row still names the first owner, which gives no access to anyone.
    for guard in [Some(("bob", "dropped")), Some(("bob", "released")), None] {
        metastore.set_guard(id, guard).await;
        for who in [ADMIN, "bob"] {
            is_absent(get(&server, who, "sales").await);
        }
        metastore.set_guard(id, Some(("bob", "active"))).await;
    }
    assert_eq!(get(&server, "bob", "sales").await.raw, created.raw);
}

/// A restore puts the catalog tree back. Guards, receipts and audit rows stay.
#[tokio::test]
async fn an_earlier_catalog_tree_keeps_current_owners_and_results() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let first = create(&server, ADMIN, "k1", "first").await;
    let engine = metastore.engine();
    let earlier = engine.capture_current().await.unwrap().token().clone();
    let second = create(&server, "bob", "k2", "second").await;
    assert_eq!(second.status, StatusCode::CREATED, "{}", second.body);
    let id = first.body["id"].as_str().unwrap();
    metastore.set_guard(id, Some(("bob", "active"))).await;

    let restore = engine.begin_restore(&earlier).await.unwrap();
    restore.publish().await.unwrap();
    let head = metastore.head_version().await;
    for server in [server, metastore.server().await] {
        // The row is the old one and the owner is the current one.
        assert_eq!(get(&server, "bob", "first").await.raw, first.raw);
        for who in [ADMIN, "bob"] {
            let gone = get(&server, who, "second").await;
            assert_eq!(gone.status, StatusCode::NOT_FOUND);
        }
        assert_eq!(create(&server, "bob", "k2", "second").await, second);
        assert_eq!(create(&server, ADMIN, "k1", "first").await, first);
    }
    assert_eq!(metastore.head_version().await, head, "a replay wrote");
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));

    // The next record names the new restore generation.
    let third = create(&metastore.server().await, "bob", "k3", "second").await;
    assert_eq!(third.status, StatusCode::CREATED, "{}", third.body);
    let (audit, _) = metastore.selected().await;
    let generations: Vec<_> = audit.iter().map(|row| &row["restore_generation"]).collect();
    assert_eq!(generations, [0, 0, 1]);
}

#[tokio::test]
async fn concurrent_creates_have_one_winner_per_name() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let race =
        |names: [&'static str; 4]| {
            let server = &server;
            futures::future::join_all(names.into_iter().enumerate().map(
                move |(i, name)| async move {
                    create(server, ADMIN, &format!("{name}-{i}"), name).await
                },
            ))
        };
    let same = race(["sales"; 4]).await;
    let count = |answers: &[Answer], status| answers.iter().filter(|a| a.status == status).count();
    assert_eq!(count(&same, StatusCode::CREATED), 1);
    assert_eq!(count(&same, StatusCode::CONFLICT), 3);

    let names = ["a", "b", "c", "d"];
    for (answer, name) in race(names).await.iter().zip(names) {
        let expected = if answer.status == StatusCode::CREATED {
            StatusCode::OK
        } else {
            assert!(answer.retry_after, "{} {}", answer.status, answer.body);
            StatusCode::NOT_FOUND
        };
        assert_eq!(get(&server, ADMIN, name).await.status, expected);
    }
}

#[tokio::test]
async fn hidden_and_absent_catalogs_give_the_same_answer() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    create(&server, ADMIN, "k1", "hidden").await;
    assert_eq!(
        create(&server, "bob", "k1b", "mine").await.status,
        StatusCode::CREATED
    );
    assert_eq!(get(&server, "bob", "mine").await.status, StatusCode::OK);
    assert_eq!(get(&server, ADMIN, "mine").await.status, StatusCode::OK);

    let hidden = get(&server, "bob", "hidden").await;
    let absent = get(&server, "bob", "absent").await;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    assert_eq!(hidden.without("hidden"), absent.without("absent"));

    // Both from the same cache state. In HEAD every page is in one object. Once
    // the pages are packed, only the hidden catalog has a row and a guard to read.
    for state in ["in HEAD", "packed"] {
        if state == "packed" {
            metastore.engine().pack().await.unwrap();
        }
        let mut calls = Vec::new();
        for name in ["hidden", "absent"] {
            let server = metastore.server().await;
            metastore.data.take_counts();
            metastore.registry.take_counts();
            let answer = get(&server, "bob", name).await;
            assert_eq!(answer.without(name), absent.without("absent"));
            calls.push((
                metastore.data.take_counts(),
                metastore.registry.take_counts(),
            ));
        }
        println!("{state}, hidden and absent (data, registry): {calls:?}");
        if state == "in HEAD" {
            assert_eq!(calls[0], calls[1]);
        }
    }
}

#[tokio::test]
async fn full_history_refuses_new_creates_and_still_serves_existing_ones() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let first = create(&server, ADMIN, "k0", "c0").await;
    assert_eq!(first.status, StatusCode::CREATED);

    // Takes 15 of the 16 places for packs. The server itself fills the last one.
    let engine = Authority::new(metastore.indexed.clone(), metastore.allocation());
    for number in 0..15_u8 {
        let mut txn = engine.begin_points().await.unwrap();
        txn.put("seed", vec![number]).await.unwrap();
        txn.publish().await.unwrap();
        engine.pack().await.unwrap();
    }
    assert_eq!(engine.selected_pack_paths().await.unwrap().1.len(), 15);
    let mut created = 1;
    let refused = loop {
        let (label, name) = (format!("k{created}"), format!("c{created}"));
        let answer = create(&server, ADMIN, &label, &name).await;
        if answer.status != StatusCode::CREATED {
            break answer;
        }
        created += 1;
        assert!(created <= 17, "at most two times eight unpacked revisions");
    };
    println!("creates with one free place: {}", created - 1);
    assert_eq!(engine.selected_pack_paths().await.unwrap().1.len(), 16);
    assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        refused.body["code"],
        "CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE"
    );
    assert!(refused.retry_after);
    let refused_name = format!("c{created}");
    assert_eq!(metastore.selected().await.0.len(), created);
    assert_eq!(get(&server, ADMIN, "c0").await.status, StatusCode::OK);
    assert_eq!(
        get(&server, ADMIN, &refused_name).await.status,
        StatusCode::NOT_FOUND
    );
    let head = metastore.head_version().await;
    let replayed = create(&server, ADMIN, "k0", "c0").await;
    assert_eq!(replayed.status, StatusCode::CREATED);
    assert_eq!(replayed.body, first.body);
    assert_eq!(metastore.head_version().await, head);

    // A checkpoint frees the places. The refused request then succeeds unchanged,
    // and the result of an old one is still known.
    engine.checkpoint().await.unwrap();
    let retried = create(&server, ADMIN, &format!("k{created}"), &refused_name).await;
    assert_eq!(retried.status, StatusCode::CREATED, "{}", retried.body);
    for server in [&server, &metastore.server().await] {
        let replayed = create(server, ADMIN, "k0", "c0").await;
        assert_eq!(
            (replayed.status, &replayed.body),
            (StatusCode::CREATED, &first.body)
        );
        assert_eq!(metastore.selected().await.0.len(), created + 1);
    }
}

#[tokio::test]
async fn missing_history_is_never_reported_as_an_absent_catalog() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let engine = Authority::new(metastore.indexed.clone(), metastore.allocation());
    let names: Vec<_> = (0..40).map(|number| format!("c{number}")).collect();
    for (number, name) in names.iter().enumerate() {
        let created = create(&server, ADMIN, &format!("k{number}"), name).await;
        assert_eq!(created.status, StatusCode::CREATED);
        if number == names.len() - 2 {
            engine.pack_with_checkpoint().await.unwrap();
        }
    }
    // The last create is in HEAD with both root pages. The rest is in packs.
    for pack in engine.selected_pack_paths().await.unwrap().1 {
        metastore.indexed.delete(&pack).await.unwrap();
    }
    let fresh = Authority::new(metastore.indexed.clone(), metastore.allocation());
    fresh.verify_current_root().await.unwrap();
    let head = metastore.head_version().await;
    let (reader, writer) = (metastore.server().await, metastore.server().await);
    let mut damaged = (0, 0);
    for (number, name) in names.iter().enumerate() {
        let answer = get(&reader, ADMIN, name).await;
        assert_ne!(answer.status, StatusCode::NOT_FOUND, "{name}");
        damaged.0 += usize::from(answer.status.is_server_error());
        // A new request for a taken name must not find that name free.
        let label = format!("again-{number}");
        let answer = create(&writer, ADMIN, &label, name).await;
        assert!(
            answer.status == StatusCode::CONFLICT || answer.status.is_server_error(),
            "{name}: {}",
            answer.status
        );
        damaged.1 += usize::from(answer.status.is_server_error());
    }
    assert!(damaged.0 > 0 && damaged.1 > 0, "{damaged:?}");
    assert_eq!(metastore.head_version().await, head);
}

#[tokio::test]
async fn every_other_route_is_refused_without_touching_storage() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.take_counts();
    for (method, path) in [
        ("GET", "/api/v1/catalogs"),
        ("DELETE", "/api/v1/catalogs/sales"),
        ("GET", "/api/v1/catalog/inventory"),
        ("POST", "/api/v1/catalogs/sales/schemas"),
        ("GET", "/api/v1/catalogs/sales/schemas"),
        ("POST", "/api/v1/namespaces"),
        ("GET", "/api/v1/namespaces/default/tables"),
        ("POST", "/api/v1/namespaces/default/tables"),
        ("POST", "/api/v1/transactions/catalog-ddl"),
        ("GET", "/iceberg/v1/config"),
        ("GET", "/api/2.1/unity-catalog/catalogs"),
        ("GET", "/internal/control-store/roots"),
    ] {
        let answer = send(&server, method, path, ADMIN, "k", json!({"name": "x"})).await;
        assert_eq!(
            answer.status,
            StatusCode::NOT_IMPLEMENTED,
            "{method} {path}"
        );
    }
    assert_eq!(metastore.data.take_counts(), Counts::default());
}

#[tokio::test]
async fn an_unauthorized_caller_gets_one_refusal_whatever_the_state() {
    let ready = Metastore::ready().await;
    let usable = ready.server().await;
    create(&usable, ADMIN, "k0", "sales").await;
    let forbidden = create(&usable, "stranger", "k1", "sales").await;
    let not_found = get(&usable, "stranger", "sales").await;
    assert_eq!(forbidden.status, StatusCode::FORBIDDEN);
    assert_eq!(not_found.status, StatusCode::NOT_FOUND);

    // Permissions were never bootstrapped.
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    let no_permissions = metastore.server().await;
    // The indexed root has no marker.
    let unmarked = Metastore::provisioned().await;
    unmarked.bootstrap().await;
    let no_marker = unmarked.server().await;
    // The indexed root has the marker of another metastore.
    let foreign = Metastore::provisioned().await;
    foreign.bootstrap().await;
    let other = ControlPlaneScope::new(TENANT, "other", "other").unwrap();
    let other = ScopedStorage::new_metastore_scoped(foreign.data.clone(), &other).unwrap();
    mark(&other).await;
    let bytes = other.get_raw(FORMAT_MARKER_PATH).await.unwrap();
    foreign
        .indexed
        .put_raw(FORMAT_MARKER_PATH, bytes, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let wrong_marker = foreign.server().await;

    for server in [&no_permissions, &no_marker, &wrong_marker] {
        assert_eq!(create(server, "stranger", "k1", "sales").await, forbidden);
        assert_eq!(get(server, "stranger", "sales").await, not_found);
    }
    // Nobody is authorized without permissions.
    assert_eq!(
        create(&no_permissions, ADMIN, "k1", "sales").await,
        forbidden
    );
    // The administrator learns that the metastore is unusable.
    for server in [&no_marker, &wrong_marker] {
        for answer in [
            create(server, ADMIN, "k1", "sales").await,
            get(server, ADMIN, "sales").await,
        ] {
            assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    // The same principal name in another tenant or another metastore.
    for (tenant, workspace) in [("globex", WORKSPACE), (TENANT, "finance")] {
        let who = (tenant, workspace, ADMIN);
        let path = "/api/v1/catalogs";
        let body = json!({"name": "sales"});
        assert_eq!(
            send_as(&usable, "POST", path, who, &key("k1"), body).await,
            forbidden
        );
        let path = "/api/v1/catalogs/sales";
        assert_eq!(
            send_as(&usable, "GET", path, who, "", Value::Null).await,
            not_found
        );
    }
    // The body cannot carry an identity.
    let body = json!({"name": "sales", "principal": ADMIN});
    let answer = send(
        &usable,
        "POST",
        "/api/v1/catalogs",
        "stranger",
        &key("k1"),
        body,
    )
    .await;
    assert!(answer.status.is_client_error(), "{}", answer.status);
}

type ConfigChange = fn(&mut Config);

#[tokio::test]
async fn an_unsafe_or_different_binding_does_not_start() {
    let metastore = Metastore::ready().await;
    let changes: [(&str, ConfigChange); 12] = [
        ("another allocation", |c| {
            c.indexed_catalog.as_mut().unwrap().operation_id = Uuid::new_v4();
        }),
        ("another metastore", |c| {
            c.indexed_catalog.as_mut().unwrap().metastore_id = "shared".into();
        }),
        ("one bucket", |c| {
            c.indexed_catalog.as_mut().unwrap().registry_bucket = "s3://catalog/".into();
        }),
        ("no audience", |c| c.jwt.audience = None),
        ("no issuer", |c| c.jwt.issuer = None),
        ("debug mode", |c| {
            c.debug = true;
            c.posture = Posture::Dev;
        }),
        ("no key", |c| c.jwt.hs256_secret = None),
        ("an empty key", |c| c.jwt.hs256_secret = Some(" ".into())),
        ("a malformed key", |c| {
            c.jwt.hs256_secret = None;
            c.jwt.rs256_public_key_pem = Some("not a key".into());
        }),
        ("two keys", |c| {
            c.jwt.rs256_public_key_pem = Some("k".into());
        }),
        ("iceberg", |c| c.iceberg.enabled = true),
        ("unity catalog", |c| c.unity_catalog.enabled = true),
    ];
    for (name, change) in changes {
        let mut config = metastore.config();
        change(&mut config);
        assert!(metastore.open(config).await.is_err(), "{name} started");
    }
}

#[tokio::test]
async fn a_create_needs_a_recent_canonical_uuidv7_key() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let head = metastore.head_version().await;
    let path = "/api/v1/catalogs";
    let body = || json!({"name": "sales"});
    let valid = key("k1");
    let v4 = Uuid::new_v4().to_string();
    for malformed in [
        "",
        "k1",
        v4.as_str(),
        &valid.to_uppercase(),
        &valid.replace('-', ""),
        &format!("{{{valid}}}"),
    ] {
        let answer = send(&server, "POST", path, ADMIN, malformed, body()).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{malformed}");
    }
    // A key that is too old, or too far ahead, may already have run.
    let hour = 60 * 60 * 1000;
    for other in [
        key_at("old", *START_MS - 24 * hour),
        key_at("new", *START_MS + hour),
    ] {
        let answer = send(&server, "POST", path, ADMIN, &other, body()).await;
        assert_eq!(answer.status, StatusCode::CONFLICT, "{}", answer.body);
        assert_eq!(answer.body["code"], "CATALOG_AUTHORITY_OUTCOME_UNAVAILABLE");
        assert!(!answer.retry_after);
        let refused = send(&server, "POST", path, "stranger", &other, body()).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
    }
    assert_eq!(metastore.head_version().await, head);
}

#[tokio::test]
async fn a_conflict_is_decided_again_on_the_new_state() {
    for (other, expected) in [
        ("unrelated", StatusCode::CREATED),
        ("sales", StatusCode::CONFLICT),
    ] {
        let metastore = Metastore::ready().await;
        let server = metastore.server().await;
        let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
        let task = tokio::spawn({
            let server = server.clone();
            async move { create(&server, ADMIN, "k1", "sales").await }
        });
        reached.await.unwrap();
        let winner = create(&server, ADMIN, "k2", other).await;
        assert_eq!(winner.status, StatusCode::CREATED);
        resume.send(()).unwrap();
        let late = task.await.unwrap();
        assert_eq!(late.status, expected, "{other}: {}", late.body);
        assert_eq!(get(&server, ADMIN, other).await.body, winner.body);
        assert_eq!(
            get(&server, ADMIN, "sales").await.status,
            StatusCode::OK,
            "{other}"
        );
        let published = if expected == StatusCode::CREATED {
            2
        } else {
            1
        };
        assert_eq!(metastore.selected().await.0.len(), published);
    }
}

/// HEAD does not record a permission revision yet, so it cannot stop a write
/// that was already sent when a revoke landed. The audit record shows which
/// permissions allowed it, and the next request is refused.
#[tokio::test]
async fn a_revoke_during_the_head_write_applies_from_the_next_request() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let allowed_at = metastore.ledger.latest_watermark().await.unwrap().unwrap();
    let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
    let task = tokio::spawn({
        let server = server.clone();
        async move { create(&server, "bob", "k1", "sales").await }
    });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    resume.send(()).unwrap();
    assert_eq!(task.await.unwrap().status, StatusCode::CREATED);
    let (audit, _) = metastore.selected().await;
    assert_eq!(
        audit[0]["permissions"],
        json!({"sequence": allowed_at.sequence, "event_id": allowed_at.event_id})
    );
    for (label, name) in [("k1", "sales"), ("k2", "new")] {
        assert_eq!(
            create(&server, "bob", label, name).await.status,
            StatusCode::FORBIDDEN
        );
    }
}

#[tokio::test]
async fn missing_or_broken_permission_evidence_refuses_everyone() {
    let metastore = Metastore::ready().await;
    let warm = metastore.server().await;
    assert_eq!(
        create(&warm, ADMIN, "k0", "sales").await.status,
        StatusCode::CREATED
    );
    let head = metastore.head_version().await;
    let ledger = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/");

    let events = format!("{ledger}metastore/");

    // The watermark names a missing event.
    let watermark = metastore.ledger.latest_watermark().await.unwrap().unwrap();
    let latest = format!("{events}{}.json", watermark.event_id);
    let bytes = metastore.data.inner.get(&latest).await.unwrap();
    metastore.data.inner.delete(&latest).await.unwrap();
    assert_refused(&metastore, &warm).await;
    metastore
        .data
        .inner
        .put(&latest, bytes, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    assert_eq!(get(&warm, ADMIN, "sales").await.status, StatusCode::OK);

    // An event before the watermark is missing.
    let before = metastore.data.objects(&events).await;
    metastore.creator("bob").await;
    let (added, _) = metastore
        .data
        .objects(&events)
        .await
        .into_iter()
        .find(|(path, _)| !before.contains_key(path))
        .unwrap();
    let watermark = metastore.ledger.latest_watermark().await.unwrap().unwrap();
    let interior = if added.contains(&watermark.event_id) {
        before.into_keys().next().unwrap()
    } else {
        added
    };
    metastore.data.inner.delete(&interior).await.unwrap();
    assert_refused(&metastore, &warm).await;
    assert_eq!(metastore.head_version().await, head);
}

/// A running server and a new one both refuse the administrator.
async fn assert_refused(metastore: &Metastore, warm: &Router) {
    for server in [warm, &metastore.server().await] {
        for (label, name) in [("k0", "sales"), ("k1", "new")] {
            let answer = create(server, ADMIN, label, name).await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN, "{}", answer.body);
        }
        assert_eq!(
            get(server, ADMIN, "sales").await.status,
            StatusCode::NOT_FOUND
        );
    }
}

#[tokio::test]
async fn requests_use_a_fixed_number_of_storage_calls() {
    let metastore = Metastore::ready().await;
    let warm = metastore.server().await;
    create(&warm, ADMIN, "k1", "first").await;
    get(&warm, ADMIN, "first").await;
    let calls = || {
        println!("  (steps before this line: {})", metastore.data.steps.take());
        (
            metastore.data.take_counts(),
            metastore.registry.take_counts(),
        )
    };
    for case in ["warm", "cold", "packed"] {
        if case == "packed" {
            metastore.engine().pack().await.unwrap();
        }
        // Opening a server is not part of its first request.
        let (for_create, for_get) = if case == "warm" {
            (warm.clone(), warm.clone())
        } else {
            (metastore.server().await, metastore.server().await)
        };
        calls();
        let created = create(&for_create, ADMIN, case, case).await;
        println!("next steps: {case} create");
        let create_calls = calls();
        assert_eq!(created.status, StatusCode::CREATED);
        if case == "packed" {
            metastore.engine().pack().await.unwrap();
            calls();
        }
        assert_eq!(get(&for_get, ADMIN, case).await.status, StatusCode::OK);
        println!("next steps: {case} get");
        let get_calls = calls();
        let for_replay = if case == "warm" {
            warm.clone()
        } else {
            metastore.server().await
        };
        calls();
        let replayed = create(&for_replay, ADMIN, case, case).await;
        assert_eq!(replayed, created);
        println!("next steps: {case} replay");
        let replay_calls = calls();
        println!("{case} create (data, registry): {create_calls:?}");
        println!("{case} get (data, registry): {get_calls:?}");
        println!("{case} replay (data, registry): {replay_calls:?}");
        if case == "packed" {
            continue;
        }
        // (get, get_with_meta, head, put), then the registry's get_with_meta.
        let expected = if case == "warm" {
            [((6, 3, 14, 1), 2), ((3, 2, 7, 0), 1), ((6, 2, 11, 0), 1)]
        } else {
            [
                ((35, 7, 31, 1), 4),
                ((32, 6, 24, 0), 3),
                ((35, 6, 28, 0), 3),
            ]
        };
        for ((data, registry), ((get, get_with_meta, head, put), registry_reads)) in
            [create_calls, get_calls, replay_calls]
                .into_iter()
                .zip(expected)
        {
            let data_calls = Counts {
                get,
                get_with_meta,
                head,
                put,
                ..Counts::default()
            };
            assert_eq!(data, data_calls, "{case}");
            let registry_calls = Counts {
                get_with_meta: registry_reads,
                ..Counts::default()
            };
            assert_eq!(registry, registry_calls, "{case}");
        }
    }
}
