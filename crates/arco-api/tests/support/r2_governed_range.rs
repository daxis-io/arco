//! Governed Delta range reads through the S3 adapter's R2 branch.
//!
//! The storage behind these cases is an EMULATION of the R2 S3 API, not R2:
//! `scripts/storage-emulators/r2_governed_range.py` puts a TLS origin with a
//! synthetic R2 account hostname in front of loopback `MinIO`. It runs the
//! cases under several profiles, because Cloudflare does not document whether
//! full and ranged `GetObject` responses carry a version ID or how `If-Match`
//! combines with `Range`. The origin logs each storage request, so the cases
//! count real wire I/O.
//!
//! A preparation binds authorized content, not one upload of it. Changed bytes
//! are always denied. Identical bytes may be served after a re-upload when the
//! provider exposes no version ID. On the range path that content identity
//! rests on the provider `ETag`.

#![allow(
    clippy::indexing_slicing,
    clippy::too_many_lines,
    reason = "integration tests assert concrete JSON wire shapes and multi-step flows"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use arco_core::audit::{AuditAction, AuditEmitter, AuditEvent, TestAuditSink};
use base64::Engine as _;

use super::datafusion_delta_read::{
    HookPoint, LoopbackHost, ORDERS_TABLE, parse_error_code, run_external_reader,
};
use super::delta_object_range::preview_config;
use super::*;

const LOG_V0: &str = "_delta_log/00000000000000000000.json";
const LOG_V1: &str = "_delta_log/00000000000000000001.json";
const DATA_V0: &str = "orders-0.parquet";
const DATA_V1: &str = "orders-1.parquet";
const DENIED: &str = "user_unrelated";
const NO_GRANT: &str = "authz_absence_of_allow";
const MISMATCH: &str = "delta_read_object_identity_mismatch";

pub(super) fn variable(name: &str) -> String {
    std::env::var(name).expect(name)
}

/// One storage request as the emulated R2 origin saw it.
#[derive(Debug, serde::Deserialize)]
pub(super) struct StorageRequest {
    id: usize,
    pub(super) operation: String,
    pub(super) bucket: String,
    pub(super) key: String,
    /// The query named an object version. R2 has none.
    pub(super) version_addressed: bool,
    range: Option<String>,
    pub(super) if_match: Option<String>,
    /// `None` when the request arrived but got no response.
    pub(super) status: Option<u16>,
    etag: Option<String>,
}

/// Opens the real adapter on the synthetic R2 hostname.
pub(super) fn open_r2(root: &str) -> Arc<dyn StorageBackend> {
    let endpoint = format!("https://{SYNTHETIC_R2_ACCOUNT}.r2.cloudflarestorage.com");
    let proxy: axum::http::Uri = variable("AWS_PROXY_URL").parse().unwrap();
    assert_eq!(variable("AWS_ENDPOINT"), endpoint);
    assert_eq!(proxy.host(), Some("127.0.0.1"));
    assert!(std::env::var_os("AWS_PROXY_EXCLUDES").is_none());
    let backend = arco_storage::from_bucket(root).unwrap();
    assert!(
        arco_storage::matches_r2_authority(
            backend.as_ref(),
            &endpoint,
            root.strip_prefix("s3://").unwrap(),
        ),
        "the adapter must take its R2 branch"
    );
    backend
}

/// Requests logged after the first `seen` lines, in completion order, and the new line count.
/// The origin logs each one on arrival and again with its response.
pub(super) fn storage_requests(log: &Path, seen: usize) -> (Vec<StorageRequest>, usize) {
    let log = std::fs::read_to_string(log).unwrap();
    let mut requests: Vec<StorageRequest> = Vec::new();
    for line in log.lines().skip(seen) {
        let entry: StorageRequest = serde_json::from_str(line).unwrap();
        if entry.status.is_some() {
            requests.retain(|request| request.id != entry.id);
        }
        requests.push(entry);
    }
    (requests, log.lines().count())
}

/// Fails on a credential, token or URL in audit evidence, without printing it.
pub(super) fn assert_has_no_secret(evidence: &str, tokens: &[&str]) {
    let secret_key = variable("AWS_SECRET_ACCESS_KEY");
    let key_id = variable("AWS_ACCESS_KEY_ID");
    let markers = ["Bearer", "X-Amz-", "http://", "https://", "PRIVATE KEY"];
    for (index, secret) in [secret_key.as_str(), key_id.as_str()]
        .iter()
        .chain(tokens)
        .chain(&markers)
        .enumerate()
    {
        assert!(!evidence.contains(secret), "secret {index} in audit events");
    }
}

pub(super) fn write_case_evidence(profile: &str, name: &str, content: &Value) {
    let directory = variable("ARCO_R2_RANGE_EVIDENCE");
    let content = json!({
        "storage": "emulated R2 on loopback MinIO, not R2",
        "profile": profile,
        "evidence": content,
    });
    write_proof_json(Path::new(&directory), name, &content);
}

const FOREIGN_WORKSPACE: &str = "workspace2";

/// Exact `(method, key)` pairs a request may send to storage.
type Allowed = BTreeSet<(String, String)>;

/// Everything outside the allowlist. No request is dropped as irrelevant.
fn unexplained(requests: Vec<StorageRequest>, allowed: &Allowed) -> Vec<StorageRequest> {
    requests
        .into_iter()
        .filter(|request| !allowed.contains(&(request.operation.clone(), request.key.clone())))
        .collect()
}

#[test]
fn every_request_outside_the_exact_allowlist_is_unexplained() {
    let root = format!("tenant={TENANT}/workspace={WORKSPACE}");
    let ledger = format!("{root}/ledger/metastore/");
    let event = format!("{ledger}event_1.json");
    let allowed = Allowed::from([
        ("LIST".into(), ledger.clone()),
        ("GET".into(), event.clone()),
    ]);
    let find = |operation: &str, key: &str| {
        let request = StorageRequest {
            id: 0,
            operation: operation.into(),
            bucket: "bucket".into(),
            key: key.into(),
            version_addressed: false,
            range: None,
            if_match: None,
            status: None,
            etag: None,
        };
        unexplained(vec![request], &allowed).len()
    };
    assert_eq!(find("LIST", &ledger), 0);
    assert_eq!(find("GET", &event), 0);
    for (operation, key) in [
        ("LIST", String::new()),
        ("LIST", "tenant=other/".into()),
        ("LIST", format!("tenant={TENANT}")),
        ("LIST", root.clone()),
        ("LIST", format!("{root}/ledger/")),
        ("LIST", format!("{ledger}event")),
        ("LIST", format!("{root}/tables")),
        ("GET", ledger.clone()),
        ("GET", format!("{ledger}event_2.json")),
        ("GET", format!("{root}/tables/id/orders-0.parquet")),
        ("HEAD", event.clone()),
        ("PUT", event),
        ("POST", String::new()),
    ] {
        assert_eq!(find(operation, &key), 1, "{operation} {key:?}");
    }
}

struct Lab {
    backend: Arc<dyn StorageBackend>,
    root: String,
    profile: String,
    fixture: Arc<TableReadFixture>,
    owner: Router,
    paths: DeltaPaths,
    reader: String,
    sink: Arc<TestAuditSink>,
    storage_log: PathBuf,
    logged: AtomicUsize,
}

impl Lab {
    /// Opens the real adapter on the synthetic R2 hostname and commits v0.
    #[allow(
        clippy::print_stdout,
        reason = "names the profile in the hosted job log"
    )]
    async fn open() -> Self {
        let root = variable("ARCO_R2_RANGE_BUCKET");
        let profile = variable("ARCO_R2_RANGE_PROFILE");
        let backend = open_r2(&root);
        println!("R2 emulation profile: {profile}");

        let (fixture, owner, paths) =
            managed_delta_fixture(Arc::clone(&backend), &root, WORKSPACE).await;
        let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
        let log = delta_orders_commit(&fixture, &paths, 0, &[1_000, -200], None).await;
        commit_delta(&owner, &fixture.table_id, &reader, 0, &log).await;
        Self {
            backend,
            root,
            profile,
            fixture: Arc::new(fixture),
            owner,
            paths,
            reader,
            sink: Arc::new(TestAuditSink::new()),
            storage_log: variable("ARCO_R2_RANGE_STORAGE_LOG").into(),
            logged: AtomicUsize::new(0),
        }
    }

    fn router(&self, tables: &[&str]) -> Router {
        let mut config = preview_config(tables, tables);
        config.storage.bucket = Some(self.root.clone());
        config.rate_limit.burst_size = 256;
        ServerBuilder::new()
            .config(config)
            .storage_backend(Arc::clone(&self.backend))
            .audit_emitter(Arc::new(AuditEmitter::with_test_sink(Arc::clone(
                &self.sink,
            ))))
            .build()
            .test_router()
    }

    async fn commit_v1(&self) {
        commit_orders_v1(&self.fixture, &self.owner, &self.paths, &self.reader).await;
    }

    fn object_key(&self, path: &str) -> String {
        format!("{}/{path}", self.paths.table_root())
    }

    async fn object(&self, path: &str) -> Bytes {
        self.fixture
            .storage
            .get_raw(&self.object_key(path))
            .await
            .unwrap()
    }

    async fn overwrite(&self, path: &str, bytes: Bytes) {
        self.fixture
            .storage
            .put_raw(&self.object_key(path), bytes, WritePrecondition::None)
            .await
            .unwrap();
    }

    /// Requests that reached storage since the previous call, in completion order.
    fn new_requests(&self) -> Vec<StorageRequest> {
        let (requests, logged) =
            storage_requests(&self.storage_log, self.logged.load(Ordering::Relaxed));
        self.logged.store(logged, Ordering::Relaxed);
        requests
    }

    async fn document(&self, path: &str) -> Value {
        serde_json::from_slice(&self.fixture.storage.get_raw(path).await.unwrap()).unwrap()
    }

    /// The storage reads that deciding a principal's SELECT needs, derived from
    /// the published state the server reads. A denied request sends no others.
    async fn authorization_reads(&self) -> Allowed {
        let watermark = self
            .document("ledger/metastore-latest/watermark.json")
            .await;
        let latest = watermark["event_id"].as_str().unwrap();
        let sequence = watermark["sequence"].as_u64().unwrap();
        let mut allowed = Allowed::new();
        let mut allow = |operations: &[&str], key: &str| {
            for operation in operations {
                let key = format!("tenant={TENANT}/workspace={WORKSPACE}/{key}");
                allowed.insert(((*operation).to_owned(), key));
            }
        };
        // An unfinished metastore bootstrap refuses every permission.
        allow(&["HEAD"], "admin/metastore-bootstrap/initial.json");
        // Freshness: which ledger event is the latest, and does it exist.
        allow(&["HEAD", "GET"], "ledger/metastore-latest/pending.json");
        allow(&["HEAD", "GET"], "ledger/metastore-latest/watermark.json");
        allow(&["HEAD"], &format!("ledger/metastore/{latest}.json"));
        // Grants are compiled by replaying the whole ledger.
        allow(&["LIST"], "ledger/metastore/");
        for event in self
            .fixture
            .storage
            .list("ledger/metastore/")
            .await
            .unwrap()
        {
            allow(&["GET"], event.as_str());
        }
        // The storage-governance projection published for that ledger event.
        allow(&["GET"], "manifests/metastore_projection.pointer.json");
        allow(
            &["GET"],
            &format!("manifests/metastore_projection/{sequence:020}.json"),
        );
        allow(
            &["HEAD", "GET"],
            &format!("snapshots/metastore/v{sequence}/storage_governance.parquet"),
        );
        allowed
    }

    /// Adds the reads that resolve the table for a principal who has SELECT.
    /// Table objects are deliberately absent.
    async fn authorized_control_reads(&self) -> Allowed {
        let mut allowed = self.authorization_reads().await;
        let pointer = self.document("manifests/catalog.pointer.json").await;
        let manifest_path = pointer["manifestPath"].as_str().unwrap();
        let manifest = self.document(manifest_path).await;
        let snapshot = manifest["snapshotPath"]
            .as_str()
            .unwrap()
            .trim_end_matches('/');
        let mut allow = |operation: &str, key: &str| {
            let key = format!("tenant={TENANT}/workspace={WORKSPACE}/{key}");
            allowed.insert((operation.to_owned(), key));
        };
        // Which catalog authority format is active.
        allow("HEAD", "manifests/format-capability-marker.json");
        allow("HEAD", "manifests/root.manifest.json");
        // The current catalog snapshot, which maps the UUID to its table.
        allow("GET", "manifests/catalog.pointer.json");
        allow("GET", manifest_path);
        for file in ["catalogs", "namespaces", "tables", "columns"] {
            allow("GET", &format!("{snapshot}/{file}.parquet"));
        }
        // Whether the table's data was placed in a separate bucket.
        let table = &self.fixture.table_id;
        allow("HEAD", &format!("delta/placements/{table}.json"));
        allowed
    }

    /// Checks the full request log since the previous call.
    fn assert_only(&self, allowed: &Allowed, context: &str) {
        let requests = self.new_requests();
        assert!(!requests.is_empty(), "{context}: authorization reads");
        let extra = unexplained(requests, allowed);
        if !extra.is_empty() {
            let listed: Vec<_> = extra
                .iter()
                .map(|request| json!({"operation": request.operation, "key": request.key}))
                .collect();
            self.write_evidence("unexplained-requests.json", &json!(listed));
        }
        assert!(extra.is_empty(), "{context}: {extra:?}");
    }

    fn table_read_allows(&self) -> Vec<AuditEvent> {
        // The JWT middleware also records an allow for each authenticated request.
        self.sink
            .find_by_action(AuditAction::AuthAllow)
            .into_iter()
            .filter(|event| event.resource.starts_with("uc_table_read:"))
            .collect()
    }

    async fn etag(&self, path: &str) -> String {
        let key = self.object_key(path);
        let meta = self.fixture.storage.head_raw(&key).await.unwrap().unwrap();
        meta.etag.unwrap()
    }

    /// The origin's status for a range whose `If-Match` is stale.
    fn stale_range_status(&self) -> u16 {
        if self.profile == "range-ignores-if-match" {
            206
        } else {
            412
        }
    }

    /// Fails on a credential, token or URL in any audit event, without printing it.
    fn assert_audit_has_no_secret(&self, tokens: &[&str]) {
        assert_has_no_secret(&serde_json::to_string(&self.sink.events()).unwrap(), tokens);
    }

    fn write_evidence(&self, name: &str, content: &Value) {
        write_case_evidence(&self.profile, name, content);
    }
}

async fn commit_orders_v1(
    fixture: &TableReadFixture,
    owner: &Router,
    paths: &DeltaPaths,
    reader: &str,
) {
    let log = delta_orders_commit(fixture, paths, 1, &[300], None).await;
    commit_delta(owner, &fixture.table_id, reader, 1, &log).await;
}

async fn prepare(router: &Router, table_id: &str, token: &str) -> (StatusCode, Value) {
    let path = format!("{}/prepare", extension_path("delta-preview", table_id));
    post_json(router, &path, token, json!({"delta_version": 0})).await
}

async fn prepared(router: &Router, table_id: &str, token: &str) -> Value {
    let (status, body) = prepare(router, table_id, token).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn objects(
    router: &Router,
    table_id: &str,
    token: &str,
    preparation: &Value,
    action: Value,
) -> (StatusCode, Value) {
    let path = format!("{}/objects", extension_path("delta-preview", table_id));
    let body = json!({
        "preparation_id": preparation["preparation_id"],
        "delta_version": preparation["input_identity"]["delta_version"],
        "expected_snapshot_id": preparation["input_identity"]["snapshot_id"],
        "request": action,
    });
    post_json(router, &path, token, body).await
}

fn range(path: &str, end: usize) -> Value {
    json!({"action": "range", "path": path, "start": 0, "end": end})
}

fn data(body: &Value) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(body["data_base64"].as_str().unwrap())
        .unwrap()
}

fn assert_denied(result: &(StatusCode, Value), status: StatusCode, message: &str) {
    assert_eq!(result.0, status, "{}", result.1);
    assert_eq!(result.1["error"]["message"], message, "{}", result.1);
    assert!(result.1.get("data_base64").is_none());
}

fn actor(principal: &str) -> String {
    format!("user:{}", hex::encode(Sha256::digest(principal)))
}

fn assert_scope(event: &AuditEvent, principal: &str) {
    assert_eq!(event.tenant_id.as_deref(), Some(TENANT));
    assert_eq!(event.workspace_id.as_deref(), Some(WORKSPACE));
    assert_eq!(event.actor, actor(principal));
}

/// Registers a readable `default.archive.orders` holding one row of 42 cents.
async fn same_name_table_in_archive_schema(lab: &Lab) -> (String, DeltaPaths) {
    let storage = &lab.fixture.storage;
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    writer
        .create_schema("default", "archive", None, WriteOptions::default())
        .await
        .unwrap();
    let fields = [
        ("day", "date"),
        ("amount_cents", "long"),
        ("status", "string"),
    ];
    let table = writer
        .register_table_in_schema(
            "default",
            "archive",
            RegisterTableInSchemaRequest {
                name: "orders".into(),
                format: Some("delta".into()),
                table_type: Some("MANAGED".into()),
                columns: (0..)
                    .zip(fields)
                    .map(|(ordinal, (name, data_type))| ColumnDefinition {
                        name: name.into(),
                        data_type: data_type.into(),
                        is_nullable: false,
                        ordinal,
                        description: None,
                    })
                    .collect(),
                description: None,
                location: None,
                properties: None,
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    for privilege in ["SELECT", "MODIFY"] {
        governed_catalog_read::append_grant(storage, &table.id, READER, privilege).await;
    }
    let paths = DeltaPaths::legacy(Uuid::parse_str(&table.id).unwrap());
    let log = delta_fixture_commit(storage, &paths, 0, orders_parquet(&[42]), &fields, None).await;
    commit_delta(&lab.owner, &table.id, &lab.reader, 0, &log).await;
    (table.id, paths)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn preparation_is_bound_to_tenant_workspace_and_table_uuid() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    let (archive, _) = same_name_table_in_archive_schema(&lab).await;
    let (foreign, _, foreign_paths) =
        managed_delta_fixture(Arc::clone(&lab.backend), &lab.root, FOREIGN_WORKSPACE).await;
    let foreign_reader = table_read_rs256_jwt(TENANT, FOREIGN_WORKSPACE, READER);
    let log = delta_orders_commit(&foreign, &foreign_paths, 0, &[7], None).await;
    commit_delta(&lab.owner, &foreign.table_id, &foreign_reader, 0, &log).await;

    // Every UUID is admitted, so a denial comes from scope and grants.
    let router = lab.router(&[table, &archive, &foreign.table_id]);
    let preparation = prepared(&router, table, &lab.reader).await;
    let identity = &preparation["input_identity"];
    assert_eq!(identity["tenant"], TENANT);
    assert_eq!(identity["workspace"], WORKSPACE);
    assert_eq!(identity["table_id"], table);
    assert_eq!(identity["delta_version"], 0);
    let other = prepared(&router, &archive, &lab.reader).await;
    assert_eq!(other["input_identity"]["table_id"], archive);
    assert_ne!(
        other["input_identity"]["snapshot_id"],
        identity["snapshot_id"]
    );
    let authorization = lab.authorization_reads().await;
    let control = lab.authorized_control_reads().await;
    lab.new_requests();

    // The same principal, table name and object path in another workspace.
    let (status, body) = prepare(&router, &foreign.table_id, &lab.reader).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let other_tenant = table_read_rs256_jwt("tenant2", WORKSPACE, READER);
    for token in [&foreign_reader, &other_tenant] {
        let (status, body) = prepare(&router, table, token).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let (status, body) = objects(&router, table, token, &preparation, range(DATA_V0, 4)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    }
    for id in [&archive, &foreign.table_id] {
        let crossed = objects(&router, id, &lab.reader, &preparation, range(DATA_V0, 4)).await;
        assert_denied(
            &crossed,
            StatusCode::CONFLICT,
            "table_read_snapshot_mismatch",
        );
    }
    lab.assert_only(&authorization, "cross-scope requests");

    // All three tables hold `orders-0.parquet`. Only this table's bytes return.
    let expected = lab.object(DATA_V0).await;
    lab.new_requests();
    let (status, body) = objects(
        &router,
        table,
        &lab.reader,
        &preparation,
        range(DATA_V0, expected.len()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(data(&body), expected);
    let reads = unexplained(lab.new_requests(), &control);
    assert_eq!(reads.len(), 1, "{reads:?}");
    assert!(reads[0].key.ends_with(&format!(
        "tenant={TENANT}/workspace={WORKSPACE}/{}",
        lab.object_key(DATA_V0)
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn denied_principal_is_audited_and_reads_no_table_object() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    append_unrelated_principal(&lab.fixture).await;
    let denied = table_read_rs256_jwt(TENANT, WORKSPACE, DENIED);
    let router = lab.router(&[table]);

    let preparation = prepared(&router, table, &lab.reader).await;
    let allowed = objects(&router, table, &lab.reader, &preparation, range(DATA_V0, 4)).await;
    assert_eq!(allowed.0, StatusCode::OK, "{}", allowed.1);
    assert_eq!(data(&allowed.1), b"PAR1");
    let snapshot = preparation["input_identity"]["snapshot_id"]
        .as_str()
        .unwrap();
    let allows = lab.table_read_allows();
    assert_eq!(allows.len(), 2, "one allow each for prepare and range");
    for event in &allows {
        assert_scope(event, READER);
        assert_eq!(event.resource, format!("uc_table_read:{table}:{snapshot}"));
        assert_eq!(event.decision_reason, "allowed");
        assert!(!event.policy_version.is_empty());
    }
    lab.assert_audit_has_no_secret(&[&lab.reader, &denied]);
    let mut evidence = json!({"allow": lab.sink.events()});

    let authorization = lab.authorization_reads().await;
    lab.sink.clear();
    lab.new_requests();
    let refused = prepare(&router, table, &denied).await;
    assert_denied(
        &refused,
        StatusCode::FORBIDDEN,
        "credential_scope_denied:authz_absence_of_allow",
    );
    // A preparation ID is not a bearer capability for another principal.
    let borrowed = objects(&router, table, &denied, &preparation, range(DATA_V0, 4)).await;
    assert_denied(
        &borrowed,
        StatusCode::FORBIDDEN,
        "delta_read_binding_scope_denied",
    );
    lab.assert_only(&authorization, "denied principal");
    let denials = lab.sink.find_by_action(AuditAction::CredVendDeny);
    assert_eq!(denials.len(), 1, "{denials:?}");
    assert_scope(&denials[0], DENIED);
    assert_eq!(denials[0].resource, table);
    assert_eq!(denials[0].decision_reason, NO_GRANT);
    assert!(lab.table_read_allows().is_empty());
    lab.assert_audit_has_no_secret(&[&lab.reader, &denied]);
    evidence["deny"] = json!(lab.sink.events());
    lab.write_evidence("audit.json", &evidence);
}

/// Names of the variables the engine process started with.
fn engine_environment() -> Vec<String> {
    let names = std::fs::read_to_string(variable("ARCO_R2_RANGE_ENGINE_ENV")).unwrap();
    names.lines().map(ToOwned::to_owned).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn delta_rs_and_datafusion_read_the_authorized_version_through_arco_ranges() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.clone();
    let host = LoopbackHost::start(lab.router(&[&table])).await;
    let python = std::ffi::OsString::from(variable("ARCO_DATAFUSION_PROOF_PYTHON"));
    let temp = tempfile::tempdir().unwrap();
    let token = temp.path().join("reader.jwt");
    std::fs::write(&token, &lab.reader).unwrap();
    let read = |version, extra: &'static [(&'static str, &'static str)]| {
        run_external_reader(
            &python,
            &host.base_url,
            &token,
            ORDERS_TABLE,
            version,
            extra,
        )
    };
    lab.new_requests();

    // Ambient storage variables stop the reader before it contacts Arco or starts the engine.
    for extra in [
        &[("AWS_ACCESS_KEY_ID", "ambient-value")],
        &[("AWS_PROFILE", "ambient-value")],
        &[("R2_SECRET_ACCESS_KEY", "ambient-value")],
        &[("CLOUDFLARE_API_TOKEN", "ambient-value")],
    ] {
        let refused = read(0, extra).await;
        let (code, _, _) = parse_error_code(&refused);
        assert_eq!(code, "ambient_storage_credentials_present");
        assert!(refused.stderr.contains(extra[0].0));
        assert!(!refused.stderr.contains("ambient-value"));
    }
    assert_eq!(host.prepare_attempt_count(), 0);
    assert!(!Path::new(&variable("ARCO_R2_RANGE_ENGINE_ENV")).exists());
    assert!(lab.new_requests().is_empty(), "ambient credentials");

    // Commit v1 after v0 is prepared, before the engine reads anything.
    {
        let fixture = Arc::clone(&lab.fixture);
        let (owner, paths, reader) = (lab.owner.clone(), lab.paths.clone(), lab.reader.clone());
        host.on(HookPoint::AfterPrepareOk(1), move || async move {
            commit_orders_v1(&fixture, &owner, &paths, &reader).await;
        })
        .await;
    }
    let output = read(0, &[]).await;
    assert!(output.success, "governed v0 read failed: {}", output.stderr);
    let v0: Value = serde_json::from_str(&output.stdout).unwrap();
    assert_eq!(v0["table_id"], table);
    assert_eq!(v0["delta_version"], 0);
    assert_eq!(v0["renewal_count"], 0);
    let plan = v0["physical_plan"].as_str().unwrap();
    assert!(plan.contains("DeltaScanExec"), "{plan}");
    assert_eq!(
        v0["rows"],
        json!([{"status": "paid", "day": "2026-01-01", "order_count": 2, "total_cents": 800}])
    );
    assert_eq!(v0["log_files_read"], json!([LOG_V0]));
    assert_eq!(v0["scan_files_read"], json!([DATA_V0]));

    // Each range the engine asked Arco for is one conditional range on storage.
    let ranges: Vec<_> = lab
        .new_requests()
        .into_iter()
        .filter(|read| read.operation == "GET" && read.if_match.is_some())
        .collect();
    assert_eq!(v0["range_request_count"], ranges.len());
    for read in &ranges {
        assert_eq!(read.status, Some(206));
        assert!(read.range.is_some());
        assert!(!read.key.ends_with(LOG_V1) && !read.key.ends_with(DATA_V1));
    }
    let log_ranges = ranges.iter().filter(|r| r.key.ends_with(LOG_V0)).count();
    let data_ranges = ranges.iter().filter(|r| r.key.ends_with(DATA_V0)).count();
    assert!(log_ranges > 0 && data_ranges > 0, "{ranges:?}");
    assert_eq!(log_ranges + data_ranges, ranges.len());

    // Every successful Arco call for this snapshot left one allow event.
    let snapshot = v0["input_identity"]["snapshot_id"].as_str().unwrap();
    let resource = format!("uc_table_read:{table}:{snapshot}");
    let allows = lab.table_read_allows();
    assert_eq!(
        allows.iter().filter(|e| e.resource == resource).count(),
        host.prepare_ok_count() + host.objects_ok_count()
    );
    lab.assert_audit_has_no_secret(&[&lab.reader]);

    // The server holds storage credentials. The engine process does not.
    let secret = variable("AWS_SECRET_ACCESS_KEY");
    let names = engine_environment();
    assert!(names.iter().any(|name| name == "PATH"), "{names:?}");
    for name in &names {
        assert!(
            ["PATH", "PWD", "OLDPWD", "SHLVL", "_", "LC_CTYPE"].contains(&name.as_str()),
            "unexpected engine variable {name}"
        );
    }
    for text in [&output.stdout, &output.stderr] {
        assert!(!text.contains(&secret) && !text.contains(&lab.reader));
    }

    // v1 is committed and readable by its own pin. v0 still returns v0.
    let output = read(1, &[]).await;
    assert!(output.success, "governed v1 read failed: {}", output.stderr);
    let v1: Value = serde_json::from_str(&output.stdout).unwrap();
    assert_eq!(
        v1["rows"],
        json!([{"status": "paid", "day": "2026-01-01", "order_count": 3, "total_cents": 1100}])
    );
    let output = read(0, &[]).await;
    assert!(output.success, "second v0 read failed: {}", output.stderr);
    let again: Value = serde_json::from_str(&output.stdout).unwrap();
    assert_eq!(again["input_identity"], v0["input_identity"]);
    assert_eq!(again["rows"], v0["rows"]);
    lab.write_evidence(
        "governed-read.json",
        &json!({
            "read": v0, "log_range_requests": log_ranges, "parquet_range_requests": data_ranges,
            "engine_environment_names": names,
        }),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn replaced_objects_and_paths_outside_the_snapshot_are_denied() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    let (archive, _) = same_name_table_in_archive_schema(&lab).await;
    let router = lab.router(&[table]);
    let preparation = prepared(&router, table, &lab.reader).await;
    let act = |action| objects(&router, table, &lab.reader, &preparation, action);

    // Real objects next to the snapshot: a later commit, an uncommitted file,
    // another table, and a root that shares this table's prefix.
    lab.commit_v1().await;
    let original = lab.object(DATA_V0).await;
    lab.overwrite("stray.parquet", original.clone()).await;
    let sibling = format!("{}-sibling/{DATA_V0}", lab.paths.table_root());
    lab.fixture
        .storage
        .put_raw(&sibling, original.clone(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let control = lab.authorized_control_reads().await;
    lab.new_requests();
    for path in [
        DATA_V1,
        LOG_V1,
        "stray.parquet",
        &format!("../{archive}/{DATA_V0}"),
        &format!("../{table}-sibling/{DATA_V0}"),
        &format!("../{table}/{DATA_V0}"),
        "/orders-0.parquet",
        "./orders-0.parquet",
        "%2e%2e/orders-0.parquet",
        "orders-0",
        "",
    ] {
        for action in [range(path, 1), json!({"action": "head", "path": path})] {
            assert_denied(
                &act(action).await,
                StatusCode::NOT_FOUND,
                "delta_read_object_not_in_snapshot",
            );
        }
    }
    for prefix in [DATA_V1, "stray", "../", "/"] {
        let (status, body) = act(json!({"action": "list", "prefix": prefix})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["objects"], json!([]), "{prefix}");
    }
    let (status, body) = act(json!({"action": "list"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let members: Vec<_> = body["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|object| object["path"].as_str().unwrap())
        .collect();
    assert_eq!(members, [LOG_V0, DATA_V0]);
    lab.assert_only(&control, "paths outside the snapshot");

    // Changed bytes are denied in every profile, whether or not the size changes.
    for path in [DATA_V0, LOG_V0] {
        let original = lab.object(path).await;
        let (status, body) = act(range(path, 4)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(data(&body), original.slice(..4));
        let prepared_etag = lab.etag(path).await;

        let mut longer = original.to_vec();
        longer.push(b'\n');
        for changed in [flipped(&original), longer.into()] {
            lab.overwrite(path, changed).await;
            lab.new_requests();
            assert_denied(&act(range(path, 4)).await, StatusCode::CONFLICT, MISMATCH);
            let reads = unexplained(lab.new_requests(), &control);
            assert_eq!(reads.len(), 1, "{reads:?}");
            assert_eq!(reads[0].if_match.as_ref(), Some(&prepared_etag));
            assert_eq!(reads[0].status, Some(lab.stale_range_status()));
        }
        lab.overwrite(path, flipped(&original)).await;
        assert_denied(
            &prepare(&router, table, &lab.reader).await,
            StatusCode::CONFLICT,
            MISMATCH,
        );

        lab.fixture
            .storage
            .delete(&lab.object_key(path))
            .await
            .unwrap();
        assert_denied(&act(range(path, 4)).await, StatusCode::CONFLICT, MISMATCH);
        lab.overwrite(path, original).await;
    }
}

/// The same number of bytes with the first one changed.
fn flipped(original: &Bytes) -> Bytes {
    let mut changed = original.to_vec();
    changed[0] ^= 1;
    changed.into()
}

/// A preparation binds authorized content, not one upload of it. Without a
/// version ID, a re-upload of identical bytes is content-equivalent and may be
/// served. The provider `ETag` is what identifies the content here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn identical_reupload_is_served_only_as_content_equivalent() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    let router = lab.router(&[table]);
    let preparation = prepared(&router, table, &lab.reader).await;
    let act = |action| objects(&router, table, &lab.reader, &preparation, action);
    for path in [DATA_V0, LOG_V0] {
        let (status, body) = act(json!({"action": "head", "path": path})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let member = body["objects"][0].clone();
        let original = lab.object(path).await;
        let etag = lab.etag(path).await;

        lab.overwrite(path, original.clone()).await;
        assert_eq!(lab.etag(path).await, etag, "equal content, equal ETag");
        let result = act(range(path, original.len())).await;
        if lab.profile == "get-returns-version" {
            // The provider names the new upload, so the stricter identity applies.
            assert_denied(&result, StatusCode::CONFLICT, MISMATCH);
        } else {
            assert_eq!(result.0, StatusCode::OK, "{}", result.1);
            assert_eq!(result.1["object"], member);
            assert_eq!(
                member["sha256"],
                hex::encode(Sha256::digest(data(&result.1))),
                "served bytes must match the prepared digest"
            );
        }

        lab.overwrite(path, flipped(&original)).await;
        assert_denied(&act(range(path, 4)).await, StatusCode::CONFLICT, MISMATCH);
    }
}

/// Full and ranged GETs disagree about the version ID. Preparation succeeds,
/// and then no range can match it. This must stay a denial without bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn version_id_on_only_one_get_kind_denies_every_range() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    let router = lab.router(&[table]);
    let preparation = prepared(&router, table, &lab.reader).await;
    let control = lab.authorized_control_reads().await;
    for path in [DATA_V0, LOG_V0] {
        let etag = lab.etag(path).await;
        lab.new_requests();
        let action = range(path, 4);
        let result = objects(&router, table, &lab.reader, &preparation, action).await;
        assert_denied(&result, StatusCode::CONFLICT, MISMATCH);
        // The object is unchanged and the origin served it. Only the header differs.
        let reads = unexplained(lab.new_requests(), &control);
        assert_eq!(reads.len(), 1, "{reads:?}");
        assert_eq!(reads[0].status, Some(206));
        assert_eq!(reads[0].if_match.as_ref(), Some(&etag));
        assert_eq!(reads[0].etag.as_ref(), Some(&etag));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn object_replaced_while_a_range_is_in_flight_is_denied() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    let router = lab.router(&[table]);
    let preparation = prepared(&router, table, &lab.reader).await;
    let hold = PathBuf::from(variable("ARCO_R2_RANGE_HOLD"));
    for path in [DATA_V0, LOG_V0] {
        let original = lab.object(path).await;
        let prepared_etag = lab.etag(path).await;
        lab.new_requests();

        // The origin has the request but has not selected the object yet.
        std::fs::write(hold.join("armed"), "").unwrap();
        let action = range(path, 4);
        let (result, ()) = tokio::join!(
            objects(&router, table, &lab.reader, &preparation, action),
            async {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while !hold.join("held").exists() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the range must reach the origin");
                lab.overwrite(path, flipped(&original)).await;
                std::fs::write(hold.join("release"), "").unwrap();
            }
        );
        assert_denied(&result, StatusCode::CONFLICT, MISMATCH);

        let key = lab.object_key(path);
        let requests: Vec<_> = lab
            .new_requests()
            .into_iter()
            .filter(|request| request.key.ends_with(&key))
            .collect();
        let order: Vec<_> = requests.iter().map(|r| r.operation.as_str()).collect();
        assert_eq!(order, ["PUT", "GET"], "the write lands before the read");
        let (write, read) = (&requests[0], &requests[1]);
        assert_eq!(read.if_match.as_ref(), Some(&prepared_etag));
        assert_eq!(read.status, Some(lab.stale_range_status()));
        let replacement_etag = write.etag.as_ref().expect("the write returns an ETag");
        assert_ne!(replacement_etag, &prepared_etag);
        if read.status == Some(206) {
            assert_eq!(
                read.etag.as_ref(),
                Some(replacement_etag),
                "the origin served the new object"
            );
        }
        for name in ["held", "release"] {
            std::fs::remove_file(hold.join(name)).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback R2 emulation"]
async fn select_revocation_denies_ranges_and_preparations_until_regrant() {
    let lab = Lab::open().await;
    let table = lab.fixture.table_id.as_str();
    let router = lab.router(&[table]);
    let first = prepared(&router, table, &lab.reader).await;
    let expected = lab.object(DATA_V0).await;
    let full = || range(DATA_V0, expected.len());
    let (status, body) = objects(&router, table, &lab.reader, &first, full()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(data(&body), expected);

    revoke_fixture_select(&lab.fixture, READER).await;
    let authorization = lab.authorization_reads().await;
    lab.sink.clear();
    lab.new_requests();
    for action in [
        full(),
        json!({"action": "head", "path": DATA_V0}),
        json!({"action": "list"}),
    ] {
        let (status, body) = objects(&router, table, &lab.reader, &first, action).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.get("data_base64").is_none() && body.get("objects").is_none());
    }
    let (status, body) = prepare(&router, table, &lab.reader).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    lab.assert_only(&authorization, "revoked SELECT");
    let denials = lab.sink.find_by_action(AuditAction::CredVendDeny);
    assert_eq!(denials.len(), 4, "{denials:?}");
    for event in &denials {
        assert_scope(event, READER);
        assert_eq!(event.resource, table);
        assert_eq!(event.decision_reason, NO_GRANT);
    }
    assert!(lab.table_read_allows().is_empty());
    lab.assert_audit_has_no_secret(&[&lab.reader]);

    governed_catalog_read::append_grant(&lab.fixture.storage, table, READER, "SELECT").await;
    let fresh = prepared(&router, table, &lab.reader).await;
    assert_ne!(fresh["preparation_id"], first["preparation_id"]);
    assert_eq!(fresh["input_identity"], first["input_identity"]);
    let (status, body) = objects(&router, table, &lab.reader, &fresh, full()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(data(&body), expected);
}
