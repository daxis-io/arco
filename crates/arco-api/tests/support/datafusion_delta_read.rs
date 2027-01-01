//! Loopback integration proofs for the external `DataFusion` governed Delta reader.
//!
//! Exercises the real production `ServerBuilder` + `governed_catalog_read_router`
//! (RS256 JWT middleware, `MetastorePermissionSource`, `PublishedStorageGovernanceCache`,
//! and #690 `delta-preview` prepare/objects endpoints) against the external Python
//! reader in `scripts/governed_delta_datafusion_read.py` and exercises its
//! credential environment guard.

#![allow(
    clippy::indexing_slicing,
    clippy::too_many_lines,
    reason = "integration tests assert concrete JSON wire shapes and multi-step loopback flows"
)]

use std::ffi::{OsStr, OsString};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::extract::State;
use axum::http::Method;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock};

use super::delta_object_range::{RangeProbe, preview_config, preview_router, range_probe};
use super::*;

pub const ORDERS_TABLE: &str = "default.analytics.orders";
const DECOY_TABLE: &str = "archive.analytics.orders";
const ORDERS_SQL: &str = "SELECT status, CAST(day AS VARCHAR) AS day, COUNT(*) AS order_count, \
    SUM(amount_cents) AS total_cents FROM orders WHERE status = 'paid' GROUP BY status, day \
    ORDER BY day";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum HookPoint {
    AfterPrepareOk(usize),
    AfterObjectsOk(usize),
}

type HookAction = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

struct ScheduledHook {
    when: HookPoint,
    action: HookAction,
}

struct LoopbackState {
    router: RwLock<Router>,
    prepare_attempts: AtomicUsize,
    prepare_ok: AtomicUsize,
    objects_ok: AtomicUsize,
    hooks: Mutex<Vec<ScheduledHook>>,
}

pub struct LoopbackHost {
    pub base_url: String,
    state: Arc<LoopbackState>,
    server: tokio::task::JoinHandle<()>,
}

impl LoopbackHost {
    pub async fn start(router: Router) -> Self {
        let state = Arc::new(LoopbackState {
            router: RwLock::new(router),
            prepare_attempts: AtomicUsize::new(0),
            prepare_ok: AtomicUsize::new(0),
            objects_ok: AtomicUsize::new(0),
            hooks: Mutex::new(Vec::new()),
        });
        let app = Router::new()
            .fallback(dispatch)
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            base_url: format!("http://{addr}"),
            state,
            server,
        }
    }

    pub async fn on<F, Fut>(&self, when: HookPoint, action: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.state.hooks.lock().await.push(ScheduledHook {
            when,
            action: Box::new(move || Box::pin(action())),
        });
    }

    pub fn prepare_ok_count(&self) -> usize {
        self.state.prepare_ok.load(Ordering::SeqCst)
    }

    pub fn prepare_attempt_count(&self) -> usize {
        self.state.prepare_attempts.load(Ordering::SeqCst)
    }

    pub fn objects_ok_count(&self) -> usize {
        self.state.objects_ok.load(Ordering::SeqCst)
    }

    fn reset_counts(&self) {
        self.state.prepare_attempts.store(0, Ordering::SeqCst);
        self.state.prepare_ok.store(0, Ordering::SeqCst);
        self.state.objects_ok.store(0, Ordering::SeqCst);
    }

    async fn replace_router(&self, router: Router) {
        *self.state.router.write().await = router;
    }
}

impl Drop for LoopbackHost {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn dispatch(State(state): State<Arc<LoopbackState>>, req: Request<Body>) -> Response {
    let is_post = *req.method() == Method::POST;
    let path = req.uri().path().to_owned();
    let is_prepare = is_post && path.ends_with("/prepare");
    if is_prepare {
        state.prepare_attempts.fetch_add(1, Ordering::SeqCst);
    }
    let router = state.router.read().await.clone();
    let response = router.oneshot(req).await.unwrap();
    if is_post && response.status() == StatusCode::OK {
        let point = if is_prepare {
            let count = state.prepare_ok.fetch_add(1, Ordering::SeqCst) + 1;
            Some(HookPoint::AfterPrepareOk(count))
        } else if path.ends_with("/objects") {
            let count = state.objects_ok.fetch_add(1, Ordering::SeqCst) + 1;
            Some(HookPoint::AfterObjectsOk(count))
        } else {
            None
        };
        if let Some(point) = point {
            let matched = {
                let mut hooks = state.hooks.lock().await;
                let mut matched = Vec::new();
                let mut idx = 0;
                while idx < hooks.len() {
                    if hooks[idx].when == point {
                        matched.push(hooks.remove(idx));
                    } else {
                        idx += 1;
                    }
                }
                drop(hooks);
                matched
            };
            for hook in matched {
                (hook.action)().await;
            }
        }
    }
    response
}

fn reader_script_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/governed_delta_datafusion_read.py")
        .canonicalize()
        .expect("scripts/governed_delta_datafusion_read.py must exist")
}

pub struct ExternalOutput {
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
}

pub async fn run_external_reader(
    python: &OsStr,
    base_url: &str,
    token_file: &Path,
    full_name: &str,
    delta_version: i64,
    extra_env: &[(&str, &str)],
) -> ExternalOutput {
    let mut cmd = Command::new(python);
    cmd.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        cmd.env("PATH", path);
    }
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    cmd.arg("-B").arg(reader_script_path());
    if let Some(provider) = std::env::var_os("ARCO_DATAFUSION_PROOF_PROVIDER") {
        // Avoid splitting the engine's small fixture reads into extra HTTP requests.
        cmd.arg("--provider-bin")
            .arg(provider)
            .args(["--chunk-bytes", "4096"]);
    } else {
        cmd.args(["--transport-only", "--chunk-bytes", "256"]);
    }
    let output = cmd
        .arg("--base-url")
        .arg(base_url)
        .arg("--table")
        .arg(full_name)
        .arg("--delta-version")
        .arg(delta_version.to_string())
        .arg("--token-file")
        .arg(token_file)
        .arg("--sql")
        .arg(ORDERS_SQL)
        .arg("--expected-tenant")
        .arg(TENANT)
        .arg("--expected-workspace")
        .arg(WORKSPACE)
        .output()
        .await
        .expect("spawn external DataFusion reader");
    ExternalOutput {
        success: output.status.success(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

pub fn parse_error_code(output: &ExternalOutput) -> (String, Option<u64>, Option<String>) {
    assert!(
        !output.success,
        "expected external reader failure, got success: {}",
        output.stdout
    );
    assert!(output.stdout.is_empty(), "failed read emitted query output");
    let parsed_result: Result<Value, _> = serde_json::from_str(&output.stderr);
    assert!(
        parsed_result.is_ok(),
        "expected JSON error on stderr, got {:?}",
        output.stderr
    );
    let parsed = parsed_result.unwrap();
    let code = parsed["error"]["code"].as_str().unwrap().to_owned();
    let http_status = parsed["error"]["http_status"].as_u64();
    let owner_message = parsed["error"]["owner_message"]
        .as_str()
        .map(ToOwned::to_owned);
    (code, http_status, owner_message)
}

async fn seed_orders_v0(
    probe: &Arc<RangeProbe>,
) -> (Arc<TableReadFixture>, Router, DeltaPaths, Config, String) {
    let (fixture, owner, paths) =
        managed_delta_fixture(probe.clone(), STORAGE_ROOT, WORKSPACE).await;
    let reader_jwt = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[1_000, -200], None).await;
    commit_delta(&owner, &fixture.table_id, &reader_jwt, 0, &log).await;
    let ids = [fixture.table_id.as_str()];
    let config = preview_config(&ids, &ids);
    (Arc::new(fixture), owner, paths, config, reader_jwt)
}

#[tokio::test]
async fn external_datafusion_guard_and_revocation_flows_fail_closed_over_loopback_http() {
    let python = std::env::var_os("ARCO_DATAFUSION_PROOF_PYTHON")
        .unwrap_or_else(|| OsString::from("python3"));
    let temp = tempfile::tempdir().unwrap();
    let reader_token = temp.path().join("reader.jwt");
    let intruder_token = temp.path().join("intruder.jwt");
    let reader_jwt = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let intruder_jwt = table_read_rs256_jwt(TENANT, WORKSPACE, "user_unrelated");
    std::fs::write(&reader_token, format!("{reader_jwt}\n")).unwrap();
    std::fs::write(&intruder_token, format!("{intruder_jwt}\n")).unwrap();

    // Credential environment guard, cross-principal denial, renewal limit and binding revocation.
    {
        let probe = range_probe();
        let (fixture, _owner, _paths, config, _jwt) = seed_orders_v0(&probe).await;
        append_unrelated_principal(&fixture).await;
        let host = LoopbackHost::start(preview_router(Arc::clone(&probe), config.clone())).await;

        probe.reset_reads();
        let ambient = run_external_reader(
            &python,
            &host.base_url,
            &reader_token,
            ORDERS_TABLE,
            0,
            &[("AWS_ACCESS_KEY_ID", "forbidden-ambient-key")],
        )
        .await;
        let (code, _, _) = parse_error_code(&ambient);
        assert_eq!(code, "ambient_storage_credentials_present");
        assert_eq!(host.prepare_ok_count(), 0);
        assert_eq!(host.objects_ok_count(), 0);
        assert_eq!(probe.read_count(), 0);

        let denied_discovery = run_external_reader(
            &python,
            &host.base_url,
            &intruder_token,
            ORDERS_TABLE,
            0,
            &[],
        )
        .await;
        let (code, _, _) = parse_error_code(&denied_discovery);
        assert_eq!(code, "table_not_visible");
        assert_eq!(host.prepare_attempt_count(), 0);
        assert_eq!(probe.read_count(), 0);

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let preview = format!(
            "{}/api/2.1/unity-catalog/extensions/delta-preview/{}",
            host.base_url, fixture.table_id
        );
        let post = |operation: &str, jwt: &str, body: &Value| {
            client
                .post(format!("{preview}/{operation}"))
                .bearer_auth(jwt)
                .json(body)
                .send()
        };
        let prepare = json!({"delta_version": 0});
        let response = post("prepare", &reader_jwt, &prepare).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let prepared: Value = response.json().await.unwrap();
        let objects = json!({
            "preparation_id": prepared["preparation_id"],
            "delta_version": 0,
            "expected_snapshot_id": prepared["input_identity"]["snapshot_id"],
            "request": {"action": "range", "path": "orders-0.parquet", "start": 0, "end": 4},
        });
        let response = post("objects", &reader_jwt, &objects).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let disclosed: Value = response.json().await.unwrap();
        assert_eq!(disclosed["data_base64"], "UEFSMQ==");

        // Prepare requires SELECT. Objects also binds a live preparation to its JWT principal.
        for (operation, body, message) in [
            (
                "prepare",
                &prepare,
                "credential_scope_denied:authz_absence_of_allow",
            ),
            ("objects", &objects, "delta_read_binding_scope_denied"),
        ] {
            probe.reset_reads();
            let response = post(operation, &intruder_jwt, body).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{operation}");
            let error: Value = response.json().await.unwrap();
            assert_eq!(error["error"]["error_code"], "FORBIDDEN", "{error}");
            assert_eq!(error["error"]["message"], message, "{error}");
            assert_eq!(probe.read_count(), 0, "{operation}");
        }
        host.reset_counts();

        // Lose the router-local preparation twice mid-transfer and renew only once.
        {
            let state = Arc::clone(&host.state);
            let probe_1 = Arc::clone(&probe);
            let config_1 = config.clone();
            host.on(HookPoint::AfterObjectsOk(2), move || async move {
                *state.router.write().await = preview_router(probe_1, config_1);
            })
            .await;
            let state = Arc::clone(&host.state);
            let probe_2 = Arc::clone(&probe);
            let config_2 = config.clone();
            host.on(HookPoint::AfterObjectsOk(3), move || async move {
                *state.router.write().await = preview_router(probe_2, config_2);
            })
            .await;
        }
        let second_expiry =
            run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
        let (code, status, owner_message) = parse_error_code(&second_expiry);
        assert_eq!(code, "renewal_limit_exceeded");
        assert_eq!(status, Some(409));
        assert_eq!(
            owner_message.as_deref(),
            Some("delta_preview_preparation_missing_or_expired")
        );
        assert_eq!(host.prepare_ok_count(), 2);

        // Storage-binding revocation before remaining disclosure denies closed with zero reads.
        host.reset_counts();
        host.replace_router(preview_router(Arc::clone(&probe), config))
            .await;
        {
            let storage_fixture = Arc::clone(&fixture);
            let probe_ref = Arc::clone(&probe);
            host.on(HookPoint::AfterObjectsOk(2), move || async move {
                set_fixture_storage_binding(&storage_fixture, LifecycleState::Deleted).await;
                probe_ref.reset_reads();
            })
            .await;
        }
        let revoked_binding =
            run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
        let (code, status, _) = parse_error_code(&revoked_binding);
        assert_eq!(code, "authorization_denied");
        assert_eq!(status, Some(403));
        assert_eq!(host.prepare_attempt_count(), 1);
        assert_eq!(host.prepare_ok_count(), 1);
        assert_eq!(probe.read_count(), 0);
    }

    // 5. SELECT revocation before remaining disclosure denies closed without renewing.
    {
        let probe = range_probe();
        let (fixture, _owner, _paths, config, _jwt) = seed_orders_v0(&probe).await;
        let host = LoopbackHost::start(preview_router(Arc::clone(&probe), config)).await;
        {
            let select_fixture = Arc::clone(&fixture);
            let probe_ref = Arc::clone(&probe);
            host.on(HookPoint::AfterObjectsOk(2), move || async move {
                revoke_fixture_select(&select_fixture, READER).await;
                probe_ref.reset_reads();
            })
            .await;
        }
        let revoked_select =
            run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
        let (code, status, _) = parse_error_code(&revoked_select);
        assert_eq!(code, "authorization_denied");
        assert_eq!(status, Some(403));
        assert_eq!(host.prepare_attempt_count(), 1);
        assert_eq!(host.prepare_ok_count(), 1);
        assert_eq!(probe.read_count(), 0);
    }

    // 6. SELECT revocation before renewal denies closed on the single renewal attempt.
    {
        let probe = range_probe();
        let (fixture, _owner, _paths, config, _jwt) = seed_orders_v0(&probe).await;
        let host = LoopbackHost::start(preview_router(Arc::clone(&probe), config.clone())).await;
        {
            let select_fixture = Arc::clone(&fixture);
            let state = Arc::clone(&host.state);
            let probe_ref = Arc::clone(&probe);
            host.on(HookPoint::AfterObjectsOk(2), move || async move {
                revoke_fixture_select(&select_fixture, READER).await;
                *state.router.write().await = preview_router(Arc::clone(&probe_ref), config);
                probe_ref.reset_reads();
            })
            .await;
        }
        let revoked_renewal =
            run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
        let (code, status, _) = parse_error_code(&revoked_renewal);
        assert_eq!(code, "authorization_denied");
        assert_eq!(status, Some(403));
        assert_eq!(host.prepare_attempt_count(), 2);
        assert_eq!(host.prepare_ok_count(), 1);
        assert_eq!(probe.read_count(), 0);
    }

    // 7. Identity change on renewal (real catalog rename keeps table_id + delta_version=0
    //    but changes table_fingerprint + snapshot_id) is rejected closed.
    {
        let probe = range_probe();
        let (fixture, _owner, _paths, config, _jwt) = seed_orders_v0(&probe).await;
        let host = LoopbackHost::start(preview_router(Arc::clone(&probe), config.clone())).await;
        {
            let storage = fixture.storage.clone();
            let state = Arc::clone(&host.state);
            let probe_ref = Arc::clone(&probe);
            host.on(HookPoint::AfterObjectsOk(2), move || async move {
                let writer = CatalogWriter::new(storage.clone())
                    .with_sync_compactor(Arc::new(Tier1Compactor::new(storage)));
                writer
                    .rename_table(
                        "analytics",
                        "orders",
                        "analytics",
                        "paid_orders",
                        WriteOptions::default(),
                    )
                    .await
                    .unwrap();
                *state.router.write().await = preview_router(probe_ref, config);
            })
            .await;
        }
        let changed_identity =
            run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
        let (code, _, _) = parse_error_code(&changed_identity);
        assert_eq!(code, "identity_changed_on_renewal");
        assert_eq!(host.prepare_ok_count(), 2);
        assert_eq!(host.objects_ok_count(), 2);
    }
}

#[tokio::test]
#[ignore = "requires ARCO_DATAFUSION_PROOF_PROVIDER built from the standalone proof crate"]
async fn external_datafusion_reads_pinned_delta_and_resumes_over_loopback_http() {
    assert!(
        std::env::var_os("ARCO_DATAFUSION_PROOF_PROVIDER").is_some(),
        "ARCO_DATAFUSION_PROOF_PROVIDER must point at the Rust provider reader"
    );
    let python = std::env::var_os("ARCO_DATAFUSION_PROOF_PYTHON")
        .unwrap_or_else(|| OsString::from("python3"));
    let probe = range_probe();
    let (fixture, owner, paths, _, reader_jwt) = seed_orders_v0(&probe).await;
    let storage = &fixture.storage;
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    writer
        .create_catalog("archive", None, WriteOptions::default())
        .await
        .unwrap();
    writer
        .create_schema("archive", "analytics", None, WriteOptions::default())
        .await
        .unwrap();
    let fields = [
        ("day", "date"),
        ("amount_cents", "long"),
        ("status", "string"),
    ];
    let decoy = writer
        .register_table_in_schema(
            "archive",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "orders".into(),
                format: Some("delta".into()),
                table_type: Some("MANAGED".into()),
                columns: fields
                    .iter()
                    .enumerate()
                    .map(|(ordinal, &(name, data_type))| ColumnDefinition {
                        name: name.into(),
                        data_type: data_type.into(),
                        is_nullable: false,
                        ordinal: i32::try_from(ordinal).unwrap(),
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
    assert_ne!(fixture.table_id, decoy.id);
    arco_test_utils::seed_schema_usage(storage, "archive", "analytics", READER).await;
    for privilege in ["SELECT", "MODIFY"] {
        governed_catalog_read::append_grant(storage, &decoy.id, READER, privilege).await;
    }
    let decoy_paths = DeltaPaths::legacy(Uuid::parse_str(&decoy.id).unwrap());
    let log = delta_fixture_commit(
        storage,
        &decoy_paths,
        0,
        orders_parquet(&[42]),
        &fields,
        None,
    )
    .await;
    commit_delta(&owner, &decoy.id, &reader_jwt, 0, &log).await;
    let ids = [fixture.table_id.as_str(), decoy.id.as_str()];
    let mut config = preview_config(&ids, &ids);
    // The fixture runs several provider scans back to back against one tenant.
    config.rate_limit.burst_size = 256;

    let temp = tempfile::tempdir().unwrap();
    let reader_token = temp.path().join("reader.jwt");
    std::fs::write(&reader_token, format!("{reader_jwt}\n")).unwrap();

    let host = LoopbackHost::start(preview_router(Arc::clone(&probe), config.clone())).await;

    // 1. Pin stability across a later Delta commit:
    //    Commit v1 (+300 cents) right after v0 prepare completes, while the external reader
    //    still has to list and range-fetch v0 and query it in DataFusion.
    {
        let commit_fixture = Arc::clone(&fixture);
        let commit_owner = owner.clone();
        let commit_paths = paths.clone();
        let commit_jwt = reader_jwt.clone();
        host.on(HookPoint::AfterPrepareOk(1), move || async move {
            let log = delta_orders_commit(&commit_fixture, &commit_paths, 1, &[300], None).await;
            commit_delta(
                &commit_owner,
                &commit_fixture.table_id,
                &commit_jwt,
                1,
                &log,
            )
            .await;
        })
        .await;
    }
    let v0_out =
        run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
    assert!(
        v0_out.success,
        "external DataFusion v0 read failed: {}",
        v0_out.stderr
    );
    let v0: Value = serde_json::from_str(&v0_out.stdout).unwrap();
    assert_eq!(v0["full_name"], ORDERS_TABLE);
    assert_eq!(v0["table_id"], fixture.table_id);
    assert_eq!(v0["delta_version"], 0);
    assert_eq!(v0["renewal_count"], 0);
    assert!(
        v0["physical_plan"]
            .as_str()
            .unwrap()
            .contains("DeltaScanExec")
    );
    assert_eq!(
        v0["log_files_read"],
        json!(["_delta_log/00000000000000000000.json"])
    );
    assert_eq!(v0["scan_files_read"], json!(["orders-0.parquet"]));
    assert_eq!(
        v0["rows"],
        json!([{"status": "paid", "day": "2026-01-01", "order_count": 2, "total_cents": 800}])
    );
    assert!(v0["range_request_count"].as_u64().unwrap() >= 4);

    // 2. Explicit read of v1 observes both committed files and cumulative rows.
    let v1_out =
        run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 1, &[]).await;
    assert!(
        v1_out.success,
        "external DataFusion v1 read failed: {}",
        v1_out.stderr
    );
    let v1: Value = serde_json::from_str(&v1_out.stdout).unwrap();
    assert_eq!(v1["delta_version"], 1);
    assert_eq!(v1["renewal_count"], 0);
    assert_eq!(
        v1["log_files_read"],
        json!([
            "_delta_log/00000000000000000000.json",
            "_delta_log/00000000000000000001.json"
        ])
    );
    assert_eq!(
        v1["scan_files_read"],
        json!(["orders-0.parquet", "orders-1.parquet"])
    );
    assert_eq!(
        v1["rows"],
        json!([{"status": "paid", "day": "2026-01-01", "order_count": 3, "total_cents": 1100}])
    );

    // Discovery returns table_id, name and format scoped by the requested catalog and schema.
    // Both catalogs have analytics.orders. The same reader can resolve and query the decoy.
    let decoy_out =
        run_external_reader(&python, &host.base_url, &reader_token, DECOY_TABLE, 0, &[]).await;
    assert!(
        decoy_out.success,
        "external DataFusion decoy read failed: {}",
        decoy_out.stderr
    );
    let decoy_read: Value = serde_json::from_str(&decoy_out.stdout).unwrap();
    assert_eq!(decoy_read["full_name"], DECOY_TABLE);
    assert_eq!(decoy_read["table_id"], decoy.id);
    assert_eq!(
        decoy_read["rows"],
        json!([{"status": "paid", "day": "2026-01-01", "order_count": 1, "total_cents": 42}])
    );
    let wrong_schema = run_external_reader(
        &python,
        &host.base_url,
        &reader_token,
        "archive.other.orders",
        0,
        &[],
    )
    .await;
    let (code, _, _) = parse_error_code(&wrong_schema);
    assert_eq!(code, "table_not_visible");

    // 3. Resume after losing the router-local preparation with the same identity and v0 rows.
    host.reset_counts();
    host.replace_router(preview_router(Arc::clone(&probe), config.clone()))
        .await;
    {
        let state = Arc::clone(&host.state);
        let probe_ref = Arc::clone(&probe);
        host.on(HookPoint::AfterObjectsOk(2), move || async move {
            *state.router.write().await = preview_router(probe_ref, config);
        })
        .await;
    }
    let resumed_out =
        run_external_reader(&python, &host.base_url, &reader_token, ORDERS_TABLE, 0, &[]).await;
    assert!(
        resumed_out.success,
        "external DataFusion same-pin resume failed: {}",
        resumed_out.stderr
    );
    let resumed: Value = serde_json::from_str(&resumed_out.stdout).unwrap();
    assert_eq!(resumed["delta_version"], 0);
    assert_eq!(resumed["renewal_count"], 1);
    assert_eq!(resumed["input_identity"], v0["input_identity"]);
    assert_eq!(resumed["preparation_ids"].as_array().unwrap().len(), 2);
    assert_ne!(resumed["preparation_ids"][0], resumed["preparation_ids"][1]);
    assert_eq!(resumed["rows"], v0["rows"]);
    assert_eq!(resumed["scan_files_read"], v0["scan_files_read"]);
    assert_eq!(resumed["row_digest_sha256"], v0["row_digest_sha256"]);
    assert_eq!(host.prepare_ok_count(), 2);
}
