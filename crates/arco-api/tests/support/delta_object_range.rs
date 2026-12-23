use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arco_core::audit::{AuditAction, AuditEmitter, AuditEvent, TestAuditSink};
use arco_core::storage::{ListPage, ObjectMeta};
use arco_storage_object_store::ObjectStoreBackend;
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::routes::table_reads::{DeltaObjectRangeRequest, prepare_delta_range_snapshot};
use arco_uc::{MetastorePermissionSource, UnityCatalogConfig, UnityCatalogState};
use axum::response::IntoResponse as _;
use base64::Engine as _;
use object_store::memory::InMemory;
use tokio::sync::Notify;

use super::*;

// A real adapter over an in-memory object store, with analytical I/O counting
// and hooks on either side of the adapter's conditional GET.
pub struct RangeProbe {
    inner: ObjectStoreBackend,
    reads: AtomicUsize,
    replace_before_get: AtomicBool,
    pause_after_get: AtomicBool,
    bytes_read: Notify,
    release: Notify,
}

impl RangeProbe {
    pub(super) fn read_count(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }

    pub(super) fn reset_reads(&self) {
        self.reads.store(0, Ordering::Relaxed);
    }

    fn count_read(&self, path: &str) {
        if path.contains("/tables/")
            && (path.contains("/_delta_log/") || path.ends_with(".parquet"))
        {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for RangeProbe {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.count_read(path);
        self.inner.get(path).await
    }

    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.count_read(path);
        self.inner
            .get_bounded_for_conditional_range(path, max_bytes)
            .await
    }

    async fn get_range(&self, path: &str, range: std::ops::Range<u64>) -> arco_core::Result<Bytes> {
        self.count_read(path);
        self.inner.get_range(path, range).await
    }

    async fn get_range_if_match(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
        expected: &ObjectMeta,
    ) -> arco_core::Result<Bytes> {
        self.count_read(path);
        if self.replace_before_get.swap(false, Ordering::Relaxed) {
            let mut replacement = self.inner.get(path).await?.to_vec();
            *replacement.first_mut().unwrap() ^= 1;
            self.inner
                .put(path, replacement.into(), WritePrecondition::None)
                .await?;
        }
        let bytes = self.inner.get_range_if_match(path, range, expected).await?;
        if self.pause_after_get.swap(false, Ordering::Relaxed) {
            self.bytes_read.notify_one();
            self.release.notified().await;
        }
        Ok(bytes)
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.count_read(path);
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.count_read(prefix);
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.count_read(prefix);
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Exercise the same binding across success, denials and revocation.
async fn pinned_delta_object_range_preserves_owner_authority_and_exact_bytes() {
    let probe = range_probe();
    let backend: Arc<dyn StorageBackend> = probe.clone();
    let (fixture, router, paths) =
        managed_delta_fixture(backend.clone(), STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    for version in 0..=1 {
        let log = delta_orders_commit(&fixture, &paths, version, &[100], None).await;
        commit_delta(&router, &fixture.table_id, &token, version, &log).await;
    }
    let state = UnityCatalogState::with_config(
        backend.clone(),
        UnityCatalogConfig {
            table_reads_enabled: true,
            table_read_storage_root: Some(STORAGE_ROOT.into()),
            ..UnityCatalogConfig::default()
        },
    )
    .with_permission_source(Arc::new(MetastorePermissionSource::new(backend)));
    let mut ctx = UnityCatalogRequestContext {
        tenant: TENANT.into(),
        workspace: WORKSPACE.into(),
        request_id: "delta-object-range".into(),
        user_id: Some(INTRUDER.into()),
        idempotency_key: None,
    };
    let table_id = paths.table_id();
    probe.reads.store(0, Ordering::Relaxed);
    let denied = prepare_delta_range_snapshot(&state, &ctx, table_id, 0)
        .await
        .err()
        .unwrap();
    assert_eq!(denied.into_response().status(), StatusCode::FORBIDDEN);
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);

    ctx.user_id = Some(READER.into());
    let binding = prepare_delta_range_snapshot(&state, &ctx, table_id, 0)
        .await
        .unwrap();
    let (status, descriptor) = post_json(
        &router,
        &extension_path("table-descriptors", &fixture.table_id),
        &token,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(binding.input_identity(), &descriptor["input_identity"]);
    assert_eq!(binding.objects().count(), 2);

    let payload = json!({
        "table_id": table_id, "delta_version": 0,
        "expected_snapshot_id": binding.input_identity()["snapshot_id"],
        "path": "orders-0.parquet", "start": 1, "end": 4,
    });
    let request: DeltaObjectRangeRequest = serde_json::from_value(payload.clone()).unwrap();
    probe.reads.store(0, Ordering::Relaxed);
    let response = binding.read_range(&state, &ctx, &request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(probe.reads.load(Ordering::Relaxed), 1);
    let body = to_bytes(response.into_body(), 8 * 1024).await.unwrap();
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["input_identity"], *binding.input_identity());
    assert_eq!(reply["object"]["path"], payload["path"]);
    assert_eq!(reply["range"], json!({"start": 1, "end": 4}));
    let object_path = format!("{}/orders-0.parquet", paths.table_root());
    let original = fixture.storage.get_raw(&object_path).await.unwrap();
    let meta = fixture
        .storage
        .head_raw(&object_path)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["object"]["byte_size"], original.len());
    assert_eq!(
        reply["object_version_sha256"],
        hex::encode(Sha256::digest(meta.version.as_bytes()))
    );
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(reply["data_base64"].as_str().unwrap())
            .unwrap(),
        original.slice(1..4),
    );

    probe.reads.store(0, Ordering::Relaxed);
    for (field, value, status) in [
        (
            "expected_snapshot_id",
            json!("0".repeat(64)),
            StatusCode::CONFLICT,
        ),
        ("delta_version", json!(1), StatusCode::CONFLICT),
        ("table_id", json!(Uuid::new_v4()), StatusCode::CONFLICT),
        ("path", json!("orders-1.parquet"), StatusCode::NOT_FOUND),
        ("path", json!("../orders-0.parquet"), StatusCode::NOT_FOUND),
        ("start", json!(4), StatusCode::BAD_REQUEST),
        ("start", json!(5), StatusCode::BAD_REQUEST),
        ("end", json!(original.len() + 1), StatusCode::BAD_REQUEST),
    ] {
        let mut invalid = payload.clone();
        invalid[field] = value;
        let invalid = serde_json::from_value(invalid).unwrap();
        let error = binding
            .read_range(&state, &ctx, &invalid)
            .await
            .unwrap_err();
        assert_eq!(error.into_response().status(), status, "{field}");
    }
    let mut wrong_context = ctx.clone();
    wrong_context.user_id = Some(INTRUDER.into());
    let error = binding
        .read_range(&state, &wrong_context, &request)
        .await
        .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
    wrong_context.user_id.clone_from(&ctx.user_id);
    wrong_context.workspace = "other_workspace".into();
    let error = binding
        .read_range(&state, &wrong_context, &request)
        .await
        .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);

    set_fixture_storage_binding(&fixture, LifecycleState::Deleted).await;
    let error = binding
        .read_range(&state, &ctx, &request)
        .await
        .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);
    set_fixture_storage_binding(&fixture, LifecycleState::Active).await;

    probe.replace_before_get.store(true, Ordering::Relaxed);
    let error = binding
        .read_range(&state, &ctx, &request)
        .await
        .unwrap_err();
    assert_uc_error(
        error.into_response(),
        StatusCode::CONFLICT,
        "CONFLICT",
        Some("delta_read_object_identity_mismatch"),
    )
    .await;
    fixture
        .storage
        .put_raw(&object_path, original, WritePrecondition::None)
        .await
        .unwrap();
    let binding = prepare_delta_range_snapshot(&state, &ctx, table_id, 0)
        .await
        .unwrap();

    probe.pause_after_get.store(true, Ordering::Relaxed);
    let (read, ()) = tokio::join!(binding.read_range(&state, &ctx, &request), async {
        tokio::time::timeout(Duration::from_secs(5), probe.bytes_read.notified())
            .await
            .unwrap();
        revoke_fixture_select(&fixture, READER).await;
        probe.release.notify_one();
    });
    assert_eq!(
        read.unwrap_err().into_response().status(),
        StatusCode::FORBIDDEN
    );
    probe.reads.store(0, Ordering::Relaxed);
    let revoked = binding
        .read_range(&state, &ctx, &request)
        .await
        .unwrap_err();
    assert_eq!(revoked.into_response().status(), StatusCode::FORBIDDEN);
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);
}

pub fn range_probe() -> Arc<RangeProbe> {
    let store = Arc::new(InMemory::new());
    Arc::new(RangeProbe {
        inner: ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
            store.clone(),
            store,
            None,
        ),
        reads: AtomicUsize::new(0),
        replace_before_get: AtomicBool::new(false),
        pause_after_get: AtomicBool::new(false),
        bytes_read: Notify::new(),
        release: Notify::new(),
    })
}

#[tokio::test]
async fn governed_delta_preview_mount_requires_private_profile_opt_in_and_verified_jwt() {
    let table_id = Uuid::new_v4().to_string();
    let path = preview_path(&table_id, "prepare");
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let backend = range_probe();
    let ordinary = production_rs256_config(STORAGE_ROOT);
    let default_profile = preview_config(&[&table_id], &[]);
    let enabled = preview_config(&[&table_id], &[&table_id]);
    let mut disabled = enabled.clone();
    disabled.unity_catalog.table_reads_enabled = false;
    let mut public = enabled.clone();
    public.posture = Posture::Public;
    for config in [ordinary, default_profile, disabled, public] {
        let router = preview_router(backend.clone(), config);
        let (status, _) = post_json(&router, &path, &token, json!({"delta_version": 0})).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    let router = preview_router(backend.clone(), enabled);
    let request = Request::post(&path)
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", READER)
        .body(Body::from(r#"{"delta_version":0}"#))
        .unwrap();
    assert_eq!(
        router.clone().oneshot(request).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    for (body, expected) in [
        (
            r#"{"delta_version":0,"scope":"forged"}"#.into(),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (" ".repeat(1025), StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let request = Request::post(&path)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        assert_eq!(
            router.clone().oneshot(request).await.unwrap().status(),
            expected
        );
    }
    assert_eq!(backend.reads.load(Ordering::Relaxed), 0);
}

#[tokio::test]
#[allow(clippy::indexing_slicing, clippy::too_many_lines)] // One pin across positive reads and later revocation.
async fn governed_delta_preview_serves_pinned_manifest_and_exact_ranges_until_revoked() {
    let probe = range_probe();
    let (fixture, owner, paths) =
        managed_delta_fixture(probe.clone(), STORAGE_ROOT, WORKSPACE).await;
    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let other_reader = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    governed_catalog_read::append_grant(&fixture.storage, &fixture.table_id, INTRUDER, "SELECT")
        .await;
    let log = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&owner, &fixture.table_id, &reader, 0, &log).await;

    let other_table = Uuid::new_v4().to_string();
    let sql_only = Uuid::new_v4().to_string();
    let config = preview_config(
        &[&fixture.table_id, &other_table, &sql_only],
        &[&fixture.table_id, &other_table],
    );
    let router = preview_router(probe.clone(), config.clone());
    let prepare = preview_path(&fixture.table_id, "prepare");
    let objects = preview_path(&fixture.table_id, "objects");
    let (status, prepared) =
        post_json(&router, &prepare, &reader, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::OK, "{prepared}");
    assert_eq!(prepared["expires_in_seconds"], 60);
    assert_eq!(prepared["input_identity"]["table_id"], fixture.table_id);
    assert_eq!(prepared["input_identity"]["delta_version"], 0);
    assert_eq!(prepared["input_identity"]["tenant"], TENANT);
    assert_eq!(prepared["input_identity"]["workspace"], WORKSPACE);
    Uuid::parse_str(prepared["preparation_id"].as_str().unwrap()).unwrap();

    let original = fixture
        .storage
        .get_raw(&format!("{}/orders-0.parquet", paths.table_root()))
        .await
        .unwrap();
    let object = json!({
        "path": "orders-0.parquet",
        "byte_size": original.len(),
        "sha256": hex::encode(Sha256::digest(&original)),
    });
    let request = |action| {
        json!({
            "preparation_id": prepared["preparation_id"],
            "delta_version": 0,
            "expected_snapshot_id": prepared["input_identity"]["snapshot_id"],
            "request": action,
        })
    };
    let list = request(json!({"action": "list"}));
    let head = request(json!({"action": "head", "path": "orders-0.parquet"}));
    let range =
        request(json!({"action": "range", "path": "orders-0.parquet", "start": 1, "end": 4}));

    let log = delta_orders_commit(&fixture, &paths, 1, &[200], None).await;
    commit_delta(&owner, &fixture.table_id, &reader, 1, &log).await;
    probe.reads.store(0, Ordering::Relaxed);
    let (status, manifest) = post_json(&router, &objects, &reader, list.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(manifest["input_identity"], prepared["input_identity"]);
    assert_eq!(manifest["objects"].as_array().unwrap().len(), 2);
    assert_eq!(
        manifest["objects"][0]["path"],
        "_delta_log/00000000000000000000.json"
    );
    assert_eq!(manifest["objects"][1], object);
    for body in [
        &head,
        &request(json!({"action": "list", "prefix": "orders-"})),
    ] {
        let (status, result) = post_json(&router, &objects, &reader, body.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            result,
            json!({"input_identity": prepared["input_identity"], "objects": [object]})
        );
    }
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);

    for (start, end) in [(1, 4), (0, 2)] {
        let body = request(
            json!({"action": "range", "path": "orders-0.parquet", "start": start, "end": end}),
        );
        let (status, result) = post_json(&router, &objects, &reader, body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["object"], object);
        assert_eq!(result["range"], json!({"start": start, "end": end}));
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(result["data_base64"].as_str().unwrap())
                .unwrap(),
            original.slice(start..end)
        );
    }
    assert_eq!(probe.reads.load(Ordering::Relaxed), 2);
    probe.reads.store(0, Ordering::Relaxed);

    let (status, _) = post_json(
        &router,
        &preview_path(&sql_only, "prepare"),
        &reader,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = post_json(&router, &objects, &other_reader, head.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let wrong_scope = table_read_rs256_jwt(TENANT, "other_workspace", READER);
    let (status, _) = post_json(&router, &objects, &wrong_scope, range.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = post_json(
        &router,
        &preview_path(&other_table, "objects"),
        &reader,
        range.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let restarted = preview_router(probe.clone(), config);
    let (status, miss) = post_json(&restarted, &objects, &reader, list.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        miss["error"]["message"],
        "delta_preview_preparation_missing_or_expired"
    );

    for invalid in [
        ("/delta_version", json!(1), StatusCode::CONFLICT),
        (
            "/expected_snapshot_id",
            json!("0".repeat(64)),
            StatusCode::CONFLICT,
        ),
        (
            "/request/path",
            json!("orders-1.parquet"),
            StatusCode::NOT_FOUND,
        ),
        ("/request/end", json!(1), StatusCode::BAD_REQUEST),
        (
            "/request/end",
            json!(original.len() + 1),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/request/end",
            json!(1024 * 1024 + 2),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let mut body = range.clone();
        *body.pointer_mut(invalid.0).unwrap() = invalid.1;
        let (status, _) = post_json(&router, &objects, &reader, body).await;
        assert_eq!(status, invalid.2, "{}", invalid.0);
    }
    let (status, _) = post_json(
        &router,
        &objects,
        &reader,
        request(json!({"action": "head", "path": "orders-1.parquet"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);

    set_fixture_storage_binding(&fixture, LifecycleState::Deleted).await;
    for body in [&list, &head, &range] {
        let (status, _) = post_json(&router, &objects, &reader, body.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    set_fixture_storage_binding(&fixture, LifecycleState::Active).await;
    revoke_fixture_select(&fixture, READER).await;
    for body in [list, head, range] {
        let (status, _) = post_json(&router, &objects, &reader, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn governed_delta_preview_accepts_exactly_one_mib_with_exclusive_end() {
    let probe = range_probe();
    let (fixture, owner, paths) =
        managed_delta_fixture(probe.clone(), STORAGE_ROOT, WORKSPACE).await;
    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let amounts: Vec<i64> = (0..200_000).collect();
    let log = delta_orders_commit(&fixture, &paths, 0, &amounts, None).await;
    commit_delta(&owner, &fixture.table_id, &reader, 0, &log).await;
    let original = fixture
        .storage
        .get_raw(&format!("{}/orders-0.parquet", paths.table_root()))
        .await
        .unwrap();
    let end = 1 + 1024 * 1024;
    // Both bounds fit the object, so only the range cap rejects the second request.
    assert!(end < original.len());

    let config = preview_config(&[&fixture.table_id], &[&fixture.table_id]);
    let router = preview_router(probe.clone(), config);
    let (status, prepared) = post_json(
        &router,
        &preview_path(&fixture.table_id, "prepare"),
        &reader,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prepared}");
    let objects = preview_path(&fixture.table_id, "objects");
    let mut body = json!({
        "preparation_id": prepared["preparation_id"],
        "delta_version": 0,
        "expected_snapshot_id": prepared["input_identity"]["snapshot_id"],
        "request": {"action": "range", "path": "orders-0.parquet", "start": 1, "end": end},
    });

    probe.reads.store(0, Ordering::Relaxed);
    let (status, result) = post_json(&router, &objects, &reader, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["range"], json!({"start": 1, "end": end}));
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(result["data_base64"].as_str().unwrap())
            .unwrap(),
        original.slice(1..end)
    );
    assert_eq!(probe.reads.load(Ordering::Relaxed), 1);

    body["request"]["end"] = json!(end + 1);
    let (status, result) = post_json(&router, &objects, &reader, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(result["error"]["message"], "delta_read_invalid_range");
    assert_eq!(probe.reads.load(Ordering::Relaxed), 1);
}

pub fn preview_config(tables: &[&str], preview: &[&str]) -> Config {
    let mut config = production_rs256_config(STORAGE_ROOT);
    config.governed_catalog_read = Some(
        serde_json::from_value(json!({
            "tenant_id": TENANT,
            "workspace_id": WORKSPACE,
            "table_ids": tables,
            "delta_preview_table_ids": preview,
        }))
        .unwrap(),
    );
    config
}

pub fn preview_router(backend: Arc<RangeProbe>, config: Config) -> Router {
    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router()
}

fn audited_preview_router(
    backend: Arc<RangeProbe>,
    config: Config,
) -> (Router, Arc<TestAuditSink>) {
    let sink = Arc::new(TestAuditSink::new());
    let router = ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .audit_emitter(Arc::new(AuditEmitter::with_test_sink(Arc::clone(&sink))))
        .build()
        .test_router();
    (router, sink)
}

fn preview_path(table_id: &str, operation: &str) -> String {
    format!("/api/2.1/unity-catalog/extensions/delta-preview/{table_id}/{operation}")
}

fn preview_decisions(sink: &TestAuditSink) -> Vec<AuditEvent> {
    sink.events()
        .into_iter()
        .filter(|event| {
            event.action != AuditAction::AuthAllow || event.decision_reason != "jwt_valid"
        })
        .collect()
}

fn only_preview_decision(sink: &TestAuditSink) -> AuditEvent {
    let mut events = preview_decisions(sink);
    assert_eq!(events.len(), 1);
    events.pop().unwrap()
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Compare binding rejections with the existing decisions on the same preparation.
async fn governed_delta_preview_audits_borrowed_preparations_once() {
    let probe = range_probe();
    let (fixture, owner, paths) =
        managed_delta_fixture(probe.clone(), STORAGE_ROOT, WORKSPACE).await;
    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&owner, &fixture.table_id, &reader, 0, &log).await;
    let other_table = Uuid::new_v4().to_string();
    let ids = [fixture.table_id.as_str(), other_table.as_str()];
    let (router, sink) = audited_preview_router(probe.clone(), preview_config(&ids, &ids));
    let prepare = preview_path(&fixture.table_id, "prepare");
    let (status, prepared) =
        post_json(&router, &prepare, &reader, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::OK);
    let preparation_id = prepared["preparation_id"].as_str().unwrap();
    let snapshot_id = prepared["input_identity"]["snapshot_id"].as_str().unwrap();
    let owner_actor = format!("user:{}", hex::encode(Sha256::digest(READER)));
    let signed_url = "https://example.test/private.parquet?signature=fixture";
    let request = json!({
        "preparation_id": preparation_id,
        "expected_snapshot_id": snapshot_id,
        "delta_version": 0,
        "request": {"action": "range", "path": signed_url, "start": 1, "end": 4},
    });

    probe.reset_reads();
    for (tenant, workspace, principal, table, status, code, message) in [
        (
            TENANT,
            WORKSPACE,
            INTRUDER,
            fixture.table_id.as_str(),
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "delta_read_binding_scope_denied",
        ),
        (
            "other-tenant",
            WORKSPACE,
            READER,
            fixture.table_id.as_str(),
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "governed_catalog_access_denied",
        ),
        (
            TENANT,
            "other-workspace",
            READER,
            fixture.table_id.as_str(),
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "governed_catalog_access_denied",
        ),
        (
            TENANT,
            WORKSPACE,
            READER,
            other_table.as_str(),
            StatusCode::CONFLICT,
            "CONFLICT",
            "table_read_snapshot_mismatch",
        ),
    ] {
        sink.clear();
        let token = table_read_rs256_jwt(tenant, workspace, principal);
        let objects = preview_path(table, "objects");
        let expected = json!({"error": {"error_code": code, "message": message}});
        assert_eq!(
            post_json(&router, &objects, &token, request.clone()).await,
            (status, expected.clone())
        );
        let event = only_preview_decision(&sink);
        assert_eq!(event.action, AuditAction::AuthDeny);
        assert_eq!(
            event.actor,
            format!("user:{}", hex::encode(Sha256::digest(principal)))
        );
        assert_eq!(event.tenant_id.as_deref(), Some(tenant));
        assert_eq!(event.workspace_id.as_deref(), Some(workspace));
        assert_eq!(
            event.decision_reason,
            "delta_read_preparation_binding_denied"
        );
        let admitted_scope = tenant == TENANT && workspace == WORKSPACE;
        if admitted_scope {
            assert_eq!(event.resource, format!("uc_table_read:{table}"));
        } else {
            assert_eq!(event.resource, "uc_table_read");
        }
        let serialized = serde_json::to_string(&event).unwrap();
        for private in [
            READER,
            preparation_id,
            snapshot_id,
            signed_url,
            token.as_str(),
        ] {
            assert!(!serialized.contains(private));
        }
        for (belongs_to_other_scope, private) in [
            (tenant != TENANT, TENANT),
            (workspace != WORKSPACE, WORKSPACE),
            (principal != READER, owner_actor.as_str()),
        ] {
            if belongs_to_other_scope {
                assert!(!serialized.contains(private));
            }
        }

        sink.clear();
        let mut unknown = request.clone();
        unknown["preparation_id"] = json!(Uuid::new_v4());
        let miss = post_json(&router, &objects, &token, unknown).await;
        if admitted_scope {
            assert_eq!(
                miss,
                (
                    StatusCode::CONFLICT,
                    json!({"error": {"error_code": "CONFLICT", "message": "delta_preview_preparation_missing_or_expired"}})
                )
            );
        } else {
            assert_eq!(miss, (status, expected));
        }
        assert!(preview_decisions(&sink).is_empty());
        assert_eq!(probe.read_count(), 0);
    }

    let (status, _) = post_json(&router, &prepare, &intruder, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        only_preview_decision(&sink).action,
        AuditAction::CredVendDeny
    );
    assert_eq!(probe.read_count(), 0);

    let objects = preview_path(&fixture.table_id, "objects");
    let mut request = request;
    request["request"]["path"] = json!("orders-0.parquet");
    sink.clear();
    let (status, _) = post_json(&router, &objects, &reader, request.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let event = only_preview_decision(&sink);
    assert_eq!(event.action, AuditAction::AuthAllow);
    assert_eq!(event.actor, owner_actor);
    assert_eq!(
        event.resource,
        format!("uc_table_read:{}:{snapshot_id}", fixture.table_id)
    );
    assert_eq!(event.decision_reason, "allowed");
    assert_eq!(probe.read_count(), 1);

    revoke_fixture_select(&fixture, READER).await;
    sink.clear();
    probe.reset_reads();
    let (status, _) = post_json(&router, &objects, &reader, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        only_preview_decision(&sink).action,
        AuditAction::CredVendDeny
    );
    assert_eq!(probe.read_count(), 0);
}

#[tokio::test]
#[allow(clippy::indexing_slicing)]
async fn governed_delta_preview_expires_preparations_and_bounds_admission() {
    let probe = range_probe();
    let (fixture, owner, paths) =
        managed_delta_fixture(probe.clone(), STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&owner, &fixture.table_id, &token, 0, &log).await;
    let ids = [fixture.table_id.as_str()];
    let (router, sink) = audited_preview_router(probe.clone(), preview_config(&ids, &ids));
    let prepare = preview_path(&fixture.table_id, "prepare");
    let objects = preview_path(&fixture.table_id, "objects");
    let body = json!({"delta_version": 0});

    tokio::time::pause();
    let (status, prepared) = post_json(&router, &prepare, &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    for _ in 1..8 {
        let (status, _) = post_json(&router, &prepare, &token, body.clone()).await;
        assert_eq!(status, StatusCode::OK);
    }
    probe.reads.store(0, Ordering::Relaxed);
    let (status, _) = post_json(&router, &prepare, &token, body.clone()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let old_request = json!({
        "preparation_id": prepared["preparation_id"],
        "delta_version": 0,
        "expected_snapshot_id": prepared["input_identity"]["snapshot_id"],
        "request": {"action": "list"},
    });
    tokio::time::advance(Duration::from_mins(1)).await;
    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    let miss = (
        StatusCode::CONFLICT,
        json!({"error": {"error_code": "CONFLICT", "message": "delta_preview_preparation_missing_or_expired"}}),
    );
    sink.clear();
    assert_eq!(
        post_json(&router, &objects, &intruder, old_request.clone()).await,
        miss
    );
    assert!(preview_decisions(&sink).is_empty());
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);

    let (status, replacement) = post_json(&router, &prepare, &token, body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replacement["input_identity"], prepared["input_identity"]);
    assert_ne!(replacement["preparation_id"], prepared["preparation_id"]);
    probe.reads.store(0, Ordering::Relaxed);
    sink.clear();
    assert_eq!(
        post_json(&router, &objects, &intruder, old_request).await,
        miss
    );
    assert!(preview_decisions(&sink).is_empty());
    assert_eq!(probe.reads.load(Ordering::Relaxed), 0);
}
