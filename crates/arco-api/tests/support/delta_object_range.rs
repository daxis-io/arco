use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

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
struct RangeProbe {
    inner: ObjectStoreBackend,
    reads: AtomicUsize,
    replace_before_get: AtomicBool,
    pause_after_get: AtomicBool,
    bytes_read: Notify,
    release: Notify,
}

impl RangeProbe {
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
    let store = Arc::new(InMemory::new());
    let probe = Arc::new(RangeProbe {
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
    });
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
