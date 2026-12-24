//! Exercise both profiles against the same published credentials and counted objects.
use std::ops::Range;

use arco_core::{ListPage, ObjectMeta};
use tokio::sync::Notify;

use super::delta_object_range::{RangeProbe, preview_config, range_probe};
use super::*;

async fn set_cloud(fixture: &TableReadFixture, cloud: &str) {
    let ledger = MetastoreLedger::new(fixture.storage.clone()).unwrap();
    let sequence = next_fixture_sequence(&ledger).await;
    let [(_, mut credential), _, _] = table_read_storage_mutations(STORAGE_ROOT, TENANT, WORKSPACE);
    let MetastoreMutation::StorageCredentialUpserted(record) = &mut credential else {
        unreachable!("expected storage credential fixture");
    };
    cloud.clone_into(&mut record.cloud);
    record.updated_at_ms += i64::try_from(sequence).unwrap();
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap(),
            format!("table_read_cloud_{sequence}"),
            sequence,
            credential,
        ))
        .await
        .unwrap();
    publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
        .await
        .unwrap();
}

fn range_request(prepared: &Value) -> Value {
    json!({
        "preparation_id": prepared.get("preparation_id").expect("preparation ID"),
        "delta_version": 0,
        "expected_snapshot_id": prepared.pointer("/input_identity/snapshot_id").expect("snapshot ID"),
        "request": {"action": "range", "path": "orders-0.parquet", "start": 0, "end": 4},
    })
}

#[tokio::test]
async fn delta_rejects_r2_before_table_io_on_an_unclassified_backend() {
    let probe = range_probe();
    let (fixture, router, paths) =
        managed_delta_fixture(probe.clone(), STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&router, &fixture.table_id, &token, 0, &log).await;
    let descriptor = extension_path("table-descriptors", &fixture.table_id);
    let version = json!({"delta_version": 0});
    probe.reset_reads();
    assert_eq!(
        post_json(&router, &descriptor, &token, version.clone())
            .await
            .0,
        StatusCode::OK
    );
    assert!(probe.read_count() > 0);

    let preview = delta_object_range::preview_router(
        probe.clone(),
        preview_config(&[&fixture.table_id], &[&fixture.table_id]),
    );
    let path = extension_path("delta-preview", &fixture.table_id);
    let prepare = format!("{path}/prepare");
    let objects = format!("{path}/objects");
    let (status, prepared) = post_json(&preview, &prepare, &token, version.clone()).await;
    assert_eq!(status, StatusCode::OK, "{prepared}");
    let range = range_request(&prepared);
    probe.reset_reads();
    let (status, body) = post_json(&preview, &objects, &token, range.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(probe.read_count(), 1);

    set_cloud(&fixture, "r2").await;
    probe.reset_reads();
    for (app, path, request) in [
        (&preview, &objects, range),
        (&router, &descriptor, version.clone()),
        (&preview, &prepare, version),
    ] {
        let (status, body) = post_json(app, path, &token, request).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(
            body["error"]["message"],
            "delta_read_storage_authority_denied"
        );
        assert_eq!(probe.read_count(), 0);
    }
}

#[tokio::test]
async fn r2_delta_rechecks_select_after_reading_the_range() {
    let backend = Arc::new(SimulatedR2 {
        inner: range_probe(),
        read: Notify::new(),
        resume: Notify::new(),
    });
    let (fixture, router, paths) =
        managed_delta_fixture(backend.clone(), STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&router, &fixture.table_id, &token, 0, &log).await;
    let descriptor = extension_path("table-descriptors", &fixture.table_id);
    for cloud in ["s3", "R2", "r2"] {
        set_cloud(&fixture, cloud).await;
        let (status, body) =
            post_json(&router, &descriptor, &token, json!({"delta_version": 0})).await;
        assert_eq!(status, StatusCode::OK, "{cloud}: {body}");
    }

    let preview = ServerBuilder::new()
        .config(preview_config(&[&fixture.table_id], &[&fixture.table_id]))
        .storage_backend(backend.clone())
        .build()
        .test_router();
    let path = extension_path("delta-preview", &fixture.table_id);
    let (status, prepared) = post_json(
        &preview,
        &format!("{path}/prepare"),
        &token,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prepared}");
    let objects = format!("{path}/objects");
    let range = range_request(&prepared);
    backend.resume.notify_one();
    let (status, body) = post_json(&preview, &objects, &token, range.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data_base64"], "UEFSMQ==");
    tokio::time::timeout(Duration::from_secs(5), backend.read.notified())
        .await
        .unwrap();
    backend.inner.reset_reads();
    let ((status, _), ()) = tokio::join!(post_json(&preview, &objects, &token, range), async {
        tokio::time::timeout(Duration::from_secs(5), backend.read.notified())
            .await
            .unwrap();
        revoke_fixture_select(&fixture, READER).await;
        backend.resume.notify_one();
    });
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(backend.inner.read_count(), 1);
}

#[tokio::test]
async fn single_object_parquet_keeps_its_provider_independent_path_check() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(backend.clone()).await;
    set_cloud(&fixture, "r2").await;
    let response = production_router(backend)
        .oneshot(table_read_request(&fixture.table_id, READER, &json!({})))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

// Only the profile is simulated. Pause after the conditional GET to test disclosure.
struct SimulatedR2 {
    inner: Arc<RangeProbe>,
    read: Notify,
    resume: Notify,
}

#[async_trait::async_trait]
impl StorageBackend for SimulatedR2 {
    fn is_r2(&self) -> bool {
        true
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.inner
            .get_bounded_for_conditional_range(path, max_bytes)
            .await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> arco_core::Result<Bytes> {
        let bytes = self.inner.get_range_if_match(path, range, expected).await?;
        self.read.notify_one();
        self.resume.notified().await;
        Ok(bytes)
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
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
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}
