//! Delta preview commit semantics tests for UC facade coordinator mapping.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::{
    CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, Tier1Compactor, WriteOptions,
};
use arco_core::ScopedStorage;
use arco_core::storage::{
    ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

#[path = "support/delta_commit.rs"]
mod delta_commit;
#[path = "support/delta_preview.rs"]
mod delta_preview;

#[derive(Debug)]
struct UcResponse {
    status: StatusCode,
    body: Value,
    request_id: Option<String>,
}

struct Harness {
    router: Router,
    storage: ScopedStorage,
}

async fn make_harness(location: &str) -> Result<(Harness, Uuid), String> {
    make_harness_with_backend(location, Arc::new(MemoryBackend::new())).await
}

async fn make_harness_with_backend(
    location: &str,
    backend: Arc<dyn StorageBackend>,
) -> Result<(Harness, Uuid), String> {
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1").expect("scoped storage");
    let table_id = seed_managed_delta_table(&storage, location).await?;
    let router = delta_preview::router_with_table_privileges(
        &storage,
        &[&table_id.to_string()],
        &[Privilege::Select, Privilege::Modify],
    )
    .await;
    Ok((Harness { router, storage }, table_id))
}

fn catalog_writer(storage: &ScopedStorage) -> CatalogWriter {
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    CatalogWriter::new(storage.clone()).with_sync_compactor(compactor)
}

async fn seed_managed_delta_table(storage: &ScopedStorage, location: &str) -> Result<Uuid, String> {
    let writer = catalog_writer(storage);
    writer
        .initialize()
        .await
        .map_err(|err| format!("initialize catalog: {err}"))?;
    writer
        .create_catalog("prod", Some("production"), WriteOptions::default())
        .await
        .map_err(|err| format!("create catalog: {err}"))?;
    writer
        .create_schema(
            "prod",
            "analytics",
            Some("analytics"),
            WriteOptions::default(),
        )
        .await
        .map_err(|err| format!("create schema: {err}"))?;
    let table = writer
        .register_table_in_schema(
            "prod",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "orders".to_string(),
                description: None,
                location: Some(location.to_string()),
                format: Some("delta".to_string()),
                table_type: Some("MANAGED".to_string()),
                properties: None,
                columns: vec![ColumnDefinition {
                    name: "id".to_string(),
                    data_type: "STRING".to_string(),
                    is_nullable: false,
                    ordinal: 0,
                    description: None,
                }],
            },
            WriteOptions::default(),
        )
        .await
        .map_err(|err| format!("seed table: {err}"))?;

    Uuid::parse_str(&table.id).map_err(|err| format!("parse table id: {err}"))
}

async fn uc_request(
    router: &Router,
    method: Method,
    uri: &str,
    body: Value,
    idempotency_key: Option<&str>,
    request_id: Option<&str>,
) -> Result<UcResponse, String> {
    let mut builder = Request::builder()
        .extension(delta_preview::trusted_context(
            "tenant1",
            "workspace1",
            idempotency_key,
            request_id,
        ))
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Tenant-Id", "tenant1")
        .header("X-Workspace-Id", "workspace1");

    if let Some(idempotency_key) = idempotency_key {
        builder = builder.header("Idempotency-Key", idempotency_key);
    }
    if let Some(request_id) = request_id {
        builder = builder.header("X-Request-Id", request_id);
    }

    let req = builder
        .body(Body::from(body.to_string()))
        .map_err(|err| format!("build request: {err}"))?;

    let response = router
        .clone()
        .oneshot(req)
        .await
        .map_err(|err| format!("route request: {err}"))?;

    let status = response.status();
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .map_err(|err| format!("read response body: {err}"))?;
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).map_err(|err| format!("parse response body: {err}"))?
    };

    Ok(UcResponse {
        status,
        body,
        request_id,
    })
}

fn commit_info(version: i64) -> Value {
    let file_name = format!("{version:020}.json");
    json!({
        "version": version,
        "timestamp": 1,
        "file_name": file_name,
        "file_size": 42,
        "file_modification_timestamp": 1
    })
}

#[derive(Debug, Default)]
struct BoundedLogBackend(MemoryBackend);

#[async_trait::async_trait]
impl StorageBackend for BoundedLogBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.0.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.0.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.0.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.0.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        if prefix.contains("/_delta_log/") {
            return Err(arco_core::Error::storage(
                "unbounded Delta history enumeration",
            ));
        }
        self.0.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.0.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.0.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.0.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn normal_delta_preview_operations_need_no_unbounded_log_listing() -> Result<(), String> {
    let location = "gs://bucket/path";
    let (harness, id) =
        make_harness_with_backend(location, Arc::new(BoundedLogBackend::default())).await?;
    delta_commit::commit_version(&harness.storage, id, location, 0).await?;

    let history = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({"table_id": id, "table_uri": location}),
        None,
        None,
    )
    .await?;
    assert_eq!(history.status, StatusCode::OK, "{}", history.body);
    assert_eq!(
        history
            .body
            .get("latest_table_version")
            .and_then(Value::as_i64),
        Some(0)
    );
    assert_eq!(
        history
            .body
            .pointer("/commits/0/version")
            .and_then(Value::as_i64),
        Some(0)
    );

    let backfill = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        // A null commit_info counts as absent, so this is a plain backfill report.
        json!({
            "table_id": id, "table_uri": location,
            "commit_info": null, "latest_backfilled_version": 0
        }),
        None,
        None,
    )
    .await?;
    assert_eq!(backfill.status, StatusCode::OK, "{}", backfill.body);
    Ok(())
}

#[tokio::test]
async fn delta_preview_history_bounds_the_range_to_finalized_versions() -> Result<(), String> {
    let location = "gs://bucket/path";
    let (harness, id) = make_harness(location).await?;
    let finalized = 10_000;
    harness
        .storage
        .put_raw(
            &format!("delta/coordinator/{id}.json"),
            Bytes::from(
                json!({"table_root": "path", "latest_version": finalized, "inflight": null})
                    .to_string(),
            ),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed finalized coordinator state");
    for version in [finalized - 1, finalized, finalized + 1] {
        harness
            .storage
            .put_raw(
                &format!("path/_delta_log/{version:020}.json"),
                Bytes::from(json!({"commitInfo": commit_info(version)}).to_string()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed Delta log");
    }
    let wide = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({"table_id": id, "table_uri": location}),
        None,
        None,
    )
    .await?;
    assert_eq!(wide.status, StatusCode::BAD_REQUEST, "{}", wide.body);
    let bounded = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({
            "table_id": id, "table_uri": location,
            "start_version": finalized - 1, "end_version": finalized + 1,
        }),
        None,
        None,
    )
    .await?;
    assert_eq!(bounded.status, StatusCode::OK, "{}", bounded.body);
    assert_eq!(
        bounded
            .body
            .get("latest_table_version")
            .and_then(Value::as_i64),
        Some(finalized)
    );
    let commits = bounded
        .body
        .get("commits")
        .and_then(Value::as_array)
        .expect("Delta history");
    let versions = commits
        .iter()
        .map(|commit| commit.get("version").and_then(Value::as_i64))
        .collect::<Vec<_>>();
    assert_eq!(versions, [Some(finalized - 1), Some(finalized)]);

    harness
        .storage
        .put_raw(
            &format!("path/_delta_log/{finalized:020}.json"),
            Bytes::from(vec![b' '; 8 * 1024 * 1024 + 1]),
            WritePrecondition::None,
        )
        .await
        .expect("seed oversized log");
    let oversized = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({"table_id": id, "table_uri": location, "start_version": finalized}),
        None,
        None,
    )
    .await?;
    assert_eq!(
        oversized.status,
        StatusCode::BAD_REQUEST,
        "{}",
        oversized.body
    );
    Ok(())
}

#[tokio::test]
async fn delta_preview_log_only_history_requires_explicit_migration() -> Result<(), String> {
    let location = "gs://bucket/path";
    let (harness, id) =
        make_harness_with_backend(location, Arc::new(BoundedLogBackend::default())).await?;
    harness
        .storage
        .put_raw(
            "path/_delta_log/00000000000000000000.json",
            Bytes::from(json!({"commitInfo": commit_info(0)}).to_string()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed an unmanaged log");
    let history = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({"table_id": id, "table_uri": location, "end_version": 0}),
        None,
        None,
    )
    .await?;
    assert_eq!(history.status, StatusCode::CONFLICT, "{}", history.body);
    assert_eq!(
        history
            .body
            .pointer("/error/message")
            .and_then(Value::as_str),
        Some("delta_preview_log_migration_required")
    );
    Ok(())
}

/// Stores the scope's ADR-045 format-capability marker as the offline
/// cutover tooling writes it.
async fn publish_format_marker(storage: &ScopedStorage) {
    let marker = arco_catalog::authz::formats::FormatCapabilityMarkerV1::new(
        storage.scope(),
        arco_catalog::authz::formats::MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    storage
        .put_raw(
            arco_catalog::authz::formats::FORMAT_MARKER_PATH,
            Bytes::from(serde_json::to_vec(&marker).expect("encode")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("publish marker");
}

/// The refusal does not depend on the key, the version, or the scope's
/// new-format marker, and it leaves the finalized history alone.
#[tokio::test]
async fn commit_registration_is_refused_for_every_key_and_version() -> Result<(), String> {
    let location = "gs://bucket/path";
    let (harness, table_id) = make_harness(location).await?;
    delta_commit::commit_version(&harness.storage, table_id, location, 0).await?;
    let valid_key = Uuid::now_v7().to_string();

    for marker in [false, true] {
        if marker {
            publish_format_marker(&harness.storage).await;
        }
        let before = stored_objects(&harness.storage).await?;
        for (version, key) in [
            (0, Some(valid_key.as_str())),
            (1, Some(valid_key.as_str())),
            (1, Some("not-a-uuid")),
            (1, None),
        ] {
            let refused = uc_request(
                &harness.router,
                Method::POST,
                "/delta/preview/commits",
                json!({
                    "table_id": table_id,
                    "table_uri": location,
                    "commit_info": commit_info(version)
                }),
                key,
                Some("req-uc-refused"),
            )
            .await?;
            assert_commit_refused(&refused);
            assert_eq!(refused.request_id.as_deref(), Some("req-uc-refused"));
        }
        assert_eq!(stored_objects(&harness.storage).await?, before);
    }
    Ok(())
}

/// The pinned contract lets one request register a commit and report backfill.
/// Recording only the backfill would hide the dropped commit.
#[tokio::test]
async fn a_commit_with_backfill_progress_records_neither() -> Result<(), String> {
    let location = "gs://bucket/path";
    let (harness, table_id) = make_harness(location).await?;
    delta_commit::commit_version(&harness.storage, table_id, location, 0).await?;
    let before = stored_objects(&harness.storage).await?;

    let refused = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": location,
            "commit_info": commit_info(1),
            "latest_backfilled_version": 0
        }),
        Some(&Uuid::now_v7().to_string()),
        None,
    )
    .await?;

    assert_commit_refused(&refused);
    assert_eq!(stored_objects(&harness.storage).await?, before);
    Ok(())
}

#[tokio::test]
async fn a_request_without_commit_or_backfill_is_a_bad_request() -> Result<(), String> {
    let location = "gs://bucket/path";
    let (harness, table_id) = make_harness(location).await?;
    let response = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({"table_id": table_id, "table_uri": location}),
        None,
        None,
    )
    .await?;
    assert_eq!(
        response.status,
        StatusCode::BAD_REQUEST,
        "{}",
        response.body
    );
    Ok(())
}

fn assert_commit_refused(response: &UcResponse) {
    assert_eq!(
        response.status,
        StatusCode::NOT_IMPLEMENTED,
        "{}",
        response.body
    );
    assert_eq!(
        response
            .body
            .pointer("/error/error_code")
            .and_then(Value::as_str),
        Some("NOT_SUPPORTED")
    );
}

/// Every stored object with its version, to prove that a refusal wrote nothing.
async fn stored_objects(storage: &ScopedStorage) -> Result<BTreeMap<String, String>, String> {
    let objects = storage
        .list_meta("")
        .await
        .map_err(|err| format!("list stored objects: {err}"))?;
    Ok(objects
        .into_iter()
        .map(|object| (object.path.as_str().to_string(), object.version))
        .collect())
}

#[tokio::test]
async fn table_uri_mismatch_is_rejected_for_get_and_backfill() -> Result<(), String> {
    let (harness, table_id) = make_harness("gs://bucket/path-a").await?;

    delta_commit::commit_version(&harness.storage, table_id, "gs://bucket/path-a", 0).await?;

    let get_mismatch = uc_request(
        &harness.router,
        Method::GET,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/path-b",
            "start_version": 0
        }),
        None,
        Some("req-uc-uri-get"),
    )
    .await?;
    assert_eq!(get_mismatch.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        get_mismatch
            .body
            .pointer("/error/error_code")
            .and_then(Value::as_str),
        Some("BAD_REQUEST")
    );

    let backfill_mismatch = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/path-b",
            "latest_backfilled_version": 0
        }),
        None,
        Some("req-uc-uri-backfill"),
    )
    .await?;
    assert_eq!(backfill_mismatch.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        backfill_mismatch
            .body
            .pointer("/error/error_code")
            .and_then(Value::as_str),
        Some("BAD_REQUEST")
    );

    Ok(())
}

#[tokio::test]
async fn a_refused_commit_leaves_an_expired_inflight_for_its_owner() -> Result<(), String> {
    let (harness, table_id) = make_harness("gs://bucket/path").await?;
    let inflight_key = Uuid::now_v7().to_string();
    let staged_path = format!("delta/staging/{table_id}/{inflight_key}.json");
    let staged_payload = json!({
        "commitInfo": commit_info(0)
    });

    let staged_write = harness
        .storage
        .put_raw(
            &staged_path,
            Bytes::from(staged_payload.to_string()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("seed staged payload: {err}"))?;

    let staged_version = match staged_write {
        WriteResult::Success { version } => version,
        WriteResult::PreconditionFailed { .. } => {
            return Err("unexpected staged precondition failure".to_string());
        }
    };

    let now_ms = chrono::Utc::now().timestamp_millis();
    let state = json!({
        "table_root": "path",
        "latest_version": -1,
        "inflight": arco_delta::InflightCommit {
            commit_id: inflight_key.clone(),
            read_version: Some(-1),
            version: 0,
            staged_path: staged_path.clone(),
            staged_version,
            started_at_ms: now_ms - 60_000,
            expires_at_ms: now_ms - 1_000,
        },
    });

    harness
        .storage
        .put_raw(
            &format!("delta/coordinator/{table_id}.json"),
            Bytes::from(
                serde_json::to_vec(&state)
                    .map_err(|err| format!("serialize seeded coordinator state: {err}"))?,
            ),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|err| format!("seed coordinator state: {err}"))?;

    let before = stored_objects(&harness.storage).await?;

    let refused = uc_request(
        &harness.router,
        Method::POST,
        "/delta/preview/commits",
        json!({
            "table_id": table_id,
            "table_uri": "gs://bucket/path",
            "commit_info": commit_info(0)
        }),
        Some(&Uuid::now_v7().to_string()),
        None,
    )
    .await?;

    assert_commit_refused(&refused);
    assert_eq!(stored_objects(&harness.storage).await?, before);
    Ok(())
}
