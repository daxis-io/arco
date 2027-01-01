//! Production authorization coverage for the bounded Unity Catalog table-read extension.
//!
//! The fixture deliberately uses the deployed API composition, authoritative
//! metastore replay, catalog writer, published storage-governance projection,
//! and a scoped storage object. It must not be replaced by an injected
//! permission view: this route is the Arco-owned data authorization boundary.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arco_api::config::{Config, JwtConfig, Posture};
use arco_api::server::ServerBuilder;
use arco_catalog::metastore::events::{
    CatalogObjectRecord, ExternalLocationRecord, GrantRecord, LifecycleState, MetastoreEvent,
    MetastoreMutation, PrincipalKind, PrincipalRecord, StorageCredentialRecord,
    WorkspaceBindingRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::projections::ProjectionRegistry;
use arco_catalog::metastore::publish::publish_current_metastore_projection;
use arco_catalog::{
    CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, RegisterTableRequest,
    Tier1Compactor, WriteOptions,
};
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{ControlPlaneScope, DeltaPaths, ScopedStorage};
use arrow::array::{ArrayRef, Date32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;
use uuid::Uuid;

#[path = "support/datafusion_delta_read.rs"]
mod datafusion_delta_read;
#[path = "support/delta_object_range.rs"]
mod delta_object_range;

#[path = "support/event_streams.rs"]
mod event_streams;
#[path = "support/governed_catalog_read.rs"]
mod governed_catalog_read;
#[cfg(all(feature = "aws", unix))]
#[path = "support/local_governed_delta_preview.rs"]
mod local_governed_delta_preview;
#[cfg(feature = "test-utils")]
#[path = "support/mounted_s3_table_read.rs"]
mod mounted_s3_table_read;
#[path = "support/table_securable_lifecycle.rs"]
mod table_securable_lifecycle;
#[path = "support/table_select_admin.rs"]
mod table_select_admin;
#[cfg(feature = "test-utils")]
#[path = "support/tenant_identity_delta.rs"]
mod tenant_identity_delta;

#[path = "support/usage.rs"]
mod usage;

#[cfg(feature = "aws")]
#[path = "support/packaged_logfood.rs"]
mod packaged_logfood;

#[path = "support/uc_decision_audit.rs"]
mod uc_decision_audit;

#[cfg(feature = "aws")]
#[path = "support/managed_delta_placement.rs"]
mod managed_delta_placement;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";
const READER: &str = "user_reader";
const INTRUDER: &str = "user_intruder";
const STORAGE_ROOT: &str = "s3://table-read-bucket";
const OBJECT_PATH: &str = "fixtures/orders.parquet";
const JWT_ISSUER: &str = "https://issuer.table-read.test";
const JWT_AUDIENCE: &str = "arco-table-read";

const TEST_RSA_PRIVATE_KEY_PEM: &str = r"-----BEGIN RSA PRIVATE KEY-----
MIIEpAIBAAKCAQEAyRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTL
UTv4l4sggh5/CYYi/cvI+SXVT9kPWSKXxJXBXd/4LkvcPuUakBoAkfh+eiFVMh2V
rUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8H
oGfG/AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBI
Mc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi+yUod+j8MtvIj812dkS4QMiRVN/
by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQIDAQABAoIBAHREk0I0O9DvECKd
WUpAmF3mY7oY9PNQiu44Yaf+AoSuyRpRUGTMIgc3u3eivOE8ALX0BmYUO5JtuRNZ
Dpvt4SAwqCnVUinIf6C+eH/wSurCpapSM0BAHp4aOA7igptyOMgMPYBHNA1e9A7j
E0dCxKWMl3DSWNyjQTk4zeRGEAEfbNjHrq6YCtjHSZSLmWiG80hnfnYos9hOr5Jn
LnyS7ZmFE/5P3XVrxLc/tQ5zum0R4cbrgzHiQP5RgfxGJaEi7XcgherCCOgurJSS
bYH29Gz8u5fFbS+Yg8s+OiCss3cs1rSgJ9/eHZuzGEdUZVARH6hVMjSuwvqVTFaE
8AgtleECgYEA+uLMn4kNqHlJS2A5uAnCkj90ZxEtNm3E8hAxUrhssktY5XSOAPBl
xyf5RuRGIImGtUVIr4HuJSa5TX48n3Vdt9MYCprO/iYl6moNRSPt5qowIIOJmIjY
2mqPDfDt/zw+fcDD3lmCJrFlzcnh0uea1CohxEbQnL3cypeLt+WbU6kCgYEAzSp1
9m1ajieFkqgoB0YTpt/OroDx38vvI5unInJlEeOjQ+oIAQdN2wpxBvTrRorMU6P0
7mFUbt1j+Co6CbNiw+X8HcCaqYLR5clbJOOWNR36PuzOpQLkfK8woupBxzW9B8gZ
mY8rB1mbJ+/WTPrEJy6YGmIEBkWylQ2VpW8O4O0CgYEApdbvvfFBlwD9YxbrcGz7
MeNCFbMz+MucqQntIKoKJ91ImPxvtc0y6e/Rhnv0oyNlaUOwJVu0yNgNG117w0g4
t/+Q38mvVC5xV7/cn7x9UMFk6MkqVir3dYGEqIl/OP1grY2Tq9HtB5iyG9L8NIam
QOLMyUqqMUILxdthHyFmiGkCgYEAn9+PjpjGMPHxL0gj8Q8VbzsFtou6b1deIRRA
2CHmSltltR1gYVTMwXxQeUhPMmgkMqUXzs4/WijgpthY44hK1TaZEKIuoxrS70nJ
4WQLf5a9k1065fDsFZD6yGjdGxvwEmlGMZgTwqV7t1I4X0Ilqhav5hcs5apYL7gn
PYPeRz0CgYALHCj/Ji8XSsDoF/MhVhnGdIs2P99NNdmo3R2Pv0CuZbDKMU559LJH
UvrKS8WkuWRDuKrz1W/EQKApFjDGpdqToZqriUFQzwy7mR3ayIiogzNtHcvbDHx8
oFnGY0OFksX/ye0/XGpy2SFxYRwGU98HPYeBvAQQrVjdkzfy7BmXQQ==
-----END RSA PRIVATE KEY-----";

const TEST_RSA_PUBLIC_KEY_PEM: &str = r"-----BEGIN RSA PUBLIC KEY-----
MIIBCgKCAQEAyRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTLUTv4
l4sggh5/CYYi/cvI+SXVT9kPWSKXxJXBXd/4LkvcPuUakBoAkfh+eiFVMh2VrUyW
yj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8HoGfG
/AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBIMc4l
QzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi+yUod+j8MtvIj812dkS4QMiRVN/by2h
3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQIDAQAB
-----END RSA PUBLIC KEY-----";

/// An authenticated principal with a real current TABLE SELECT grant and an
/// active, workspace-bound governed location receives only the cataloged
/// bounded Parquet bytes and redacted binding evidence.
///
/// Before the extension is mounted this intentionally fails with the router's
/// missing-route 404. It is the first red test for the owner path.
#[tokio::test]
async fn production_owner_path_returns_bounded_authorized_parquet() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("production UC response");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/vnd.apache.parquet")
    );
    assert_eq!(
        response
            .headers()
            .get("X-Arco-Table-Read-Tenant")
            .and_then(|value| value.to_str().ok()),
        Some(TENANT)
    );
    assert_eq!(
        response
            .headers()
            .get("X-Arco-Table-Read-Workspace")
            .and_then(|value| value.to_str().ok()),
        Some(WORKSPACE)
    );
    assert_eq!(
        response
            .headers()
            .get("X-Arco-Table-Read-Table-Id")
            .and_then(|value| value.to_str().ok()),
        Some(fixture.table_id.as_str())
    );
    assert_eq!(
        response
            .headers()
            .get("X-Arco-Table-Read-Enforcement")
            .and_then(|value| value.to_str().ok()),
        Some("table_select,storage_governance;row_filter=unsupported;column_mask=unsupported")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        response
            .headers()
            .get("X-Arco-Table-Read-Version")
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    let expected_byte_size = fixture.parquet.len().to_string();
    assert_eq!(
        response
            .headers()
            .get("X-Arco-Table-Read-Byte-Size")
            .and_then(|value| value.to_str().ok()),
        Some(expected_byte_size.as_str())
    );
    for name in [
        "X-Arco-Table-Read-Principal-SHA256",
        "X-Arco-Table-Read-Table-Fingerprint",
        "X-Arco-Table-Read-Object-Version-SHA256",
        "X-Arco-Table-Read-Content-SHA256",
        "X-Arco-Table-Read-Physical-Schema-SHA256",
        "X-Arco-Table-Read-Snapshot-Id",
        "X-Arco-Table-Read-Permission-Watermark",
        "X-Arco-Table-Read-Authorization-Audit-Id",
    ] {
        assert!(
            response.headers().get(name).is_some(),
            "missing required table-read descriptor header: {name}"
        );
    }
    assert!(
        response
            .headers()
            .get("X-Arco-Table-Read-Object-Path")
            .is_none(),
        "the response must not disclose the catalog object path"
    );

    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("bounded Parquet response body");
    assert_eq!(body, fixture.parquet);
}

/// The descriptor is a metadata-only view over the same owner-authorized,
/// immutable snapshot as the bounded read. It never turns loading time into a
/// completeness claim.
#[tokio::test]
async fn production_owner_path_returns_pinned_dataset_descriptor() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_descriptor_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("production descriptor response");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("descriptor body");
    let descriptor: Value = serde_json::from_slice(&body).expect("descriptor JSON");
    assert_eq!(descriptor["dataset_id"], fixture.table_id);
    assert_eq!(descriptor["completeness"], "unknown");
    assert_eq!(descriptor["loaded_at"], Value::Null);
    assert_eq!(descriptor["source_data_cutoff"], Value::Null);
    assert_eq!(descriptor["schema"][0]["name"], "revenue");
    assert_eq!(descriptor["input_identity"]["table_id"], fixture.table_id);
    assert!(
        descriptor["input_identity"]["snapshot_id"]
            .as_str()
            .is_some_and(|value| value.len() == 64)
    );
    assert!(
        descriptor["semantic_metadata_identity"]
            .as_str()
            .is_some_and(|value| value.len() == 64)
    );
}

async fn descriptor_with_columns(
    columns: Vec<ColumnDefinition>,
) -> (Router, String, Vec<arco_catalog::Column>) {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let writer = table_read_catalog(&storage).await;
    let table = writer
        .register_table(
            RegisterTableRequest {
                namespace: "analytics".into(),
                name: "orders".into(),
                description: None,
                location: Some(format!(
                    "{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/{OBJECT_PATH}"
                )),
                format: Some("parquet".into()),
                columns,
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    storage
        .put_raw(
            OBJECT_PATH,
            single_column_parquet(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    seed_table_read_authority(&storage, STORAGE_ROOT, &table.id, &table.name, READER, true).await;
    let (_, records) = arco_catalog::CatalogReader::new(storage)
        .get_table_with_columns_by_id(&table.id)
        .await
        .unwrap()
        .unwrap();
    (production_router(backend), table.id, records)
}

#[tokio::test]
async fn catalog_columns_preserve_sparse_and_repeated_legacy_ordinals() {
    let (router, id, mut records) = descriptor_with_columns(
        [10, 5, 5, 1]
            .map(|ordinal| ColumnDefinition {
                ordinal,
                ..revenue_column()
            })
            .into(),
    )
    .await;
    let response = router
        .oneshot(table_descriptor_request(
            &id,
            READER,
            &json!({"include_catalog_columns":true}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let descriptor: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap();
    records.sort_by_key(|record| (record.ordinal, record.id.clone()));
    let columns = descriptor["catalog_columns"]["columns"].as_array().unwrap();
    assert_eq!(columns.len(), 4);
    for ((column, record), ordinal) in columns.iter().zip(records).zip([1, 5, 5, 10]) {
        assert_eq!(column["ordinal"], ordinal);
        assert_eq!(column["column_id"], record.id);
        assert_eq!(column["name"], "revenue");
    }
}

#[tokio::test]
async fn invalid_catalog_columns_only_fail_opt_in_and_redact_ids() {
    let (router, id, records) = descriptor_with_columns(vec![ColumnDefinition {
        data_type: String::new(),
        ..revenue_column()
    }])
    .await;
    let legacy = router
        .clone()
        .oneshot(table_descriptor_request(&id, READER, &json!({})))
        .await
        .unwrap();
    assert_eq!(legacy.status(), StatusCode::OK);
    let response = router
        .oneshot(table_descriptor_request(
            &id,
            READER,
            &json!({"include_catalog_columns":true}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    let body =
        String::from_utf8(to_bytes(response.into_body(), 4096).await.unwrap().to_vec()).unwrap();
    assert!(!body.contains(&id));
    assert!(!body.contains(&records.first().unwrap().id));
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({"error":{"error_code":"INTERNAL","message":"table_read_invalid_catalog_columns"}})
    );
}

#[tokio::test]
async fn catalog_columns_require_current_select_in_the_exact_scope() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(backend.clone()).await;
    let other_scopes = [("tenant2", WORKSPACE), (TENANT, "workspace2")];
    for (tenant, workspace) in other_scopes {
        seed_table_read_fixture_in_scope(
            backend.clone(),
            tenant,
            workspace,
            None,
            "parquet",
            single_column_parquet(),
            true,
        )
        .await;
    }
    let router = production_router(backend);
    let request = async |tenant: &str, workspace: &str| {
        router
            .clone()
            .oneshot(table_descriptor_request_in_scope(
                &fixture.table_id,
                tenant,
                workspace,
                READER,
                &json!({"include_catalog_columns":true}),
            ))
            .await
            .unwrap()
    };
    assert_eq!(request(TENANT, WORKSPACE).await.status(), StatusCode::OK);
    for (tenant, workspace) in other_scopes {
        assert_uc_error(
            request(tenant, workspace).await,
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            None,
        )
        .await;
    }
    revoke_fixture_select(&fixture, READER).await;
    assert_uc_error(
        request(TENANT, WORKSPACE).await,
        StatusCode::FORBIDDEN,
        "FORBIDDEN",
        None,
    )
    .await;
}

#[tokio::test]
async fn catalog_columns_require_an_authorized_descriptor_and_matching_pin() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);
    let id = &fixture.table_id;
    let request = async |body: Value| {
        let response = router
            .clone()
            .oneshot(table_descriptor_request(id, READER, &body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), 65536).await.unwrap()
    };
    let legacy = request(json!({})).await;
    assert_eq!(
        legacy,
        request(json!({"include_catalog_columns":false})).await
    );
    let old: Value = serde_json::from_slice(&legacy).unwrap();
    assert!(old.get("catalog_columns").is_none());
    let body = json!({
        "include_catalog_columns": true,
        "expected_snapshot_id": old["input_identity"]["snapshot_id"],
    });
    let mut extended: Value = serde_json::from_slice(&request(body.clone()).await).unwrap();
    let extra = extended
        .as_object_mut()
        .unwrap()
        .remove("catalog_columns")
        .unwrap();
    assert_eq!(extended, old);
    let (_, columns) = arco_catalog::CatalogReader::new(fixture.storage.clone())
        .get_table_with_columns_by_id(id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(extra["table_id"], *id);
    assert_eq!(
        extra["table_fingerprint"],
        old["input_identity"]["table_fingerprint"]
    );
    assert_eq!(extra["physical_binding"], "unresolved");
    let registered = &columns.first().unwrap().id;
    assert_eq!(extra["columns"][0]["column_id"], *registered);

    for (request, expected) in [
        (
            table_descriptor_request(id, INTRUDER, &body),
            StatusCode::FORBIDDEN,
        ),
        (
            table_read_request(id, READER, &body),
            StatusCode::BAD_REQUEST,
        ),
        (
            table_descriptor_request(id, READER, &json!({"include_catalog_columns":null})),
            StatusCode::BAD_REQUEST,
        ),
        (
            table_descriptor_request(
                id,
                READER,
                &json!({"include_catalog_columns":true,"expected_snapshot_id":"0".repeat(64)}),
            ),
            StatusCode::CONFLICT,
        ),
    ] {
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), expected);
        let body = to_bytes(response.into_body(), 65536).await.unwrap();
        assert!(!String::from_utf8_lossy(&body).contains(registered));
    }
}

#[tokio::test]
async fn catalog_columns_on_pinned_delta_keep_the_legacy_schema_and_ids() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (fixture, router, paths) = managed_delta_fixture(backend, STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let path = extension_path("table-descriptors", &fixture.table_id);
    let txn = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&router, &fixture.table_id, &token, 0, &txn).await;
    let (status, old) = post_json(&router, &path, &token, json!({"delta_version":0})).await;
    assert_eq!(status, StatusCode::OK);
    let txn = delta_orders_commit(&fixture, &paths, 1, &[200], None).await;
    commit_delta(&router, &fixture.table_id, &token, 1, &txn).await;
    let request = json!({
        "delta_version": 0,
        "include_catalog_columns": true,
        "expected_snapshot_id": old["input_identity"]["snapshot_id"],
    });
    let (status, mut extended) = post_json(&router, &path, &token, request).await;
    assert_eq!(status, StatusCode::OK);
    let extra = extended
        .as_object_mut()
        .unwrap()
        .remove("catalog_columns")
        .unwrap();
    assert_eq!(old, extended);
    assert_eq!(extra["physical_binding"], "unresolved");
    let (_, columns) = arco_catalog::CatalogReader::new(fixture.storage.clone())
        .get_table_with_columns_by_id(&fixture.table_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(extra["columns"].as_array().unwrap().len(), columns.len());
    for column in columns {
        let i = usize::try_from(column.ordinal).unwrap();
        assert_eq!(extra["columns"][i]["column_id"], column.id);
        assert!(extended["schema"][i].get("column_id").is_none());
    }
}

#[tokio::test]
async fn production_owner_path_denies_descriptor_without_current_select() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_descriptor_request(
            &fixture.table_id,
            INTRUDER,
            &serde_json::json!({}),
        ))
        .await
        .expect("production descriptor denial response");
    assert_uc_error(response, StatusCode::FORBIDDEN, "FORBIDDEN", None).await;
}

#[tokio::test]
async fn production_owner_path_descriptor_reports_owner_semantics() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let writer = table_read_catalog(&storage).await;
    let table = writer
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "orders".to_string(),
                description: Some("Owner-defined order revenue.".to_string()),
                location: Some(format!(
                    "{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/{OBJECT_PATH}"
                )),
                format: Some("parquet".to_string()),
                table_type: Some("MANAGED".to_string()),
                properties: Some(BTreeMap::from([
                    (
                        "arco.dataset.grain".to_string(),
                        "one row per order".to_string(),
                    ),
                    (
                        "arco.dataset.units".to_string(),
                        r#"{"revenue":"USD cents"}"#.to_string(),
                    ),
                    (
                        "arco.dataset.source_data_cutoff".to_string(),
                        "2026-11-03T00:00:00Z".to_string(),
                    ),
                    (
                        "arco.dataset.loaded_at".to_string(),
                        "not-a-date-time".to_string(),
                    ),
                ])),
                columns: vec![revenue_column()],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register cataloged Parquet with owner semantics");
    storage
        .put_raw(
            OBJECT_PATH,
            single_column_parquet(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    seed_table_read_authority(&storage, STORAGE_ROOT, &table.id, &table.name, READER, true).await;
    let router = production_router(backend);
    let response = router
        .oneshot(table_descriptor_request(
            &table.id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("owner descriptor response");
    let descriptor: Value = serde_json::from_slice(
        &to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("owner descriptor body"),
    )
    .expect("owner descriptor JSON");
    assert_eq!(descriptor["meaning"], "Owner-defined order revenue.");
    assert_eq!(descriptor["grain"], "one row per order");
    assert_eq!(descriptor["units"]["revenue"], "USD cents");
    assert_eq!(descriptor["source_data_cutoff"], "2026-11-03T00:00:00Z");
    assert_eq!(descriptor["loaded_at"], Value::Null);
    assert!(
        descriptor["unavailable_facts"]
            .as_array()
            .is_some_and(|facts| facts.iter().any(|fact| fact == "loaded_at"))
    );
    assert_eq!(descriptor["completeness"], "unknown");
}

#[tokio::test]
async fn production_table_reads_are_default_off() {
    let router = production_router_with_gate(Arc::new(MemoryBackend::new()), false);

    let response = router
        .oneshot(table_read_request(
            "unregistered-table",
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(response, StatusCode::NOT_FOUND, "NOT_FOUND", None).await;
}

#[tokio::test]
async fn production_owner_path_denies_principal_without_select() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            INTRUDER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(response, StatusCode::FORBIDDEN, "FORBIDDEN", None).await;
}

#[tokio::test]
async fn production_owner_path_denies_revoked_select_after_permission_source_refresh() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let allowed = router
        .clone()
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("initial UC response");
    assert_eq!(allowed.status(), StatusCode::OK);

    revoke_fixture_select(&fixture, READER).await;

    let denied = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("revoked UC response");
    assert_uc_error(denied, StatusCode::FORBIDDEN, "FORBIDDEN", None).await;
}

#[tokio::test]
async fn production_owner_path_rejects_cross_scope_table_selection() {
    let backend = Arc::new(MemoryBackend::new());
    let _first_scope = seed_table_read_fixture(Arc::clone(&backend)).await;
    let second_scope = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        "tenant2",
        "workspace2",
        None,
        "parquet",
        single_column_parquet(),
        true,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request_in_scope(
            &second_scope.table_id,
            TENANT,
            WORKSPACE,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("cross-scope UC response");

    assert_uc_error(response, StatusCode::FORBIDDEN, "FORBIDDEN", None).await;
}

#[tokio::test]
async fn production_owner_path_rejects_cross_scope_descriptor_selection() {
    let backend = Arc::new(MemoryBackend::new());
    let _first_scope = seed_table_read_fixture(Arc::clone(&backend)).await;
    let second_scope = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        "tenant2",
        "workspace2",
        None,
        "parquet",
        single_column_parquet(),
        true,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_descriptor_request_in_scope(
            &second_scope.table_id,
            TENANT,
            WORKSPACE,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("cross-scope descriptor response");
    assert_uc_error(response, StatusCode::FORBIDDEN, "FORBIDDEN", None).await;
}

#[tokio::test]
async fn production_owner_path_rejects_catalog_location_outside_configured_scope() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        TENANT,
        WORKSPACE,
        Some("s3://other-bucket/tenant=tenant1/workspace=workspace1/orders.parquet".to_string()),
        "parquet",
        single_column_parquet(),
        true,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(
        response,
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        Some("table_read_location_not_mapped"),
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_fails_closed_without_published_storage_governance() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        TENANT,
        WORKSPACE,
        None,
        "parquet",
        single_column_parquet(),
        false,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(
        response,
        StatusCode::SERVICE_UNAVAILABLE,
        "SERVICE_UNAVAILABLE",
        None,
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_fails_closed_when_governance_is_stale_after_ledger_advance() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let allowed = router
        .clone()
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("initial UC response");
    assert_eq!(allowed.status(), StatusCode::OK);

    append_unrelated_principal_with_publication(&fixture, false).await;

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("stale-governance UC response");

    assert_uc_error(
        response,
        StatusCode::SERVICE_UNAVAILABLE,
        "SERVICE_UNAVAILABLE",
        None,
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_rejects_unsupported_format() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        TENANT,
        WORKSPACE,
        None,
        "delta",
        single_column_parquet(),
        true,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(
        response,
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        Some("table_read_unsupported_format"),
    )
    .await;
}

#[tokio::test]
async fn production_managed_delta_allocation_requires_approved_root() {
    let router = production_rs256_router(Arc::new(MemoryBackend::new()), STORAGE_ROOT);
    let bearer = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let (status, _) = post_json(
        &router,
        "/api/v1/managed-delta/ensure",
        &bearer,
        json!({
            "operation_id": Uuid::now_v7(),
            "owner": READER,
            "provisioning_fingerprint": "allocation-test-v1"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn production_native_delta_stage_requires_modify() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (fixture, router, _) = managed_delta_fixture(backend, STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    set_fixture_modify(&fixture, LifecycleState::Deleted).await;
    let before = fixture_object_versions(&fixture).await;
    let (status, body) = post_json(
        &router,
        &format!("/api/v1/delta/tables/{}/commits/stage", fixture.table_id),
        &token,
        json!({"payload": "{\"commitInfo\":{}}\n"}),
    )
    .await;

    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(fixture_object_versions(&fixture).await, before);
}

#[tokio::test]
async fn production_native_delta_commit_rechecks_modify_after_stage() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (fixture, router, paths) = managed_delta_fixture(backend, STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[1_000], None).await;
    let path = format!("/api/v1/delta/tables/{}/commits", fixture.table_id);
    let (status, staged) = post_json(
        &router,
        &format!("{path}/stage"),
        &token,
        json!({"payload": log}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{staged}");

    set_fixture_modify(&fixture, LifecycleState::Deleted).await;
    let before = fixture_object_versions(&fixture).await;
    let commit = json!({
        "read_version": -1,
        "staged_path": staged.get("staged_path").expect("staged path"),
        "staged_version": staged.get("staged_version").expect("staged version"),
    });
    let (status, body) = post_json(&router, &path, &token, commit.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(fixture_object_versions(&fixture).await, before);

    set_fixture_modify(&fixture, LifecycleState::Active).await;
    let (status, body) = post_json(&router, &path, &token, commit).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.get("version").and_then(Value::as_i64), Some(0));
}

#[tokio::test]
async fn production_owner_path_describes_a_committed_managed_delta_version() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    exercise_delta_owner_reads(backend, STORAGE_ROOT, None).await;
}

async fn retention_versions(storage: &ScopedStorage) -> BTreeMap<String, (String, u64)> {
    storage
        .list_meta("retention/")
        .await
        .unwrap()
        .into_iter()
        .map(|record| (record.path.to_string(), (record.version, record.size)))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_pull_freezes_the_exact_managed_delta_snapshot() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    Box::pin(exercise_worker_snapshot_retention(
        STORAGE_ROOT,
        || backend.clone(),
        None,
    ))
    .await;
}

const SYNTHETIC_R2_ACCOUNT: &str = "0123456789abcdef0123456789abcdef";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the loopback TLS MinIO fixture"]
async fn worker_pull_freezes_the_exact_managed_delta_snapshot_on_r2_profile_minio() {
    let root = std::env::var("ARCO_SNAPSHOT_RETENTION_MINIO_BUCKET").unwrap();
    let expected_endpoint = format!("https://{SYNTHETIC_R2_ACCOUNT}.r2.cloudflarestorage.com");
    let proxy: axum::http::Uri = std::env::var("AWS_PROXY_URL").unwrap().parse().unwrap();
    assert_eq!(std::env::var("AWS_ENDPOINT").unwrap(), expected_endpoint);
    assert_eq!(proxy.scheme_str(), Some("http"));
    assert_eq!(proxy.host(), Some("127.0.0.1"));
    assert!(proxy.port().is_some());
    assert!(std::env::var_os("AWS_PROXY_EXCLUDES").is_none());
    assert!(
        !std::env::var("AWS_PROXY_CA_CERTIFICATE")
            .unwrap()
            .is_empty()
    );
    assert!(root.starts_with("s3://arco-snapshot-retention-"));
    let open = || arco_storage::from_bucket(&root).unwrap();
    assert!(arco_storage::matches_r2_authority(
        open().as_ref(),
        &expected_endpoint,
        root.strip_prefix("s3://").unwrap(),
    ));
    Box::pin(exercise_worker_snapshot_retention(
        &root,
        open,
        Some(SYNTHETIC_R2_ACCOUNT),
    ))
    .await;
}

#[allow(
    clippy::too_many_lines,
    reason = "exercises real admission, replay and claim"
)]
async fn exercise_worker_snapshot_retention(
    storage_root: &str,
    open: impl Fn() -> Arc<dyn StorageBackend> + Send + Sync,
    r2_account: Option<&str>,
) {
    use arco_api::context::RequestContext;
    use arco_catalog::gc::load_protection_set;
    use arco_catalog::managed_delta_snapshot::{
        R2DeletionBoundaryAttestation, R2ReaderHoldProfile, release_reader_hold,
    };
    use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotBinding;
    use arco_flow::orchestration::accepted_plan::load_accepted_run_plan;
    use arco_flow::orchestration::compactor::MicroCompactor;
    use arco_flow::orchestration::events::MANUAL_TRIGGER_FALLBACK_USER_ID;
    use arco_flow::orchestration::run_key::get_reservation;
    use chrono::Utc;

    const SESSION: &str = "synthetic-snapshot-worker-session-32";
    const OTHER_SESSION: &str = "synthetic-snapshot-other-session-32";
    const CLAIM: &str = "/worker-pull/api/v1/tasks/claim";
    let (fixture, uc, paths) = managed_delta_fixture(open(), storage_root, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let txn = delta_orders_commit(&fixture, &paths, 0, &[1_000], None).await;
    commit_delta(&uc, &fixture.table_id, &token, 0, &txn).await;
    let descriptor_path = extension_path("table-descriptors", &fixture.table_id);
    let (status, s1) = post_json(&uc, &descriptor_path, &token, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::OK, "{s1}");
    let s1_id = s1
        .pointer("/input_identity/snapshot_id")
        .and_then(Value::as_str)
        .unwrap();

    MicroCompactor::provision_workspace(&fixture.storage)
        .await
        .unwrap();
    let product_scope = json!({
        "organization_id": "product-org",
        "application_id": "product-app",
        "environment_id": "product-env",
        "workspace_id": "product-workspace",
    });
    let interrupt_read = Arc::new(InterruptSnapshotRead::default());
    let pilot = tempfile::NamedTempFile::new().unwrap();
    let host_config = json!({
        "permits": 2, "callbackBaseUrl": "http://127.0.0.1:8011/worker-pull",
        "claimKey": vec![7_u8; 32], "controlToken": "synthetic-snapshot-controller-key",
        "sessions": {"worker": SESSION, "other": OTHER_SESSION},
    });
    let pilot_json = |mapping: Option<&Value>, r2_account: Option<&str>| {
        let mut pilot_config = json!({
            "tenant": TENANT, "workspace": WORKSPACE,
            "host": host_config,
        });
        if let Some(mapping) = mapping {
            pilot_config
                .as_object_mut()
                .unwrap()
                .insert("snapshotWorkspace".into(), mapping.clone());
        }
        if let Some(account) = r2_account {
            pilot_config.as_object_mut().unwrap().insert(
                "snapshotRetentionR2".into(),
                json!({
                    "accountId": account,
                    "bucket": storage_root.strip_prefix("s3://").unwrap(),
                    "tenant": TENANT, "workspace": WORKSPACE, "snapshotWorkspace": product_scope,
                    "deletionBoundaryAttestation": {
                        "privateIsolatedBucket": true, "evidenceRef": "loopback-minio-fixture",
                    },
                }),
            );
        }
        pilot_config
    };
    let flow_router = |mapping: Option<&Value>, r2_account: Option<&str>| {
        let pilot_config = pilot_json(mapping, r2_account);
        std::fs::write(pilot.path(), serde_json::to_vec(&pilot_config).unwrap()).unwrap();
        let mut config = production_rs256_config(storage_root);
        config.worker_pull_pilot_path = Some(pilot.path().into());
        ServerBuilder::new()
            .config(config)
            .storage_backend(open())
            .audit_emitter(Arc::new(arco_core::audit::AuditEmitter::new(
                interrupt_read.clone(),
                arco_core::audit::AuditSinkConfig::default(),
            )))
            .build()
            .test_router()
    };
    if r2_account.is_some() {
        assert_invalid_r2_reader_profiles(
            &fixture.storage,
            storage_root,
            pilot_json(Some(&product_scope), r2_account),
        )
        .await;
    }
    let flow = flow_router(Some(&product_scope), r2_account);
    let runs = format!("/api/v1/workspaces/{WORKSPACE}/runs");
    let manifests = format!("/api/v1/workspaces/{WORKSPACE}/manifests");
    let manifest = |version, snapshot_id: &str| {
        json!({
            "manifestVersion": "1.0", "codeVersionId": format!("snapshot-fixture-{version}-{snapshot_id}"),
            "assets": [{
                "key": {"namespace":"proof","name":"reader"},
                "id": "00000000-0000-4000-8000-000000000001",
                "publishesOutput": false,
                "io": {"managedDeltaSnapshot": {
                    "tableId": fixture.table_id, "deltaVersion": version, "expectedSnapshotId": snapshot_id,
                }}
            }],
        })
    };
    let request = |key| json!({"selection": ["proof/reader"], "runKey": key});
    let mut missing_pin = manifest(0, s1_id);
    missing_pin
        .pointer_mut("/assets/0/io/managedDeltaSnapshot")
        .and_then(Value::as_object_mut)
        .unwrap()
        .remove("expectedSnapshotId");
    assert_eq!(
        post_json(&flow, &manifests, &token, missing_pin).await.0,
        StatusCode::BAD_REQUEST,
    );
    for (version, pin, expected) in [
        (0, "0".repeat(64), StatusCode::CONFLICT),
        (1, s1_id.to_owned(), StatusCode::NOT_FOUND),
    ] {
        let (status, deploy) = post_json(&flow, &manifests, &token, manifest(version, &pin)).await;
        assert_eq!(status, StatusCode::CREATED, "{deploy}");
        let (status, body) = post_json(&flow, &runs, &token, request("not-admitted")).await;
        assert_eq!(status, expected, "{body}");
        assert!(
            get_reservation(&fixture.storage, "not-admitted")
                .await
                .unwrap()
                .is_none()
        );
    }
    let (status, deploy) = post_json(&flow, &manifests, &token, manifest(0, s1_id)).await;
    assert_eq!(status, StatusCode::CREATED, "{deploy}");
    let denied = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    let (status, body) = post_json(&flow, &runs, &denied, request("forbidden")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    grant_fixture_fallback_select(&fixture).await;
    let missing_subject = Request::post(runs.as_str())
        .header(header::CONTENT_TYPE, "application/json")
        .extension(RequestContext {
            tenant: TENANT.into(),
            workspace: WORKSPACE.into(),
            user_id: None,
            groups: Vec::new(),
            request_id: "missing-snapshot-submitter".into(),
            idempotency_key: None,
        })
        .body(Body::from(request("missing-submitter").to_string()))
        .unwrap();
    let before_first_admission = retention_versions(&fixture.storage).await;
    if r2_account.is_some() {
        let disabled = flow_router(Some(&product_scope), None);
        let before = workspace_versions(&fixture.storage).await;
        let (status, denied) =
            post_json(&disabled, &runs, &token, request("retention-opt-out")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{denied}");
        assert_eq!(workspace_versions(&fixture.storage).await, before);
    }

    let response = flow.clone().oneshot(missing_subject).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let error = to_bytes(response.into_body(), 8 * 1024).await.unwrap();
    let error: Value = serde_json::from_slice(&error).unwrap();
    assert_eq!(
        error.get("message").and_then(Value::as_str),
        Some("managed Delta snapshot admission requires an authenticated submitter")
    );
    assert!(
        get_reservation(&fixture.storage, "missing-submitter")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        retention_versions(&fixture.storage).await,
        before_first_admission
    );
    if r2_account.is_none() {
        let pointer_path = arco_flow::orchestration_manifest_pointer_path();
        let pointer = fixture.storage.get_raw(pointer_path).await.unwrap();
        fixture.storage.delete(pointer_path).await.unwrap();
        let before = workspace_versions(&fixture.storage).await;
        let (status, body) = post_json(&flow, &runs, &token, request("pointer-lost")).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body.get("code").and_then(Value::as_str), Some("CONFLICT"));
        assert_eq!(
            body.get("message").and_then(Value::as_str),
            Some(
                "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
            )
        );
        assert_eq!(workspace_versions(&fixture.storage).await, before);
        assert!(matches!(
            fixture
                .storage
                .put_raw(pointer_path, pointer, WritePrecondition::DoesNotExist)
                .await
                .unwrap(),
            WriteResult::Success { .. },
        ));
    }
    let (left, right) = tokio::join!(
        post_json(&flow, &runs, &token, request("pinned-reader")),
        post_json(&flow, &runs, &token, request("pinned-reader"))
    );
    let ((created, run), (reused, concurrent_replay)) = if left.0 == StatusCode::CREATED {
        (left, right)
    } else {
        (right, left)
    };
    assert_eq!(created, StatusCode::CREATED, "{run}");
    assert_eq!(reused, StatusCode::OK, "{concurrent_replay}");
    assert_eq!(run.get("runId"), concurrent_replay.get("runId"));
    assert_eq!(run.get("planId"), concurrent_replay.get("planId"));
    let after_first_admission = retention_versions(&fixture.storage).await;
    assert_ne!(before_first_admission, after_first_admission);
    assert_eq!(
        after_first_admission
            .keys()
            .filter(|path| path.starts_with("retention/managed-delta/"))
            .count(),
        1
    );
    assert!((1..=2).contains(&after_first_admission.keys().filter(|path| path.starts_with("retention/pins/") && path.ends_with("/latest.json")).count()));
    let mut live_selectors = 0;
    for path in after_first_admission
        .keys()
        .filter(|path| path.starts_with("retention/pins/") && path.ends_with("/latest.json"))
    {
        use arco_catalog::workspace_snapshot::{
            decode_retention_pin_latest, decode_retention_pin_revision,
        };
        let selector =
            decode_retention_pin_latest(&fixture.storage.get_raw(path).await.unwrap()).unwrap();
        let revision_bytes = fixture
            .storage
            .get_raw(selector.revision_path())
            .await
            .unwrap();
        if decode_retention_pin_revision(&revision_bytes)
            .unwrap()
            .released_at()
            .is_none()
        {
            live_selectors += 1;
        }
    }
    assert_eq!(
        live_selectors, 1,
        "a definitive reservation loser must release its own hold"
    );
    let txn = delta_orders_commit(&fixture, &paths, 1, &[300], None).await;
    commit_delta(&uc, &fixture.table_id, &token, 1, &txn).await;
    let (status, s2) = post_json(&uc, &descriptor_path, &token, json!({"delta_version": 1})).await;
    assert_eq!(status, StatusCode::OK, "{s2}");
    let s2_id = s2
        .pointer("/input_identity/snapshot_id")
        .and_then(Value::as_str)
        .unwrap();
    assert_ne!(s1_id, s2_id);
    assert_eq!(
        post_json(&flow, &manifests, &token, manifest(1, s2_id))
            .await
            .0,
        StatusCode::CREATED
    );
    // Drop the original service. The hosted fixture also opens a fresh S3 client.
    drop(flow);
    let flow = flow_router(Some(&product_scope), r2_account);
    let (status, replay) = post_json(&flow, &runs, &token, request("pinned-reader")).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay.get("runId"), run.get("runId"));
    assert_eq!(replay.get("planId"), run.get("planId"));
    assert_eq!(
        retention_versions(&fixture.storage).await,
        after_first_admission
    );

    let claim = json!({"requestId": "pinned-claim"});
    let (status, granted) = post_json(&flow, CLAIM, SESSION, claim.clone()).await;
    assert_eq!(status, StatusCode::OK, "{granted}");
    let envelope = granted.pointer("/grant/envelope").unwrap();
    let payload = envelope.pointer("/payload/managedDeltaSnapshot").unwrap();
    let binding: ManagedDeltaSnapshotBinding = serde_json::from_value(payload.clone()).unwrap();
    let reservation = get_reservation(&fixture.storage, "pinned-reader")
        .await
        .unwrap()
        .unwrap();
    let plan = load_accepted_run_plan(
        &fixture.storage,
        &reservation.run_id,
        &reservation.plan_id,
        reservation.accepted_plan_sha256.as_deref().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        plan.task_payloads
            .get("proof.reader")
            .and_then(|task| task.get("managedDeltaSnapshot")),
        Some(payload),
    );
    let catalog = arco_catalog::CatalogReader::new(fixture.storage.clone())
        .get_catalog("default")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        payload,
        &json!({
            "key": {
                "workspace": product_scope,
                "catalog_id": catalog.id,
                "table_id": fixture.table_id,
                "snapshot_id": s1_id,
                "delta_version": 0_u64,
            },
            "readerLeaseRef": binding.reader_lease_ref,
            "descriptorSha256": binding.descriptor_sha256,
        })
    );
    let (status, claim_replay) = post_json(&flow, CLAIM, SESSION, claim.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        claim_replay.pointer("/grant/envelope/payload/managedDeltaSnapshot"),
        Some(payload)
    );
    let mut wrong_scope = product_scope.clone();
    wrong_scope
        .as_object_mut()
        .unwrap()
        .insert("application_id".into(), json!("another-app"));
    let wrong_mapping = flow_router(Some(&wrong_scope), None);
    let (status, denied) = post_json(&wrong_mapping, CLAIM, SESSION, claim.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(denied.get("grant").is_none());
    let missing_mapping = flow_router(None, None);
    let (status, denied) =
        post_json(&missing_mapping, &runs, &token, request("missing-mapping")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        denied.get("message").and_then(Value::as_str),
        Some("managed_delta_snapshot_workspace_mapping_unavailable")
    );
    assert!(arco_core::managed_delta_snapshot::is_reader_lease_ref(
        &binding.reader_lease_ref
    ));
    assert_ne!(
        binding.reader_lease_ref,
        format!("pin_{}", reservation.plan_id)
    );
    assert_eq!(
        post_json(&flow, CLAIM, OTHER_SESSION, claim.clone())
            .await
            .0,
        StatusCode::CONFLICT
    );

    let started = format!(
        "/worker-pull/api/v1/tasks/{}/started",
        envelope.get("taskId").and_then(Value::as_str).unwrap()
    );
    let callback_token = envelope.get("taskToken").and_then(Value::as_str).unwrap();
    assert_eq!(
        post_json(
            &uc,
            &descriptor_path,
            callback_token,
            json!({"delta_version": 0})
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(
        post_json(
            &flow,
            &started,
            callback_token,
            json!({
                "attempt": 1, "attemptId": "forged-attempt", "workerId": "worker",
            })
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );

    let descriptor = format!("retention/managed-delta/{}.json", binding.descriptor_sha256);
    let original = fixture.storage.get_raw(&descriptor).await.unwrap();
    assert!(
        load_protection_set(&fixture.storage, Utc::now())
            .await
            .unwrap()
            .protects_object(&descriptor),
        "the live pin protects its snapshot descriptor"
    );
    fixture
        .storage
        .put_raw(
            &descriptor,
            Bytes::from_static(b"{}"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        load_protection_set(&fixture.storage, Utc::now())
            .await
            .is_err(),
        "protection loading must follow the live pin"
    );
    let (status, claim_denied) = post_json(&flow, CLAIM, SESSION, claim.clone()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(claim_denied.get("grant").is_none());
    let (status, latest) =
        post_json(&uc, &descriptor_path, &token, json!({"delta_version": 1})).await;
    assert_eq!(status, StatusCode::OK, "{latest}");
    assert_eq!(
        latest
            .pointer("/input_identity/snapshot_id")
            .and_then(Value::as_str),
        Some(s2_id)
    );
    fixture
        .storage
        .put_raw(&descriptor, original.clone(), WritePrecondition::None)
        .await
        .unwrap();
    let task_id = envelope.get("taskId").and_then(Value::as_str).unwrap();
    let attempt = json!({
        "attempt": envelope.get("attempt").unwrap(),
        "attemptId": envelope.get("attemptId").unwrap(),
        "workerId": "worker",
    });
    let (read_path, read_token, read_request) = snapshot_read_request(envelope);
    assert_snapshot_read_denied(
        &flow,
        &read_path,
        read_token,
        &read_request,
        StatusCode::CONFLICT,
    )
    .await;
    let heartbeat = format!("/worker-pull/api/v1/tasks/{task_id}/heartbeat");
    assert_eq!(
        post_json(&flow, &started, callback_token, attempt.clone())
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        post_json(&flow, &heartbeat, callback_token, attempt.clone())
            .await
            .0,
        StatusCode::OK
    );
    drop(flow);
    let flow = flow_router(Some(&product_scope), r2_account);
    exercise_worker_snapshot_read(
        &flow,
        &wrong_mapping,
        &fixture,
        &paths,
        envelope,
        s1.get("input_identity").unwrap(),
    )
    .await;
    let storage = fixture.storage.clone();
    let plan_id = reservation.plan_id.clone();
    let reference = binding.arco_reference(&storage).unwrap();
    let lease = binding.reader_lease_ref.clone();
    let retention = r2_account.map(|account| {
        R2ReaderHoldProfile::from_operator_attestation(
            storage.backend().clone(),
            &format!("https://{account}.r2.cloudflarestorage.com"),
            storage_root.strip_prefix("s3://").unwrap(),
            TENANT,
            WORKSPACE,
            &R2DeletionBoundaryAttestation {
                private_isolated_bucket: true,
                evidence_ref: "loopback-minio-fixture".into(),
            },
        )
        .unwrap()
    });
    *interrupt_read.0.lock().unwrap() = Some(Box::new(move || {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(release_reader_hold(
                    &storage,
                    &plan_id,
                    &lease,
                    &reference,
                    retention.as_ref(),
                ))
                .unwrap();
        });
    }));
    // Release from the real UC read audit after it has verified S1's bytes.
    assert_snapshot_read_denied(
        &flow,
        &read_path,
        read_token,
        &read_request,
        StatusCode::CONFLICT,
    )
    .await;
    assert!(interrupt_read.0.lock().unwrap().is_none());
    fixture
        .storage
        .put_raw(
            &descriptor,
            Bytes::from_static(b"{}"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        !load_protection_set(&fixture.storage, Utc::now())
            .await
            .unwrap()
            .protects_object(&descriptor),
        "a released pin no longer protects or reads its descriptor"
    );
    fixture
        .storage
        .put_raw(&descriptor, original, WritePrecondition::None)
        .await
        .unwrap();

    assert_snapshot_read_denied(
        &flow,
        &read_path,
        read_token,
        &read_request,
        StatusCode::CONFLICT,
    )
    .await;
    let mut complete = attempt.clone();
    complete
        .as_object_mut()
        .unwrap()
        .insert("outcome".into(), json!("SUCCEEDED"));
    let completed = format!("/worker-pull/api/v1/tasks/{task_id}/completed");
    // Neither callback requires a claim replay to discover the selected release.
    assert_eq!(
        post_json(&flow, &completed, callback_token, complete)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        post_json(&flow, &heartbeat, callback_token, attempt)
            .await
            .0,
        StatusCode::CONFLICT
    );
    for _ in 0..2 {
        let (status, ended) = post_json(&flow, CLAIM, SESSION, claim.clone()).await;
        assert_eq!(status, StatusCode::OK, "{ended}");
        assert_eq!(ended, json!({"status": "expired"}));
    }
    let (status, replay) = post_json(&flow, &runs, &token, request("pinned-reader")).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay.get("state"), Some(&json!("CANCELLED")));

    if r2_account.is_none() {
        check_legacy_snapshot_submitters(&flow, &fixture, host_config, &plan, binding.key, SESSION)
            .await;
    }

    let api_token = table_read_rs256_jwt(TENANT, WORKSPACE, MANUAL_TRIGGER_FALLBACK_USER_ID);
    let (status, cancelled) =
        post_json(&flow, &runs, &api_token, request("cancelled-reader")).await;
    assert_eq!(status, StatusCode::CREATED, "{cancelled}");
    let (status, replay) = post_json(&flow, &runs, &api_token, request("cancelled-reader")).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(cancelled.get("planId"), replay.get("planId"));
    let cancelled_worker = claim_and_start_snapshot(&flow, SESSION, "cancelled-claim").await;
    let (path, capability, body) = snapshot_read_request(&cancelled_worker);
    let (status, bundle) = post_json(&flow, &path, capability, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    let actor_hash = format!(
        "{:x}",
        Sha256::digest(MANUAL_TRIGGER_FALLBACK_USER_ID.as_bytes())
    );
    assert_eq!(
        bundle
            .pointer("/authorization/principal_sha256")
            .and_then(Value::as_str),
        Some(actor_hash.as_str())
    );
    let cancel_path = format!(
        "{runs}/{}/cancel",
        cancelled.get("runId").and_then(Value::as_str).unwrap()
    );
    assert_eq!(
        post_json(&flow, &cancel_path, &token, json!({})).await.0,
        StatusCode::OK
    );
    assert_snapshot_read_denied(&flow, &path, capability, &body, StatusCode::CONFLICT).await;

    let mut short_lease = manifest(1, s2_id);
    *short_lease.get_mut("codeVersionId").unwrap() = json!("snapshot-fixture-short-lease");
    short_lease
        .pointer_mut("/assets/0")
        .and_then(Value::as_object_mut)
        .unwrap()
        .insert("execution".into(), json!({"heartbeatTimeoutSec": 2}));
    assert_eq!(
        post_json(&flow, &manifests, &token, short_lease).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        post_json(&flow, &runs, &token, request("expiring-reader"))
            .await
            .0,
        StatusCode::CREATED
    );
    let expiring_worker = claim_and_start_snapshot(&flow, SESSION, "expiring-claim").await;
    let (path, capability, body) = snapshot_read_request(&expiring_worker);
    *interrupt_read.0.lock().unwrap() = Some(Box::new(|| {
        std::thread::sleep(Duration::from_millis(2_100));
    }));
    let (status, response) = post_json(&flow, &path, capability, body.clone()).await;
    assert!(
        matches!(
            status,
            StatusCode::CONFLICT | StatusCode::SERVICE_UNAVAILABLE
        ),
        "{response}"
    );
    assert!(response.get("input_identity").is_none() && response.get("objects").is_none());
    assert!(interrupt_read.0.lock().unwrap().is_none());
    assert_snapshot_read_denied(&flow, &path, capability, &body, StatusCode::CONFLICT).await;

    assert_eq!(
        post_json(&flow, &runs, &token, request("completed-reader"))
            .await
            .0,
        StatusCode::CREATED
    );
    let completed_worker = claim_and_start_snapshot(&flow, SESSION, "completed-claim").await;
    let (path, capability, body) = snapshot_read_request(&completed_worker);
    revoke_fixture_select(&fixture, READER).await;
    assert_snapshot_read_denied(&flow, &path, capability, &body, StatusCode::FORBIDDEN).await;
    let completion_path = task_callback_path(&completed_worker, "completed");
    let mut complete = snapshot_callback_body(&completed_worker);
    complete
        .as_object_mut()
        .unwrap()
        .insert("outcome".into(), json!("SUCCEEDED"));
    let (status, completion) =
        post_json(&flow, &completion_path, capability, complete.clone()).await;
    assert_eq!(status, StatusCode::OK, "{completion}");
    assert_snapshot_read_denied(&flow, &path, capability, &body, StatusCode::CONFLICT).await;
    assert_eq!(
        post_json(&flow, &completion_path, capability, complete).await,
        (StatusCode::OK, completion)
    );
}

async fn workspace_versions(storage: &ScopedStorage) -> BTreeMap<String, String> {
    storage
        .list_meta("")
        .await
        .unwrap()
        .into_iter()
        .map(|record| (record.path.to_string(), record.version))
        .collect()
}

async fn assert_invalid_r2_reader_profiles(
    storage: &ScopedStorage,
    storage_root: &str,
    valid: Value,
) {
    use arco_core::lifecycle::{Lifecycle, LifecycleConfig};

    let before = workspace_versions(storage).await;
    let path = tempfile::NamedTempFile::new().unwrap();
    let mut config = production_rs256_config(storage_root);
    config.task_token.hs256_secret = "synthetic-snapshot-task-secret-32".to_string().into();
    config.task_token.issuer = Some(JWT_ISSUER.into());
    config.task_token.audience = Some(JWT_AUDIENCE.into());
    config.worker_pull_pilot_path = Some(path.path().into());
    for (field, value) in [
        (
            "/snapshotRetentionR2/accountId",
            json!("00000000000000000000000000000000"),
        ),
        ("/snapshotRetentionR2/bucket", json!("wrong-bucket")),
        ("/snapshotRetentionR2/tenant", json!("wrong-tenant")),
        ("/snapshotRetentionR2/workspace", json!("wrong-workspace")),
        (
            "/snapshotRetentionR2/snapshotWorkspace/application_id",
            json!("wrong-app"),
        ),
        (
            "/snapshotRetentionR2/deletionBoundaryAttestation/privateIsolatedBucket",
            json!(false),
        ),
        (
            "/snapshotRetentionR2/deletionBoundaryAttestation/evidenceRef",
            json!(""),
        ),
        ("/snapshotWorkspace", Value::Null),
    ] {
        let mut wrong = valid.clone();
        *wrong.pointer_mut(field).unwrap() = value;
        std::fs::write(path.path(), serde_json::to_vec(&wrong).unwrap()).unwrap();
        let server = ServerBuilder::new()
            .config(config.clone())
            .storage_backend(storage.backend().clone())
            .build();
        let error = server
            .bind(Lifecycle::new(LifecycleConfig::default()))
            .await
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("invalid R2 snapshot reader retention profile"),
            "{field}: {error}"
        );
    }
    let mut extra_prefix = valid.clone();
    extra_prefix
        .as_object_mut()
        .unwrap()
        .insert("storagePrefix".into(), json!("extra"));
    let mut separate = config.clone();
    separate.storage.managed_delta_root = Some(format!("{storage_root}/separate"));
    let mut different_root = config.clone();
    different_root.storage.bucket = Some("s3://wrong-bucket".into());
    let memory: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    for (pilot, config, backend) in [
        (&valid, &config, memory),
        (
            &valid,
            &config,
            arco_storage::from_bucket("s3://wrong-bucket").unwrap(),
        ),
        (&extra_prefix, &config, storage.backend().clone()),
        (&valid, &separate, storage.backend().clone()),
        (&valid, &different_root, storage.backend().clone()),
    ] {
        std::fs::write(path.path(), serde_json::to_vec(pilot).unwrap()).unwrap();
        let server = ServerBuilder::new()
            .config(config.clone())
            .storage_backend(backend)
            .build();
        let error = server
            .bind(Lifecycle::new(LifecycleConfig::default()))
            .await
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("invalid R2 snapshot reader retention profile"),
            "{error}"
        );
    }
    assert_eq!(workspace_versions(storage).await, before);
}

async fn check_legacy_snapshot_submitters(
    flow: &Router,
    fixture: &TableReadFixture,
    host_config: Value,
    accepted: &arco_flow::orchestration::accepted_plan::AcceptedRunPlan,
    key: arco_core::managed_delta_snapshot::ManagedDeltaSnapshotKey,
    session: &str,
) {
    use arco_flow::orchestration::events::MANUAL_TRIGGER_FALLBACK_USER_ID;
    use arco_flow::orchestration::worker_pull::{PullError, WorkerPull};
    use arco_uc::context::UnityCatalogRequestContext;
    use arco_uc::{MetastorePermissionSource, UnityCatalogConfig, UnityCatalogState};

    let storage = &fixture.storage;
    let backend = storage.backend().clone();
    let uc = UnityCatalogState::with_config(
        backend.clone(),
        UnityCatalogConfig {
            table_reads_enabled: true,
            table_read_storage_root: Some(STORAGE_ROOT.into()),
            ..UnityCatalogConfig::default()
        },
    )
    .with_permission_source(Arc::new(MetastorePermissionSource::new(backend)));
    let ctx = UnityCatalogRequestContext {
        tenant: TENANT.into(),
        workspace: WORKSPACE.into(),
        request_id: "legacy-snapshot-submitter-fixture".into(),
        user_id: Some(READER.into()),
        idempotency_key: None,
    };
    let host = WorkerPull::new(
        storage.clone(),
        serde_json::from_value(host_config).unwrap(),
    )
    .unwrap()
    .with_snapshot_hold_check(key.workspace.clone(), |storage, plan, binding, now| {
        Box::pin(async move {
            let reference = binding.arco_reference(storage).unwrap();
            arco_catalog::managed_delta_snapshot::reader_hold_deadline(
                storage,
                plan,
                &binding.reader_lease_ref,
                &reference,
                now,
                None,
            )
            .await
            .map_err(|_| PullError::Retryable("fixture reader hold could not be verified"))
        })
    });

    for (audit_actor, expected) in [
        (READER, StatusCode::OK),
        (MANUAL_TRIGGER_FALLBACK_USER_ID, StatusCode::CONFLICT),
    ] {
        let legacy = legacy_snapshot_plan(&uc, &ctx, accepted, &key, audit_actor).await;
        host.accept_plan(&legacy).await.unwrap();
        let envelope =
            claim_and_start_snapshot(flow, session, &format!("legacy-{audit_actor}")).await;
        let (path, capability, request) = snapshot_read_request(&envelope);
        let (status, response) = post_json(flow, &path, capability, request).await;
        assert_eq!(status, expected, "{response}");
        if expected == StatusCode::CONFLICT {
            assert_eq!(
                response.get("error").and_then(Value::as_str),
                Some("managed snapshot submitter is unavailable")
            );
            assert!(response.get("input_identity").is_none() && response.get("objects").is_none());
        }
        let mut complete = snapshot_callback_body(&envelope);
        complete
            .as_object_mut()
            .unwrap()
            .insert("outcome".into(), json!("SUCCEEDED"));
        assert_eq!(
            post_json(
                flow,
                &task_callback_path(&envelope, "completed"),
                capability,
                complete
            )
            .await
            .0,
            StatusCode::OK
        );
    }
}

async fn legacy_snapshot_plan(
    uc: &arco_uc::UnityCatalogState,
    ctx: &arco_uc::context::UnityCatalogRequestContext,
    accepted: &arco_flow::orchestration::accepted_plan::AcceptedRunPlan,
    key: &arco_core::managed_delta_snapshot::ManagedDeltaSnapshotKey,
    audit_actor: &str,
) -> arco_flow::orchestration::accepted_plan::AcceptedRunPlan {
    use arco_core::managed_delta_snapshot::{
        MANAGED_DELTA_SNAPSHOT_PAYLOAD, ManagedDeltaSnapshotBinding,
    };
    use arco_flow::orchestration::events::{
        OrchestrationEvent, OrchestrationEventData, TriggerInfo,
    };

    let run_id = ulid::Ulid::new().to_string();
    let plan_id = ulid::Ulid::new().to_string();
    let (reference, lease) = arco_uc::routes::table_reads::retain_managed_delta_input(
        uc,
        ctx,
        key.table_id.parse().unwrap(),
        key.delta_version.try_into().unwrap(),
        &key.snapshot_id,
        &plan_id,
        None,
    )
    .await
    .unwrap();
    let mut legacy = accepted.clone();
    let tasks = legacy.planned_tasks().unwrap().to_vec();
    let task = tasks.first().unwrap();
    let binding = ManagedDeltaSnapshotBinding {
        key: key.clone(),
        reader_lease_ref: lease,
        descriptor_sha256: reference.descriptor_sha256,
    };
    legacy
        .task_payloads
        .get_mut(&task.key)
        .and_then(Value::as_object_mut)
        .unwrap()
        .insert(MANAGED_DELTA_SNAPSHOT_PAYLOAD.into(), json!(binding));
    legacy.version = 1;
    legacy.events = vec![
        OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::RunTriggered {
                run_id: run_id.clone(),
                plan_id: plan_id.clone(),
                trigger: TriggerInfo::Manual {
                    user_id: audit_actor.into(),
                },
                root_assets: Vec::new(),
                run_key: Some(format!("legacy-{audit_actor}")),
                labels: std::collections::HashMap::new(),
                code_version: None,
            },
        ),
        OrchestrationEvent::new(
            TENANT,
            WORKSPACE,
            OrchestrationEventData::PlanCreated {
                run_id,
                plan_id,
                tasks,
            },
        ),
    ];
    legacy.with_rivers_retry_policy().unwrap()
}

#[derive(Default)]
struct InterruptSnapshotRead(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl arco_core::audit::AuditSink for InterruptSnapshotRead {
    fn emit(&self, event: arco_core::audit::AuditEvent) {
        if event.resource.starts_with("uc_table_read:") {
            let interrupt = self.0.lock().unwrap().take();
            if let Some(interrupt) = interrupt {
                interrupt();
            }
        }
    }
}

fn task_callback_path(envelope: &Value, operation: &str) -> String {
    let task_id = envelope.get("taskId").and_then(Value::as_str).unwrap();
    format!("/worker-pull/api/v1/tasks/{task_id}/{operation}")
}

fn snapshot_callback_body(envelope: &Value) -> Value {
    json!({
        "attempt": envelope.get("attempt").unwrap(),
        "attemptId": envelope.get("attemptId").unwrap(),
        "workerId": "worker",
    })
}

fn snapshot_read_request(envelope: &Value) -> (String, &str, Value) {
    let path = task_callback_path(envelope, "managed-snapshot/read");
    let capability = envelope.get("taskToken").and_then(Value::as_str).unwrap();
    let mut request = snapshot_callback_body(envelope);
    let key = envelope
        .pointer("/payload/managedDeltaSnapshot/key")
        .unwrap();
    request
        .as_object_mut()
        .unwrap()
        .insert("snapshotKey".into(), key.clone());
    (path, capability, request)
}

async fn claim_and_start_snapshot(flow: &Router, session: &str, request_id: &str) -> Value {
    let (status, claim) = post_json(
        flow,
        "/worker-pull/api/v1/tasks/claim",
        session,
        json!({"requestId": request_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claim}");
    let envelope = claim.pointer("/grant/envelope").unwrap();
    let (status, started) = post_json(
        flow,
        &task_callback_path(envelope, "started"),
        envelope.get("taskToken").and_then(Value::as_str).unwrap(),
        snapshot_callback_body(envelope),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{started}");
    envelope.clone()
}

async fn assert_snapshot_read_denied(
    flow: &Router,
    path: &str,
    token: &str,
    body: &Value,
    expected: StatusCode,
) {
    let (status, response) = post_json(flow, path, token, body.clone()).await;
    assert_eq!(status, expected, "{response}");
    assert!(response.get("input_identity").is_none() && response.get("objects").is_none());
}

async fn exercise_worker_snapshot_read(
    flow: &Router,
    wrong_mapping: &Router,
    fixture: &TableReadFixture,
    paths: &DeltaPaths,
    envelope: &Value,
    s1: &Value,
) {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let (path, capability, body) = snapshot_read_request(envelope);
    let select_jwt = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    assert_snapshot_read_denied(flow, &path, &select_jwt, &body, StatusCode::UNAUTHORIZED).await;
    assert_snapshot_read_denied(
        wrong_mapping,
        &path,
        capability,
        &body,
        StatusCode::CONFLICT,
    )
    .await;
    for (field, value, expected) in [
        (
            "attemptId",
            json!("wrong-attempt"),
            StatusCode::UNAUTHORIZED,
        ),
        ("workerId", json!("other"), StatusCode::UNAUTHORIZED),
        ("snapshotKey/delta_version", json!(1), StatusCode::CONFLICT),
        (
            "snapshotKey/workspace/workspace_id",
            json!("foreign-workspace"),
            StatusCode::CONFLICT,
        ),
    ] {
        let mut mismatch = body.clone();
        *mismatch.pointer_mut(&format!("/{field}")).unwrap() = value;
        assert_snapshot_read_denied(flow, &path, capability, &mismatch, expected).await;
    }

    let (status, bundle) = post_json(flow, &path, capability, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    assert_eq!(bundle.get("input_identity"), Some(s1));
    let objects = bundle.get("objects").and_then(Value::as_array).unwrap();
    assert_eq!(objects.len(), 2);
    for (object, relative) in objects
        .iter()
        .zip(["_delta_log/00000000000000000000.json", "orders-0.parquet"])
    {
        assert_eq!(object.get("path").and_then(Value::as_str), Some(relative));
        let source = format!("{}/{relative}", paths.table_root());
        let original = fixture.storage.get_raw(&source).await.unwrap();
        assert_eq!(
            STANDARD
                .decode(object.get("data_base64").and_then(Value::as_str).unwrap())
                .unwrap(),
            original.as_ref()
        );
        fixture
            .storage
            .put_raw(
                &source,
                Bytes::from(vec![0; original.len()]),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert_snapshot_read_denied(flow, &path, capability, &body, StatusCode::CONFLICT).await;
        fixture.storage.delete(&source).await.unwrap();
        assert_snapshot_read_denied(flow, &path, capability, &body, StatusCode::NOT_FOUND).await;
        fixture
            .storage
            .put_raw(&source, original, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    set_fixture_storage_binding(fixture, LifecycleState::Deleted).await;
    assert_snapshot_read_denied(flow, &path, capability, &body, StatusCode::FORBIDDEN).await;
    set_fixture_storage_binding(fixture, LifecycleState::Active).await;
    assert_eq!(
        post_json(flow, &path, capability, body).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn production_owner_path_rejects_replaced_committed_delta_objects() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (fixture, router, paths) = managed_delta_fixture(backend, STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let payload = delta_orders_commit(&fixture, &paths, 0, &[1_000, -200], None).await;
    commit_delta(&router, &fixture.table_id, &token, 0, &payload).await;

    let descriptor_path = extension_path("table-descriptors", &fixture.table_id);
    for path in [
        paths.delta_log_json(0).unwrap(),
        format!("{}/orders-0.parquet", paths.table_root()),
    ] {
        let original = fixture.storage.get_raw(&path).await.unwrap();
        let mut replacement = original.to_vec();
        replacement[0] ^= 1;
        fixture
            .storage
            .put_raw(&path, replacement.into(), WritePrecondition::None)
            .await
            .unwrap();
        let (status, error) = post_json(
            &router,
            &descriptor_path,
            &token,
            json!({"delta_version": 0}),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
        assert_eq!(
            error.pointer("/error/message").and_then(Value::as_str),
            Some("delta_read_object_identity_mismatch")
        );
        fixture
            .storage
            .put_raw(&path, original, WritePrecondition::None)
            .await
            .unwrap();
    }
}

#[cfg(feature = "aws")]
#[tokio::test]
#[ignore = "requires fresh MinIO and a pinned delta-rs Python environment"]
async fn production_owner_path_minio_native_delta() {
    let bucket = std::env::var("ARCO_DELTA_PROOF_BUCKET").expect("fresh MinIO s3:// bucket");
    let evidence = std::env::var("ARCO_DELTA_PROOF_EVIDENCE").expect("fresh proof directory");
    let backend = arco_storage::from_bucket(&bucket).expect("real S3 adapter");
    exercise_delta_owner_reads(backend, &bucket, Some(Path::new(&evidence))).await;
}

async fn exercise_delta_owner_reads(
    backend: Arc<dyn StorageBackend>,
    storage_root: &str,
    evidence: Option<&Path>,
) {
    let (fixture, router, paths) =
        managed_delta_fixture(Arc::clone(&backend), storage_root, WORKSPACE).await;
    let txn = delta_orders_commit(&fixture, &paths, 0, &[1_000, -200], None).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let descriptor_path = extension_path("table-descriptors", &fixture.table_id);
    commit_delta(&router, &fixture.table_id, &token, 0, &txn).await;

    let (status, first_descriptor) = post_json(
        &router,
        &descriptor_path,
        &token,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first_descriptor}");
    let first_identity = first_descriptor.get("input_identity").unwrap();
    assert_eq!(
        first_identity.get("table_id").and_then(Value::as_str),
        Some(fixture.table_id.as_str())
    );
    assert_eq!(
        first_identity.get("delta_version").and_then(Value::as_i64),
        Some(0)
    );
    assert_eq!(
        first_descriptor
            .pointer("/schema/0/name")
            .and_then(Value::as_str),
        Some("day")
    );
    assert_eq!(
        first_descriptor
            .pointer("/units/amount_cents")
            .and_then(Value::as_str),
        Some("USD cents")
    );
    let first_pin = first_identity
        .get("snapshot_id")
        .and_then(Value::as_str)
        .unwrap();
    let txn = delta_orders_commit(&fixture, &paths, 1, &[300], None).await;
    commit_delta(&router, &fixture.table_id, &token, 1, &txn).await;

    for expected in [(0, 800, 2), (1, 1_100, 3)] {
        assert_delta_snapshot(
            &router,
            &fixture.table_id,
            &token,
            first_identity,
            expected,
            evidence,
        )
        .await;
    }
    assert_delta_read_denials(
        backend,
        storage_root,
        &router,
        &fixture,
        &paths,
        first_pin,
        evidence,
    )
    .await;
}

async fn assert_delta_snapshot(
    router: &Router,
    table_id: &str,
    token: &str,
    first_identity: &Value,
    expected: (i64, i64, i64),
    evidence: Option<&Path>,
) {
    let (version, amount, count) = expected;
    let first_pin = first_identity
        .get("snapshot_id")
        .and_then(Value::as_str)
        .unwrap();
    let descriptor_path = extension_path("table-descriptors", table_id);
    let read_path = extension_path("table-reads", table_id);
    let describe = if version == 0 {
        json!({"delta_version": version, "expected_snapshot_id": first_pin})
    } else {
        json!({"delta_version": version})
    };
    let (status, descriptor) = post_json(router, &descriptor_path, token, describe.clone()).await;
    assert_eq!(status, StatusCode::OK, "{descriptor}");
    let identity = descriptor.get("input_identity").unwrap();
    let pin = identity.get("snapshot_id").and_then(Value::as_str).unwrap();
    assert_eq!(
        identity.get("table_id").and_then(Value::as_str),
        Some(table_id)
    );
    assert_eq!(
        identity.get("workspace").and_then(Value::as_str),
        Some(WORKSPACE)
    );
    assert_eq!(
        identity.get("delta_version").and_then(Value::as_i64),
        Some(version)
    );
    if version == 0 {
        assert_eq!(identity, first_identity);
    } else {
        assert_ne!(pin, first_pin);
    }
    let read = json!({"delta_version": version, "expected_snapshot_id": pin});
    let (status, bundle) = post_json(router, &read_path, token, read.clone()).await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    assert_eq!(bundle.get("input_identity"), Some(identity));
    assert_eq!(
        bundle
            .get("objects")
            .and_then(Value::as_array)
            .unwrap()
            .len(),
        2 * (usize::try_from(version).unwrap() + 1)
    );
    if let Some(dir) = evidence {
        write_proof_json(
            dir,
            &format!("v{version}-requests.json"),
            &json!({
                "describe": {"method": "POST", "path": descriptor_path, "body": describe},
                "read": {"method": "POST", "path": read_path, "body": read},
            }),
        );
        let observed = run_native_delta_reader(dir, version, &descriptor, &bundle);
        assert_eq!(
            observed.get("table_id").and_then(Value::as_str),
            Some(table_id)
        );
        assert_eq!(
            observed.get("snapshot_id").and_then(Value::as_str),
            Some(pin)
        );
        assert_eq!(
            observed.get("delta_version").and_then(Value::as_i64),
            Some(version)
        );
        assert_eq!(
            observed.get("total_cents").and_then(Value::as_i64),
            Some(amount)
        );
        assert_eq!(
            observed.get("order_count").and_then(Value::as_i64),
            Some(count)
        );
    }
}

async fn assert_delta_read_denials(
    backend: Arc<dyn StorageBackend>,
    storage_root: &str,
    router: &Router,
    fixture: &TableReadFixture,
    paths: &DeltaPaths,
    first_pin: &str,
    evidence: Option<&Path>,
) {
    let pinned_v0 = json!({"delta_version": 0, "expected_snapshot_id": first_pin});
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let descriptor_path = extension_path("table-descriptors", &fixture.table_id);
    let read_path = extension_path("table-reads", &fixture.table_id);
    let [
        (unsupported_id, unsupported_token),
        (outside_id, outside_token),
    ] = commit_delta_denial_tables(backend, storage_root, router).await;
    let uncommitted_path = paths.delta_log_json(2).unwrap();
    fixture
        .storage
        .put_raw(
            &uncommitted_path,
            Bytes::from_static(b"{\"commitInfo\":{}}\n"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let mut denials = BTreeMap::new();
    for (name, path, bearer, request, expected_status, reason) in [
        (
            "cross_workspace",
            read_path.clone(),
            unsupported_token.as_str(),
            pinned_v0.clone(),
            StatusCode::FORBIDDEN,
            None,
        ),
        (
            "bad_pin",
            read_path.clone(),
            token.as_str(),
            json!({"delta_version": 0, "expected_snapshot_id": "0".repeat(64)}),
            StatusCode::CONFLICT,
            Some("table_read_snapshot_mismatch"),
        ),
        (
            "pin_for_wrong_version",
            read_path.clone(),
            token.as_str(),
            json!({"delta_version": 1, "expected_snapshot_id": first_pin}),
            StatusCode::CONFLICT,
            Some("table_read_snapshot_mismatch"),
        ),
        (
            "missing_pin",
            read_path.clone(),
            token.as_str(),
            json!({"delta_version": 0}),
            StatusCode::BAD_REQUEST,
            Some("delta_read_pin_required"),
        ),
        (
            "uncommitted_object_present",
            descriptor_path.clone(),
            token.as_str(),
            json!({"delta_version": 2}),
            StatusCode::NOT_FOUND,
            Some("delta_read_version_not_committed"),
        ),
        (
            "unsupported_feature",
            extension_path("table-descriptors", &unsupported_id),
            unsupported_token.as_str(),
            json!({"delta_version": 0}),
            StatusCode::BAD_REQUEST,
            Some("delta_read_unsupported_log"),
        ),
        (
            "out_of_scope_object",
            extension_path("table-descriptors", &outside_id),
            outside_token.as_str(),
            json!({"delta_version": 0}),
            StatusCode::BAD_REQUEST,
            Some("delta_read_out_of_scope_object"),
        ),
    ] {
        let (status, error) = post_json(router, &path, bearer, request.clone()).await;
        assert_eq!(status, expected_status, "{name}: {error}");
        if let Some(reason) = reason {
            assert_eq!(
                error.pointer("/error/message").and_then(Value::as_str),
                Some(reason),
                "{name}: {error}"
            );
        }
        denials.insert(
            name,
            json!({
                "path": path, "request": request, "status": status.as_u16(), "response": error,
            }),
        );
    }
    denials.extend(assert_delta_revocations(router, fixture, &read_path, &token, &pinned_v0).await);
    if let Some(dir) = evidence {
        write_proof_json(dir, "denials.json", &json!(denials));
    }
}

async fn assert_delta_revocations(
    router: &Router,
    fixture: &TableReadFixture,
    read_path: &str,
    token: &str,
    pinned_v0: &Value,
) -> [(&'static str, Value); 2] {
    set_fixture_storage_binding(fixture, LifecycleState::Deleted).await;
    let (status, error) = post_json(router, read_path, token, pinned_v0.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    let storage_denial = (
        "governance_binding_revoked_after_descriptor",
        json!({
            "path": read_path, "request": pinned_v0, "status": status.as_u16(), "response": error,
        }),
    );
    set_fixture_storage_binding(fixture, LifecycleState::Active).await;
    let (status, bundle) = post_json(router, read_path, token, pinned_v0.clone()).await;
    assert_eq!(status, StatusCode::OK, "{bundle}");

    revoke_fixture_select(fixture, READER).await;
    let (status, error) = post_json(router, read_path, token, pinned_v0.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    let select_denial = (
        "select_revoked_after_descriptor",
        json!({
            "path": read_path, "request": pinned_v0, "status": status.as_u16(), "response": error,
        }),
    );
    [storage_denial, select_denial]
}

async fn commit_delta_denial_tables(
    backend: Arc<dyn StorageBackend>,
    storage_root: &str,
    router: &Router,
) -> [(String, String); 2] {
    let (unsupported, _, unsupported_paths) =
        managed_delta_fixture(Arc::clone(&backend), storage_root, "feature_control").await;
    let unsupported_token = table_read_rs256_jwt(TENANT, "feature_control", READER);
    let txn = delta_orders_commit(
        &unsupported,
        &unsupported_paths,
        0,
        &[300],
        Some(json!({
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"],
        })),
    )
    .await;
    commit_delta(router, &unsupported.table_id, &unsupported_token, 0, &txn).await;

    let (outside, _, outside_paths) =
        managed_delta_fixture(backend, storage_root, "path_control").await;
    let outside_token = table_read_rs256_jwt(TENANT, "path_control", READER);
    let txn = delta_orders_commit(&outside, &outside_paths, 0, &[300], None)
        .await
        .replace("orders-0.parquet", "../orders-0.parquet");
    commit_delta(router, &outside.table_id, &outside_token, 0, &txn).await;
    [
        (unsupported.table_id, unsupported_token),
        (outside.table_id, outside_token),
    ]
}

async fn set_fixture_storage_binding(fixture: &TableReadFixture, lifecycle_state: LifecycleState) {
    let scope = ControlPlaneScope::workspace_alias(&fixture.tenant, &fixture.workspace).unwrap();
    let ledger = MetastoreLedger::new(fixture.storage.clone()).unwrap();
    let sequence = next_fixture_sequence(&ledger).await;
    let event = MetastoreEvent::new_scoped(
        &scope,
        format!("table_read_change_binding_{sequence}"),
        sequence,
        MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
            binding_id: "binding_table_read".to_string(),
            workspace_id: fixture.workspace.clone(),
            object_id: "location_table_read".to_string(),
            object_type: "EXTERNAL_LOCATION".to_string(),
            owner: "owner".to_string(),
            lifecycle_state,
            updated_at_ms: 1_800_000_000_010 + i64::try_from(sequence).unwrap(),
            properties: BTreeMap::new(),
        }),
    );
    ledger.append_event(&event).await.unwrap();
    publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
        .await
        .unwrap();
}

fn write_proof_json(directory: &Path, name: &str, content: &Value) -> std::path::PathBuf {
    let path = directory.join(name);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    serde_json::to_writer_pretty(file, content).unwrap();
    path
}

fn run_native_delta_reader(dir: &Path, version: i64, descriptor: &Value, bundle: &Value) -> Value {
    let descriptor = write_proof_json(dir, &format!("v{version}-descriptor.json"), descriptor);
    let bundle = write_proof_json(dir, &format!("v{version}-bundle.json"), bundle);
    let python = std::env::var_os("ARCO_DELTA_PROOF_PYTHON").expect("pinned Delta reader Python");
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/read_native_delta_snapshot.py");
    let result = std::process::Command::new(python)
        .env_clear()
        .arg("-B")
        .arg(script)
        .arg(descriptor)
        .arg(bundle)
        .output()
        .expect("execute native Delta reader");
    std::fs::write(
        dir.join(format!("v{version}-reader.stderr")),
        &result.stderr,
    )
    .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let observed = serde_json::from_slice(&result.stdout).expect("native Delta reader result");
    write_proof_json(dir, &format!("v{version}-observed.json"), &observed);
    observed
}

#[tokio::test]
async fn production_owner_path_rejects_unimplemented_enforcement_selector() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({ "enforcement": { "row_filter": "attempted" } }),
        ))
        .await
        .expect("UC response");

    assert_uc_error(
        response,
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        Some("table_read_request_invalid"),
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_rejects_invalid_parquet_before_disclosure() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        TENANT,
        WORKSPACE,
        None,
        "parquet",
        Bytes::from_static(b"not a parquet object"),
        true,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(
        response,
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        Some("table_read_invalid_parquet"),
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_enforces_eight_mib_object_limit() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture_in_scope(
        Arc::clone(&backend),
        TENANT,
        WORKSPACE,
        None,
        "parquet",
        Bytes::from(vec![0; 8 * 1024 * 1024 + 1]),
        true,
    )
    .await;
    let router = production_router(backend);

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("UC response");

    assert_uc_error(
        response,
        StatusCode::PAYLOAD_TOO_LARGE,
        "PAYLOAD_TOO_LARGE",
        Some("table_read_object_too_large"),
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_rejects_expected_snapshot_after_object_replacement() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let initial = router
        .clone()
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("initial UC response");
    assert_eq!(initial.status(), StatusCode::OK);
    let expected_snapshot_id = table_read_header(&initial, "X-Arco-Table-Read-Snapshot-Id");

    let pinned = router
        .clone()
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({ "expected_snapshot_id": expected_snapshot_id.clone() }),
        ))
        .await
        .expect("pinned UC response");
    assert_eq!(pinned.status(), StatusCode::OK);
    assert_eq!(
        table_read_header(&pinned, "X-Arco-Table-Read-Snapshot-Id"),
        expected_snapshot_id
    );

    replace_fixture_object(&fixture, single_column_parquet_with_value(84)).await;

    let response = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({ "expected_snapshot_id": expected_snapshot_id }),
        ))
        .await
        .expect("replaced-object UC response");

    assert_uc_error(
        response,
        StatusCode::CONFLICT,
        "CONFLICT",
        Some("table_read_snapshot_mismatch"),
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_descriptor_pin_rejects_changed_snapshot() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);
    let initial = router
        .clone()
        .oneshot(table_descriptor_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("initial descriptor response");
    assert_eq!(initial.status(), StatusCode::OK);
    let descriptor: Value = serde_json::from_slice(
        &to_bytes(initial.into_body(), usize::MAX)
            .await
            .expect("initial descriptor body"),
    )
    .expect("initial descriptor JSON");
    let snapshot = descriptor["input_identity"]["snapshot_id"]
        .as_str()
        .expect("descriptor snapshot")
        .to_string();
    replace_fixture_object(&fixture, single_column_parquet_with_value(84)).await;
    let response = router
        .oneshot(table_descriptor_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({ "expected_snapshot_id": snapshot }),
        ))
        .await
        .expect("changed descriptor response");
    assert_uc_error(
        response,
        StatusCode::CONFLICT,
        "CONFLICT",
        Some("table_read_snapshot_mismatch"),
    )
    .await;
}

#[tokio::test]
async fn production_owner_path_snapshot_excludes_unrelated_authorization_watermark() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_router(backend);

    let initial = router
        .clone()
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("initial UC response");
    assert_eq!(initial.status(), StatusCode::OK);
    let initial_snapshot_id = table_read_header(&initial, "X-Arco-Table-Read-Snapshot-Id");
    let initial_watermark = table_read_header(&initial, "X-Arco-Table-Read-Permission-Watermark");

    append_unrelated_principal(&fixture).await;

    let current = router
        .oneshot(table_read_request(
            &fixture.table_id,
            READER,
            &serde_json::json!({}),
        ))
        .await
        .expect("current UC response");
    assert_eq!(current.status(), StatusCode::OK);
    assert_eq!(
        table_read_header(&current, "X-Arco-Table-Read-Snapshot-Id"),
        initial_snapshot_id
    );
    assert_ne!(
        table_read_header(&current, "X-Arco-Table-Read-Permission-Watermark"),
        initial_watermark
    );
}

#[tokio::test]
async fn production_owner_path_accepts_rs256_bearer_without_debug_headers() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let router = production_rs256_router(backend, STORAGE_ROOT);
    let jwt = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let request = table_read_bearer_request(&fixture.table_id, &jwt, &serde_json::json!({}));
    assert!(request.headers().get("X-Tenant-Id").is_none());
    assert!(request.headers().get("X-Workspace-Id").is_none());
    assert!(request.headers().get("X-User-Id").is_none());

    let response = router.oneshot(request).await.expect("RS256 UC response");

    assert_eq!(response.status(), StatusCode::OK);
}

fn production_router(backend: Arc<MemoryBackend>) -> Router {
    production_router_with_gate(backend, true)
}

fn production_router_with_gate(backend: Arc<MemoryBackend>, table_reads_enabled: bool) -> Router {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.storage.bucket = Some(STORAGE_ROOT.to_string());
    config.unity_catalog.enabled = true;
    config.unity_catalog.table_reads_enabled = table_reads_enabled;

    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router()
}

fn production_rs256_router(backend: Arc<dyn StorageBackend>, storage_root: &str) -> Router {
    ServerBuilder::new()
        .config(production_rs256_config(storage_root))
        .storage_backend(backend)
        .build()
        .test_router()
}

fn production_rs256_config(storage_root: &str) -> Config {
    let mut config = Config {
        debug: false,
        posture: Posture::Private,
        ..Config::default()
    };
    config.storage.bucket = Some(storage_root.to_string());
    config.unity_catalog.enabled = true;
    config.unity_catalog.table_reads_enabled = true;
    config.jwt = JwtConfig {
        rs256_public_key_pem: Some(TEST_RSA_PUBLIC_KEY_PEM.into()),
        issuer: Some(JWT_ISSUER.to_string()),
        audience: Some(JWT_AUDIENCE.to_string()),
        ..JwtConfig::default()
    };

    config
}

fn table_read_request(table_id: &str, principal: &str, body: &Value) -> Request<Body> {
    table_read_request_in_scope(table_id, TENANT, WORKSPACE, principal, body)
}

fn table_descriptor_request(table_id: &str, principal: &str, body: &Value) -> Request<Body> {
    table_descriptor_request_in_scope(table_id, TENANT, WORKSPACE, principal, body)
}

fn table_descriptor_request_in_scope(
    table_id: &str,
    tenant: &str,
    workspace: &str,
    principal: &str,
    body: &Value,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!(
            "/api/2.1/unity-catalog/extensions/table-descriptors/{table_id}"
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Tenant-Id", tenant)
        .header("X-Workspace-Id", workspace)
        .header("X-User-Id", principal)
        .body(Body::from(body.to_string()))
        .expect("table-descriptor request")
}

fn table_read_request_in_scope(
    table_id: &str,
    tenant: &str,
    workspace: &str,
    principal: &str,
    body: &Value,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!(
            "/api/2.1/unity-catalog/extensions/table-reads/{table_id}"
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Tenant-Id", tenant)
        .header("X-Workspace-Id", workspace)
        .header("X-User-Id", principal)
        .body(Body::from(body.to_string()))
        .expect("table-read request")
}

fn table_read_bearer_request(table_id: &str, bearer: &str, body: &Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!(
            "/api/2.1/unity-catalog/extensions/table-reads/{table_id}"
        ))
        .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("RS256 table-read request")
}

fn table_read_header(response: &Response, name: &str) -> String {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .expect("expected a valid table-read descriptor header")
        .to_string()
}

async fn assert_uc_error(
    response: Response,
    expected_status: StatusCode,
    expected_code: &str,
    expected_message: Option<&str>,
) {
    assert_eq!(response.status(), expected_status);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("UC error body");
    let payload: Value = serde_json::from_slice(&body).expect("UC error response must be JSON");
    assert_eq!(
        payload.pointer("/error/error_code").and_then(Value::as_str),
        Some(expected_code)
    );
    if let Some(expected_message) = expected_message {
        assert_eq!(
            payload.pointer("/error/message").and_then(Value::as_str),
            Some(expected_message)
        );
    }
}

fn table_read_rs256_jwt(tenant: &str, workspace: &str, principal: &str) -> String {
    #[derive(Serialize)]
    struct Claims<'a> {
        tenant: &'a str,
        workspace: &'a str,
        sub: &'a str,
        iss: &'a str,
        aud: &'a str,
        exp: u64,
    }

    let exp = SystemTime::now()
        .checked_add(Duration::from_hours(1))
        .expect("JWT expiry")
        .duration_since(UNIX_EPOCH)
        .expect("system time")
        .as_secs();
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &Claims {
            tenant,
            workspace,
            sub: principal,
            iss: JWT_ISSUER,
            aud: JWT_AUDIENCE,
            exp,
        },
        &jsonwebtoken::EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY_PEM.as_bytes())
            .expect("RSA private test key"),
    )
    .expect("encode RS256 table-read JWT")
}

struct TableReadFixture {
    tenant: String,
    workspace: String,
    table_id: String,
    parquet: Bytes,
    storage: ScopedStorage,
}

async fn seed_table_read_fixture(backend: Arc<MemoryBackend>) -> TableReadFixture {
    seed_table_read_fixture_in_scope(
        backend,
        TENANT,
        WORKSPACE,
        None,
        "parquet",
        single_column_parquet(),
        true,
    )
    .await
}

async fn seed_table_read_fixture_in_scope(
    backend: Arc<MemoryBackend>,
    tenant: &str,
    workspace: &str,
    location: Option<String>,
    format: &str,
    parquet: Bytes,
    publish_projection: bool,
) -> TableReadFixture {
    let storage = ScopedStorage::new(backend, tenant, workspace).expect("scoped storage");
    let location = location.unwrap_or_else(|| {
        format!("{STORAGE_ROOT}/tenant={tenant}/workspace={workspace}/{OBJECT_PATH}")
    });

    let writer = table_read_catalog(&storage).await;
    let table = writer
        .register_table(
            RegisterTableRequest {
                namespace: "analytics".to_string(),
                name: "orders".to_string(),
                description: None,
                location: Some(location),
                format: Some(format.to_string()),
                columns: vec![revenue_column()],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register parquet table");
    storage
        .put_raw(OBJECT_PATH, parquet.clone(), WritePrecondition::None)
        .await
        .expect("write scoped Parquet object");

    seed_table_read_authority(
        &storage,
        STORAGE_ROOT,
        &table.id,
        &table.name,
        READER,
        publish_projection,
    )
    .await;

    TableReadFixture {
        tenant: tenant.to_string(),
        workspace: workspace.to_string(),
        table_id: table.id,
        parquet,
        storage,
    }
}

async fn table_read_catalog(storage: &ScopedStorage) -> CatalogWriter {
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
    writer.initialize().await.expect("initialize catalog");
    writer
        .create_namespace("analytics", None, WriteOptions::default())
        .await
        .expect("create namespace");
    writer
}

fn revenue_column() -> ColumnDefinition {
    ColumnDefinition {
        name: "revenue".to_string(),
        data_type: "INT64".to_string(),
        is_nullable: false,
        ordinal: 0,
        description: None,
    }
}

async fn seed_table_read_authority(
    storage: &ScopedStorage,
    storage_root: &str,
    table_id: &str,
    table_name: &str,
    reader: &str,
    publish_projection: bool,
) {
    let (tenant, workspace) = (storage.tenant_id(), storage.workspace_id());
    let scope = ControlPlaneScope::workspace_alias(tenant, workspace).expect("scope");
    let mutations = [
        (
            "table_read_principal_001",
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: reader.to_string(),
                name: reader.to_string(),
                principal_kind: PrincipalKind::User,
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_000,
                properties: BTreeMap::new(),
            }),
        ),
        (
            "table_read_table_002",
            MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
                object_id: table_id.to_string(),
                object_type: "TABLE".to_string(),
                qualified_name: format!("analytics.{table_name}"),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_001,
                properties: BTreeMap::new(),
            }),
        ),
        (
            "table_read_select_003",
            MetastoreMutation::GrantUpserted(GrantRecord {
                grant_id: "grant_table_read_select".to_string(),
                object_id: table_id.to_string(),
                object_type: "TABLE".to_string(),
                principal_id: reader.to_string(),
                privilege: "SELECT".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_002,
                properties: BTreeMap::new(),
                identity_cut: None,
            }),
        ),
    ];
    let ledger = MetastoreLedger::new(storage.clone()).expect("metastore ledger");
    for (index, (name, mutation)) in mutations
        .into_iter()
        .chain(table_read_storage_mutations(
            storage_root,
            tenant,
            workspace,
        ))
        .enumerate()
    {
        let sequence = u64::try_from(index + 1).unwrap();
        let event = MetastoreEvent::new_scoped(&scope, name, sequence, mutation);
        ledger
            .append_event(&event)
            .await
            .expect("append metastore event");
    }
    if publish_projection {
        publish_current_metastore_projection(storage, &ProjectionRegistry::default())
            .await
            .expect("publish storage-governance projection");
    }
}

fn table_read_storage_mutations(
    storage_root: &str,
    tenant: &str,
    workspace: &str,
) -> [(&'static str, MetastoreMutation); 3] {
    let location_id = "location_table_read";
    [
        (
            "table_read_credential_004",
            MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                credential_id: "credential_table_read".to_string(),
                name: "table-read-storage".to_string(),
                cloud: "s3".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_003,
                properties: BTreeMap::new(),
                secret_material_ref: None,
                encrypted_payload: None,
            }),
        ),
        (
            "table_read_location_005",
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: location_id.to_string(),
                name: "table-read-root".to_string(),
                url: format!("{storage_root}/tenant={tenant}/workspace={workspace}/"),
                credential_id: "credential_table_read".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_004,
                properties: BTreeMap::new(),
            }),
        ),
        (
            "table_read_binding_006",
            MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
                binding_id: "binding_table_read".to_string(),
                workspace_id: workspace.to_string(),
                object_id: location_id.to_string(),
                object_type: "EXTERNAL_LOCATION".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_005,
                properties: BTreeMap::new(),
            }),
        ),
    ]
}

async fn grant_fixture_fallback_select(fixture: &TableReadFixture) {
    use arco_flow::orchestration::events::MANUAL_TRIGGER_FALLBACK_USER_ID;

    let scope = ControlPlaneScope::workspace_alias(&fixture.tenant, &fixture.workspace).unwrap();
    let ledger = MetastoreLedger::new(fixture.storage.clone()).unwrap();
    let principal = MANUAL_TRIGGER_FALLBACK_USER_ID;
    let sequence = next_fixture_sequence(&ledger).await;
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "snapshot_audit_fallback_principal",
            sequence,
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: principal.into(),
                name: principal.into(),
                principal_kind: PrincipalKind::User,
                owner: "owner".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_100,
                properties: BTreeMap::new(),
            }),
        ))
        .await
        .unwrap();
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "snapshot_audit_fallback_select",
            sequence + 1,
            MetastoreMutation::GrantUpserted(GrantRecord {
                grant_id: "grant_snapshot_audit_fallback_select".into(),
                object_id: fixture.table_id.clone(),
                object_type: "TABLE".into(),
                principal_id: principal.into(),
                privilege: "SELECT".into(),
                owner: "owner".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_101,
                properties: BTreeMap::new(),
                identity_cut: None,
            }),
        ))
        .await
        .unwrap();
    publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
        .await
        .unwrap();
}

async fn revoke_fixture_select(fixture: &TableReadFixture, principal: &str) {
    let scope = ControlPlaneScope::workspace_alias(&fixture.tenant, &fixture.workspace)
        .expect("fixture scope");
    let ledger = MetastoreLedger::new(fixture.storage.clone()).expect("metastore ledger");
    let sequence = next_fixture_sequence(&ledger).await;
    let event = MetastoreEvent::new_scoped(
        &scope,
        format!("table_read_revoke_{sequence}"),
        sequence,
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: "grant_table_read_select".to_string(),
            object_id: fixture.table_id.clone(),
            object_type: "TABLE".to_string(),
            principal_id: principal.to_string(),
            privilege: "SELECT".to_string(),
            owner: "owner".to_string(),
            lifecycle_state: LifecycleState::Deleted,
            updated_at_ms: 1_800_000_000_100,
            properties: BTreeMap::new(),
            identity_cut: None,
        }),
    );
    ledger
        .append_event(&event)
        .await
        .expect("append revoke event");
    publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
        .await
        .expect("publish revoked projection");
}

async fn set_fixture_modify(fixture: &TableReadFixture, lifecycle_state: LifecycleState) {
    let scope = ControlPlaneScope::workspace_alias(&fixture.tenant, &fixture.workspace)
        .expect("fixture scope");
    let ledger = MetastoreLedger::new(fixture.storage.clone()).expect("metastore ledger");
    let sequence = next_fixture_sequence(&ledger).await;
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            format!("table_write_modify_{sequence}"),
            sequence,
            MetastoreMutation::GrantUpserted(GrantRecord {
                grant_id: "grant_table_write_modify".to_string(),
                object_id: fixture.table_id.clone(),
                object_type: "TABLE".to_string(),
                principal_id: READER.to_string(),
                privilege: "MODIFY".to_string(),
                owner: "owner".to_string(),
                lifecycle_state,
                updated_at_ms: 1_800_000_000_000 + sequence.cast_signed(),
                properties: BTreeMap::new(),
                identity_cut: None,
            }),
        ))
        .await
        .expect("append table MODIFY update");
}

async fn fixture_object_versions(fixture: &TableReadFixture) -> BTreeMap<String, String> {
    fixture
        .storage
        .list_meta("")
        .await
        .expect("list scoped objects")
        .into_iter()
        .map(|object| (object.path.as_str().to_string(), object.version))
        .collect()
}

async fn append_unrelated_principal(fixture: &TableReadFixture) {
    append_unrelated_principal_with_publication(fixture, true).await;
}

async fn append_unrelated_principal_with_publication(
    fixture: &TableReadFixture,
    publish_projection: bool,
) {
    let scope = ControlPlaneScope::workspace_alias(&fixture.tenant, &fixture.workspace)
        .expect("fixture scope");
    let ledger = MetastoreLedger::new(fixture.storage.clone()).expect("metastore ledger");
    let sequence = next_fixture_sequence(&ledger).await;
    let event = MetastoreEvent::new_scoped(
        &scope,
        format!("table_read_unrelated_principal_{sequence}"),
        sequence,
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: "user_unrelated".to_string(),
            name: "user_unrelated".to_string(),
            principal_kind: PrincipalKind::User,
            owner: "owner".to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1_800_000_000_101,
            properties: BTreeMap::new(),
        }),
    );
    ledger
        .append_event(&event)
        .await
        .expect("append unrelated principal event");
    if publish_projection {
        publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
            .await
            .expect("publish updated projection");
    }
}

async fn next_fixture_sequence(ledger: &MetastoreLedger) -> u64 {
    ledger
        .latest_watermark()
        .await
        .expect("read latest fixture watermark")
        .map_or(1, |watermark| {
            watermark
                .sequence
                .checked_add(1)
                .expect("sequence overflow")
        })
}

async fn replace_fixture_object(fixture: &TableReadFixture, bytes: Bytes) {
    let metadata = fixture
        .storage
        .head_raw(OBJECT_PATH)
        .await
        .expect("read fixture object metadata")
        .expect("fixture object exists");
    assert!(matches!(
        fixture
            .storage
            .put_raw(
                OBJECT_PATH,
                bytes,
                WritePrecondition::MatchesVersion(metadata.version),
            )
            .await
            .expect("replace fixture object"),
        WriteResult::Success { .. }
    ));
}

fn single_column_parquet() -> Bytes {
    single_column_parquet_with_value(42)
}

fn single_column_parquet_with_value(value: i64) -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "revenue",
        DataType::Int64,
        false,
    )]));
    let revenue: ArrayRef = Arc::new(Int64Array::from(vec![value]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![revenue]).expect("record batch");
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("Parquet writer");
    writer.write(&batch).expect("write Parquet batch");
    Bytes::from(writer.into_inner().expect("finish Parquet writer"))
}

async fn managed_delta_fixture(
    backend: Arc<dyn StorageBackend>,
    storage_root: &str,
    workspace: &str,
) -> (TableReadFixture, Router, DeltaPaths) {
    let (fixture, paths) = managed_delta_fixture_with_columns(
        backend.clone(),
        storage_root,
        workspace,
        "orders",
        "Paid orders in signed USD cents.",
        BTreeMap::from([
            ("arco.dataset.grain".into(), "one row per order".into()),
            (
                "arco.dataset.units".into(),
                r#"{"amount_cents":"USD cents"}"#.into(),
            ),
        ]),
        &[
            ("day", "date"),
            ("amount_cents", "long"),
            ("status", "string"),
        ],
    )
    .await;
    (
        fixture,
        production_rs256_router(backend, storage_root),
        paths,
    )
}

async fn managed_delta_fixture_with_columns(
    backend: Arc<dyn StorageBackend>,
    storage_root: &str,
    workspace: &str,
    name: &str,
    description: &str,
    properties: BTreeMap<String, String>,
    fields: &[(&str, &str)],
) -> (TableReadFixture, DeltaPaths) {
    let storage = ScopedStorage::new(backend, TENANT, workspace).unwrap();
    let writer = table_read_catalog(&storage).await;
    let columns = fields
        .iter()
        .copied()
        .enumerate()
        .map(|(ordinal, (name, data_type))| ColumnDefinition {
            name: name.to_string(),
            data_type: data_type.to_string(),
            is_nullable: false,
            ordinal: i32::try_from(ordinal).unwrap(),
            description: None,
        })
        .collect();
    let table = writer
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: name.to_string(),
                description: Some(description.to_string()),
                location: None,
                format: Some("delta".to_string()),
                table_type: Some("MANAGED".to_string()),
                properties: Some(properties),
                columns,
            },
            WriteOptions::default(),
        )
        .await
        .expect("register managed orders");
    seed_table_read_authority(
        &storage,
        storage_root,
        &table.id,
        &table.name,
        READER,
        false,
    )
    .await;
    let paths = DeltaPaths::legacy(Uuid::parse_str(&table.id).unwrap());
    let fixture = TableReadFixture {
        tenant: TENANT.to_string(),
        workspace: workspace.to_string(),
        table_id: table.id,
        parquet: Bytes::new(),
        storage,
    };
    arco_test_utils::seed_schema_usage(&fixture.storage, "default", "analytics", READER).await;
    set_fixture_modify(&fixture, LifecycleState::Active).await;
    publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
        .await
        .expect("publish managed Delta fixture authority");
    (fixture, paths)
}

async fn delta_orders_commit(
    fixture: &TableReadFixture,
    paths: &DeltaPaths,
    version: i64,
    amounts: &[i64],
    protocol: Option<Value>,
) -> String {
    delta_fixture_commit(
        &fixture.storage,
        paths,
        version,
        orders_parquet(amounts),
        &[
            ("day", "date"),
            ("amount_cents", "long"),
            ("status", "string"),
        ],
        protocol,
    )
    .await
}

async fn delta_fixture_commit(
    storage: &ScopedStorage,
    paths: &DeltaPaths,
    version: i64,
    parquet: Bytes,
    fields: &[(&str, &str)],
    protocol: Option<Value>,
) -> String {
    let file = format!("orders-{version}.parquet");
    assert!(matches!(
        storage
            .put_raw(
                &format!("{}/{}", paths.table_root(), file),
                parquet.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap(),
        WriteResult::Success { .. },
    ));
    let mut actions = Vec::new();
    actions.push(json!({"commitInfo": {"operation": "WRITE"}}));
    if version == 0 {
        actions.push(json!({"protocol": protocol.unwrap_or_else(|| json!({
            "minReaderVersion": 1, "minWriterVersion": 2
        }))}));
        let fields = fields.iter().map(|(name, data_type)| {
                json!({"name": name, "type": data_type, "nullable": false, "metadata": {}})
            }).collect::<Vec<_>>();
        actions.push(json!({"metaData": {
            "id": "d97c39b0-72c5-49b8-9f49-28fe5c9e5cee",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
            "partitionColumns": [], "configuration": {},
        }}));
    }
    actions.push(json!({"add": {
        "path": file, "partitionValues": {}, "size": parquet.len(), "modificationTime": 0,
        "dataChange": true, "tags": {"arco.content.sha256": hex::encode(Sha256::digest(&parquet))},
    }}));
    let mut payload = String::new();
    for action in actions {
        writeln!(payload, "{action}").expect("serialize log action");
    }
    payload
}

fn orders_parquet(amounts: &[i64]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("day", DataType::Date32, false),
        Field::new("amount_cents", DataType::Int64, false),
        Field::new("status", DataType::Utf8, false),
    ]));
    fixture_parquet(
        schema,
        vec![
            Arc::new(Date32Array::from(vec![20_454; amounts.len()])),
            Arc::new(Int64Array::from(amounts.to_vec())),
            Arc::new(StringArray::from(vec!["paid"; amounts.len()])),
        ],
    )
}

fn fixture_parquet(schema: Arc<Schema>, arrays: Vec<ArrayRef>) -> Bytes {
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    Bytes::from(writer.into_inner().unwrap())
}

async fn commit_delta(
    router: &Router,
    table_id: &str,
    token: &str,
    version: i64,
    log: &str,
) -> Value {
    let path = format!("/api/v1/delta/tables/{table_id}/commits");
    let (stage_status, staged) = post_json(
        router,
        &format!("{path}/stage"),
        token,
        json!({"payload": log}),
    )
    .await;
    assert_eq!(stage_status, StatusCode::OK, "{staged}");
    let (status, committed) = post_json(
        router,
        &path,
        token,
        json!({
            "read_version": version - 1,
            "staged_path": staged.get("staged_path").expect("staged path"),
            "staged_version": staged.get("staged_version").expect("staged version"),
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert_eq!(
        committed.get("version").and_then(Value::as_i64),
        Some(version)
    );
    json!({"stage_http":stage_status.as_u16(),"commit_http":status.as_u16(),
           "version":committed.get("version"),"delta_log_path":committed.get("delta_log_path")})
}

fn extension_path(extension: &str, table_id: &str) -> String {
    format!("/api/2.1/unity-catalog/extensions/{extension}/{table_id}")
}

async fn post_json(router: &Router, path: &str, token: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::post(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("Idempotency-Key", Uuid::now_v7().to_string())
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    if (path.contains("/extensions/")
        || path.ends_with("/managed-snapshot/read")
        || path.starts_with("/api/v1/event-streams/")
        || path == "/api/v1/managed-delta/ensure")
        && status.is_success()
    {
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    }
    let bytes = to_bytes(response.into_body(), 12 * 1024 * 1024)
        .await
        .unwrap();
    let body = if bytes.is_empty() && !status.is_success() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("JSON API response")
    };
    (status, body)
}
