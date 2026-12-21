//! Two-store qualification through the production JWT and catalog routers.

use super::{
    INTRUDER, READER, TENANT, WORKSPACE, assert_delta_snapshot, commit_delta, delta_fixture_commit,
    extension_path, fixture_parquet, next_fixture_sequence, post_json, production_rs256_config,
    table_read_catalog, table_read_rs256_jwt, write_proof_json,
};
use arco_api::server::ServerBuilder;
use arco_catalog::idempotency::{
    CatalogIdempotencyMarker, CatalogOperation, DEFAULT_STALE_TIMEOUT, IdempotencyStatus,
};
use arco_catalog::managed_delta::{
    CATALOG, ManagedDeltaAllocation, ManagedDeltaStorage, SCHEMA, TABLE,
};
use arco_catalog::metastore::events::{
    CatalogObjectRecord, GrantRecord, LifecycleState, ManagedRootRecord, MetastoreEvent,
    MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::projections::ProjectionRegistry;
use arco_catalog::metastore::publish::publish_current_metastore_projection;
use arco_catalog::{
    CatalogAuthority, CatalogError, CatalogReader, CatalogWriter, Tier1Compactor, WriteOptions,
};
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{CatalogDomain, CatalogPaths, ControlPlaneScope, DeltaPaths, ScopedStorage};
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use tower::ServiceExt;
use uuid::Uuid;

const PREFIX: &str = "approved/managed";
const ROOT_ID: &str = "approved_managed_delta";
const ENSURE: &str = "/api/v1/managed-delta/ensure";
const STORAGE: &str = "/api/v1/managed-delta/storage";
const PREVIEW: &str = "/api/2.1/unity-catalog/delta/preview/commits";
const MANAGED_ROOTS: &str = "/api/2.1/unity-catalog/storage-governance/managed-roots";

#[tokio::test]
async fn production_managed_root_admin_uses_config_and_never_reactivates_revoked_id() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let root = "s3://analytic-bucket/approved/managed";
    let catalog = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE).unwrap();
    seed_root_admin(&catalog).await;
    let active = router(&backend, "s3://catalog-bucket", Some(root));
    let root_id = Uuid::now_v7();
    let uri = format!("{MANAGED_ROOTS}/{root_id}");
    let authorized = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let unauthorized = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    assert_eq!(
        root_request(&active, Method::PUT, &uri, &unauthorized)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let (status, created) = root_request(&active, Method::PUT, &uri, &authorized).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(
        created.get("url").and_then(Value::as_str),
        Some("s3://analytic-bucket/approved/managed/tenant=tenant1/workspace=workspace1/")
    );
    assert_eq!(
        root_request(&active, Method::PUT, &uri, &authorized).await,
        (StatusCode::OK, created)
    );
    let sibling = format!("{MANAGED_ROOTS}/{}", Uuid::now_v7());
    assert_eq!(
        root_request(&active, Method::PUT, &sibling, &authorized)
            .await
            .0,
        StatusCode::CONFLICT
    );

    let unconfigured = router(&backend, "s3://catalog-bucket", None);
    let (status, revoked) = root_request(&unconfigured, Method::DELETE, &uri, &authorized).await;
    assert_eq!(status, StatusCode::OK, "{revoked}");
    assert_eq!(
        root_request(&unconfigured, Method::DELETE, &uri, &authorized).await,
        (StatusCode::OK, revoked)
    );
    assert_eq!(
        root_request(&active, Method::PUT, &uri, &authorized)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        root_request(&active, Method::PUT, &sibling, &authorized)
            .await
            .0,
        StatusCode::CREATED
    );
}

#[tokio::test]
async fn production_managed_root_creates_through_native_api_without_uc() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog_bucket = "s3://catalog-bucket";
    let analytical_root = "s3://analytic-bucket/approved/managed";
    let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE).unwrap();
    seed_root_admin(&storage).await;
    let ledger = MetastoreLedger::new(storage).unwrap();
    let before = ledger.latest_watermark().await.unwrap().unwrap();
    let mut config = production_rs256_config(catalog_bucket);
    config.storage.managed_delta_root = Some(analytical_root.to_owned());
    config.unity_catalog.enabled = false;
    config.unity_catalog.table_reads_enabled = false;
    let native = ServerBuilder::new()
        .config(config)
        .storage_backend(Arc::clone(&backend))
        .build()
        .test_router();
    let admin = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    let root_id = Uuid::now_v7();
    let suffix = format!("storage-governance/managed-roots/{root_id}");
    let path = format!("/api/v1/workspaces/{WORKSPACE}/{suffix}");
    let uc_path = format!("{MANAGED_ROOTS}/{root_id}");
    for (uri, token, expected) in [
        (path.clone(), &intruder, StatusCode::FORBIDDEN),
        (
            format!("/api/v1/workspaces/other/{suffix}"),
            &admin,
            StatusCode::NOT_FOUND,
        ),
        (uc_path.clone(), &admin, StatusCode::NOT_FOUND),
    ] {
        let (status, body) = root_request(&native, Method::PUT, &uri, token).await;
        assert_eq!(status, expected, "{body}");
    }
    assert_eq!(
        ledger.latest_watermark().await.unwrap(),
        Some(before.clone())
    );

    let (status, created) = root_request(&native, Method::PUT, &path, &admin).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["root_id"], root_id.to_string());
    assert_eq!(created["lifecycle_state"], "active");
    assert_eq!(created["owner"], READER);
    assert_eq!(
        created["url"],
        format!("{analytical_root}/tenant={TENANT}/workspace={WORKSPACE}/")
    );
    let after = ledger.latest_watermark().await.unwrap().unwrap();
    assert_eq!(after.sequence, before.sequence + 1);
    let compatible = router(&backend, catalog_bucket, Some(analytical_root));
    for (route, uri) in [(&native, &path), (&compatible, &uc_path)] {
        assert_eq!(
            root_request(route, Method::PUT, uri, &admin).await,
            (StatusCode::OK, created.clone())
        );
    }
    let sibling = format!(
        "/api/v1/workspaces/{WORKSPACE}/storage-governance/managed-roots/{}",
        Uuid::now_v7()
    );
    assert_eq!(
        root_request(&native, Method::PUT, &sibling, &admin).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(ledger.latest_watermark().await.unwrap(), Some(after));
}

#[tokio::test]
async fn production_managed_root_revokes_through_native_api_without_uc() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE).unwrap();
    seed_root_admin(&storage).await;
    let compatible = router(
        &backend,
        "s3://catalog-bucket",
        Some("s3://analytic-bucket/approved/managed"),
    );
    let root_id = Uuid::now_v7();
    let uc_path = format!("{MANAGED_ROOTS}/{root_id}");
    let suffix = format!("storage-governance/managed-roots/{root_id}");
    let native_path = format!("/api/v1/workspaces/{WORKSPACE}/{suffix}");
    let admin = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    assert_eq!(
        root_request(&compatible, Method::PUT, &uc_path, &admin)
            .await
            .0,
        StatusCode::CREATED
    );
    let ledger = MetastoreLedger::new(storage).unwrap();
    let before = ledger.latest_watermark().await.unwrap().unwrap();

    let mut config = production_rs256_config("s3://catalog-bucket");
    config.unity_catalog.enabled = false;
    config.unity_catalog.table_reads_enabled = false;
    let native = ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router();
    assert_eq!(
        root_request(&native, Method::DELETE, &uc_path, &admin)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    for (path, token, expected) in [
        (native_path.clone(), &intruder, StatusCode::FORBIDDEN),
        (
            format!("/api/v1/workspaces/another-workspace/{suffix}"),
            &admin,
            StatusCode::NOT_FOUND,
        ),
    ] {
        let (status, body) = root_request(&native, Method::DELETE, &path, token).await;
        assert_eq!(status, expected, "{body}");
    }
    assert_eq!(
        ledger.latest_watermark().await.unwrap(),
        Some(before.clone())
    );

    let (status, tombstone) = root_request(&native, Method::DELETE, &native_path, &admin).await;
    assert_eq!(status, StatusCode::OK, "{tombstone}");
    assert_eq!(tombstone["root_id"], root_id.to_string());
    assert_eq!(tombstone["lifecycle_state"], "deleted");
    let after = ledger.latest_watermark().await.unwrap().unwrap();
    assert_eq!(after.sequence, before.sequence + 1);
    for (route, path) in [(&native, &native_path), (&compatible, &uc_path)] {
        assert_eq!(
            root_request(route, Method::DELETE, path, &admin).await,
            (StatusCode::OK, tombstone.clone())
        );
    }
    assert_eq!(ledger.latest_watermark().await.unwrap(), Some(after));
}

async fn seed_root_admin(catalog: &ScopedStorage) {
    publish(
        catalog,
        [
            reader_principal(),
            object(catalog.workspace_id(), "METASTORE", catalog.workspace_id()),
            grant(
                catalog.workspace_id(),
                "METASTORE",
                "MANAGE",
                LifecycleState::Active,
            ),
        ],
    )
    .await;
}

async fn root_request(
    router: &Router,
    method: Method,
    uri: &str,
    token: &str,
) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body)
}

async fn publish_owner_format_marker(catalog: &ScopedStorage) {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    let marker = FormatCapabilityMarkerV1::new(
        catalog.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    publish_format_marker(catalog, &marker).await.unwrap();
}

/// ADR-045 P2, Delta protocol: after the scope's format-capability marker a
/// managed allocation records the allocating principal as the table's owner,
/// in the same ledger event as the table, and binds its identical-intent
/// marker. The options are the ones `ensure_managed_delta` builds.
#[tokio::test]
async fn managed_delta_allocation_records_its_owner_after_the_marker() {
    use arco_catalog::authz::ownership::workspace_request_caller;

    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let uri = "s3://analytic-bucket/approved/managed";
    let catalog = seed_scope(&backend, TENANT, WORKSPACE, Some(uri)).await;
    let root = ManagedDeltaStorage::open(uri, |_| Ok(Arc::new(MemoryBackend::new()))).unwrap();
    let writer = CatalogWriter::new(catalog.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(catalog.clone())));
    publish_owner_format_marker(&catalog).await;
    let intent = ManagedDeltaAllocation {
        operation_id: Uuid::now_v7(),
        owner: READER.to_string(),
        provisioning_fingerprint: "owner-after-marker".to_string(),
    };
    let options_for = |principal: &str| {
        WriteOptions::default().with_actor(principal).with_caller(
            workspace_request_caller(TENANT, WORKSPACE, Some(principal), "req").unwrap(),
        )
    };

    let placement = writer
        .allocate_managed_delta(&root, &intent, options_for(READER))
        .await
        .unwrap();
    let table = CatalogReader::new(catalog.clone())
        .get_table_in_schema(CATALOG, SCHEMA, TABLE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(table.id, placement.table_id.to_string());
    assert_eq!(table.owner_principal_id.as_deref(), Some(READER));

    let path = CatalogIdempotencyMarker::storage_path(
        CatalogOperation::RegisterTableInSchema,
        &CatalogIdempotencyMarker::hash_key(&intent.operation_id.to_string()),
    );
    let marker: Value = serde_json::from_slice(&catalog.get_raw(&path).await.unwrap()).unwrap();
    assert_eq!(marker["binding"]["principalId"], READER);

    let replay = writer
        .allocate_managed_delta(&root, &intent, options_for(READER))
        .await
        .unwrap();
    assert_eq!(replay.table_id, placement.table_id);
    let error = writer
        .allocate_managed_delta(&root, &intent, options_for("other_owner"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            CatalogError::RequestFailed {
                http_status: 409,
                ..
            }
        ),
        "{error}"
    );
}

/// Exercises `POST /api/v1/managed-delta/ensure` through the production RS256
/// router with separate in-memory catalog and analytical storage backends.
/// After the format marker, it checks table ownership, the create-event
/// principal, and the persisted caller binding. A same-caller retry leaves
/// one create event, and authorization denials disclose no placement.
///
/// This does not qualify S3 or other providers, the Delta commit path,
/// revocation, or cutover.
#[tokio::test]
async fn production_managed_delta_ensure_binds_create_and_replay_after_marker() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let uri = "s3://analytic-bucket/approved/managed";
    let catalog = seed_scope(&backend, TENANT, WORKSPACE, Some(uri)).await;
    publish_owner_format_marker(&catalog).await;
    let root = ManagedDeltaStorage::open(uri, |_| Ok(Arc::new(MemoryBackend::new()))).unwrap();
    let router = ServerBuilder::new()
        .config(production_rs256_config("s3://catalog-bucket"))
        .storage_backend(backend)
        .managed_delta_storage(root)
        .build()
        .test_router();
    let owner = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let operation_id = Uuid::now_v7().to_string();
    let mut intent = json!({
        "operation_id": operation_id,
        "owner": READER,
        "provisioning_fingerprint": "ensure-owner-after-marker",
    });
    let (status, created) = post_json(&router, ENSURE, &owner, intent.clone()).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let table_id = created["id"].as_str().unwrap();
    let table = CatalogReader::new(catalog.clone())
        .get_table_in_schema(CATALOG, SCHEMA, TABLE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(table.id, table_id);
    assert_eq!(table.owner_principal_id.as_deref(), Some(READER));

    let operation = CatalogOperation::RegisterTableInSchema;
    let path = CatalogIdempotencyMarker::storage_path(
        operation,
        &CatalogIdempotencyMarker::hash_key(&operation_id),
    );
    let marker: CatalogIdempotencyMarker =
        serde_json::from_slice(&catalog.get_raw(&path).await.unwrap()).unwrap();
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(marker.entity_id.as_deref(), Some(table_id));
    let binding = marker.binding().unwrap();
    assert!(binding.scope.is(catalog.scope()));
    assert_eq!(binding.principal_id, READER);
    assert_eq!(binding.operation_family, operation.as_str());
    assert_eq!(binding.request_digest, marker.request_hash);

    let (status, replayed) = post_json(&router, ENSURE, &owner, intent.clone()).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed, created);

    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    for (claimed_owner, reason) in [
        (READER, "managed_delta_owner_must_match_principal"),
        (INTRUDER, "managed_delta_create_table_required"),
    ] {
        intent["owner"] = json!(claimed_owner);
        let (status, denied) = post_json(&router, ENSURE, &intruder, intent.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
        assert_eq!(denied, json!({"code": "FORBIDDEN", "message": reason}));
    }

    let mut registrations = 0;
    let ledger = CatalogPaths::ledger_dir(CatalogDomain::Catalog);
    for path in catalog.list(&ledger).await.unwrap() {
        let event: Value =
            serde_json::from_slice(&catalog.get_raw(path.as_str()).await.unwrap()).unwrap();
        if event["payload"]["kind"] == "table_registered" {
            assert_eq!(event["payload"]["table"]["id"], table_id);
            assert_eq!(event["payload"]["table"]["owner_principal_id"], READER);
            assert_eq!(event["source"], READER);
            registrations += 1;
        }
    }
    assert_eq!(registrations, 1);
}

#[tokio::test]
async fn managed_delta_allocation_replay_does_not_adopt_recreated_table() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let uri = "s3://analytic-bucket/approved/managed";
    let catalog = seed_scope(&backend, TENANT, WORKSPACE, Some(uri)).await;
    let root = ManagedDeltaStorage::open(uri, |bucket| {
        assert_eq!(bucket, "s3://analytic-bucket");
        Ok(Arc::new(MemoryBackend::new()))
    })
    .unwrap();
    let writer = CatalogWriter::new(catalog.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(catalog.clone())));
    let mut intent = ManagedDeltaAllocation {
        operation_id: Uuid::now_v7(),
        owner: READER.to_string(),
        provisioning_fingerprint: "test-immutable-placement".to_string(),
    };
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap();
    let ledger = MetastoreLedger::new(catalog.clone()).unwrap();
    let sequence = next_fixture_sequence(&ledger).await;
    let schema = format!("{CATALOG}.{SCHEMA}");
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "make_allocation_governance_stale",
            sequence,
            object(&schema, "SCHEMA", &schema),
        ))
        .await
        .unwrap();
    let unavailable = writer
        .allocate_managed_delta(&root, &intent, WriteOptions::default())
        .await
        .unwrap_err();
    assert_eq!(unavailable.http_status_code(), Some(503), "{unavailable}");
    let path = CatalogIdempotencyMarker::storage_path(
        CatalogOperation::RegisterTableInSchema,
        &CatalogIdempotencyMarker::hash_key(&intent.operation_id.to_string()),
    );
    let mut marker: CatalogIdempotencyMarker =
        serde_json::from_slice(&catalog.get_raw(&path).await.unwrap()).unwrap();
    assert_eq!(marker.status, IdempotencyStatus::InProgress);
    marker.started_at -= DEFAULT_STALE_TIMEOUT + chrono::TimeDelta::seconds(1);
    let write = catalog
        .put_raw(
            &path,
            serde_json::to_vec(&marker).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(write, WriteResult::Success { .. }));
    publish_current_metastore_projection(&catalog, &ProjectionRegistry::default())
        .await
        .unwrap();
    let first = writer
        .allocate_managed_delta(&root, &intent, WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(
        marker.entity_id.as_deref(),
        Some(first.table_id.to_string().as_str())
    );
    writer
        .drop_table_in_schema_transaction(CATALOG, SCHEMA, TABLE, WriteOptions::default())
        .await
        .unwrap();
    let original_operation = intent.operation_id;
    intent.operation_id = Uuid::now_v7();
    let replacement = writer
        .allocate_managed_delta(&root, &intent, WriteOptions::default())
        .await
        .unwrap();
    assert_ne!(first.table_id, replacement.table_id);
    assert_ne!(first.location, replacement.location);
    intent.operation_id = original_operation;
    let error = writer
        .allocate_managed_delta(&root, &intent, WriteOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            CatalogError::RequestFailed {
                http_status: 409,
                ..
            }
        ),
        "{error}"
    );
}

#[tokio::test]
#[ignore = "requires fresh catalog and analytical S3 buckets and pinned delta-rs"]
async fn production_managed_delta_allocation_minio() {
    let bucket = std::env::var("ARCO_DELTA_PROOF_BUCKET").unwrap();
    let analytics = std::env::var("ARCO_DELTA_PROOF_ANALYTICAL_BUCKET").unwrap();
    assert_ne!(bucket, analytics);
    let root = format!("{analytics}/{PREFIX}");
    let evidence = std::env::var("ARCO_DELTA_PROOF_EVIDENCE").unwrap();
    let evidence = Path::new(&evidence);
    let catalog_backend = arco_storage::from_bucket(&bucket).unwrap();
    let data_backend = arco_storage::from_bucket(&analytics).unwrap();
    let router = router(&catalog_backend, &bucket, Some(&root));
    let catalog = seed_scope(&catalog_backend, TENANT, WORKSPACE, None).await;
    seed_root_admin(&catalog).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let root_path = format!("{MANAGED_ROOTS}/{}", Uuid::now_v7());
    let (status, approved) = root_request(&router, Method::PUT, &root_path, &token).await;
    assert_eq!(status, StatusCode::CREATED, "{approved}");
    let data = analytical_scope(&data_backend, TENANT, WORKSPACE);
    verify_storage_probe(&router, &catalog, &data, &token, evidence).await;
    let request = json!({
        "operation_id": Uuid::now_v7(), "owner": READER,
        "provisioning_fingerprint": "managed-delta-native-proof-v1"
    });
    let receipt = allocate(&router, &catalog, &token, &root, &request, evidence).await;
    let table_id = receipt.get("id").and_then(Value::as_str).unwrap();
    let location = receipt.get("location").and_then(Value::as_str).unwrap();
    write_proof_json(
        evidence,
        "allocation.json",
        &json!({
            "method": "POST", "path": ENSURE, "request": request, "status": 200, "response": receipt,
        }),
    );
    let pin = verify_two_versions(&router, &catalog, &data, table_id, &token, evidence).await;
    verify_preview(&router, table_id, location, &token, evidence).await;
    let (status, replay) = post_json(&router, ENSURE, &token, request.clone()).await;
    assert_eq!((status, &replay), (StatusCode::OK, &receipt));
    assert!(
        data.head_raw(
            &DeltaPaths::legacy(table_id.parse().unwrap())
                .delta_log_json(2)
                .unwrap()
        )
        .await
        .unwrap()
        .is_none()
    );

    let drifted = [
        self::router(
            &catalog_backend,
            &bucket,
            Some(&format!("{analytics}/different/managed")),
        ),
        self::router(
            &catalog_backend,
            &bucket,
            Some(&format!("{bucket}/{PREFIX}")),
        ),
        self::router(&catalog_backend, &bucket, None),
    ];
    verify_denials(
        &router, &drifted, &catalog, table_id, location, &token, &pin, evidence,
    )
    .await;
    publish(
        &catalog,
        [grant(table_id, "TABLE", "SELECT", LifecycleState::Active)],
    )
    .await;
    let revocation = revoke_and_probe(&router, &root_path, table_id, &token, &pin, &request).await;
    write_proof_json(
        evidence,
        "root-admin.json",
        &json!({"path": root_path, "approved": approved, "revocation": revocation}),
    );
    verify_isolation(
        &router,
        &catalog_backend,
        &data_backend,
        &root,
        table_id,
        &request,
        evidence,
    )
    .await;
}

async fn verify_storage_probe(
    router: &Router,
    catalog: &ScopedStorage,
    data: &ScopedStorage,
    token: &str,
    evidence: &Path,
) {
    let operation_id = Uuid::now_v7();
    let request = json!({"operation_id": operation_id});
    let key = format!("managed-delta/probes/{operation_id}");
    let stranded = data
        .put_raw(
            &key,
            Bytes::from_static(b"arco-managed-delta-storage-probe-v1"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(stranded, WriteResult::Success { .. }));

    let [first, second]: [_; 2] = tokio::join!(
        post_json(router, STORAGE, token, request.clone()),
        post_json(router, STORAGE, token, request.clone()),
    )
    .into();
    for (status, receipt) in [&first, &second] {
        assert_eq!(*status, StatusCode::OK, "{receipt}");
        assert_eq!(*receipt, json!({"state": "passed"}));
    }
    assert!(data.head_raw(&key).await.unwrap().is_none());
    assert!(catalog.head_raw(&key).await.unwrap().is_none());
    write_proof_json(
        evidence,
        "storage-probe.json",
        &json!({
            "path": STORAGE, "request": request, "recovered_key": key,
            "responses": [first.1, second.1], "statuses": [first.0.as_u16(), second.0.as_u16()],
        }),
    );
}

async fn revoke_and_probe(
    router: &Router,
    root_path: &str,
    table_id: &str,
    token: &str,
    pin: &Value,
    allocation: &Value,
) -> Value {
    let base = format!("/api/v1/delta/tables/{table_id}/commits");
    let stage = format!("{base}/stage");
    let (status, staged) = post_json(router, &stage, token, json!({"payload": "{}"})).await;
    assert_eq!(status, StatusCode::OK, "{staged}");
    let read_path = extension_path("table-reads", table_id);
    let read = json!({"delta_version": 0, "expected_snapshot_id": pin.get("snapshot_id").unwrap()});
    let (status, value) = post_json(router, &read_path, token, read.clone()).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let (status, revoked) = root_request(router, Method::DELETE, root_path, token).await;
    assert_eq!(status, StatusCode::OK, "{revoked}");
    let commit = json!({
        "read_version": 1,
        "staged_path": staged.get("staged_path").unwrap(),
        "staged_version": staged.get("staged_version").unwrap()
    });
    let mut denials = BTreeMap::new();
    for (path, body) in [
        (read_path.as_str(), read),
        (stage.as_str(), json!({"payload": "{}"})),
        (base.as_str(), commit),
        (ENSURE, allocation.clone()),
        (STORAGE, json!({"operation_id": Uuid::now_v7()})),
    ] {
        let (status, response) = post_json(router, path, token, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{response}");
        denials.insert(
            path,
            json!({"status": status.as_u16(), "response": response}),
        );
    }
    json!({"revoked": revoked, "denials": denials})
}

/// ADR-045 P2b review round 3 (blocker 2): when a managed placement is
/// removed while its catalog table remains, placement resolution fails, and
/// the replay index answers alone, after the caller's binding is admitted:
/// a completed key replays status only (no log path), a pending key's
/// outcome is unavailable, and a key without an entry keeps the placement
/// error.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_removed_managed_placement_answers_from_the_replay_index() {
    use arco_catalog::authz::ownership::workspace_request_caller;
    use arco_catalog::delta_replay_index::{
        DELTA_COMMIT_OPERATION_FAMILY, DeltaReplayEntryState, DeltaReplayIndexEntryV1,
        delta_replay_index_path, load_delta_replay_index,
    };
    use arco_catalog::idempotency::canonical_request_hash;
    use arco_core::{AuthorityScope, ReplayBinding};

    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let analytic: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let uri = "s3://analytic-bucket/approved/managed";
    let catalog = seed_scope(&backend, TENANT, WORKSPACE, Some(uri)).await;
    let open_root = || ManagedDeltaStorage::open(uri, |_| Ok(Arc::clone(&analytic))).unwrap();
    publish_owner_format_marker(&catalog).await;
    let writer = CatalogWriter::new(catalog.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(catalog.clone())));
    let placement = writer
        .allocate_managed_delta(
            &open_root(),
            &ManagedDeltaAllocation {
                operation_id: Uuid::now_v7(),
                owner: READER.to_string(),
                provisioning_fingerprint: "removed-placement".to_string(),
            },
            WriteOptions::default().with_actor(READER).with_caller(
                workspace_request_caller(TENANT, WORKSPACE, Some(READER), "req").unwrap(),
            ),
        )
        .await
        .unwrap();
    let table_id = placement.table_id.to_string();
    publish(
        &catalog,
        [
            object(&table_id, "TABLE", &format!("{CATALOG}.{SCHEMA}.{TABLE}")),
            grant(&table_id, "TABLE", "MODIFY", LifecycleState::Active),
        ],
    )
    .await;
    let router = ServerBuilder::new()
        .config(production_rs256_config("s3://catalog-bucket"))
        .storage_backend(Arc::clone(&backend))
        .managed_delta_storage(open_root())
        .build()
        .test_router();
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let commits = format!("/api/v1/delta/tables/{table_id}/commits");
    let stage = |payload: &'static str| {
        let router = router.clone();
        let path = format!("{commits}/stage");
        let token = token.clone();
        async move {
            let (status, staged) =
                post_json(&router, &path, &token, json!({"payload": payload})).await;
            assert_eq!(status, StatusCode::OK, "{staged}");
            staged
        }
    };
    let body = |read_version: i64, staged: &Value| {
        json!({
            "read_version": read_version,
            "staged_path": staged["staged_path"],
            "staged_version": staged["staged_version"],
        })
    };

    // A real commit through the route completes its key.
    let committed_body = body(-1, &stage("{\"commitInfo\":{\"timestamp\":42}}\n").await);
    let committed_key = Uuid::now_v7().to_string();
    let (status, committed) =
        keyed_commit(&router, &commits, &token, &committed_key, &committed_body).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert!(committed.get("delta_log_path").is_some(), "{committed}");
    assert_eq!(
        load_delta_replay_index(&catalog, &table_id, &committed_key)
            .await
            .unwrap()
            .unwrap()
            .state(),
        DeltaReplayEntryState::Completed {
            committed_version: 0
        }
    );

    // A second key left pending, as a crash after its reservation would.
    let pending_body = body(0, &stage("{\"commitInfo\":{\"timestamp\":43}}\n").await);
    let pending_key = Uuid::now_v7().to_string();
    let binding = ReplayBinding::new(
        &AuthorityScope::workspace(TENANT, WORKSPACE).unwrap(),
        READER,
        DELTA_COMMIT_OPERATION_FAMILY,
        canonical_request_hash(&pending_body).unwrap(),
    )
    .unwrap();
    let pending = DeltaReplayIndexEntryV1::reserve(binding, &table_id, &pending_key, 1).unwrap();
    catalog
        .put_raw(
            &delta_replay_index_path(&table_id, &pending_key),
            Bytes::from(serde_json::to_vec(&pending).unwrap()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();

    // The managed placement is removed; the catalog table remains.
    catalog
        .delete(&format!("delta/placements/{table_id}.json"))
        .await
        .unwrap();
    assert!(
        CatalogReader::new(catalog.clone())
            .get_table_in_schema(CATALOG, SCHEMA, TABLE)
            .await
            .unwrap()
            .is_some()
    );

    let (status, replayed) =
        keyed_commit(&router, &commits, &token, &committed_key, &committed_body).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed, json!({"version": 0, "status": "committed"}));
    let (status, unavailable) =
        keyed_commit(&router, &commits, &token, &pending_key, &pending_body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{unavailable}");
    assert_eq!(unavailable["code"], "DELTA_COMMIT_OUTCOME_UNAVAILABLE");
    let (status, error) = keyed_commit(
        &router,
        &commits,
        &token,
        &Uuid::now_v7().to_string(),
        &pending_body,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(
        error["message"], "managed_delta_placement_mismatch",
        "{error}"
    );
}

async fn keyed_commit(
    router: &Router,
    path: &str,
    token: &str,
    key: &str,
    body: &Value,
) -> (StatusCode, Value) {
    let request = Request::post(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("Idempotency-Key", key)
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

const NAMED_CATALOG: &str = "sales";
const NAMED_SCHEMA: &str = "orders";
const NAMED_TABLE: &str = "events";
const NAMED_ROOT: &str = "s3://analytic-bucket/approved/managed";

fn named_ensure_path(catalog: &str, schema: &str, table: &str) -> String {
    format!("/api/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/managed-delta/ensure")
}

/// Seeds one workspace's `sales.orders` target. READER holds the USE_CATALOG,
/// USE_SCHEMA, and CREATE_TABLE admission the named route checks, and the
/// approved root is governed when `root` is given.
async fn seed_named_target(
    backend: &Arc<dyn StorageBackend>,
    tenant: &str,
    workspace: &str,
    root: Option<&str>,
) -> ScopedStorage {
    let catalog = ScopedStorage::new(Arc::clone(backend), tenant, workspace).unwrap();
    // The authority constructor initializes only when the scope is not yet
    // initialized, so this seed composes with the fixture seed in one scope.
    let CatalogAuthority::Legacy { writer, .. } = CatalogAuthority::legacy(
        catalog.clone(),
        Arc::new(Tier1Compactor::new(catalog.clone())),
    )
    .await
    .unwrap() else {
        unreachable!("named seed uses the legacy authority");
    };
    writer
        .create_catalog(NAMED_CATALOG, None, WriteOptions::default())
        .await
        .unwrap();
    writer
        .create_schema(NAMED_CATALOG, NAMED_SCHEMA, None, WriteOptions::default())
        .await
        .unwrap();
    let schema = format!("{NAMED_CATALOG}.{NAMED_SCHEMA}");
    publish(
        &catalog,
        [
            reader_principal(),
            object(NAMED_CATALOG, "CATALOG", NAMED_CATALOG),
            grant(
                NAMED_CATALOG,
                "CATALOG",
                "USE_CATALOG",
                LifecycleState::Active,
            ),
            object(&schema, "SCHEMA", &schema),
            grant(&schema, "SCHEMA", "USE_SCHEMA", LifecycleState::Active),
            grant(&schema, "SCHEMA", "CREATE_TABLE", LifecycleState::Active),
        ]
        .into_iter()
        .chain(root.map(|uri| managed_root(&catalog, uri, LifecycleState::Active))),
    )
    .await;
    catalog
}

/// A principal's grant on a securable, with a grant ID unique to that principal.
fn grant_to(principal: &str, id: &str, kind: &str, privilege: &str) -> MetastoreMutation {
    MetastoreMutation::GrantUpserted(GrantRecord {
        grant_id: format!("proof_{principal}_{id}_{privilege}"),
        object_id: id.to_string(),
        object_type: kind.to_string(),
        principal_id: principal.to_string(),
        privilege: privilege.to_string(),
        owner: principal.to_string(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 2,
        properties: BTreeMap::new(),
        identity_cut: None,
    })
}

fn named_router(backend: &Arc<dyn StorageBackend>) -> Router {
    let root =
        ManagedDeltaStorage::open(NAMED_ROOT, |_| Ok(Arc::new(MemoryBackend::new()))).unwrap();
    ServerBuilder::new()
        .config(production_rs256_config("s3://catalog-bucket"))
        .storage_backend(Arc::clone(backend))
        .managed_delta_storage(root)
        .build()
        .test_router()
}

/// Every durable object in the catalog scope, for proving a refusal changed nothing.
async fn durable_keys(catalog: &ScopedStorage) -> BTreeSet<String> {
    catalog
        .list("")
        .await
        .unwrap()
        .into_iter()
        .map(|path| path.as_str().to_string())
        .collect()
}

/// Two identical named requests race. Both settle on one receipt and one table:
/// the loser is refused while the winner is in progress, then replays the receipt.
async fn named_allocate_overlapping(
    router: &Router,
    path: &str,
    token: &str,
    request: &Value,
) -> (Value, [u16; 2]) {
    let [first, second]: [_; 2] = tokio::join!(
        post_json(router, path, token, request.clone()),
        post_json(router, path, token, request.clone()),
    )
    .into();
    let receipt = if first.0 == StatusCode::OK {
        first.1.clone()
    } else {
        assert_eq!(second.0, StatusCode::OK, "{first:?}, {second:?}");
        second.1.clone()
    };
    let statuses = [first.0.as_u16(), second.0.as_u16()];
    for (status, response) in [first, second] {
        if status == StatusCode::OK {
            assert_eq!(response, receipt);
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{response}");
            let replay = post_json(router, path, token, request.clone()).await;
            assert_eq!(replay, (StatusCode::OK, receipt.clone()));
        }
    }
    (receipt, statuses)
}

/// The named route allocates a non-fixture qualified target with an Arco-chosen
/// UUIDv7 and root, replays it with the same receipt, and leaves the fixture
/// route's table and receipt intact in the same workspace.
#[tokio::test]
async fn named_managed_delta_allocates_a_qualified_target_beside_the_fixture_route() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_scope(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, None).await;
    publish_owner_format_marker(&catalog).await;
    let router = named_router(&backend);
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "named-events-v1",
    });

    let (status, receipt) = post_json(&router, &path, &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    let table_id = receipt["id"].as_str().unwrap();
    let uuid = Uuid::parse_str(table_id).unwrap();
    assert_eq!(uuid.get_version_num(), 7);
    let location = format!(
        "{NAMED_ROOT}/{}/tables/{table_id}/",
        catalog.scope().prefix()
    );
    assert_eq!(receipt["location"], json!(location));
    assert_eq!(receipt["catalog"], NAMED_CATALOG);
    assert_eq!(receipt["schema"], NAMED_SCHEMA);
    assert_eq!(receipt["table"], NAMED_TABLE);
    assert_eq!(receipt["table_type"], "MANAGED");
    assert_eq!(receipt["format"], "delta");
    assert_eq!(receipt["properties"]["owner"], READER);

    let row = CatalogReader::new(catalog.clone())
        .get_table_in_schema(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.id, table_id);
    assert_eq!(row.location.as_deref(), Some(location.as_str()));
    assert_eq!(row.table_type.as_deref(), Some("MANAGED"));
    assert_eq!(row.format.as_deref(), Some("delta"));
    assert_eq!(row.owner_principal_id.as_deref(), Some(READER));
    let placement: Value = serde_json::from_slice(
        &catalog
            .get_raw(&format!("delta/placements/{uuid}.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        placement["allocation"],
        json!({
            "operation_id": body["operation_id"],
            "owner": READER,
            "provisioning_fingerprint": "named-events-v1",
        })
    );

    let (status, replayed) = post_json(&router, &path, &token, body.clone()).await;
    assert_eq!((status, replayed), (StatusCode::OK, receipt.clone()));

    let fixture_body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "owner": READER,
        "provisioning_fingerprint": "fixture-beside-named",
    });
    let (status, fixture) = post_json(&router, ENSURE, &token, fixture_body).await;
    assert_eq!(status, StatusCode::OK, "{fixture}");
    assert_eq!(fixture["table"], TABLE);
    assert_ne!(fixture["id"], receipt["id"]);
    let reader = CatalogReader::new(catalog.clone());
    assert_eq!(
        reader
            .list_tables_in_schema(NAMED_CATALOG, NAMED_SCHEMA)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        reader
            .list_tables_in_schema(CATALOG, SCHEMA)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// Two identical requests on one operation key settle on one table, one root,
/// and one receipt, whichever attempt wins the race.
#[tokio::test]
async fn named_managed_delta_same_key_races_settle_on_one_table_and_receipt() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    publish_owner_format_marker(&catalog).await;
    let router = named_router(&backend);
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "named-race-v1",
    });

    let (receipt, statuses) = named_allocate_overlapping(&router, &path, &token, &body).await;
    let tables = CatalogReader::new(catalog.clone())
        .list_tables_in_schema(NAMED_CATALOG, NAMED_SCHEMA)
        .await
        .unwrap();
    assert_eq!(tables.len(), 1, "statuses {statuses:?}");
    assert_eq!(Some(tables[0].id.as_str()), receipt["id"].as_str());
    let (status, replayed) = post_json(&router, &path, &token, body).await;
    assert_eq!((status, replayed), (StatusCode::OK, receipt));
}

/// A reused key is a conflict when the qualified name, the fingerprint, or the
/// owner changes. The original receipt still replays for the original request.
#[tokio::test]
async fn named_managed_delta_conflicts_on_changed_name_owner_or_intent_for_the_same_key() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    let other_schema = format!("{NAMED_CATALOG}.{NAMED_SCHEMA}");
    publish(
        &catalog,
        [
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: "other_owner".to_string(),
                name: "other_owner".to_string(),
                principal_kind: PrincipalKind::User,
                owner: "other_owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
            grant_to("other_owner", NAMED_CATALOG, "CATALOG", "USE_CATALOG"),
            grant_to("other_owner", &other_schema, "SCHEMA", "USE_SCHEMA"),
            grant_to("other_owner", &other_schema, "SCHEMA", "CREATE_TABLE"),
        ],
    )
    .await;
    publish_owner_format_marker(&catalog).await;
    let router = named_router(&backend);
    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let other = table_read_rs256_jwt(TENANT, WORKSPACE, "other_owner");
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "conflict-v1",
    });
    let (status, receipt) = post_json(&router, &path, &reader, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");

    let renamed = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, "events_v2");
    let mut changed_fingerprint = body.clone();
    changed_fingerprint["provisioning_fingerprint"] = json!("conflict-v2");
    for (token, path, request, name) in [
        (&reader, renamed.as_str(), body.clone(), "changed name"),
        (
            &reader,
            path.as_str(),
            changed_fingerprint,
            "changed intent",
        ),
        (&other, path.as_str(), body.clone(), "changed owner"),
    ] {
        let (status, denied) = post_json(&router, path, token, request).await;
        assert_eq!(status, StatusCode::CONFLICT, "{name}: {denied}");
    }
    let (status, replayed) = post_json(&router, &path, &reader, body).await;
    assert_eq!((status, replayed), (StatusCode::OK, receipt));
}

/// Dropping the named table makes its old key replay a 409, even after a new
/// table with the same name is allocated under a new key.
#[tokio::test]
async fn named_managed_delta_old_key_replay_after_drop_and_recreate_is_refused() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    publish_owner_format_marker(&catalog).await;
    let router = named_router(&backend);
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let first_body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "drop-first-v1",
    });
    let (status, first) = post_json(&router, &path, &token, first_body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");

    let writer = CatalogWriter::new(catalog.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(catalog.clone())));
    writer
        .drop_table_in_schema_transaction(
            NAMED_CATALOG,
            NAMED_SCHEMA,
            NAMED_TABLE,
            WriteOptions::default(),
        )
        .await
        .unwrap();
    let (status, stale) = post_json(&router, &path, &token, first_body.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale}");
    assert_eq!(
        stale["message"],
        "managed_delta_allocation_incarnation_changed"
    );

    let second_body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "drop-second-v1",
    });
    let (status, second) = post_json(&router, &path, &token, second_body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_ne!(second["id"], first["id"]);
    let (status, stale) = post_json(&router, &path, &token, first_body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale}");
    assert_eq!(
        stale["message"],
        "managed_delta_allocation_incarnation_changed"
    );
    let (status, replayed) = post_json(&router, &path, &token, second_body).await;
    assert_eq!((status, replayed), (StatusCode::OK, second));
}

/// A revoked managed root refuses a new allocation and an old replay alike,
/// with no durable change to the catalog scope.
#[tokio::test]
async fn named_managed_delta_revoked_root_is_refused_without_durable_change() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    publish_owner_format_marker(&catalog).await;
    let router = named_router(&backend);
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let kept = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "before-revocation-v1",
    });
    let (status, receipt) = post_json(&router, &path, &token, kept.clone()).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");

    publish(
        &catalog,
        [managed_root(&catalog, NAMED_ROOT, LifecycleState::Deleted)],
    )
    .await;
    let before = durable_keys(&catalog).await;
    let refused = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "after-revocation-v1",
    });
    for body in [refused, kept] {
        let (status, denied) = post_json(&router, &path, &token, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
        assert_eq!(denied["message"], "managed_delta_root_not_governed");
    }
    assert_eq!(durable_keys(&catalog).await, before);
}

/// Denied admission, an unknown qualified schema, an unknown or unsupported
/// field, a non-UUIDv7 key, and a blank name change nothing durable.
#[tokio::test]
async fn named_managed_delta_refusals_leave_zero_durable_changes() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    publish_owner_format_marker(&catalog).await;
    let router = named_router(&backend);
    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let intruder = table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let valid = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "refused-v1",
    });
    let before = durable_keys(&catalog).await;

    let (status, denied) = post_json(&router, &path, &intruder, valid.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert!(
        denied["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("managed_delta_create_table:")),
        "{denied}"
    );
    let unknown_schema = named_ensure_path(NAMED_CATALOG, "missing", NAMED_TABLE);
    let (status, denied) = post_json(&router, &unknown_schema, &reader, valid.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let blank = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, "%20");
    let (status, invalid) = post_json(&router, &blank, &reader, valid.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    let uuid_v4 = json!({
        "operation_id": Uuid::new_v4().to_string(),
        "provisioning_fingerprint": "refused-v1",
    });
    let (status, invalid) = post_json(&router, &path, &reader, uuid_v4).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    for field in [
        ("owner", json!(READER)),
        ("columns", json!([{"name": "x", "data_type": "STRING"}])),
        ("location", json!("s3://elsewhere/t/")),
    ] {
        let mut shaped = valid.clone();
        shaped[field.0] = field.1;
        // axum answers an unknown field with a plain-text rejection, so the
        // status alone is asserted; the durable check below is the contract.
        let (status, _) = keyed_commit(
            &router,
            &path,
            &reader,
            &Uuid::now_v7().to_string(),
            &shaped,
        )
        .await;
        assert!(status.is_client_error(), "{field:?}: {status}");
    }
    assert_eq!(durable_keys(&catalog).await, before);
}

/// The same qualified name and operation key in another workspace allocates
/// under that workspace's own prefix, and a workspace without grants is refused.
#[tokio::test]
async fn named_managed_delta_is_isolated_by_workspace_scope() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let first = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    let second = seed_named_target(&backend, TENANT, "workspace2", Some(NAMED_ROOT)).await;
    publish_owner_format_marker(&first).await;
    publish_owner_format_marker(&second).await;
    let router = named_router(&backend);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "scope-isolation-v1",
    });

    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let (status, one) = post_json(&router, &path, &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{one}");
    let other_token = table_read_rs256_jwt(TENANT, "workspace2", READER);
    let (status, two) = post_json(&router, &path, &other_token, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{two}");
    assert_ne!(one["id"], two["id"]);
    for (receipt, scope) in [(&one, &first), (&two, &second)] {
        let table_id = receipt["id"].as_str().unwrap();
        assert_eq!(
            receipt["location"],
            json!(format!(
                "{NAMED_ROOT}/{}/tables/{table_id}/",
                scope.scope().prefix()
            ))
        );
        assert_eq!(
            CatalogReader::new(scope.clone())
                .list_tables_in_schema(NAMED_CATALOG, NAMED_SCHEMA)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    let stranger = table_read_rs256_jwt(TENANT, "workspace3", READER);
    let (status, denied) = post_json(&router, &path, &stranger, body).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
}

/// A named allocation is a real Delta target: a staged commit and a pinned read
/// select the allocated analytical root. The Delta logs and parquet are test
/// fixtures written under that root. Arco publishes no commit at allocation.
#[tokio::test]
async fn named_managed_delta_staged_commit_and_pinned_read_select_the_allocated_root() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let analytical: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let catalog = seed_named_target(&backend, TENANT, WORKSPACE, Some(NAMED_ROOT)).await;
    publish_owner_format_marker(&catalog).await;
    let root = ManagedDeltaStorage::open(NAMED_ROOT, |_| Ok(Arc::clone(&analytical))).unwrap();
    let router = ServerBuilder::new()
        .config(production_rs256_config("s3://catalog-bucket"))
        .storage_backend(Arc::clone(&backend))
        .managed_delta_storage(root)
        .build()
        .test_router();
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let path = named_ensure_path(NAMED_CATALOG, NAMED_SCHEMA, NAMED_TABLE);
    let body = json!({
        "operation_id": Uuid::now_v7().to_string(),
        "provisioning_fingerprint": "named-delta-commit-v1",
    });
    let (status, receipt) = post_json(&router, &path, &token, body).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    let table_id = receipt["id"].as_str().unwrap().to_string();
    publish(
        &catalog,
        [
            object(
                &table_id,
                "TABLE",
                &format!("{NAMED_CATALOG}.{NAMED_SCHEMA}.{NAMED_TABLE}"),
            ),
            grant(&table_id, "TABLE", "SELECT", LifecycleState::Active),
            grant(&table_id, "TABLE", "MODIFY", LifecycleState::Active),
        ],
    )
    .await;

    let data = analytical_scope(&analytical, TENANT, WORKSPACE);
    let paths = DeltaPaths::legacy(table_id.parse().unwrap());
    let fields = [("id", "long"), ("amount", "long")];
    let v0 =
        delta_fixture_commit(&data, &paths, 0, data_file(1, &[1000, -200]), &fields, None).await;
    commit_delta(&router, &table_id, &token, 0, &v0).await;
    let descriptor = extension_path("table-descriptors", &table_id);
    let (status, first) =
        post_json(&router, &descriptor, &token, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let pin = first.get("input_identity").unwrap().clone();
    let v1 = delta_fixture_commit(&data, &paths, 1, data_file(3, &[300]), &fields, None).await;
    commit_delta(&router, &table_id, &token, 1, &v1).await;
    for expected in [(0, 800, 2), (1, 1100, 3)] {
        assert_delta_snapshot(&router, &table_id, &token, &pin, expected, None).await;
        let log = paths.delta_log_json(expected.0).unwrap();
        assert!(data.head_raw(&log).await.unwrap().is_some());
        assert!(catalog.head_raw(&log).await.unwrap().is_none());
    }
}

fn router(backend: &Arc<dyn StorageBackend>, bucket: &str, root: Option<&str>) -> Router {
    let mut config = production_rs256_config(bucket);
    config.storage.managed_delta_root = root.map(str::to_string);
    ServerBuilder::new()
        .config(config)
        .storage_backend(Arc::clone(backend))
        .build()
        .test_router()
}

async fn seed_scope(
    backend: &Arc<dyn StorageBackend>,
    tenant: &str,
    workspace: &str,
    root: Option<&str>,
) -> ScopedStorage {
    let catalog = ScopedStorage::new(Arc::clone(backend), tenant, workspace).unwrap();
    let writer = table_read_catalog(&catalog).await;
    writer
        .create_catalog(CATALOG, None, WriteOptions::default())
        .await
        .unwrap();
    writer
        .create_schema(CATALOG, SCHEMA, None, WriteOptions::default())
        .await
        .unwrap();
    let schema = format!("{CATALOG}.{SCHEMA}");
    publish(
        &catalog,
        [
            reader_principal(),
            object(&schema, "SCHEMA", &schema),
            grant(&schema, "SCHEMA", "CREATE_TABLE", LifecycleState::Active),
        ]
        .into_iter()
        .chain(root.map(|uri| managed_root(&catalog, uri, LifecycleState::Active))),
    )
    .await;
    catalog
}

fn analytical_scope(
    backend: &Arc<dyn StorageBackend>,
    tenant: &str,
    workspace: &str,
) -> ScopedStorage {
    ScopedStorage::new(Arc::clone(backend), tenant, workspace)
        .unwrap()
        .with_storage_prefix(PREFIX)
        .unwrap()
}

fn object(id: &str, kind: &str, name: &str) -> MetastoreMutation {
    MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
        object_id: id.to_string(),
        object_type: kind.to_string(),
        qualified_name: name.to_string(),
        owner: "catalog_administrator".to_string(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
    })
}

fn reader_principal() -> MetastoreMutation {
    MetastoreMutation::PrincipalUpserted(PrincipalRecord {
        principal_id: READER.to_string(),
        name: READER.to_string(),
        principal_kind: PrincipalKind::User,
        owner: READER.to_string(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
    })
}

fn grant(
    id: &str,
    kind: &str,
    privilege: &str,
    lifecycle_state: LifecycleState,
) -> MetastoreMutation {
    MetastoreMutation::GrantUpserted(GrantRecord {
        grant_id: format!("proof_{id}_{privilege}"),
        object_id: id.to_string(),
        object_type: kind.to_string(),
        principal_id: READER.to_string(),
        privilege: privilege.to_string(),
        owner: READER.to_string(),
        lifecycle_state,
        updated_at_ms: 2,
        properties: BTreeMap::new(),
        identity_cut: None,
    })
}

fn managed_root(
    catalog: &ScopedStorage,
    root: &str,
    lifecycle_state: LifecycleState,
) -> MetastoreMutation {
    MetastoreMutation::ManagedRootUpserted(ManagedRootRecord {
        root_id: ROOT_ID.to_string(),
        name: ROOT_ID.to_string(),
        workspace_id: catalog.workspace_id().to_string(),
        url: format!("{root}/{}/", catalog.scope().prefix()),
        owner: READER.to_string(),
        lifecycle_state,
        updated_at_ms: 2,
        properties: BTreeMap::new(),
    })
}

async fn publish(catalog: &ScopedStorage, mutations: impl IntoIterator<Item = MetastoreMutation>) {
    let ledger = MetastoreLedger::new(catalog.clone()).unwrap();
    let scope =
        ControlPlaneScope::workspace_alias(catalog.tenant_id(), catalog.workspace_id()).unwrap();
    let mut sequence = next_fixture_sequence(&ledger).await;
    for mut mutation in mutations {
        match &mut mutation {
            MetastoreMutation::GrantUpserted(record) => {
                record.updated_at_ms = sequence.cast_signed();
            }
            MetastoreMutation::ManagedRootUpserted(record) => {
                record.updated_at_ms = sequence.cast_signed();
            }
            _ => {}
        }
        let event =
            MetastoreEvent::new_scoped(&scope, format!("placement_{sequence}"), sequence, mutation);
        ledger.append_event(&event).await.unwrap();
        sequence += 1;
    }
    publish_current_metastore_projection(catalog, &ProjectionRegistry::default())
        .await
        .unwrap();
}

async fn allocate(
    router: &Router,
    catalog: &ScopedStorage,
    token: &str,
    root: &str,
    request: &Value,
    evidence: &Path,
) -> Value {
    let foreign_owner =
        table_read_rs256_jwt(catalog.tenant_id(), catalog.workspace_id(), "other_owner");
    let (status, error) = post_json(router, ENSURE, &foreign_owner, request.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    let (receipt, statuses) = allocate_overlapping(router, token, request).await;
    let table_id = receipt.get("id").and_then(Value::as_str).unwrap();
    let uuid = Uuid::parse_str(table_id).unwrap();
    assert_eq!(uuid.get_version_num(), 7);
    let location = format!("{root}/{}/tables/{table_id}/", catalog.scope().prefix());
    assert_eq!(
        receipt.get("location").and_then(Value::as_str),
        Some(location.as_str())
    );
    let tables = CatalogReader::new(catalog.clone())
        .list_tables_in_schema(CATALOG, SCHEMA)
        .await
        .unwrap();
    assert_eq!(tables.len(), 1, "expected one allocated table");
    let row = tables.first().unwrap();
    assert_eq!(row.id, table_id);
    assert_eq!(row.name, TABLE);
    assert_eq!(row.location.as_deref(), Some(location.as_str()));
    assert_eq!(row.format.as_deref(), Some("delta"));
    assert_eq!(row.table_type.as_deref(), Some("MANAGED"));
    write_proof_json(
        evidence,
        &format!(
            "allocation-overlap-{}-{}.json",
            catalog.tenant_id(),
            catalog.workspace_id()
        ),
        &json!({
            "tenant": catalog.tenant_id(), "workspace": catalog.workspace_id(),
            "statuses": statuses, "table_id": table_id,
            "location": location, "rows": tables.len(),
        }),
    );
    let bytes = catalog
        .get_raw(&format!("delta/placements/{uuid}.json"))
        .await
        .unwrap();
    let placement: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(placement.get("allocation"), Some(request));
    assert_eq!(placement.get("location"), receipt.get("location"));
    assert_eq!(placement.get("schema_digest"), receipt.get("schema_digest"));
    publish(
        catalog,
        [
            object(table_id, "TABLE", &format!("{CATALOG}.{SCHEMA}.{TABLE}")),
            grant(table_id, "TABLE", "SELECT", LifecycleState::Active),
            grant(table_id, "TABLE", "MODIFY", LifecycleState::Active),
        ],
    )
    .await;
    receipt
}

async fn allocate_overlapping(router: &Router, token: &str, request: &Value) -> (Value, [u16; 2]) {
    let [first, second]: [_; 2] = tokio::join!(
        post_json(router, ENSURE, token, request.clone()),
        post_json(router, ENSURE, token, request.clone()),
    )
    .into();
    let receipt = if first.0 == StatusCode::OK {
        first.1.clone()
    } else {
        assert_eq!(second.0, StatusCode::OK, "{first:?}, {second:?}");
        second.1.clone()
    };
    let statuses = [first.0.as_u16(), second.0.as_u16()];
    for (status, response) in [first, second] {
        if status == StatusCode::OK {
            assert_eq!(response, receipt);
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{response}");
            let replay = post_json(router, ENSURE, token, request.clone()).await;
            assert_eq!(replay, (StatusCode::OK, receipt.clone()));
        }
    }
    (receipt, statuses)
}

fn data_file(start: i64, amounts: &[i64]) -> Bytes {
    fixture_parquet(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(
                start..start + i64::try_from(amounts.len()).unwrap(),
            )),
            Arc::new(Int64Array::from(amounts.to_vec())),
        ],
    )
}

async fn verify_two_versions(
    router: &Router,
    catalog: &ScopedStorage,
    data: &ScopedStorage,
    table_id: &str,
    token: &str,
    evidence: &Path,
) -> Value {
    let paths = DeltaPaths::legacy(table_id.parse().unwrap());
    assert!(
        data.list_page_meta(paths.table_root(), None, 1)
            .await
            .unwrap()
            .objects
            .is_empty()
    );
    let fields = [("id", "long"), ("amount", "long")];
    let v0 =
        delta_fixture_commit(data, &paths, 0, data_file(1, &[1000, -200]), &fields, None).await;
    commit_delta(router, table_id, token, 0, &v0).await;
    let descriptor = extension_path("table-descriptors", table_id);
    let (status, first) = post_json(router, &descriptor, token, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let pin = first.get("input_identity").unwrap();
    let v1 = delta_fixture_commit(data, &paths, 1, data_file(3, &[300]), &fields, None).await;
    commit_delta(router, table_id, token, 1, &v1).await;
    for expected in [(0, 800, 2), (1, 1100, 3)] {
        assert_delta_snapshot(router, table_id, token, pin, expected, Some(evidence)).await;
        let log = paths.delta_log_json(expected.0).unwrap();
        assert!(data.head_raw(&log).await.unwrap().is_some());
        assert!(catalog.head_raw(&log).await.unwrap().is_none());
    }
    assert!(
        catalog
            .head_raw(&paths.coordinator_state())
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        data.head_raw(&paths.coordinator_state())
            .await
            .unwrap()
            .is_none()
    );
    pin.clone()
}

async fn verify_preview(router: &Router, id: &str, location: &str, token: &str, evidence: &Path) {
    let body = json!({"table_id": id, "table_uri": location});
    let request = Request::get(PREVIEW)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let history: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(
        history.get("latest_table_version").and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(
        history
            .get("commits")
            .and_then(Value::as_array)
            .unwrap()
            .len(),
        2
    );
    let backfill = json!({"table_id": id, "table_uri": location, "latest_backfilled_version": 0});
    let (status, response) = post_json(router, PREVIEW, token, backfill.clone()).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    write_proof_json(
        evidence,
        "preview.json",
        &json!({
            "path": PREVIEW, "get_request": body, "get_response": history,
            "post_request": backfill, "post_response": response,
        }),
    );
}

#[allow(clippy::too_many_arguments)]
async fn verify_denials(
    router: &Router,
    drifted: &[Router; 3],
    catalog: &ScopedStorage,
    id: &str,
    location: &str,
    token: &str,
    pin: &Value,
    evidence: &Path,
) {
    let read = extension_path("table-reads", id);
    let describe = extension_path("table-descriptors", id);
    let stage = format!("/api/v1/delta/tables/{id}/commits/stage");
    let read_body =
        json!({"delta_version": 0, "expected_snapshot_id": pin.get("snapshot_id").unwrap()});
    let preview = json!({"table_id": id, "table_uri": location, "latest_backfilled_version": 1});
    let mut controls = BTreeMap::new();
    for (changed, expected, name) in [
        (&drifted[0], StatusCode::CONFLICT, "prefix_drift"),
        (&drifted[1], StatusCode::CONFLICT, "bucket_drift"),
        (
            &drifted[2],
            StatusCode::SERVICE_UNAVAILABLE,
            "allocation_config_removed",
        ),
    ] {
        for (path, body) in [
            (read.as_str(), read_body.clone()),
            (stage.as_str(), json!({"payload": "{}"})),
            (PREVIEW, preview.clone()),
        ] {
            let (status, response) = post_json(changed, path, token, body).await;
            assert_eq!(status, expected, "{name} {path}: {response}");
            controls.insert(format!("{name} {path}"), response);
        }
    }
    for (path, body, expected, name) in [
        (
            read.as_str(),
            json!({"delta_version": 0, "expected_snapshot_id": "0".repeat(64)}),
            StatusCode::CONFLICT,
            "wrong_pin",
        ),
        (
            describe.as_str(),
            json!({"delta_version": 2}),
            StatusCode::NOT_FOUND,
            "uncommitted_version",
        ),
    ] {
        let (status, error) = post_json(router, path, token, body).await;
        assert_eq!(status, expected, "{error}");
        controls.insert(name.to_string(), error);
    }
    publish(
        catalog,
        [grant(id, "TABLE", "SELECT", LifecycleState::Deleted)],
    )
    .await;
    let (status, denied) = post_json(router, &read, token, read_body).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    controls.insert("revoked_select".to_string(), denied);
    write_proof_json(evidence, "denials.json", &json!(controls));
}

async fn verify_isolation(
    router: &Router,
    catalog_backend: &Arc<dyn StorageBackend>,
    data_backend: &Arc<dyn StorageBackend>,
    root: &str,
    original_id: &str,
    request: &Value,
    evidence: &Path,
) {
    let other_tenant = "tenant2";
    let catalog = seed_scope(catalog_backend, other_tenant, WORKSPACE, Some(root)).await;
    seed_scope(catalog_backend, TENANT, "workspace2", Some(root)).await;
    let token = table_read_rs256_jwt(other_tenant, WORKSPACE, READER);
    let receipt = allocate(router, &catalog, &token, root, request, evidence).await;
    let id = receipt.get("id").and_then(Value::as_str).unwrap();
    assert_ne!(id, original_id);
    let describe = extension_path("table-descriptors", original_id);
    for cross_scope in [
        token.clone(),
        table_read_rs256_jwt(TENANT, "workspace2", READER),
    ] {
        let (status, error) =
            post_json(router, &describe, &cross_scope, json!({"delta_version": 0})).await;
        assert!(
            matches!(status, StatusCode::FORBIDDEN | StatusCode::NOT_FOUND),
            "{error}"
        );
    }
    let mut changed = request.clone();
    changed
        .as_object_mut()
        .unwrap()
        .insert("provisioning_fingerprint".to_string(), json!("different"));
    let (status, error) = post_json(router, ENSURE, &token, changed).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");

    let data = analytical_scope(data_backend, other_tenant, WORKSPACE);
    let paths = DeltaPaths::legacy(id.parse().unwrap());
    let log = delta_fixture_commit(
        &data,
        &paths,
        0,
        data_file(1, &[300]),
        &[("id", "long"), ("amount", "long")],
        Some(json!({
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]
        })),
    )
    .await;
    commit_delta(router, id, &token, 0, &log).await;
    let (status, unsupported) = post_json(
        router,
        &extension_path("table-descriptors", id),
        &token,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unsupported}");
    assert_eq!(
        unsupported
            .pointer("/error/message")
            .and_then(Value::as_str),
        Some("delta_read_unsupported_log")
    );
    let preview_commit = json!({
        "table_id": id, "table_uri": receipt.get("location").unwrap(),
        "commit_info": {
            "version": 1, "timestamp": 1, "file_name": "00000000000000000001.json",
            "file_size": 1, "file_modification_timestamp": 1
        }
    });
    let (status, committed) = post_json(router, PREVIEW, &token, preview_commit.clone()).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    let preview_log = paths.delta_log_json(1).unwrap();
    assert!(data.head_raw(&preview_log).await.unwrap().is_some());
    assert!(catalog.head_raw(&preview_log).await.unwrap().is_none());
    write_proof_json(
        evidence,
        "isolation.json",
        &json!({
            "other_tenant_allocation": receipt, "changed_intent": error, "unsupported_protocol": unsupported,
            "preview_commit": {"request": preview_commit, "status": status.as_u16(), "response": committed}
        }),
    );
}
