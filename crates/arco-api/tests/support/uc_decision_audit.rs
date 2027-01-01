//! Full-facade audit coverage for Unity Catalog decisions.
//!
//! These tests drive the deployed RS256 composition with a test audit sink and
//! resolve each audit ID a response returns (the table-read header, the Delta
//! bundle authorization, and the temporary-credential body or denial message)
//! to the decision event recorded under that ID.

use super::*;

use arco_core::audit::{AuditAction, AuditEmitter, AuditEvent, TestAuditSink};

const TABLE_CREDENTIALS: &str = "/api/2.1/unity-catalog/temporary-table-credentials";

#[tokio::test]
async fn invalid_catalog_columns_parquet() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(backend.clone()).await;
    assert_invalid_columns(backend, &fixture, json!({})).await;
}

#[tokio::test]
async fn invalid_catalog_columns_delta() {
    let backend = Arc::new(MemoryBackend::new());
    let (fixture, router, paths) =
        managed_delta_fixture(backend.clone(), STORAGE_ROOT, WORKSPACE).await;
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[100], None).await;
    commit_delta(&router, &fixture.table_id, &token, 0, &log).await;
    assert_invalid_columns(backend, &fixture, json!({"delta_version":0})).await;
}

async fn assert_invalid_columns(
    backend: Arc<dyn StorageBackend>,
    fixture: &TableReadFixture,
    mut body: Value,
) {
    use arco_catalog::parquet_util::{read_columns, write_columns};

    // Corrupt the isolated snapshot after registration, before the router loads it.
    let path = arco_catalog::CatalogReader::new(fixture.storage.clone())
        .get_snapshot_artifact_paths(arco_core::CatalogDomain::Catalog)
        .await
        .unwrap()
        .into_iter()
        .find(|path| path.ends_with("/columns.parquet"))
        .unwrap();
    let mut records = read_columns(&fixture.storage.get_raw(&path).await.unwrap()).unwrap();
    records
        .iter_mut()
        .find(|record| record.table_id == fixture.table_id)
        .unwrap()
        .id = "malformed-column-id".into();
    fixture
        .storage
        .put_raw(
            &path,
            write_columns(&records).unwrap(),
            WritePrecondition::None,
        )
        .await
        .unwrap();

    let sink = Arc::new(TestAuditSink::new());
    let router = audited_router(backend, &sink);
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let route = extension_path("table-descriptors", &fixture.table_id);
    let allowed = || {
        sink.find_by_action(AuditAction::AuthAllow)
            .iter()
            .any(|event| event.resource.starts_with("uc_table_read:"))
    };
    let (status, legacy) = post_json(&router, &route, &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{legacy}");
    assert!(allowed());
    sink.clear();

    body.as_object_mut()
        .unwrap()
        .insert("include_catalog_columns".into(), json!(true));
    let response = router
        .oneshot(
            Request::post(route)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!allowed(), "invalid descriptor emitted uc_table_read allow");
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    let error: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(
        error,
        json!({"error":{"error_code":"INTERNAL","message":"table_read_invalid_catalog_columns"}})
    );
}

#[tokio::test]
async fn full_facade_records_table_read_decisions_under_their_advertised_ids() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let sink = Arc::new(TestAuditSink::new());
    let router = audited_router(backend, &sink);
    let table_id = fixture.table_id.as_str();

    let response = router
        .clone()
        .oneshot(table_read_bearer_request(
            table_id,
            &table_read_rs256_jwt(TENANT, WORKSPACE, READER),
            &json!({}),
        ))
        .await
        .expect("full-facade table-read response");
    assert_eq!(response.status(), StatusCode::OK);
    let snapshot = table_read_header(&response, "X-Arco-Table-Read-Snapshot-Id");
    let watermark = table_read_header(&response, "X-Arco-Table-Read-Permission-Watermark");
    let audit_id = table_read_header(&response, "X-Arco-Table-Read-Authorization-Audit-Id");
    let event = recorded(&sink, &audit_id);
    assert_eq!(event.action, AuditAction::AuthAllow);
    assert_eq!(
        event.resource,
        format!("uc_table_read:{table_id}:{snapshot}")
    );
    assert_eq!(event.policy_version, watermark);
    assert_eq!(event.decision_reason, "allowed");
    assert_eq!(event.tenant_id.as_deref(), Some(TENANT));
    assert_eq!(event.workspace_id.as_deref(), Some(WORKSPACE));
    assert!(event.actor.starts_with("user:"), "{}", event.actor);
    assert!(!event.actor.contains(READER), "{}", event.actor);

    let response = router
        .oneshot(table_read_bearer_request(
            table_id,
            &table_read_rs256_jwt(TENANT, WORKSPACE, INTRUDER),
            &json!({}),
        ))
        .await
        .expect("full-facade denied table-read response");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let denials = sink.find_by_action(AuditAction::CredVendDeny);
    assert_eq!(
        denials
            .iter()
            .map(|event| (event.resource.as_str(), event.decision_reason.as_str()))
            .collect::<Vec<_>>(),
        [(table_id, "authz_absence_of_allow")],
        "a principal without SELECT must leave exactly one recorded credential denial"
    );
}

#[tokio::test]
async fn full_facade_records_credential_decisions_under_their_advertised_ids() {
    let backend = Arc::new(MemoryBackend::new());
    let fixture = seed_table_read_fixture(Arc::clone(&backend)).await;
    let sink = Arc::new(TestAuditSink::new());
    let router = audited_router(backend, &sink);
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let location = format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/{OBJECT_PATH}");
    let request = json!({"table_id": fixture.table_id, "operation": "READ"});

    let (status, vended) = post_json(&router, TABLE_CREDENTIALS, &token, request.clone()).await;
    assert_eq!(status, StatusCode::OK, "{vended}");
    let audit_id = vended
        .get("audit_event_id")
        .and_then(Value::as_str)
        .expect("a credential response returns its audit ID");
    let allow = recorded(&sink, audit_id);
    assert_eq!(allow.action, AuditAction::CredVendAllow);
    assert_eq!(allow.decision_reason, "allowed");
    assert_eq!(allow.resource, location);

    set_fixture_storage_credential(&fixture, LifecycleState::Disabled).await;
    let (status, denied) = post_json(&router, TABLE_CREDENTIALS, &token, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let message = denied
        .pointer("/error/message")
        .and_then(Value::as_str)
        .expect("a credential denial carries a message");
    let (reason, audit_id) = message
        .split_once(" audit_event_id=")
        .expect("an engine denial returns its audit ID");
    assert_eq!(
        reason,
        "credential_scope_denied:storage_credential_not_active"
    );
    let deny = recorded(&sink, audit_id);
    assert_eq!(deny.action, AuditAction::CredVendDeny);
    assert_eq!(deny.decision_reason, "storage_credential_not_active");
    // A denied storage URL is recorded only as its hash.
    assert_eq!(
        deny.resource,
        format!("path:{}", hex::encode(Sha256::digest(&location)))
    );
}

#[tokio::test]
async fn full_facade_records_delta_bundle_decisions_under_their_advertised_ids() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (fixture, _router, paths) =
        managed_delta_fixture(Arc::clone(&backend), STORAGE_ROOT, WORKSPACE).await;
    let sink = Arc::new(TestAuditSink::new());
    let router = audited_router(backend, &sink);
    let table_id = fixture.table_id.as_str();
    let token = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let log = delta_orders_commit(&fixture, &paths, 0, &[1_000, -200], None).await;
    commit_delta(&router, table_id, &token, 0, &log).await;

    let (status, descriptor) = post_json(
        &router,
        &extension_path("table-descriptors", table_id),
        &token,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{descriptor}");
    let pin = descriptor
        .pointer("/input_identity/snapshot_id")
        .and_then(Value::as_str)
        .expect("a Delta descriptor returns its snapshot pin");
    let (status, bundle) = post_json(
        &router,
        &extension_path("table-reads", table_id),
        &token,
        json!({"delta_version": 0, "expected_snapshot_id": pin}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    let audit_id = bundle
        .pointer("/authorization/audit_event_id")
        .and_then(Value::as_str)
        .expect("a Delta bundle returns its authorization audit ID");
    let event = recorded(&sink, audit_id);
    assert_eq!(event.action, AuditAction::AuthAllow);
    assert_eq!(event.resource, format!("uc_table_read:{table_id}:{pin}"));
    assert_eq!(
        Some(event.policy_version.as_str()),
        bundle
            .pointer("/authorization/permission_watermark")
            .and_then(Value::as_str)
    );
}

/// Builds the deployed RS256 full-facade composition with a test audit sink.
fn audited_router(backend: Arc<dyn StorageBackend>, sink: &Arc<TestAuditSink>) -> Router {
    ServerBuilder::new()
        .config(production_rs256_config(STORAGE_ROOT))
        .storage_backend(backend)
        .audit_emitter(Arc::new(AuditEmitter::with_test_sink(Arc::clone(sink))))
        .build()
        .test_router()
}

/// Returns the recorded event that an audit ID from a response names.
fn recorded(sink: &TestAuditSink, event_id: &str) -> AuditEvent {
    sink.events()
        .into_iter()
        .find(|event| event.event_id == event_id)
        .expect("a returned audit ID must name a recorded audit event")
}

/// Changes the fixture's storage credential lifecycle and republishes the
/// storage-governance projection, leaving its external location governed.
async fn set_fixture_storage_credential(
    fixture: &TableReadFixture,
    lifecycle_state: LifecycleState,
) {
    let scope = ControlPlaneScope::workspace_alias(&fixture.tenant, &fixture.workspace)
        .expect("fixture scope");
    let ledger = MetastoreLedger::new(fixture.storage.clone()).expect("metastore ledger");
    let sequence = next_fixture_sequence(&ledger).await;
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            format!("table_read_change_credential_{sequence}"),
            sequence,
            MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                credential_id: "credential_table_read".to_string(),
                name: "table-read-storage".to_string(),
                cloud: "s3".to_string(),
                owner: "owner".to_string(),
                lifecycle_state,
                updated_at_ms: 1_800_000_000_010 + sequence.cast_signed(),
                properties: BTreeMap::new(),
                secret_material_ref: None,
                encrypted_payload: None,
            }),
        ))
        .await
        .expect("append storage credential update");
    publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
        .await
        .expect("publish storage credential update");
}
