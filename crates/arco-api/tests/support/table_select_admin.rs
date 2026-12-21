//! Signed table grant administration through the production catalog routes.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::metastore::events::{
    LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use arco_catalog::metastore::projections::ProjectionRegistry;
use arco_catalog::metastore::publish::{
    load_published_storage_governance, publish_current_metastore_projection,
};
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_uc::{CompiledPermissionSource, MetastorePermissionSource};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::{
    READER, STORAGE_ROOT, TENANT, TableReadFixture, WORKSPACE,
    append_unrelated_principal_with_publication, assert_delta_snapshot, commit_delta,
    delta_orders_commit, extension_path, managed_delta_fixture, next_fixture_sequence, post_json,
    production_rs256_router, table_read_rs256_jwt,
};

pub const OWNER: &str = "owner";

#[tokio::test]
async fn production_table_select_admin_revokes_and_restores_an_existing_delta_pin() {
    let backend = Arc::new(MemoryBackend::new());
    exercise(backend.clone(), STORAGE_ROOT, None, Some(&backend)).await;
}

#[cfg(feature = "aws")]
#[tokio::test]
#[ignore = "requires a fresh S3-compatible fixture bucket and a native Delta reader"]
async fn production_table_select_admin_minio() {
    let bucket = std::env::var("ARCO_DELTA_PROOF_BUCKET").expect("fresh fixture bucket");
    let evidence = std::env::var("ARCO_DELTA_PROOF_EVIDENCE").expect("evidence directory");
    exercise(
        arco_storage::from_bucket(&bucket).unwrap(),
        &bucket,
        Some(Path::new(&evidence)),
        None,
    )
    .await;
}

async fn exercise(
    backend: Arc<dyn StorageBackend>,
    bucket: &str,
    evidence: Option<&Path>,
    snapshot_source: Option<&MemoryBackend>,
) {
    let permissions = MetastorePermissionSource::new(backend.clone());
    let (fixture, router, paths) = managed_delta_fixture(backend, bucket, WORKSPACE).await;
    let ledger = seed_owner(&fixture.storage).await;

    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let owner = table_read_rs256_jwt(TENANT, WORKSPACE, OWNER);
    let table = fixture.table_id.as_str();
    for (version, amounts) in [(0, &[1_000, -200][..]), (1, &[300][..])] {
        let payload = delta_orders_commit(&fixture, &paths, version, amounts, None).await;
        commit_delta(&router, table, &reader, version, &payload).await;
    }
    let (status, descriptor) = post_json(
        &router,
        &extension_path("table-descriptors", table),
        &reader,
        json!({"delta_version": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{descriptor}");
    let identity = descriptor.get("input_identity").unwrap();
    assert_eq!(identity["tenant"], TENANT);
    assert_eq!(identity["workspace"], WORKSPACE);
    assert_eq!(identity["table_id"], table);
    assert_eq!(identity["delta_version"], 0);
    let read =
        json!({"delta_version": 0, "expected_snapshot_id": identity.get("snapshot_id").unwrap()});
    let read_path = extension_path("table-reads", table);
    let grant_path = format!(
        "{}/{}",
        extension_path("table-select-grants", table),
        READER
    );

    let (produced_at, original_grant) = observe_select(&permissions, &ledger, table).await;
    let original_grant = original_grant.expect("producing read has a direct TABLE SELECT grant");
    let (status, original_bundle) = post_json(&router, &read_path, &reader, read.clone()).await;
    assert_pinned_bundle(status, &original_bundle, identity, &produced_at);
    assert_bundle_source(&original_bundle, &fixture.storage, paths.table_root()).await;
    let prior_snapshot = match snapshot_source {
        Some(source) => Some(copy_fixture_objects(source).await),
        None => None,
    };

    let response = request(&router, Method::DELETE, &grant_path, Some(&owner)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let (status, denied) = post_json(&router, &read_path, &reader, read.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (revoked_at, revoked_grant) = observe_select(&permissions, &ledger, table).await;
    assert!(revoked_at.sequence > produced_at.sequence);
    assert_eq!(revoked_grant, None);
    assert_rejected_grant_writes(&router, table, &grant_path, &owner, &reader).await;
    assert_eq!(
        ledger.latest_watermark().await.unwrap().as_ref(),
        Some(&revoked_at)
    );
    restore_select_after_projection_retry(&router, &fixture, &ledger, &grant_path, &owner).await;

    let (regranted_at, live_grant) = observe_select(&permissions, &ledger, table).await;
    assert!(regranted_at.sequence > revoked_at.sequence);
    assert_ne!(
        live_grant.expect("owner PUT creates an active direct TABLE SELECT grant"),
        original_grant
    );
    let (status, bundle) = post_json(&router, &read_path, &reader, read.clone()).await;
    assert_pinned_bundle(status, &bundle, identity, &regranted_at);

    if let Some(prior_snapshot) = prior_snapshot {
        // The fresh server takes this copy as its backend, including for ordinary bundle reads.
        let restored_storage =
            ScopedStorage::new(prior_snapshot.clone(), TENANT, WORKSPACE).unwrap();
        let restored_ledger = MetastoreLedger::new(restored_storage.clone()).unwrap();
        let restored_permissions = MetastorePermissionSource::new(prior_snapshot.clone());
        let restored_router = production_rs256_router(prior_snapshot, bucket);
        let (restored_at, restored_grant) =
            observe_select(&restored_permissions, &restored_ledger, table).await;
        assert_eq!(restored_at, produced_at);
        assert_eq!(restored_grant.as_deref(), Some(original_grant.as_str()));
        let (status, restored_bundle) =
            post_json(&restored_router, &read_path, &reader, read).await;
        assert_eq!(status, StatusCode::OK, "{restored_bundle}");
        assert_bundle_source(&restored_bundle, &restored_storage, paths.table_root()).await;
        assert_eq!(
            without_generated_audit_id(restored_bundle),
            without_generated_audit_id(original_bundle)
        );
    }

    let permissions = assert_reader_select_assignment(&router, &owner).await;
    for result in [(0, 800, 2), (1, 1_100, 3)] {
        assert_delta_snapshot(&router, table, &reader, identity, result, evidence).await;
    }
    if let Some(evidence) = evidence {
        super::write_proof_json(
            evidence,
            "grant-admin.json",
            &json!({
                "table_id": table,
                "principal": READER,
                "path": grant_path,
                "delete": 204,
                "same_pin_denied_after_revoke": 403,
                "put": 204,
                "same_pin_read_after_restore": 200,
                "permissions": permissions,
            }),
        );
    }
}

async fn observe_select(
    source: &MetastorePermissionSource,
    ledger: &MetastoreLedger,
    table: &str,
) -> (MetastoreLedgerWatermark, Option<String>) {
    let cut = ledger.latest_watermark().await.unwrap().unwrap();
    let view = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .unwrap();
    assert!(view.fresh);
    assert_eq!(view.ledger_watermark, cut.event_id);
    let mut rows =
        view.rows_for_principal_object_privilege(READER, table, "TABLE", Privilege::Select);
    let grant = rows.next().map(|row| {
        assert_eq!(row.source, "grant");
        assert_eq!(row.privilege, Privilege::Select);
        assert_eq!(row.source_principal_id, READER);
        assert_eq!(row.source_object_id, table);
        row.source_grant_id
            .clone()
            .expect("the compiler's direct TABLE SELECT grant row identifies its source grant")
    });
    assert!(
        rows.next().is_none(),
        "fixture has at most one effective SELECT row"
    );
    (cut, grant)
}

fn without_generated_audit_id(mut bundle: Value) -> Value {
    // Each successful read generates its own audit event ID.
    bundle
        .get_mut("authorization")
        .and_then(Value::as_object_mut)
        .and_then(|authorization| authorization.remove("audit_event_id"))
        .expect("successful bundle includes the read decision's audit event ID");
    bundle
}

fn assert_pinned_bundle(
    status: StatusCode,
    bundle: &Value,
    identity: &Value,
    cut: &MetastoreLedgerWatermark,
) {
    assert_eq!(status, StatusCode::OK, "{bundle}");
    assert_eq!(bundle.get("input_identity"), Some(identity));
    assert_eq!(
        bundle
            .pointer("/authorization/permission_watermark")
            .and_then(Value::as_str),
        Some(cut.event_id.as_str())
    );
}

async fn assert_bundle_source(bundle: &Value, storage: &ScopedStorage, table_root: &str) {
    let objects = bundle["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 2);
    for object in objects {
        let relative_path = object["path"].as_str().unwrap();
        let stored = storage
            .get_raw(&format!("{table_root}/{relative_path}"))
            .await
            .unwrap();
        assert_eq!(
            STANDARD
                .decode(object["data_base64"].as_str().unwrap())
                .unwrap(),
            stored.as_ref()
        );
    }
}

async fn copy_fixture_objects(source: &MemoryBackend) -> Arc<dyn StorageBackend> {
    let copy = Arc::new(MemoryBackend::new());
    let original_objects = source.list("").await.unwrap();
    for object in &original_objects {
        let bytes = source.get(&object.path).await.unwrap();
        assert!(matches!(
            copy.put(&object.path, bytes.clone(), WritePrecondition::DoesNotExist)
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
        assert_eq!(
            copy.get(&object.path).await.unwrap(),
            bytes,
            "{}",
            object.path
        );
    }
    let copied_objects = copy.list("").await.unwrap();
    assert!(
        original_objects
            .iter()
            .map(|object| &object.path)
            .eq(copied_objects.iter().map(|object| &object.path)),
        "isolated copy must contain exactly the pre-DELETE fixture keys"
    );
    copy
}

async fn assert_rejected_grant_writes(
    router: &Router,
    table: &str,
    grant_path: &str,
    owner: &str,
    reader: &str,
) {
    let foreign_owner = table_read_rs256_jwt(TENANT, "other_workspace", OWNER);
    for (token, expected) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some(reader), StatusCode::FORBIDDEN),
        (Some(foreign_owner.as_str()), StatusCode::FORBIDDEN),
    ] {
        let response = request(router, Method::PUT, grant_path, token).await;
        assert_eq!(response.status(), expected);
    }
    let unknown = format!(
        "{}/unknown_principal",
        extension_path("table-select-grants", table)
    );
    let response = request(router, Method::PUT, &unknown, Some(owner)).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

async fn restore_select_after_projection_retry(
    router: &Router,
    fixture: &TableReadFixture,
    ledger: &MetastoreLedger,
    grant_path: &str,
    owner: &str,
) {
    // Model a durable event whose projection publication did not finish.
    append_unrelated_principal_with_publication(fixture, false).await;
    let latest = ledger.latest_watermark().await.unwrap();
    assert!(
        load_published_storage_governance(&fixture.storage)
            .await
            .is_err()
    );
    let response = request(router, Method::DELETE, grant_path, Some(owner)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(ledger.latest_watermark().await.unwrap(), latest);
    assert!(
        load_published_storage_governance(&fixture.storage)
            .await
            .is_ok()
    );

    let response = request(router, Method::PUT, grant_path, Some(owner)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let granted_at = ledger.latest_watermark().await.unwrap();
    assert_ne!(granted_at, latest);
    let response = request(router, Method::PUT, grant_path, Some(owner)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(ledger.latest_watermark().await.unwrap(), granted_at);
}

async fn assert_reader_select_assignment(router: &Router, owner: &str) -> Value {
    let uri = format!(
        "/api/2.1/unity-catalog/permissions/table/default.analytics.orders?principal={READER}"
    );
    let response = request(router, Method::GET, &uri, Some(owner)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 4_096).await.unwrap();
    let permissions: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(
        permissions
            .get("privilege_assignments")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .any(|row| {
                row.get("principal") == Some(&json!(READER))
                    && row.get("privileges") == Some(&json!(["SELECT"]))
            }),
        "{permissions}"
    );
    permissions
}

pub async fn seed_owner(storage: &ScopedStorage) -> MetastoreLedger {
    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    let scope =
        ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id()).unwrap();
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "select_admin_fixture_owner",
            next_fixture_sequence(&ledger).await,
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: OWNER.into(),
                name: OWNER.into(),
                principal_kind: PrincipalKind::User,
                owner: OWNER.into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
        ))
        .await
        .unwrap();
    publish_current_metastore_projection(storage, &ProjectionRegistry::default())
        .await
        .unwrap();
    ledger
}

async fn request(
    router: &Router,
    method: Method,
    path: &str,
    token: Option<&str>,
) -> axum::response::Response {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}
