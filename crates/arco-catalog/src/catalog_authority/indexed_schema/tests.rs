use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::authz::compiler::{
    PermissionCompileInput, SecurableObject, TypedIndexInput, compile_permissions,
    compile_typed_index,
};
use crate::authz::decision::IdentityBinding;
use crate::authz::enforce::PermissionView;
use crate::authz::formats::{MarkerAttestation, publish_format_marker};
use crate::catalog_authority::schema_point_txn::schema_fixture_rows;
use crate::identity::memberships::IdentitySnapshot;
use crate::metastore::events::{GrantRecord, LifecycleState, PrincipalKind, PrincipalRecord};
use crate::metastore::replay::MetastoreState;
use crate::state_store::indexed_capture::test_support::Backend;
use crate::storage_allocation::CatalogStorageProvisioner;

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::new("tenant", "request", "indexed-catalog").unwrap()
}

fn binding() -> IdentityBinding {
    IdentityBinding::new("https://issuer.example", "sub")
}

fn options(principal: &str, idempotency_key: &str) -> WriteOptions {
    WriteOptions::with_idempotency(idempotency_key).with_caller(CatalogCaller::new(
        principal,
        scope(),
        Some(binding()),
    ))
}

fn authorizer(allowed: bool) -> CatalogAuthorizer {
    let watermark = if allowed { "granted" } else { "revoked" };
    let mut metastore = MetastoreState::empty();
    for principal in ["alice", "bob"] {
        metastore.principals.insert(
            principal.into(),
            PrincipalRecord {
                principal_id: principal.into(),
                name: principal.into(),
                principal_kind: PrincipalKind::User,
                owner: principal.into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            },
        );
        for privilege in ["USE_CATALOG", "CREATE_SCHEMA"] {
            let grant_id = format!("{principal}-{privilege}");
            metastore.grants.insert(
                grant_id.clone(),
                GrantRecord {
                    grant_id,
                    object_id: "parent-id".into(),
                    object_type: "CATALOG".into(),
                    principal_id: principal.into(),
                    privilege: privilege.into(),
                    owner: "owner".into(),
                    lifecycle_state: if allowed {
                        LifecycleState::Active
                    } else {
                        LifecycleState::Disabled
                    },
                    updated_at_ms: 1,
                    properties: BTreeMap::new(),
                    identity_cut: None,
                },
            );
        }
    }
    let legacy = compile_permissions(PermissionCompileInput {
        metastore: &metastore,
        identity: &IdentitySnapshot::new(watermark, Vec::new()),
        securables: &[
            SecurableObject::new("indexed-catalog", "METASTORE", None, "owner"),
            SecurableObject::new("parent-id", "CATALOG", Some("indexed-catalog"), "owner"),
        ],
        ledger_watermark: watermark,
    })
    .unwrap();
    let typed = compile_typed_index(
        TypedIndexInput::new(&metastore, watermark).with_identity_binding(&|_| Some(binding())),
    );
    CatalogAuthorizer::new(
        PermissionView::new(Arc::new(legacy), Arc::new(typed)).unwrap(),
        DecisionMode::Enforce,
        false,
    )
}

async fn permitted(request: ControlPlaneScope) -> Result<CatalogAuthorizer> {
    assert_eq!(request, scope());
    Ok(authorizer(true))
}

async fn activate(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "test".into(),
            drain_attestation: "isolated indexed fixture".into(),
            attested_at_ms: Utc::now().timestamp_millis(),
        },
    )
    .unwrap();
    publish_format_marker(storage, &marker).await.unwrap();
}

#[tokio::test]
async fn allocated_command_recovers_original_ack_and_reauthorizes_replay() {
    let registry = Arc::new(Backend::default());
    let backend = Arc::new(Backend::default());
    let owner = CatalogStorageProvisioner::new_indexed_metastore(
        registry,
        backend.clone(),
        &scope(),
        "s3://catalog",
        Uuid::new_v4(),
    )
    .unwrap();
    owner.provision().await.unwrap();
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope()).unwrap();
    activate(&storage).await;
    let setup = Authority::new_framed(storage.clone());
    let mut txn = setup.begin_points().await.unwrap();
    for (key, bytes) in schema_fixture_rows(0).unwrap() {
        txn.point_put(&key, bytes).await.unwrap();
    }
    txn.publish().await.unwrap();
    let writer = Arc::new(owner.open_indexed_schema_writer().await.unwrap());
    let task = Arc::clone(&writer);
    let (selected, release) = backend.arm("/head.json", true);
    backend.counts.reset();
    let active = tokio::spawn(async move {
        task.create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            permitted,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), selected)
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    let created = active.await.unwrap().unwrap();
    assert_eq!(created.work.put_attempts, 1);
    assert_eq!(backend.counts.snapshot()[4], 1);
    assert_eq!(created.schema.owner_principal_id.as_deref(), Some("alice"));
    assert!(created.revision.committed_at_ms().is_some());

    let fresh = Authority::new_framed(storage);
    let schema_key = key(&super::super::object_key(
        super::super::SCHEMA_KIND,
        &created.schema.id,
    ));
    let source = &created.revision;
    assert!(fresh.get_at(source, &schema_key).await.unwrap().0.is_some());
    let outbox = fresh
        .scan_at(source, "outbox/", "outbox0", 2)
        .await
        .unwrap();
    assert_eq!(outbox.entries.len(), 1);
    let (_, bytes) = outbox.entries.first().unwrap();
    let intent: ProjectionIntentV1 = serde_json::from_slice(bytes).unwrap();
    assert_eq!(intent.source_logical_sequence(), source.revision());
    assert_eq!(intent.source_authority_manifest_id(), source.logical_id());
    let audit: serde_json::Value = serde_json::from_slice(intent.payload()).unwrap();
    assert_eq!(
        audit
            .pointer("/decisionAudit/fields/principal")
            .and_then(serde_json::Value::as_str),
        Some("alice")
    );

    let retry = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            permitted,
        )
        .await
        .unwrap();
    assert_eq!(retry.schema.id, created.schema.id);
    assert_eq!(retry.schema.description, created.schema.description);
    assert_eq!(retry.schema.created_at, created.schema.created_at);
    assert_eq!(retry.revision, created.revision);
    assert_eq!(retry.work.put_attempts, 0);
    let changed = writer
        .create_schema(
            "parent",
            "sales",
            Some("different"),
            options("alice", "sale"),
            permitted,
        )
        .await;
    assert!(changed.is_err());
    let different_caller = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("bob", "sale"),
            permitted,
        )
        .await;
    assert!(different_caller.is_err());
    let revoked = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            |_| async { Ok(authorizer(false)) },
        )
        .await;
    assert!(matches!(
        revoked,
        Err(CatalogError::RequestFailed {
            http_status: 403,
            ..
        })
    ));
    assert_eq!(backend.counts.snapshot()[4], 1);
}

#[tokio::test]
async fn schema_command_reads_and_publishes_bounded_work_across_cardinalities() {
    for count in [100, 1_000, 100_000] {
        let backend = Arc::new(Backend::default());
        let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope()).unwrap();
        activate(&storage).await;
        Authority::new_framed(storage.clone())
            .initialize_rows_fixture(
                schema_fixture_rows(count)
                    .unwrap()
                    .into_iter()
                    .map(|(raw, bytes)| (key(&raw), bytes.to_vec()))
                    .collect(),
            )
            .await
            .unwrap();
        let writer = IndexedSchemaWriter::new(storage).unwrap();
        backend.counts.reset();
        let outcome = writer
            .create_schema(
                "parent",
                "new",
                None,
                options("alice", "creation"),
                permitted,
            )
            .await
            .unwrap();
        assert_eq!(outcome.work.put_attempts, 1);
        assert_eq!(outcome.work.head_reads, 1);
        assert_eq!(backend.counts.snapshot()[4], 1);
        assert!(
            outcome.work.range_reads <= 24,
            "depth grew beyond budget at {count}: {:?}",
            outcome.work
        );
        assert!(
            outcome.work.rows_examined < 400,
            "unexpected catalog work at {count}: {:?}",
            outcome.work
        );
    }
}
