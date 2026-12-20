//! Managed Delta allocation through the catalog writer and published governance.

#![allow(clippy::unwrap_used)]

use std::pin::pin;
use std::sync::Arc;

use crate::authz::formats::{FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation};
use crate::authz::ownership::workspace_request_caller;
use crate::idempotency::{
    CatalogIdempotencyMarker, CatalogOperation, DEFAULT_STALE_TIMEOUT, IdempotencyStatus,
};
use crate::managed_delta::{
    CATALOG, ManagedDeltaAllocation, ManagedDeltaStorage, ManagedDeltaTarget, PLACEMENT_PROPERTY,
    SCHEMA, TABLE, has_placement, resolve_analytical_storage,
};
use crate::storage_governance::managed_roots::{create_managed_root, revoke_managed_root};
use crate::sync_compactor::SyncCompactor;
use crate::{
    CatalogError, CatalogReader, CatalogWriter, RegisterTableInSchemaRequest, Tier1Compactor,
    WriteOptions,
};
use arco_core::storage::{MemoryBackend, WritePrecondition, WriteResult};
use arco_core::sync_compact::{SyncCompactRequest, SyncCompactResponse};
use arco_core::{CatalogDomain, CatalogPaths, DeltaPaths, ScopedStorage};
use tokio::sync::Notify;
use uuid::Uuid;

const TARGET: (&str, &str, &str) = ("finance", "annual reporting", "daily.totals");

fn target() -> ManagedDeltaTarget<'static> {
    ManagedDeltaTarget::new(TARGET.0, TARGET.1, TARGET.2).unwrap()
}

fn root(uri: &str) -> ManagedDeltaStorage {
    ManagedDeltaStorage::open(uri, |_| Ok(Arc::new(MemoryBackend::new()))).unwrap()
}

async fn writer(backend: Arc<MemoryBackend>, tenant: &str, workspace: &str) -> CatalogWriter {
    let storage = ScopedStorage::new(backend, tenant, workspace).unwrap();
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage)));
    writer.initialize().await.unwrap();
    writer
}

async fn create_schema(writer: &CatalogWriter, catalog: &str, schema: &str) {
    writer
        .create_catalog(catalog, None, WriteOptions::default())
        .await
        .unwrap();
    writer
        .create_schema(catalog, schema, None, WriteOptions::default())
        .await
        .unwrap();
}

async fn approve(writer: &CatalogWriter, root: &ManagedDeltaStorage) -> String {
    let id = Uuid::now_v7().to_string();
    create_managed_root(writer.storage(), Some(root), &id, "reader")
        .await
        .unwrap();
    id
}

async fn publish_format_marker(writer: &CatalogWriter) {
    let marker = FormatCapabilityMarkerV1::new(
        writer.storage().scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    let result = writer
        .storage()
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(result, WriteResult::Success { .. }));
}

fn intent() -> ManagedDeltaAllocation {
    ManagedDeltaAllocation {
        operation_id: Uuid::parse_str("0190d2a0-0000-7000-8000-0000000000c1").unwrap(),
        owner: "reader".into(),
        provisioning_fingerprint: "fixture-replay".into(),
    }
}

fn marker_path(intent: &ManagedDeltaAllocation) -> String {
    CatalogIdempotencyMarker::storage_path(
        CatalogOperation::RegisterTableInSchema,
        &CatalogIdempotencyMarker::hash_key(&intent.operation_id.to_string()),
    )
}

async fn marker(
    writer: &CatalogWriter,
    intent: &ManagedDeltaAllocation,
) -> CatalogIdempotencyMarker {
    serde_json::from_slice(
        &writer
            .storage()
            .get_raw(&marker_path(intent))
            .await
            .unwrap(),
    )
    .unwrap()
}

async fn leave_stale_reservation(writer: &CatalogWriter, intent: &ManagedDeltaAllocation) {
    let mut marker = marker(writer, intent).await;
    marker.status = IdempotencyStatus::InProgress;
    marker.committed_at = None;
    marker.started_at -= DEFAULT_STALE_TIMEOUT + chrono::TimeDelta::seconds(1);
    let result = writer
        .storage()
        .put_raw(
            &marker_path(intent),
            serde_json::to_vec(&marker).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(result, WriteResult::Success { .. }));
}

struct LoseCompactionResponse {
    compactor: Tier1Compactor,
    published: Notify,
    retry_observed: Notify,
}

#[async_trait::async_trait]
impl SyncCompactor for LoseCompactionResponse {
    async fn sync_compact(
        &self,
        request: SyncCompactRequest,
    ) -> crate::Result<SyncCompactResponse> {
        SyncCompactor::sync_compact(&self.compactor, request).await?;
        self.published.notify_one();
        self.retry_observed.notified().await;
        Err(CatalogError::RequestFailed {
            http_status: 503,
            message: "lost compaction response".into(),
        })
    }
}

#[tokio::test]
async fn concurrent_retries_settle_one_receipt_and_old_key_cannot_adopt_replacement() {
    let writer = writer(Arc::new(MemoryBackend::new()), "acme", "prod").await;
    create_schema(&writer, TARGET.0, TARGET.1).await;
    let root = root("s3://analytics/managed");
    approve(&writer, &root).await;
    let original = intent();
    let allocate = || {
        writer.allocate_managed_delta_in_schema(target(), &root, &original, WriteOptions::default())
    };
    let lost = Arc::new(LoseCompactionResponse {
        compactor: Tier1Compactor::new(writer.storage().clone()),
        published: Notify::new(),
        retry_observed: Notify::new(),
    });
    let first_writer =
        CatalogWriter::new(writer.storage().clone()).with_sync_compactor(lost.clone());
    let mut first_attempt = pin!(first_writer.allocate_managed_delta_in_schema(
        target(),
        &root,
        &original,
        WriteOptions::default(),
    ));
    tokio::select! {
        () = lost.published.notified() => {},
        outcome = &mut first_attempt => panic!("compaction never paused: {outcome:?}"),
    }
    let in_progress = allocate().await.unwrap_err();
    assert!(
        in_progress.to_string().contains("still in progress"),
        "{in_progress}"
    );
    lost.retry_observed.notify_one();
    assert_eq!(
        first_attempt.await.unwrap_err().http_status_code(),
        Some(503)
    );

    let reservation = marker(&writer, &original).await;
    assert_eq!(reservation.status, IdempotencyStatus::InProgress);
    leave_stale_reservation(&writer, &original).await;
    let first = allocate().await.unwrap();
    assert_eq!(reservation.entity_id, Some(first.table_id.to_string()));
    assert_eq!(allocate().await.unwrap(), first);
    assert_eq!(
        marker(&writer, &original).await.status,
        IdempotencyStatus::Committed
    );
    for (catalog, schema, table) in [
        ("other", TARGET.1, TARGET.2),
        (TARGET.0, "other", TARGET.2),
        (TARGET.0, TARGET.1, "other"),
    ] {
        let other = ManagedDeltaTarget::new(catalog, schema, table).unwrap();
        let error = writer
            .allocate_managed_delta_in_schema(other, &root, &original, WriteOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.http_status_code(), Some(409), "{error}");
    }
    let ledger = CatalogPaths::ledger_dir(CatalogDomain::Catalog);
    let events = writer.storage().list(&ledger).await.unwrap();
    let mut registrations = 0;
    for path in events {
        let bytes = writer.storage().get_raw(path.as_str()).await.unwrap();
        let event: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        if event["payload"]["kind"] == "table_registered" {
            registrations += 1;
        }
    }
    assert_eq!(registrations, 1);

    writer
        .drop_table_in_schema_transaction(TARGET.0, TARGET.1, TARGET.2, WriteOptions::default())
        .await
        .unwrap();
    let next = ManagedDeltaAllocation {
        operation_id: Uuid::now_v7(),
        ..intent()
    };
    let replace =
        || writer.allocate_managed_delta_in_schema(target(), &root, &next, WriteOptions::default());
    let replacement = replace().await.unwrap();
    assert_ne!(first.table_id, replacement.table_id);
    assert_ne!(first.location, replacement.location);
    assert_eq!(allocate().await.unwrap_err().http_status_code(), Some(409));
    leave_stale_reservation(&writer, &original).await;
    assert_eq!(allocate().await.unwrap_err().http_status_code(), Some(409));
    assert_eq!(replace().await.unwrap(), replacement);
    assert!(
        has_placement(writer.storage(), first.table_id)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn stale_reservation_cannot_recreate_a_dropped_table_at_a_vacant_name() {
    let writer = writer(Arc::new(MemoryBackend::new()), "acme", "prod").await;
    create_schema(&writer, TARGET.0, TARGET.1).await;
    let root = root("s3://analytics/managed");
    approve(&writer, &root).await;
    let intent = intent();
    let allocate = || {
        writer.allocate_managed_delta_in_schema(target(), &root, &intent, WriteOptions::default())
    };
    let first = allocate().await.unwrap();
    // Model a lost finalization before the drop and a retry after the claim becomes stale.
    leave_stale_reservation(&writer, &intent).await;
    writer
        .drop_table_in_schema_transaction(TARGET.0, TARGET.1, TARGET.2, WriteOptions::default())
        .await
        .unwrap();

    let error = allocate().await.unwrap_err();
    assert!(
        matches!(error, CatalogError::RequestFailed { http_status: 409, ref message }
        if message == "managed_delta_allocation_incarnation_changed"),
        "{error}"
    );
    let reader = CatalogReader::new(writer.storage().clone());
    assert!(
        reader
            .get_table_in_schema(TARGET.0, TARGET.1, TARGET.2)
            .await
            .unwrap()
            .is_none()
    );

    let replacement = writer
        .allocate_managed_delta_in_schema(
            target(),
            &root,
            &ManagedDeltaAllocation {
                operation_id: Uuid::now_v7(),
                ..intent.clone()
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    assert_ne!(replacement.table_id, first.table_id);
    assert_ne!(replacement.location, first.location);
}

#[tokio::test]
async fn allocation_requires_the_active_root_of_its_own_tenant_and_workspace() {
    let backend = Arc::new(MemoryBackend::new());
    let approved = root("s3://analytics/managed");
    let other = root("s3://analytics/other");
    let original = intent();
    let primary = writer(backend.clone(), "acme", "prod").await;
    create_schema(&primary, TARGET.0, TARGET.1).await;
    let root_id = approve(&primary, &approved).await;
    let first = primary
        .allocate_managed_delta_in_schema(target(), &approved, &original, WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(
        first.location,
        format!(
            "s3://analytics/managed/tenant=acme/workspace=prod/{}/",
            DeltaPaths::legacy(first.table_id).table_root()
        )
    );

    for (tenant, workspace) in [("acme", "dev"), ("other", "prod")] {
        let sibling = writer(backend.clone(), tenant, workspace).await;
        create_schema(&sibling, TARGET.0, TARGET.1).await;
        approve(&sibling, &other).await;
        let denied = ManagedDeltaAllocation {
            operation_id: Uuid::now_v7(),
            ..intent()
        };
        let error = sibling
            .allocate_managed_delta_in_schema(target(), &approved, &denied, WriteOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.http_status_code(), Some(403), "{error}");
        let local = sibling
            .allocate_managed_delta_in_schema(target(), &other, &original, WriteOptions::default())
            .await
            .unwrap();
        assert_ne!(local.table_id, first.table_id);
        assert!(
            local
                .location
                .starts_with(&other.workspace_uri(sibling.storage()))
        );
        assert!(
            !has_placement(sibling.storage(), first.table_id)
                .await
                .unwrap()
        );
    }

    let error = primary
        .allocate_managed_delta_in_schema(target(), &other, &original, WriteOptions::default())
        .await
        .unwrap_err();
    assert_eq!(error.http_status_code(), Some(409), "{error}");
    revoke_managed_root(primary.storage(), &root_id, None)
        .await
        .unwrap();
    let error = primary
        .allocate_managed_delta_in_schema(target(), &approved, &original, WriteOptions::default())
        .await
        .unwrap_err();
    assert_eq!(error.http_status_code(), Some(403), "{error}");
}

#[tokio::test]
async fn a_denied_key_stays_denied_after_root_reapproval() {
    let writer = writer(Arc::new(MemoryBackend::new()), "acme", "prod").await;
    create_schema(&writer, TARGET.0, TARGET.1).await;
    let root = root("s3://analytics/managed");
    let root_id = approve(&writer, &root).await;
    revoke_managed_root(writer.storage(), &root_id, None)
        .await
        .unwrap();
    let intent = intent();
    let allocate = || {
        writer.allocate_managed_delta_in_schema(target(), &root, &intent, WriteOptions::default())
    };
    let error = allocate().await.unwrap_err();
    assert_eq!(error.http_status_code(), Some(403), "{error}");
    assert_eq!(
        marker(&writer, &intent).await.status,
        IdempotencyStatus::Failed
    );

    approve(&writer, &root).await;
    let error = allocate().await.unwrap_err();
    assert_eq!(error.http_status_code(), Some(403), "{error}");
    let fresh = ManagedDeltaAllocation {
        operation_id: Uuid::now_v7(),
        ..intent.clone()
    };
    writer
        .allocate_managed_delta_in_schema(target(), &root, &fresh, WriteOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn unmarked_tables_keep_legacy_format_behavior() {
    let writer = writer(Arc::new(MemoryBackend::new()), "acme", "prod").await;
    writer
        .create_namespace(SCHEMA, None, WriteOptions::default())
        .await
        .unwrap();
    let root = root("s3://analytics/managed");
    approve(&writer, &root).await;
    let formats = ["delta", "parquet", "iceberg"];
    for format in formats {
        writer
            .register_table_in_schema(
                "default",
                SCHEMA,
                RegisterTableInSchemaRequest {
                    name: format.into(),
                    description: None,
                    location: None,
                    format: Some(format.into()),
                    table_type: None,
                    properties: None,
                    columns: vec![],
                },
                WriteOptions::default(),
            )
            .await
            .unwrap();
    }
    publish_format_marker(&writer).await;
    let reader = CatalogReader::new(writer.storage().clone());
    for format in formats {
        let legacy = reader
            .get_table_in_schema("default", SCHEMA, format)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(legacy.format.as_deref(), Some(format));
        assert!(
            resolve_analytical_storage(Some(&root), writer.storage(), &legacy)
                .await
                .unwrap()
                .is_none()
        );
    }
    let target = ManagedDeltaTarget::new("default", SCHEMA, TABLE).unwrap();
    writer
        .allocate_managed_delta_in_schema(target, &root, &intent(), WriteOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn fixture_keeps_its_v1_marker_and_replay_fingerprint() {
    let writer = writer(Arc::new(MemoryBackend::new()), "acme", "prod").await;
    create_schema(&writer, CATALOG, SCHEMA).await;
    let root = root("s3://analytics/managed");
    approve(&writer, &root).await;
    let reader = CatalogReader::new(writer.storage().clone());
    publish_format_marker(&writer).await;
    let options = |principal| {
        WriteOptions::default()
            .with_caller(workspace_request_caller("acme", "prod", Some(principal), "req").unwrap())
    };
    let intent = intent();
    let receipt = writer
        .allocate_managed_delta(&root, &intent, options("reader"))
        .await
        .unwrap();
    let fixture = ManagedDeltaTarget::new(CATALOG, SCHEMA, TABLE).unwrap();
    assert_eq!(
        writer
            .allocate_managed_delta_in_schema(fixture, &root, &intent, options("reader"))
            .await
            .unwrap(),
        receipt
    );
    let error = writer
        .allocate_managed_delta_in_schema(fixture, &root, &intent, options("other"))
        .await
        .unwrap_err();
    assert_eq!(error.http_status_code(), Some(409), "{error}");
    let changed_owner = ManagedDeltaAllocation {
        owner: "other".into(),
        ..intent.clone()
    };
    let error = writer
        .allocate_managed_delta(&root, &changed_owner, options("reader"))
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::RequestFailed { http_status: 409, ref message }
        if message == "Idempotency-Key already used with different request body"),
        "{error}"
    );
    assert_eq!(
        writer
            .allocate_managed_delta(&root, &intent, options("reader"))
            .await
            .unwrap(),
        receipt
    );
    let marker = marker(&writer, &intent).await;
    assert_eq!(
        marker.request_hash,
        "b9ae27c3a0409d72d2ab550a3aadbccdedec36209cc38834034b239439bc338c"
    );
    assert_eq!(marker.binding().unwrap().principal_id, "reader");
    let table = reader
        .get_table_in_schema(CATALOG, SCHEMA, TABLE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(table.owner_principal_id.as_deref(), Some("reader"));
    assert_eq!(
        table
            .properties
            .unwrap()
            .get(PLACEMENT_PROPERTY)
            .map(String::as_str),
        Some("v1")
    );
    let columns = reader.get_columns(&table.id).await.unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|col| (
                col.name.as_str(),
                col.data_type.as_str(),
                col.is_nullable,
                col.ordinal
            ))
            .collect::<Vec<_>>(),
        [("id", "BIGINT", false, 0), ("amount", "BIGINT", false, 1)]
    );
}

#[test]
fn validates_each_target_component() {
    let too_long = "a".repeat(256);
    for bad in ["", " \t", "a\n", &too_long] {
        for result in [
            ManagedDeltaTarget::new(bad, "schema", "table"),
            ManagedDeltaTarget::new("catalog", bad, "table"),
            ManagedDeltaTarget::new("catalog", "schema", bad),
        ] {
            assert!(matches!(result, Err(CatalogError::Validation { .. })));
        }
    }
}
