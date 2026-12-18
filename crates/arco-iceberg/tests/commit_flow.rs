//! Integration tests for Iceberg write-path storage interactions.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::unwrap_used, clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::cast_possible_wrap, clippy::too_many_lines)]

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use arco_catalog::write_options::WriteOptions;
use arco_catalog::{CatalogWriter, Tier1Compactor};
use arco_core::ScopedStorage;
use arco_core::error::{Error as CoreError, Result as CoreResult};
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_iceberg::commit::{CommitError, CommitService};
use arco_iceberg::events::CommittedReceipt;
use arco_iceberg::gc::{IdempotencyGarbageCollector, IdempotencyGcConfig};
use arco_iceberg::idempotency::{
    ClaimResult, FinalizeResult, IdempotencyMarker, IdempotencyStatus, IdempotencyStore,
    IdempotencyStoreImpl, canonical_request_hash,
};
use arco_iceberg::pointer::{IcebergTablePointer, PointerStore, PointerStoreImpl, UpdateSource};
use arco_iceberg::state::{IcebergConfig, IcebergState, Tier1CompactorFactory};
use arco_iceberg::types::commit::{
    CommitTableRequest, CommitTableResponse, SnapshotRefType, TableUpdate, UpdateRequirement,
};
use arco_iceberg::types::{
    CommitKey, ObjectVersion, PartitionSpec, Schema, SchemaField, Snapshot, SnapshotLogEntry,
    SnapshotRefMetadata, SortOrder, TableMetadata, TableUuid,
};
use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use bytes::Bytes;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use uuid::Uuid;

#[path = "commit_flow/mixed_writer.rs"]
mod mixed_writer;

struct Fixture {
    backend: Arc<TracingMemoryBackend>,
    storage: Arc<ScopedStorage>,
    tenant: String,
    workspace: String,
    table: String,
    table_uuid: Uuid,
    table_location: String,
    metadata_location: String,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Arc::new(TracingMemoryBackend::new());
        let tenant = "acme".to_string();
        let workspace = "analytics".to_string();
        let storage_backend: Arc<dyn StorageBackend> = backend.clone();
        let storage = ScopedStorage::new(storage_backend, tenant.clone(), workspace.clone())
            .expect("scoped storage");
        let storage = Arc::new(storage);
        let table = "orders".to_string();
        let table_uuid = Uuid::new_v4();
        let table_location = format!("tenant={tenant}/workspace={workspace}/warehouse/{table}");
        let metadata_location = format!("{table_location}/metadata/00000.metadata.json");

        let metadata = base_metadata(table_uuid, table_location.clone());
        let metadata_path = format!("warehouse/{table}/metadata/00000.metadata.json");
        let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize metadata");
        storage
            .put(
                &metadata_path,
                Bytes::from(metadata_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let pointer = IcebergTablePointer::new(table_uuid, metadata_location.clone());
        let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
        let pointer_bytes = serde_json::to_vec(&pointer).expect("serialize pointer");
        storage
            .put(
                &pointer_path,
                Bytes::from(pointer_bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put pointer");

        Self {
            backend,
            storage,
            tenant,
            workspace,
            table,
            table_uuid,
            table_location,
            metadata_location,
        }
    }

    fn metadata_prefix(&self) -> String {
        format!(
            "tenant={}/workspace={}/warehouse/{}/metadata/",
            self.tenant, self.workspace, self.table
        )
    }
}

fn base_metadata(table_uuid: Uuid, location: String) -> TableMetadata {
    TableMetadata {
        extra: serde_json::Map::new(),
        format_version: 2,
        table_uuid: TableUuid::new(table_uuid),
        location,
        last_sequence_number: 0,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 1,
        current_schema_id: 0,
        schemas: vec![Schema {
            extra: serde_json::Map::new(),
            schema_id: 0,
            schema_type: "struct".to_string(),
            fields: vec![SchemaField {
                extra: serde_json::Map::new(),
                id: 1,
                name: "id".to_string(),
                required: false,
                field_type: serde_json::Value::String("string".to_string()),
            }],
        }],
        current_snapshot_id: None,
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        properties: HashMap::new(),
        default_spec_id: 0,
        partition_specs: vec![PartitionSpec {
            extra: serde_json::Map::new(),
            spec_id: 0,
            fields: vec![],
        }],
        last_partition_id: 0,
        refs: HashMap::new(),
        default_sort_order_id: 0,
        sort_orders: vec![SortOrder {
            extra: serde_json::Map::new(),
            order_id: 0,
            fields: vec![],
        }],
    }
}

fn commit_request(snapshot_id: i64) -> CommitTableRequest {
    let snapshot = snapshot(snapshot_id, None, 1);

    CommitTableRequest::builder()
        .add_update(TableUpdate::AddSnapshot { snapshot })
        .add_update(TableUpdate::SetSnapshotRef {
            extra: serde_json::Map::new(),
            ref_name: "main".to_string(),
            ref_type: SnapshotRefType::Branch,
            snapshot_id,
            max_ref_age_ms: None,
            max_snapshot_age_ms: None,
            min_snapshots_to_keep: None,
        })
        .build()
}

fn snapshot(snapshot_id: i64, parent_snapshot_id: Option<i64>, sequence_number: i64) -> Snapshot {
    Snapshot {
        extra: serde_json::Map::new(),
        snapshot_id,
        parent_snapshot_id,
        sequence_number,
        timestamp_ms: 1_700_000_010_000 + sequence_number,
        manifest_list: format!("s3://bucket/manifests/snap-{snapshot_id}.avro"),
        summary: HashMap::new(),
        schema_id: Some(0),
    }
}

// Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
async fn stopgap_commit(fixture: &Fixture, updates: serde_json::Value) -> serde_json::Value {
    let request_value = serde_json::json!({"requirements": [], "updates": updates});
    let service = CommitService::new(Arc::clone(&fixture.storage));
    let response = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            serde_json::from_value(request_value.clone()).expect("parse request"),
            canonical_request_hash(&request_value).expect("request hash"),
            Uuid::now_v7().to_string(),
            UpdateSource::IcebergRest {
                client_info: None,
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await
        .expect("commit");
    let path = response
        .metadata_location
        .strip_prefix(&format!(
            "tenant={}/workspace={}/",
            fixture.tenant, fixture.workspace
        ))
        .expect("scoped metadata location");
    let persisted =
        serde_json::from_slice(&fixture.storage.get(path).await.expect("read metadata"))
            .expect("parse persisted metadata");
    assert_eq!(response.metadata, persisted);
    persisted
}

#[tokio::test]
async fn stopgap_preserves_v2_and_v3_metadata_across_commits() {
    use serde_json::json;

    for version in [2, 3] {
        let fixture = Fixture::new().await;
        let mut original = serde_json::to_value(base_metadata(
            fixture.table_uuid,
            fixture.table_location.clone(),
        ))
        .unwrap();
        original["format-version"] = json!(version);
        original["statistics"] = json!([{"snapshot-id": 101, "statistics-path": "stats.puffin", "file-size-in-bytes": 42, "file-footer-size-in-bytes": 20, "blob-metadata": []}]);
        original["partition-statistics"] = json!([{"snapshot-id": 101, "statistics-path": "parts.parquet", "file-size-in-bytes": 32}]);
        original["future-table-key"] = json!({"arbitrary": [1, null, "x"]});
        original["last-column-id"] = json!(8);
        original["schemas"][0]["identifier-field-ids"] = json!([1]);
        original["schemas"][0]["fields"] = json!([
            {"id": 1, "name": "id", "required": true, "type": "long", "doc": "identifier", "initial-default": 1, "write-default": 2},
            {"id": 2, "name": "nested", "required": false, "type": {"type": "struct", "future-struct-key": true, "fields": [
                {"id": 3, "name": "list", "required": false, "doc": "nested list", "type": {"type": "list", "element-id": 4, "element-required": true, "future-list-key": 42, "element":
                    {"type": "map", "key-id": 5, "key": "string", "value-id": 6, "value-required": false, "future-map-key": null, "value":
                        {"type": "struct", "fields": [{"id": 7, "name": "value", "required": false, "type": "int", "doc": "nested map value", "initial-default": 3, "write-default": 4}]}
                    }
                }}
            ]}}
        ]);
        original["partition-specs"][0]["future-spec-key"] = json!(null);
        original["partition-specs"][0]["fields"] = json!([
            {"field-id": 1000, "source-id": 1, "name": "id", "transform": "bucket[8]", "future-partition-field-key": 2}
        ]);
        original["last-partition-id"] = json!(1000);
        original["sort-orders"].as_array_mut().unwrap().push(json!({
            "order-id": 1, "future-order-key": [true], "fields": [
                {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first", "future-sort-field-key": "preserve"}
            ]
        }));
        original["default-sort-order-id"] = json!(1);
        original["current-snapshot-id"] = json!(101);
        original["last-sequence-number"] = json!(1);
        original["snapshots"] = json!([snapshot(101, None, 1)]);
        original["snapshots"][0]["future-snapshot-key"] = json!(true);
        original["refs"] = json!({
            "main": {"type": "branch", "snapshot-id": 101, "min-snapshots-to-keep": 3, "max-snapshot-age-ms": 9000, "max-ref-age-ms": 12000, "future-ref-key": [1]},
            "release": {"type": "tag", "snapshot-id": 101, "max-ref-age-ms": 30000}
        });
        original["snapshot-log"] = json!([{"snapshot-id": 101, "timestamp-ms": 1_700_000_010_001_i64, "future-snapshot-log-key": {}}]);
        original["metadata-log"] = json!([{"metadata-file": "previous.metadata.json", "timestamp-ms": 1_700_000_000_000_i64, "future-metadata-log-key": false}]);
        if version == 3 {
            original["next-row-id"] = json!(10);
            original["snapshots"][0]["first-row-id"] = json!(0);
            original["snapshots"][0]["added-rows"] = json!(10);
        }
        fixture
            .storage
            .put(
                "warehouse/orders/metadata/00000.metadata.json",
                Bytes::from(serde_json::to_vec(&original).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        let no_op = stopgap_commit(&fixture, json!([])).await;
        let mut commits = vec![(no_op, false)];
        let mut appended = serde_json::to_value(snapshot(102, Some(101), 2)).unwrap();
        appended["future-snapshot-key"] = json!(false);
        if version == 2 {
            let append = stopgap_commit(&fixture, json!([
                {"action": "add-snapshot", "snapshot": appended},
                {"action": "set-snapshot-ref", "type": "branch", "ref-name": "main", "snapshot-id": 102}
            ])).await;
            commits.push((append, true));
        }
        for (mut actual, was_append) in commits {
            if was_append {
                assert_eq!(actual["current-snapshot-id"], 102);
                assert_eq!(actual["refs"]["main"]["snapshot-id"], 102);
                assert_eq!(actual["snapshots"][1], appended);
                actual["refs"]["main"]["snapshot-id"] = json!(101);
                actual["current-snapshot-id"] = json!(101);
                actual["snapshots"].as_array_mut().unwrap().truncate(1);
                actual["snapshot-log"].as_array_mut().unwrap().truncate(1);
            }
            actual["last-sequence-number"] = original["last-sequence-number"].clone();
            actual["last-updated-ms"] = original["last-updated-ms"].clone();
            actual["metadata-log"].as_array_mut().unwrap().truncate(1);
            assert_eq!(actual, original, "v{version}, appended={was_append}");
        }
    }
}

#[tokio::test]
async fn stopgap_ref_updates_keep_and_override_retention() {
    use serde_json::json;

    let fixture = Fixture::new().await;
    let first = stopgap_commit(
        &fixture,
        json!([
            {"action": "add-snapshot", "snapshot": snapshot(101, None, 1)},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 101,
             "min-snapshots-to-keep": 4, "max-snapshot-age-ms": 9000, "max-ref-age-ms": 12000,
             "future-ref-key": {"new": true}}
        ]),
    )
    .await;
    assert_eq!(
        first["refs"]["main"],
        json!({
            "type": "branch", "snapshot-id": 101, "min-snapshots-to-keep": 4, "max-snapshot-age-ms": 9000,
            "max-ref-age-ms": 12000, "future-ref-key": {"new": true}
        })
    );
    let second = stopgap_commit(
        &fixture,
        json!([
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 101,
             "min-snapshots-to-keep": 5, "max-ref-age-ms": 18000}
        ]),
    )
    .await;
    assert_eq!(
        second["refs"]["main"],
        json!({
            "type": "branch", "snapshot-id": 101, "min-snapshots-to-keep": 5, "max-snapshot-age-ms": 9000,
            "max-ref-age-ms": 18000, "future-ref-key": {"new": true}
        })
    );
}

// Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
#[tokio::test]
async fn stopgap_ref_type_changes_do_not_inherit_attributes() {
    use serde_json::json;

    let fixture = Fixture::new().await;
    let metadata = stopgap_commit(
        &fixture,
        json!([
            {"action": "add-snapshot", "snapshot": snapshot(101, None, 1)},
            {"action": "set-snapshot-ref", "ref-name": "release", "type": "branch", "snapshot-id": 101,
             "min-snapshots-to-keep": 4, "max-snapshot-age-ms": 9_000, "max-ref-age-ms": 12_000,
             "future-branch-key": true},
            {"action": "set-snapshot-ref", "ref-name": "release", "type": "tag", "snapshot-id": 101,
             "max-ref-age-ms": 18_000, "future-tag-key": true}
        ]),
    )
    .await;
    assert_eq!(
        metadata["refs"]["release"],
        json!({"type": "tag", "snapshot-id": 101, "max-ref-age-ms": 18_000, "future-tag-key": true})
    );
    let metadata = stopgap_commit(
        &fixture,
        json!([
            {"action": "set-snapshot-ref", "ref-name": "release", "type": "branch", "snapshot-id": 101}
        ]),
    )
    .await;
    assert_eq!(
        metadata["refs"]["release"],
        json!({"type": "branch", "snapshot-id": 101})
    );
}

#[tokio::test]
async fn stopgap_commits_metadata_without_extensions() {
    let fixture = Fixture::new().await;
    let mut expected = serde_json::to_value(base_metadata(
        fixture.table_uuid,
        fixture.table_location.clone(),
    ))
    .unwrap();
    let mut actual = stopgap_commit(&fixture, serde_json::json!([])).await;
    expected["last-sequence-number"] = serde_json::json!(1);
    expected["metadata-log"] = serde_json::json!([{
        "metadata-file": fixture.metadata_location,
        "timestamp-ms": expected["last-updated-ms"],
    }]);
    actual["last-updated-ms"] = expected["last-updated-ms"].clone();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn stopgap_add_spec_and_set_default() {
    use serde_json::json;

    let fixture = Fixture::new().await;
    let spec = json!({"spec-id": 3, "future-spec-key": true, "fields": [
        {"field-id": 1000, "source-id": 1, "name": "id", "transform": "identity", "future-field-key": null}
    ]});
    let metadata = stopgap_commit(
        &fixture,
        json!([
            {"action": "add-spec", "spec": spec},
            {"action": "set-default-spec", "spec-id": 3}
        ]),
    )
    .await;
    assert_eq!(metadata["default-spec-id"], 3);
    assert_eq!(metadata["last-partition-id"], 1000);
    assert_eq!(metadata["partition-specs"][1], spec);
}

#[tokio::test]
async fn test_commit_table_success_persists_state() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    let request = commit_request(101);
    let request_value = serde_json::to_value(&request).expect("serialize request");
    let request_hash = canonical_request_hash(&request_value).expect("request hash");
    let idempotency_key = Uuid::now_v7().to_string();

    let response = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request,
            request_hash,
            idempotency_key.clone(),
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await
        .expect("commit");

    let key_hash = IdempotencyMarker::hash_key(&idempotency_key);
    let expected_location = format!(
        "{}/metadata/1-{}.metadata.json",
        fixture.table_location, key_hash
    );
    assert_eq!(response.metadata_location, expected_location);

    let pointer_store = PointerStoreImpl::new(Arc::clone(&fixture.storage));
    let (pointer, _) = pointer_store
        .load(&fixture.table_uuid)
        .await
        .expect("load pointer")
        .expect("pointer exists");
    assert_eq!(pointer.current_metadata_location, expected_location);
    assert_eq!(
        pointer.previous_metadata_location.as_deref(),
        Some(fixture.metadata_location.as_str())
    );

    let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&fixture.storage));
    let (marker, _) = idempotency_store
        .load(&fixture.table_uuid, &key_hash)
        .await
        .expect("load marker")
        .expect("marker exists");
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(
        marker.response_metadata_location.as_deref(),
        Some(expected_location.as_str())
    );

    let expected_metadata_path = format!(
        "tenant={}/workspace={}/warehouse/{}/metadata/1-{}.metadata.json",
        fixture.tenant, fixture.workspace, fixture.table, key_hash
    );
    let stored_paths = fixture.backend.paths();
    assert!(stored_paths.contains(&expected_metadata_path));

    let commit_key = CommitKey::from_metadata_location(&expected_location);
    let pending_suffix = format!("iceberg/pending/{commit_key}.json");
    let committed_suffix = format!("iceberg/committed/{commit_key}.json");

    assert!(
        stored_paths
            .iter()
            .any(|path| path.ends_with(&pending_suffix))
    );
    assert!(
        stored_paths
            .iter()
            .any(|path| path.ends_with(&committed_suffix))
    );
}

/// Each commit's committed receipt names the metadata location that the
/// commit's pointer CAS replaced as its previous location, as the receipts
/// that the reconciles and the receipt backfill write do.
#[tokio::test]
async fn test_committed_receipts_link_each_commit_to_the_location_it_replaced() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    let mut replaced = fixture.metadata_location.clone();
    for snapshot_id in [101, 102] {
        let request = commit_request(snapshot_id);
        let request_hash =
            canonical_request_hash(&serde_json::to_value(&request).expect("serialize request"))
                .expect("request hash");
        let response = service
            .commit_table(
                fixture.table_uuid,
                "sales",
                &fixture.table,
                request,
                request_hash,
                Uuid::now_v7().to_string(),
                UpdateSource::IcebergRest {
                    client_info: Some("test-suite".to_string()),
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await
            .expect("commit");

        let suffix = format!(
            "iceberg/committed/{}.json",
            CommitKey::from_metadata_location(&response.metadata_location)
        );
        let path = fixture
            .backend
            .paths()
            .into_iter()
            .find(|path| path.ends_with(&suffix))
            .expect("a committed receipt for the commit should be stored");
        let receipt: CommittedReceipt = serde_json::from_slice(
            &fixture
                .backend
                .get(&path)
                .await
                .expect("read the committed receipt"),
        )
        .expect("decode the committed receipt");
        assert_eq!(receipt.metadata_location, response.metadata_location);
        assert_eq!(
            receipt.previous_metadata_location.as_deref(),
            Some(replaced.as_str()),
            "the receipt must name the location the commit replaced"
        );
        assert_eq!(receipt.snapshot_id, Some(snapshot_id));
        replaced = response.metadata_location;
    }
}

#[tokio::test]
async fn test_commit_table_rejects_set_snapshot_ref_to_unknown_snapshot() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    // base_metadata has snapshots: vec![], so snapshot_id 999 can never be valid
    let request = CommitTableRequest::builder()
        .add_update(TableUpdate::SetSnapshotRef {
            extra: serde_json::Map::new(),
            ref_name: "main".to_string(),
            ref_type: SnapshotRefType::Branch,
            snapshot_id: 999,
            max_ref_age_ms: None,
            max_snapshot_age_ms: None,
            min_snapshots_to_keep: None,
        })
        .build();
    let request_value = serde_json::to_value(&request).expect("serialize request");
    let request_hash = canonical_request_hash(&request_value).expect("request hash");
    let idempotency_key = Uuid::now_v7().to_string();

    let response = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request,
            request_hash,
            idempotency_key,
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await;

    assert!(matches!(
        response,
        Err(CommitError::Iceberg(
            arco_iceberg::error::IcebergError::BadRequest { .. }
        ))
    ));
}

/// ADR-045 P2a review round 4 (blocker 2): a stale transaction record that a
/// writer-level binary bound to its caller does not wedge its table. An
/// unrelated single-table commit aborts it with a version-matched status
/// change that keeps the binding byte for byte (it introduces nothing, so
/// this reader needs no permit) and then commits; the aborter never receives
/// the bound transaction's metadata. A bound transaction that is not stale is
/// left alone and the commit is asked to retry.
#[tokio::test]
async fn a_stale_bound_transaction_is_aborted_with_its_binding_kept() {
    for stale in [true, false] {
        let fixture = Fixture::new().await;
        let service = CommitService::new(Arc::clone(&fixture.storage));
        let pointer_store = PointerStoreImpl::new(Arc::clone(&fixture.storage));
        let tx_id = Uuid::now_v7().to_string();
        let bound_location = format!(
            "tenant={}/workspace={}/warehouse/orders/metadata/alice-{tx_id}.metadata.json",
            fixture.tenant, fixture.workspace
        );
        let mut record = serde_json::to_value(
            arco_iceberg::transactions::TransactionRecord::new_preparing(
                tx_id.clone(),
                "alice_hash".into(),
            ),
        )
        .expect("encode");
        record["binding"] = serde_json::to_value(
            arco_core::ReplayBinding::new(
                fixture.storage.scope(),
                "alice",
                "iceberg_multi_table_commit",
                "alice_hash",
            )
            .expect("binding"),
        )
        .expect("binding");
        if stale {
            record["started_at"] =
                serde_json::to_value(chrono::Utc::now() - chrono::Duration::hours(1))
                    .expect("started_at");
        }
        let record_path = arco_iceberg::transactions::TransactionRecord::storage_path(&tx_id);
        fixture
            .storage
            .put(
                &record_path,
                Bytes::from(serde_json::to_vec(&record).expect("bytes")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("a writer-level binary wrote the bound record");
        let (pointer, pointer_version) = pointer_store
            .load(&fixture.table_uuid)
            .await
            .expect("load")
            .expect("pointer");
        pointer_store
            .compare_and_swap(
                &fixture.table_uuid,
                &pointer_version,
                &pointer
                    .clone()
                    .with_pending(arco_iceberg::pointer::PendingPointerUpdate {
                        tx_id: tx_id.clone(),
                        metadata_location: bound_location.clone(),
                        snapshot_id: Some(1),
                        last_sequence_number: 1,
                        prepared_at: chrono::Utc::now(),
                    }),
            )
            .await
            .expect("pending");

        let request = commit_request(301);
        let request_hash =
            canonical_request_hash(&serde_json::to_value(&request).expect("request"))
                .expect("hash");
        let result = service
            .commit_table(
                fixture.table_uuid,
                "sales",
                &fixture.table,
                request,
                request_hash,
                Uuid::now_v7().to_string(),
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await;
        let stored: serde_json::Value =
            serde_json::from_slice(&fixture.storage.get_raw(&record_path).await.expect("record"))
                .expect("json");
        assert_eq!(stored["binding"], record["binding"], "stale={stale}");
        if stale {
            let response = result.expect("the commit proceeds after the abort");
            assert_ne!(response.metadata_location, bound_location);
            assert_eq!(stored["status"], "ABORTED");
        } else {
            assert!(
                matches!(result, Err(CommitError::RetryAfter { .. })),
                "{result:?}"
            );
            assert_eq!(stored["status"], "PREPARING");
        }
    }
}

#[tokio::test]
async fn test_commit_table_idempotent_replay_returns_cached_response() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    let request = commit_request(202);
    let request_value = serde_json::to_value(&request).expect("serialize request");
    let request_hash = canonical_request_hash(&request_value).expect("request hash");
    let idempotency_key = Uuid::now_v7().to_string();

    let response1 = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request.clone(),
            request_hash.clone(),
            idempotency_key.clone(),
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await
        .expect("commit");

    let metadata_count_before = fixture
        .backend
        .paths()
        .iter()
        .filter(|path| path.starts_with(&fixture.metadata_prefix()))
        .count();

    let response2 = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request,
            request_hash,
            idempotency_key,
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await
        .expect("replay");

    assert_eq!(response1.metadata_location, response2.metadata_location);

    let metadata_count_after = fixture
        .backend
        .paths()
        .iter()
        .filter(|path| path.starts_with(&fixture.metadata_prefix()))
        .count();
    assert_eq!(metadata_count_before, metadata_count_after);
}

#[tokio::test]
async fn test_single_table_requirement_conflict_marks_failed_and_replays_cached_failure() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    let mut request = commit_request(303);
    request
        .requirements
        .push(UpdateRequirement::AssertCurrentSchemaId {
            current_schema_id: 42,
        });
    let request_value = serde_json::to_value(&request).expect("serialize request");
    let request_hash = canonical_request_hash(&request_value).expect("request hash");
    let idempotency_key = Uuid::now_v7().to_string();

    let first_result = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request.clone(),
            request_hash.clone(),
            idempotency_key.clone(),
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await;

    assert!(matches!(
        first_result,
        Err(CommitError::Iceberg(
            arco_iceberg::error::IcebergError::Conflict { .. }
        ))
    ));

    let key_hash = IdempotencyMarker::hash_key(&idempotency_key);
    let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&fixture.storage));
    let (marker, _) = idempotency_store
        .load(&fixture.table_uuid, &key_hash)
        .await
        .expect("load failed marker")
        .expect("marker exists");
    assert_eq!(marker.status, IdempotencyStatus::Failed);
    assert_eq!(
        marker.error_http_status,
        Some(StatusCode::CONFLICT.as_u16())
    );
    assert_eq!(marker.error_payload.as_ref().unwrap().error.code, 409);
    assert_eq!(
        marker.error_payload.as_ref().unwrap().error.error_type,
        "CommitFailedException"
    );

    let retry_result = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request.clone(),
            request_hash.clone(),
            idempotency_key,
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await;

    assert!(matches!(
        retry_result,
        Err(CommitError::CachedFailure { status: 409, .. })
    ));

    let different_key = Uuid::now_v7().to_string();
    let different_key_result = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request,
            request_hash,
            different_key.clone(),
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await;

    assert!(matches!(
        different_key_result,
        Err(CommitError::Iceberg(
            arco_iceberg::error::IcebergError::Conflict { .. }
        ))
    ));

    let different_key_hash = IdempotencyMarker::hash_key(&different_key);
    let (different_marker, _) = idempotency_store
        .load(&fixture.table_uuid, &different_key_hash)
        .await
        .expect("load different failed marker")
        .expect("different marker exists");
    assert_eq!(different_marker.status, IdempotencyStatus::Failed);

    let (pointer, _) = PointerStoreImpl::new(Arc::clone(&fixture.storage))
        .load(&fixture.table_uuid)
        .await
        .expect("load pointer")
        .expect("pointer exists");
    assert_eq!(pointer.current_metadata_location, fixture.metadata_location);
}

#[tokio::test]
async fn test_remove_snapshots_prunes_snapshot_log_before_removed_entry() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    let mut metadata = base_metadata(fixture.table_uuid, fixture.table_location.clone());
    metadata.snapshots = vec![
        snapshot(401, None, 1),
        snapshot(402, Some(401), 2),
        snapshot(403, Some(402), 3),
    ];
    metadata.snapshot_log = vec![
        SnapshotLogEntry {
            extra: serde_json::Map::new(),
            snapshot_id: 401,
            timestamp_ms: 1_700_000_010_001,
        },
        SnapshotLogEntry {
            extra: serde_json::Map::new(),
            snapshot_id: 402,
            timestamp_ms: 1_700_000_010_002,
        },
        SnapshotLogEntry {
            extra: serde_json::Map::new(),
            snapshot_id: 403,
            timestamp_ms: 1_700_000_010_003,
        },
    ];
    metadata.current_snapshot_id = Some(403);
    metadata.refs.insert(
        "main".to_string(),
        SnapshotRefMetadata {
            extra: serde_json::Map::new(),
            snapshot_id: 403,
            ref_type: "branch".to_string(),
        },
    );
    let metadata_path = format!("warehouse/{}/metadata/00000.metadata.json", fixture.table);
    fixture
        .storage
        .put(
            &metadata_path,
            Bytes::from(serde_json::to_vec(&metadata).expect("serialize metadata")),
            WritePrecondition::None,
        )
        .await
        .expect("put metadata");

    let request = CommitTableRequest::builder()
        .add_update(TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![402],
        })
        .build();
    let request_value = serde_json::to_value(&request).expect("serialize request");
    let request_hash = canonical_request_hash(&request_value).expect("request hash");
    let idempotency_key = Uuid::now_v7().to_string();

    let response = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request,
            request_hash,
            idempotency_key,
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await
        .expect("remove snapshots commit");

    let updated: TableMetadata =
        serde_json::from_value(response.metadata).expect("deserialize metadata response");
    assert_eq!(
        updated
            .snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        vec![401, 403]
    );
    assert_eq!(
        updated
            .snapshot_log
            .iter()
            .map(|entry| entry.snapshot_id)
            .collect::<Vec<_>>(),
        vec![403]
    );
}

#[tokio::test]
async fn legacy_orphan_cannot_be_distinguished_from_a_restored_pointer() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(Arc::clone(&fixture.storage));

    let request = commit_request(303);
    let request_value = serde_json::to_value(&request).expect("serialize request");
    let request_hash = canonical_request_hash(&request_value).expect("request hash");
    let idempotency_key = Uuid::now_v7().to_string();
    let key_hash = IdempotencyMarker::hash_key(&idempotency_key);
    let stale_metadata_location = format!(
        "{}/metadata/1-{}.metadata.json",
        fixture.table_location, key_hash
    );

    let mut stale_marker = IdempotencyMarker::new_in_progress(
        idempotency_key.clone(),
        fixture.table_uuid,
        request_hash.clone(),
        fixture.metadata_location.clone(),
        stale_metadata_location.clone(),
    );
    stale_marker.started_at = chrono::Utc::now() - chrono::Duration::hours(48);
    let marker_path =
        IdempotencyMarker::storage_path(&fixture.table_uuid, &stale_marker.idempotency_key_hash);
    fixture
        .storage
        .put(
            &marker_path,
            Bytes::from(serde_json::to_vec(&stale_marker).expect("serialize marker")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("put stale marker");

    let orphan_metadata_path = format!(
        "warehouse/{}/metadata/1-{}.metadata.json",
        fixture.table, key_hash
    );
    fixture
        .storage
        .put(
            &orphan_metadata_path,
            Bytes::from_static(b"{\"orphaned\":\"metadata-before-pointer-cas\"}"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("put orphan metadata");

    let gc = IdempotencyGarbageCollector::new(
        Arc::clone(&fixture.storage),
        Arc::new(PointerStoreImpl::new(Arc::clone(&fixture.storage))),
    );
    assert_eq!(
        gc.clean_table(&fixture.table_uuid).await.unwrap().deleted,
        0
    );
    let retained: IdempotencyMarker =
        serde_json::from_slice(&fixture.storage.get(&marker_path).await.unwrap()).unwrap();
    assert_eq!(retained.status, IdempotencyStatus::InProgress);
    assert_eq!(retained.event_id, stale_marker.event_id);

    let response = service
        .commit_table(
            fixture.table_uuid,
            "sales",
            &fixture.table,
            request,
            request_hash,
            idempotency_key.clone(),
            UpdateSource::IcebergRest {
                client_info: Some("test-suite".to_string()),
                principal: None,
            },
            &fixture.tenant,
            &fixture.workspace,
        )
        .await;
    assert!(matches!(
        response,
        Err(CommitError::RetryAfter { seconds: 600 })
    ));
    let retained: IdempotencyMarker =
        serde_json::from_slice(&fixture.storage.get(&marker_path).await.unwrap()).unwrap();
    assert_eq!(retained.event_id, stale_marker.event_id);
    assert_eq!(retained.status, IdempotencyStatus::InProgress);
}

// Stale-marker takeover races (#360, #526).
//
// Attempts share idempotency key K. The original attempt claims K and stalls
// past the in-progress timeout (the backend backdates its claim), so a retry
// with K takes the marker over; some modes chain a second takeover the same
// way, and the #526 modes let newer commits cover the original attempt's
// commit before the retry starts. A `RaceMode` then releases the remaining
// writes in one interleaving.
// Writes are classified by key and by the metadata location a pointer
// publishes (a pointer write that republishes a location the table already
// held is a fence), so a layout change makes these tests fail at a named wait
// instead of passing silently.

/// Bound on every wait in the takeover race tests.
const TAKEOVER_RACE_TIMEOUT: StdDuration = StdDuration::from_secs(30);
/// Snapshot every racing attempt commits under K.
const TAKEOVER_RACE_SNAPSHOT_ID: i64 = 707;
/// Snapshot the unrelated writer commits under its own key.
const UNRELATED_WRITER_SNAPSHOT_ID: i64 = 808;
/// Client the original attempt reports as its update source.
const ORIGINAL_CLIENT: &str = "original-writer";

type CommitOutcome = Result<CommitTableResponse, CommitError>;

/// The interleaving a [`TakeoverRaceBackend`] enforces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RaceMode {
    /// The original attempt's pointer CAS lands while the takeover's first
    /// pointer write, and any takeover metadata write, is held.
    OriginalWinsBeforeFence,
    /// As `OriginalWinsBeforeFence`, but the original attempt stalls after its
    /// pointer CAS lands, before it records its commit, until the test
    /// releases it.
    OriginalStallsAfterPointerCas,
    /// The takeover's fence lands first. The takeover then waits at its
    /// commit CAS until the original attempt's permit CAS has run.
    FenceLandsFirst,
    /// An unrelated writer commits while the takeover's first pointer write is
    /// held. The original tries to publish after the takeover retires it.
    UnrelatedWriterWinsBeforeFence,
    /// The original attempt's pointer CAS lands and the attempt stalls as in
    /// `OriginalStallsAfterPointerCas`. An unrelated writer then commits on
    /// top of it while the takeover's first pointer write is held.
    UnrelatedWriterLandsOnOriginal,
    /// The takeover's first write after it wins the marker fails with an
    /// injected storage error; only then does the original attempt resume.
    TakeoverFailsBeforeFence,
    /// Three attempts. The first takeover's fence is held until a second
    /// takeover has loaded the pointer and won K's marker, then lands before
    /// the second takeover's fence. The first takeover's permit CAS and the
    /// original attempt's metadata write are held until the test releases
    /// them.
    SupersededTakeoverFencesLate,
    /// Three attempts. The first takeover's fence is held until the second
    /// takeover's fence has landed, and then loses to it. The second
    /// takeover's commit CAS and the original attempt's metadata write are
    /// held until the test releases them.
    NewerTakeoverFencesFirst,
    /// Three attempts. The original attempt's pointer CAS lands after a second
    /// takeover has loaded the pointer and won K's marker, and before that
    /// takeover's fence, while the first takeover's fence is held until the
    /// test releases it. The original attempt then stalls before it records
    /// its commit, until the test releases it.
    OriginalLandsMidChain,
    /// The takeover attempt loads the pointer and is held reading its base
    /// metadata. An unrelated writer commits, and only then does the original
    /// attempt load the pointer, build on that commit and claim K, so it holds
    /// a newer pointer version than the takeover. It is held at its permit CAS.
    OriginalHoldsNewerVersion,
    /// Just before each of the takeover's fence writes, the backend rewrites
    /// the stored pointer with a later `updated_at`, as another attempt's
    /// fence would, so every fence loses while the takeover still owns K. The
    /// original attempt's metadata write is held until the test releases it.
    OwnerKeepsLosingFences,
    /// No takeover. The original attempt is held at its pointer CAS until the
    /// test releases it, and meanwhile the test rewrites K's marker: a
    /// different request claims and settles K, or a conflict is cached for
    /// K's own request.
    OtherRequestReclaimsKey,
    /// The original attempt's pointer CAS lands, and the attempt is then held
    /// before it records its commit until the test ends it, as if it died.
    /// Most tests commit an unrelated write on top before a retry with K
    /// starts; without one, the pointer still names the original commit.
    OriginalCoveredBeforeRetry,
    /// As `OriginalCoveredBeforeRetry`, but the retry starts before the
    /// unrelated write. It loads the pointer, which names the original
    /// commit, and is held reading that commit's metadata file until the test
    /// releases it.
    OriginalCoveredWhileRetryLoads,
    /// As `OriginalCoveredBeforeRetry`, and a write that settles K's marker as
    /// `Committed` is held until the test releases it.
    OriginalLandsRecordHeld,
    /// As `OriginalLandsRecordHeld`, but a create-only write of a `Committed`
    /// marker, which creates a removed marker again, is held on its own until
    /// the test releases it.
    OriginalLandsRecreateHeld,
    /// The original attempt is held at its pointer CAS until the test releases
    /// it, and after its pointer CAS lands it is held before it records its
    /// commit until the test ends it. A retry with K that starts while the
    /// original attempt is held at its pointer CAS loads the pointer and is
    /// held reading the base metadata until the test releases it.
    OriginalLandsWhileRetryLoads,
    /// The original publishes while the first takeover waits at its fence.
    /// A restart sees only the takeover marker. Some tests simulate legacy
    /// marker removal to exercise a later publication under the same key.
    OriginalLandsBeforeRestart,
    /// As above, but hold the later writer at committed-marker finalization.
    LaterTakeoverRecordHeld,
    /// Both takeovers win their markers before the original publishes.
    /// The second dies at its fence and the first resumes after another commit.
    LaterTakeoverDiesAtFence,
    /// Hold the original after publishing snapshot 2 on top of snapshot 1.
    OriginalAppendBeforeTrim,
    /// On a non-empty table A holds at the permission CAS, T1 at its fence.
    TakeoverCrash,
    /// The original attempt is held before its publication permission CAS.
    OriginalDiesBeforePointerCas,
}

impl RaceMode {
    /// Whether to backdate the first takeover for another stale retry.
    const fn chains_takeovers(self) -> bool {
        matches!(
            self,
            Self::SupersededTakeoverFencesLate
                | Self::NewerTakeoverFencesFirst
                | Self::OriginalLandsMidChain
                | Self::OriginalLandsBeforeRestart
                | Self::LaterTakeoverRecordHeld
                | Self::TakeoverCrash
                | Self::LaterTakeoverDiesAtFence
        )
    }

    /// The sequence number of the metadata file the original attempt writes:
    /// some schedules publish an unrelated commit before it claims the key.
    const fn original_sequence(self) -> i64 {
        if matches!(
            self,
            Self::OriginalHoldsNewerVersion | Self::OriginalAppendBeforeTrim | Self::TakeoverCrash
        ) {
            2
        } else {
            1
        }
    }
}

/// A metadata-file write, classified by its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetadataWrite {
    /// The original attempt's deterministic `{seq}-{key_hash}.metadata.json`.
    Original,
    /// A takeover attempt's `1-{key_hash}-{event_id}.metadata.json`.
    Takeover,
    /// Any other metadata file.
    Other,
}

/// A pointer write, classified by the metadata location it publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PointerWrite {
    /// Publishes the original attempt's metadata location.
    Original,
    /// Republishes a location the table already held: a takeover's fence.
    /// Every commit publishes a new location. `nth` counts the fence writes
    /// before this one.
    Fence { nth: usize },
    /// Publishes the metadata location of the `nth` takeover of K, counted
    /// from 0 in the order the takeovers won the marker.
    Takeover { nth: usize },
    /// Publishes any other location, such as an unrelated writer's commit.
    Other,
}

/// How the backend answered a fence write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FenceWriteResult {
    /// The version matched and the fence replaced the pointer.
    Applied,
    /// The version no longer matched.
    Rejected,
    /// The backend injected a storage error.
    Failed,
}

/// One observed fence write, compared with the pointer state stored at the
/// version the write expects: the pointer it fences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FenceAttempt {
    /// `updated_at` moved strictly past the fenced pointer's, so the stored
    /// bytes, and with them a content-derived version token, change.
    timestamp_advanced: bool,
    /// Every field other than `updated_at` equals the fenced pointer.
    content_preserved: bool,
    outcome: FenceWriteResult,
}

/// A one-shot signal. Waiting after it opened returns at once.
#[derive(Debug, Default)]
struct Latch {
    opened: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.opened.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_open(&self) -> bool {
        self.opened.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        loop {
            // Register before checking, so an `open` in between still wakes
            // this waiter.
            let notified = self.notify.notified();
            if self.opened.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// Signals the backend raises as a race advances, and holds the test opens.
#[derive(Debug, Default)]
struct RaceLatches {
    /// The original attempt claimed K.
    claimed: Latch,
    /// A takeover attempt won K's marker from the original attempt.
    taken_over: Latch,
    /// A second takeover won K's marker from the first.
    second_takeover: Latch,
    /// The original attempt's pointer CAS landed.
    original_committed: Latch,
    /// Opened by the test: the original attempt may continue past its hold.
    original_released: Latch,
    /// Opened by the test: the first takeover may continue past its hold.
    superseded_released: Latch,
    /// Opened by the test: the second takeover may continue past its hold.
    second_takeover_released: Latch,
    /// `SupersededTakeoverFencesLate`: the first takeover's fence landed.
    first_fence_applied: Latch,
    /// `NewerTakeoverFencesFirst`: the second takeover's fence landed.
    second_fence_applied: Latch,
    /// `LaterTakeoverDiesAtFence`: the second takeover reached its fence.
    second_fence_entered: Latch,
    /// `FenceLandsFirst`: the takeover reached its commit CAS.
    takeover_cas_entered: Latch,
    /// The original attempt ran its intercepted permit or pointer CAS.
    original_attempted: Latch,
    /// The original attempt reached its intercepted permit or pointer CAS.
    original_cas_entered: Latch,
    /// The test allows the original attempt to run its intercepted CAS.
    original_cas_released: Latch,
    /// In the modes that hold the takeover attempt's base-metadata read (see
    /// [`TakeoverRaceBackend::held_base_read`]): that read is held, after the
    /// attempt loaded the pointer.
    takeover_load_held: Latch,
    /// In the modes that hold the takeover attempt's base-metadata read:
    /// opened by the test: the takeover attempt may finish that read.
    takeover_load_released: Latch,
    /// `OriginalLandsRecordHeld` and `OriginalLandsRecreateHeld`: a write that
    /// settles K's marker as `Committed` is held. `LaterTakeoverRecordHeld`:
    /// the later writer's committed marker is held.
    record_entered: Latch,
    /// In the modes that hold a write that records a commit for K: opened by
    /// the test: that write may run.
    record_released: Latch,
    /// `OriginalLandsRecreateHeld`: a create-only write of a `Committed`
    /// marker is held.
    recreate_entered: Latch,
    /// `OriginalLandsRecreateHeld`: opened by the test: that write may run.
    recreate_released: Latch,
    /// `UnrelatedWriterWinsBeforeFence` and `LaterTakeoverDiesAtFence`: the
    /// (first) takeover reached its first pointer write.
    takeover_pointer_entered: Latch,
    /// The unrelated writer's pointer CAS landed.
    unrelated_landed: Latch,
    /// `TakeoverFailsBeforeFence`: the takeover's injected failure fired.
    takeover_failed: Latch,
}

/// What the backend does around one intercepted write.
#[derive(Default)]
struct Gate<'a> {
    /// Opened before the write waits or runs.
    announce: Option<&'a Latch>,
    /// Waited on before the write runs.
    wait_for: Option<&'a Latch>,
    /// Opened, and then the write fails with an injected storage error.
    fail_after_opening: Option<&'a Latch>,
    /// Opened once the write has run, whatever its result.
    on_attempt: Option<&'a Latch>,
    /// Opened once the write has succeeded.
    on_success: Option<&'a Latch>,
}

/// The keys and values a [`TakeoverRaceBackend`] recognizes.
#[derive(Debug)]
struct TakeoverRaceSetup {
    mode: RaceMode,
    /// Storage path of K's idempotency marker.
    marker_path: String,
    /// Storage path of the table pointer.
    pointer_path: String,
    /// Storage path of the base metadata file the table starts from.
    base_metadata_path: String,
    /// Storage path of the original attempt's metadata file.
    original_metadata_path: String,
    /// Storage-path prefix of every takeover metadata file for K.
    takeover_metadata_path_prefix: String,
    /// Metadata location the original attempt publishes.
    original_metadata_location: String,
    /// Metadata-location prefix of every takeover attempt for K.
    takeover_metadata_location_prefix: String,
}

/// A memory backend that holds, releases or fails the writes of a takeover
/// race in the order its [`RaceMode`] prescribes, and records fence writes.
#[derive(Debug, Clone)]
struct TakeoverRaceBackend {
    inner: TracingMemoryBackend,
    setup: Arc<TakeoverRaceSetup>,
    enabled: Arc<AtomicBool>,
    // Keep the requested number of oldest entries plus the immediate predecessor.
    trim_next_log: Arc<Mutex<Option<usize>>>,
    latches: Arc<RaceLatches>,
    fence_attempts: Arc<Mutex<Vec<FenceAttempt>>>,
    /// Fence writes seen so far, whatever their outcome.
    fence_writes: Arc<AtomicUsize>,
    /// Metadata location of each takeover that won K's marker, in order.
    takeover_locations: Arc<Mutex<Vec<String>>>,
    /// Every pointer state stored, with the version it was stored at, oldest
    /// first, starting from the base pointer.
    stored_pointers: Arc<Mutex<Vec<(String, IcebergTablePointer)>>>,
    /// The takeover's base-metadata read was held, in the modes that hold it
    /// (see [`Self::held_base_read`]).
    base_read_held: Arc<AtomicBool>,
}

impl TakeoverRaceBackend {
    fn new(setup: TakeoverRaceSetup) -> Self {
        Self {
            inner: TracingMemoryBackend::new(),
            setup: Arc::new(setup),
            enabled: Arc::new(AtomicBool::new(false)),
            trim_next_log: Arc::default(),
            latches: Arc::new(RaceLatches::default()),
            fence_attempts: Arc::new(Mutex::new(Vec::new())),
            fence_writes: Arc::new(AtomicUsize::new(0)),
            takeover_locations: Arc::new(Mutex::new(Vec::new())),
            stored_pointers: Arc::new(Mutex::new(Vec::new())),
            base_read_held: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Records the pointer state the table holds at `version`.
    fn record_stored_pointer(&self, version: String, pointer: IcebergTablePointer) {
        self.stored_pointers
            .lock()
            .expect("stored pointer log")
            .push((version, pointer));
    }

    /// Whether some stored pointer state published `location`.
    fn location_was_published(&self, location: &str) -> bool {
        self.stored_pointers
            .lock()
            .expect("stored pointer log")
            .iter()
            .any(|(_, stored)| stored.current_metadata_location == location)
    }

    /// The pointer state stored at `version`.
    fn stored_pointer_at(&self, version: &str) -> Option<IcebergTablePointer> {
        self.stored_pointers
            .lock()
            .expect("stored pointer log")
            .iter()
            .find(|(stored_version, _)| stored_version == version)
            .map(|(_, stored)| stored.clone())
    }

    /// Starts gating. Writes before this pass straight through.
    fn enable(&self) {
        self.enabled.store(true, Ordering::SeqCst);
    }

    fn fence_attempts(&self) -> Vec<FenceAttempt> {
        self.fence_attempts
            .lock()
            .expect("fence attempt log")
            .clone()
    }

    fn takeover_locations(&self) -> Vec<String> {
        self.takeover_locations
            .lock()
            .expect("takeover location log")
            .clone()
    }

    fn classify_metadata(&self, path: &str) -> Option<MetadataWrite> {
        if !path.ends_with(".metadata.json") {
            return None;
        }
        Some(if path.ends_with(&self.setup.original_metadata_path) {
            MetadataWrite::Original
        } else if path.contains(&self.setup.takeover_metadata_path_prefix) {
            MetadataWrite::Takeover
        } else {
            MetadataWrite::Other
        })
    }

    /// Classifies a pointer write. Counts it when it is a fence.
    fn classify_pointer(&self, pointer: &IcebergTablePointer) -> PointerWrite {
        let location = pointer.current_metadata_location.as_str();
        if self.location_was_published(location) {
            PointerWrite::Fence {
                nth: self.fence_writes.fetch_add(1, Ordering::SeqCst),
            }
        } else if location == self.setup.original_metadata_location {
            PointerWrite::Original
        } else if location.starts_with(&self.setup.takeover_metadata_location_prefix) {
            let nth = self
                .takeover_locations()
                .iter()
                .position(|taken_over| taken_over == location)
                .unwrap_or(usize::MAX);
            PointerWrite::Takeover { nth }
        } else {
            PointerWrite::Other
        }
    }

    fn metadata_gate(&self, write: MetadataWrite) -> Gate<'_> {
        let latches = &*self.latches;
        match (self.setup.mode, write) {
            (RaceMode::TakeoverFailsBeforeFence, MetadataWrite::Original) => Gate {
                wait_for: Some(&latches.takeover_failed),
                ..Gate::default()
            },
            (
                RaceMode::SupersededTakeoverFencesLate
                | RaceMode::NewerTakeoverFencesFirst
                | RaceMode::OwnerKeepsLosingFences,
                MetadataWrite::Original,
            ) => Gate {
                wait_for: Some(&latches.original_released),
                ..Gate::default()
            },
            (
                RaceMode::OriginalLandsMidChain | RaceMode::LaterTakeoverDiesAtFence,
                MetadataWrite::Original,
            ) => Gate {
                wait_for: Some(&latches.second_takeover),
                ..Gate::default()
            },
            (
                RaceMode::OriginalHoldsNewerVersion
                | RaceMode::OtherRequestReclaimsKey
                | RaceMode::OriginalAppendBeforeTrim
                | RaceMode::OriginalCoveredBeforeRetry
                | RaceMode::OriginalCoveredWhileRetryLoads
                | RaceMode::OriginalLandsRecordHeld
                | RaceMode::OriginalLandsRecreateHeld
                | RaceMode::OriginalLandsWhileRetryLoads
                | RaceMode::TakeoverCrash
                | RaceMode::OriginalDiesBeforePointerCas,
                MetadataWrite::Original,
            ) => Gate::default(),
            (_, MetadataWrite::Original) => Gate {
                wait_for: Some(&latches.taken_over),
                ..Gate::default()
            },
            (
                RaceMode::OriginalWinsBeforeFence | RaceMode::OriginalStallsAfterPointerCas,
                MetadataWrite::Takeover,
            ) => Gate {
                wait_for: Some(&latches.original_committed),
                ..Gate::default()
            },
            (RaceMode::UnrelatedWriterLandsOnOriginal, MetadataWrite::Takeover) => Gate {
                wait_for: Some(&latches.unrelated_landed),
                ..Gate::default()
            },
            (RaceMode::TakeoverFailsBeforeFence, MetadataWrite::Takeover) => Gate {
                fail_after_opening: Some(&latches.takeover_failed),
                ..Gate::default()
            },
            _ => Gate::default(),
        }
    }

    fn pointer_gate(&self, write: PointerWrite) -> Gate<'_> {
        let latches = &*self.latches;
        match (self.setup.mode, write) {
            (
                RaceMode::OriginalWinsBeforeFence
                | RaceMode::OriginalStallsAfterPointerCas
                | RaceMode::UnrelatedWriterLandsOnOriginal
                | RaceMode::OriginalLandsMidChain
                | RaceMode::OriginalAppendBeforeTrim
                | RaceMode::OriginalCoveredBeforeRetry
                | RaceMode::OriginalCoveredWhileRetryLoads
                | RaceMode::OriginalLandsRecordHeld
                | RaceMode::OriginalLandsRecreateHeld
                | RaceMode::OriginalLandsBeforeRestart
                | RaceMode::LaterTakeoverRecordHeld
                | RaceMode::LaterTakeoverDiesAtFence,
                PointerWrite::Original,
            ) => Gate {
                on_success: Some(&latches.original_committed),
                ..Gate::default()
            },
            (
                RaceMode::TakeoverCrash | RaceMode::OriginalLandsWhileRetryLoads,
                PointerWrite::Original,
            ) => Gate {
                announce: Some(&latches.original_cas_entered),
                wait_for: Some(&latches.original_cas_released),
                on_success: Some(&latches.original_committed),
                ..Gate::default()
            },
            (
                RaceMode::OriginalWinsBeforeFence | RaceMode::OriginalStallsAfterPointerCas,
                PointerWrite::Fence { .. } | PointerWrite::Takeover { .. },
            )
            | (RaceMode::OriginalLandsMidChain, PointerWrite::Fence { nth: 1 }) => Gate {
                wait_for: Some(&latches.original_committed),
                ..Gate::default()
            },
            (RaceMode::FenceLandsFirst, PointerWrite::Original) => Gate {
                wait_for: Some(&latches.takeover_cas_entered),
                on_attempt: Some(&latches.original_attempted),
                ..Gate::default()
            },
            (RaceMode::FenceLandsFirst, PointerWrite::Takeover { .. }) => Gate {
                announce: Some(&latches.takeover_cas_entered),
                wait_for: Some(&latches.original_attempted),
                ..Gate::default()
            },
            (
                RaceMode::OriginalHoldsNewerVersion
                | RaceMode::OtherRequestReclaimsKey
                | RaceMode::OriginalDiesBeforePointerCas,
                PointerWrite::Original,
            ) => Gate {
                announce: Some(&latches.original_cas_entered),
                wait_for: Some(&latches.original_cas_released),
                on_attempt: Some(&latches.original_attempted),
                ..Gate::default()
            },
            (
                RaceMode::UnrelatedWriterWinsBeforeFence,
                PointerWrite::Fence { .. } | PointerWrite::Takeover { .. },
            ) => Gate {
                announce: Some(&latches.takeover_pointer_entered),
                wait_for: Some(&latches.unrelated_landed),
                ..Gate::default()
            },
            (RaceMode::UnrelatedWriterWinsBeforeFence, PointerWrite::Original) => Gate {
                wait_for: Some(&latches.original_cas_released),
                ..Gate::default()
            },
            (
                RaceMode::UnrelatedWriterLandsOnOriginal,
                PointerWrite::Fence { .. } | PointerWrite::Takeover { .. },
            ) => Gate {
                wait_for: Some(&latches.unrelated_landed),
                ..Gate::default()
            },
            (
                RaceMode::UnrelatedWriterWinsBeforeFence | RaceMode::UnrelatedWriterLandsOnOriginal,
                PointerWrite::Other,
            ) => Gate {
                on_success: Some(&latches.unrelated_landed),
                ..Gate::default()
            },
            (RaceMode::TakeoverFailsBeforeFence, PointerWrite::Fence { .. }) => Gate {
                fail_after_opening: Some(&latches.takeover_failed),
                ..Gate::default()
            },
            (RaceMode::SupersededTakeoverFencesLate, PointerWrite::Fence { nth: 0 }) => Gate {
                wait_for: Some(&latches.second_takeover),
                on_success: Some(&latches.first_fence_applied),
                ..Gate::default()
            },
            (RaceMode::SupersededTakeoverFencesLate, PointerWrite::Fence { nth: 1 }) => Gate {
                wait_for: Some(&latches.first_fence_applied),
                ..Gate::default()
            },
            (RaceMode::SupersededTakeoverFencesLate, PointerWrite::Takeover { nth: 0 })
            | (
                RaceMode::OriginalLandsMidChain
                | RaceMode::OriginalLandsBeforeRestart
                | RaceMode::LaterTakeoverRecordHeld,
                PointerWrite::Fence { nth: 0 },
            ) => Gate {
                wait_for: Some(&latches.superseded_released),
                ..Gate::default()
            },
            (
                RaceMode::TakeoverCrash | RaceMode::LaterTakeoverDiesAtFence,
                PointerWrite::Fence { nth: 0 },
            ) => Gate {
                announce: Some(&latches.takeover_pointer_entered),
                wait_for: Some(&latches.superseded_released),
                ..Gate::default()
            },
            (RaceMode::LaterTakeoverDiesAtFence, PointerWrite::Fence { nth: 1 }) => Gate {
                announce: Some(&latches.second_fence_entered),
                wait_for: Some(&latches.second_takeover_released),
                ..Gate::default()
            },
            (RaceMode::NewerTakeoverFencesFirst, PointerWrite::Fence { nth: 0 }) => Gate {
                wait_for: Some(&latches.second_fence_applied),
                ..Gate::default()
            },
            (RaceMode::NewerTakeoverFencesFirst, PointerWrite::Fence { nth: 1 }) => Gate {
                on_success: Some(&latches.second_fence_applied),
                ..Gate::default()
            },
            (RaceMode::NewerTakeoverFencesFirst, PointerWrite::Takeover { nth: 1 }) => Gate {
                wait_for: Some(&latches.second_takeover_released),
                ..Gate::default()
            },
            _ => Gate::default(),
        }
    }

    /// Holds the original attempt's committed receipt, the first write after
    /// its pointer CAS lands, in the modes where it stalls there.
    fn original_receipt_gate(&self) -> Gate<'_> {
        match self.setup.mode {
            RaceMode::OriginalStallsAfterPointerCas
            | RaceMode::TakeoverCrash
            | RaceMode::UnrelatedWriterLandsOnOriginal
            | RaceMode::OriginalLandsMidChain
            | RaceMode::OriginalHoldsNewerVersion
            | RaceMode::OriginalAppendBeforeTrim
            | RaceMode::OriginalCoveredBeforeRetry
            | RaceMode::OriginalCoveredWhileRetryLoads
            | RaceMode::OriginalLandsRecordHeld
            | RaceMode::OriginalLandsRecreateHeld
            | RaceMode::OriginalLandsWhileRetryLoads
            | RaceMode::OriginalLandsBeforeRestart
            | RaceMode::LaterTakeoverRecordHeld
            | RaceMode::LaterTakeoverDiesAtFence => Gate {
                wait_for: Some(&self.latches.original_released),
                ..Gate::default()
            },
            _ => Gate::default(),
        }
    }

    /// Whether `data` is a committed receipt the original attempt writes.
    fn is_original_receipt(path: &str, data: &[u8]) -> bool {
        if !path.contains("/iceberg/committed/") {
            return false;
        }
        let receipt: CommittedReceipt =
            serde_json::from_slice(data).expect("decode intercepted committed receipt");
        matches!(
            receipt.source,
            UpdateSource::IcebergRest {
                client_info: Some(ref client),
                ..
            } if client == ORIGINAL_CLIENT
        )
    }

    async fn put_gated(
        &self,
        gate: Gate<'_>,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        if let Some(latch) = gate.announce {
            latch.open();
        }
        if let Some(latch) = gate.wait_for {
            latch.wait().await;
        }
        if let Some(latch) = gate.fail_after_opening {
            latch.open();
            return Err(CoreError::storage(format!(
                "injected storage failure writing {path}"
            )));
        }
        let result = self.inner.put(path, data, precondition).await;
        if let Some(latch) = gate.on_attempt {
            latch.open();
        }
        if let (Some(latch), Ok(WriteResult::Success { .. })) = (gate.on_success, &result) {
            latch.open();
        }
        result
    }

    /// The latches that hold a write of K's marker that records a commit, in
    /// the modes that hold one: the latch the write opens, and the one it
    /// waits on. `is_claim` marks a create-only write.
    fn record_hold(&self, marker: &IdempotencyMarker, is_claim: bool) -> Option<(&Latch, &Latch)> {
        if marker.status != IdempotencyStatus::Committed {
            return None;
        }
        let latches = &*self.latches;
        match self.setup.mode {
            RaceMode::OriginalLandsRecreateHeld if is_claim => {
                Some((&latches.recreate_entered, &latches.recreate_released))
            }
            RaceMode::OriginalLandsRecordHeld | RaceMode::OriginalLandsRecreateHeld => {
                Some((&latches.record_entered, &latches.record_released))
            }
            // Hold the later writer's record but allow the original's.
            RaceMode::LaterTakeoverRecordHeld
                if marker.metadata_location != self.setup.original_metadata_location =>
            {
                Some((&latches.record_entered, &latches.record_released))
            }
            _ => None,
        }
    }

    async fn put_marker(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        let mut marker: IdempotencyMarker =
            serde_json::from_slice(&data).expect("decode intercepted marker");
        let is_claim = matches!(precondition, WritePrecondition::DoesNotExist);
        let is_takeover = matches!(precondition, WritePrecondition::MatchesVersion(_))
            && marker.status == IdempotencyStatus::InProgress
            && marker.metadata_location != self.setup.original_metadata_location;
        let is_first_takeover = is_takeover && self.takeover_locations().is_empty();
        // Backdate the claim, and in a chain the first takeover too, so the
        // next attempt finds the marker stale without waiting out the
        // in-progress timeout.
        let data = if is_claim || (is_first_takeover && self.setup.mode.chains_takeovers()) {
            marker.started_at = chrono::Utc::now() - chrono::Duration::minutes(20);
            Bytes::from(serde_json::to_vec(&marker).expect("encode intercepted marker"))
        } else {
            data
        };
        if let Some((entered, released)) = self.record_hold(&marker, is_claim) {
            entered.open();
            released.wait().await;
        }
        let result = self.inner.put(path, data, precondition).await?;
        if matches!(result, WriteResult::Success { .. }) {
            if is_claim {
                self.latches.claimed.open();
            }
            if is_takeover {
                self.takeover_locations
                    .lock()
                    .expect("takeover location log")
                    .push(marker.metadata_location.clone());
                if is_first_takeover {
                    self.latches.taken_over.open();
                } else {
                    self.latches.second_takeover.open();
                }
            }
        }
        Ok(result)
    }

    async fn put_pointer(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        let pointer: IcebergTablePointer =
            serde_json::from_slice(&data).expect("decode intercepted pointer");
        let write = self.classify_pointer(&pointer);
        // A fence overwrites, by version, the pointer state it fences.
        let fenced = matches!(write, PointerWrite::Fence { .. }).then(|| {
            let fenced = if let WritePrecondition::MatchesVersion(version) = &precondition {
                self.stored_pointer_at(version)
            } else {
                None
            };
            fenced.expect("a fence overwrites a stored pointer state by version")
        });
        if fenced.is_some() && self.setup.mode == RaceMode::OwnerKeepsLosingFences {
            self.restamp_stored_pointer(path).await;
        }
        let result = self
            .put_gated(self.pointer_gate(write), path, data, precondition)
            .await;
        if let Some(fenced) = &fenced {
            self.record_fence(fenced, &pointer, &result);
        }
        if let Ok(WriteResult::Success { version }) = &result {
            self.record_stored_pointer(version.clone(), pointer);
        }
        result
    }

    /// `OwnerKeepsLosingFences`: rewrites the stored pointer with a later
    /// `updated_at` and nothing else changed, so the fence about to run loses
    /// to a write that kept the table state.
    async fn restamp_stored_pointer(&self, path: &str) {
        let stored: IcebergTablePointer =
            serde_json::from_slice(&self.inner.get(path).await.expect("read the stored pointer"))
                .expect("decode the stored pointer");
        let restamped = IcebergTablePointer {
            updated_at: stored.updated_at + chrono::Duration::milliseconds(1),
            ..stored
        };
        let written = self
            .inner
            .put(
                path,
                Bytes::from(serde_json::to_vec(&restamped).expect("encode the restamped pointer")),
                WritePrecondition::None,
            )
            .await
            .expect("write the restamped pointer");
        let version = match written {
            WriteResult::Success { version } => Some(version),
            WriteResult::PreconditionFailed { .. } => None,
        };
        self.record_stored_pointer(version.expect("an unconditional write succeeds"), restamped);
    }

    /// In the modes that hold the takeover attempt's base-metadata read, the
    /// metadata file whose next read is that read. Only the first read that
    /// matches once gating starts is held:
    /// - `OriginalHoldsNewerVersion`: the base metadata. The takeover attempt
    ///   starts first.
    /// - `OriginalCoveredWhileRetryLoads`: the original attempt's metadata
    ///   file. Its own attempt only writes it, and the retry reads it before
    ///   the unrelated writer that builds on it starts.
    /// - `OriginalLandsWhileRetryLoads`: the base metadata, once the original
    ///   attempt has reached its pointer CAS. The original attempt reads it
    ///   too, but earlier, before it claims K.
    fn held_base_read(&self) -> Option<&str> {
        match self.setup.mode {
            RaceMode::OriginalHoldsNewerVersion => Some(self.setup.base_metadata_path.as_str()),
            RaceMode::OriginalCoveredWhileRetryLoads => {
                Some(self.setup.original_metadata_path.as_str())
            }
            RaceMode::OriginalLandsWhileRetryLoads
                if self.latches.original_cas_entered.is_open() =>
            {
                Some(self.setup.base_metadata_path.as_str())
            }
            _ => None,
        }
    }

    /// Whether to hold this read: the takeover attempt's base-metadata read,
    /// in the modes that hold it.
    fn holds_base_metadata_read(&self, path: &str) -> bool {
        self.enabled.load(Ordering::SeqCst)
            && self
                .held_base_read()
                .is_some_and(|held| path.ends_with(held))
            && !self.base_read_held.swap(true, Ordering::SeqCst)
    }

    fn record_fence(
        &self,
        fenced: &IcebergTablePointer,
        pointer: &IcebergTablePointer,
        result: &CoreResult<WriteResult>,
    ) {
        let restamped = IcebergTablePointer {
            updated_at: fenced.updated_at,
            ..pointer.clone()
        };
        let outcome = match result {
            Ok(WriteResult::Success { .. }) => FenceWriteResult::Applied,
            Ok(WriteResult::PreconditionFailed { .. }) => FenceWriteResult::Rejected,
            Err(_) => FenceWriteResult::Failed,
        };
        self.fence_attempts
            .lock()
            .expect("fence attempt log")
            .push(FenceAttempt {
                timestamp_advanced: pointer.updated_at > fenced.updated_at,
                content_preserved: restamped == *fenced,
                outcome,
            });
    }
}

#[async_trait::async_trait]
impl StorageBackend for TakeoverRaceBackend {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        if self.holds_base_metadata_read(path) {
            self.latches.takeover_load_held.open();
            self.latches.takeover_load_released.wait().await;
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        if !self.enabled.load(Ordering::SeqCst) {
            return self.inner.put(path, data, precondition).await;
        }
        // Hold revocable writers at the one-shot grant. Writers already
        // inside the pointer CAS have an uncertain outcome after a crash.
        if path.contains("/publication/v1/")
            && matches!(precondition, WritePrecondition::MatchesVersion(_))
        {
            let permit: serde_json::Value = serde_json::from_slice(&data).unwrap();
            if permit.get("state").unwrap() == "Publishing" {
                let target = permit.pointer("/attempt/target").unwrap().as_str().unwrap();
                let write = if target == self.setup.original_metadata_location
                    && matches!(
                        self.setup.mode,
                        RaceMode::TakeoverCrash
                            | RaceMode::OriginalHoldsNewerVersion
                            | RaceMode::OriginalDiesBeforePointerCas
                            | RaceMode::FenceLandsFirst
                            | RaceMode::UnrelatedWriterWinsBeforeFence
                    ) {
                    Some(PointerWrite::Original)
                } else if self.setup.mode == RaceMode::SupersededTakeoverFencesLate
                    && self
                        .takeover_locations()
                        .first()
                        .is_some_and(|first| first == target)
                {
                    Some(PointerWrite::Takeover { nth: 0 })
                } else {
                    None
                };
                if let Some(write) = write {
                    let mut gate = self.pointer_gate(write);
                    gate.on_success = None;
                    return self.put_gated(gate, path, data, precondition).await;
                }
            }
        }
        if path.ends_with(&self.setup.marker_path) {
            return self.put_marker(path, data, precondition).await;
        }
        if path.ends_with(&self.setup.pointer_path) {
            return self.put_pointer(path, data, precondition).await;
        }
        if Self::is_original_receipt(path, &data) {
            return self
                .put_gated(self.original_receipt_gate(), path, data, precondition)
                .await;
        }
        if let Some(write) = self.classify_metadata(path) {
            assert!(matches!(precondition, WritePrecondition::DoesNotExist));
            let mut data = data;
            let trim = self.trim_next_log.lock().unwrap().take();
            if let Some(keep) = trim {
                let mut metadata: TableMetadata = serde_json::from_slice(&data).unwrap();
                let last = metadata.metadata_log.pop().unwrap();
                metadata.metadata_log.truncate(keep);
                metadata.metadata_log.push(last);
                data = Bytes::from(serde_json::to_vec(&metadata).unwrap());
            }
            return self
                .put_gated(self.metadata_gate(write), path, data, precondition)
                .await;
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: StdDuration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// A table at its base commit on a [`TakeoverRaceBackend`], and the request
/// two attempts race to commit under K.
struct TakeoverRaceFixture {
    backend: Arc<TakeoverRaceBackend>,
    storage: Arc<ScopedStorage>,
    tenant: String,
    workspace: String,
    table: String,
    table_uuid: Uuid,
    idempotency_key: String,
    key_hash: String,
    /// Metadata location of the base commit the table starts from.
    base_metadata_location: String,
    original_metadata_location: String,
    takeover_metadata_location_prefix: String,
}

impl TakeoverRaceFixture {
    async fn new(mode: RaceMode) -> Self {
        let tenant = "acme".to_string();
        let workspace = "analytics".to_string();
        let table = "takeover_race".to_string();
        let table_uuid = Uuid::new_v4();
        let idempotency_key = Uuid::now_v7().to_string();
        let key_hash = IdempotencyMarker::hash_key(&idempotency_key);
        let table_location = format!("tenant={tenant}/workspace={workspace}/warehouse/{table}");
        let metadata_dir = format!("warehouse/{table}/metadata");
        let base_pointer = IcebergTablePointer::new(
            table_uuid,
            format!("{table_location}/metadata/00000.metadata.json"),
        );
        let original_file = format!("{}-{key_hash}.metadata.json", mode.original_sequence());
        let setup = TakeoverRaceSetup {
            mode,
            marker_path: IdempotencyMarker::storage_path(&table_uuid, &key_hash),
            pointer_path: IcebergTablePointer::storage_path(&table_uuid),
            base_metadata_path: format!("{metadata_dir}/00000.metadata.json"),
            original_metadata_path: format!("{metadata_dir}/{original_file}"),
            takeover_metadata_path_prefix: format!("{metadata_dir}/1-{key_hash}-"),
            original_metadata_location: format!("{table_location}/metadata/{original_file}"),
            takeover_metadata_location_prefix: format!("{table_location}/metadata/1-{key_hash}-"),
        };
        let pointer_path = setup.pointer_path.clone();
        let original_metadata_location = setup.original_metadata_location.clone();
        let takeover_metadata_location_prefix = setup.takeover_metadata_location_prefix.clone();
        let backend = Arc::new(TakeoverRaceBackend::new(setup));
        let storage_backend: Arc<dyn StorageBackend> = backend.clone();
        let storage = Arc::new(
            ScopedStorage::new(storage_backend, tenant.clone(), workspace.clone())
                .expect("scoped storage"),
        );

        let metadata = base_metadata(table_uuid, table_location);
        storage
            .put(
                &format!("{metadata_dir}/00000.metadata.json"),
                Bytes::from(serde_json::to_vec(&metadata).expect("serialize base metadata")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put base metadata");
        storage
            .put(
                &pointer_path,
                Bytes::from(serde_json::to_vec(&base_pointer).expect("serialize base pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put base pointer");
        let (stored_base, base_version) = PointerStoreImpl::new(Arc::clone(&storage))
            .load(&table_uuid)
            .await
            .expect("load base pointer")
            .expect("base pointer exists");
        let base_metadata_location = stored_base.current_metadata_location.clone();
        backend.record_stored_pointer(base_version.as_str().to_string(), stored_base);
        backend.enable();

        Self {
            backend,
            storage,
            tenant,
            workspace,
            table,
            table_uuid,
            idempotency_key,
            key_hash,
            base_metadata_location,
            original_metadata_location,
            takeover_metadata_location_prefix,
        }
    }

    /// Commits `snapshot_id` under `idempotency_key` in its own task.
    fn spawn_commit(
        &self,
        client: &str,
        idempotency_key: &str,
        snapshot_id: i64,
    ) -> JoinHandle<CommitOutcome> {
        self.spawn_request(client, idempotency_key, commit_request(snapshot_id))
    }

    /// Commits `request` under `idempotency_key` in its own task.
    fn spawn_request(
        &self,
        client: &str,
        idempotency_key: &str,
        request: CommitTableRequest,
    ) -> JoinHandle<CommitOutcome> {
        let service = CommitService::new(Arc::clone(&self.storage));
        let request_hash = canonical_request_hash(
            &serde_json::to_value(&request).expect("serialize commit request"),
        )
        .expect("request hash");
        let idempotency_key = idempotency_key.to_string();
        let source = UpdateSource::IcebergRest {
            client_info: Some(client.to_string()),
            principal: None,
        };
        let table_uuid = self.table_uuid;
        let table = self.table.clone();
        let tenant = self.tenant.clone();
        let workspace = self.workspace.clone();
        tokio::spawn(async move {
            service
                .commit_table(
                    table_uuid,
                    "sales",
                    &table,
                    request,
                    request_hash,
                    idempotency_key,
                    source,
                    &tenant,
                    &workspace,
                )
                .await
        })
    }

    /// Commits the race request under K in its own task.
    fn spawn_attempt(&self, client: &str) -> JoinHandle<CommitOutcome> {
        self.spawn_commit(client, &self.idempotency_key, TAKEOVER_RACE_SNAPSHOT_ID)
    }

    /// Starts the original attempt, waits until it has claimed K, then starts
    /// the takeover attempt. Returns `(original, takeover)`.
    async fn start_race(&self) -> (JoinHandle<CommitOutcome>, JoinHandle<CommitOutcome>) {
        let original = self.spawn_attempt(ORIGINAL_CLIENT);
        within(
            "original attempt should claim the marker",
            self.backend.latches.claimed.wait(),
        )
        .await;
        let takeover = self.spawn_attempt("takeover-writer");
        (original, takeover)
    }

    /// Starts the race, waits until the takeover has won K's marker, then
    /// starts a second takeover. Returns `(original, first, second)`.
    async fn start_chain(
        &self,
    ) -> (
        JoinHandle<CommitOutcome>,
        JoinHandle<CommitOutcome>,
        JoinHandle<CommitOutcome>,
    ) {
        let (original, first) = self.start_race().await;
        within(
            "first takeover should win the marker",
            self.backend.latches.taken_over.wait(),
        )
        .await;
        let second = self.spawn_attempt("second-takeover-writer");
        (original, first, second)
    }

    /// Commits an unrelated write under its own key and waits for it.
    async fn commit_unrelated(&self) -> CommitTableResponse {
        let unrelated_key = Uuid::now_v7().to_string();
        join(
            "unrelated writer",
            self.spawn_commit(
                "unrelated-writer",
                &unrelated_key,
                UNRELATED_WRITER_SNAPSHOT_ID,
            ),
        )
        .await
        .expect("unrelated writer should commit")
    }

    /// Starts the original attempt with `request` under K and waits until its
    /// pointer CAS lands, then commits an unrelated write on top of it.
    /// Returns the original attempt, which the backend holds before it
    /// records its commit, and the unrelated commit.
    async fn cover_original_commit(
        &self,
        request: &CommitTableRequest,
    ) -> (JoinHandle<CommitOutcome>, CommitTableResponse) {
        let original = self.spawn_request(ORIGINAL_CLIENT, &self.idempotency_key, request.clone());
        within(
            "original attempt's pointer CAS should land",
            self.backend.latches.original_committed.wait(),
        )
        .await;
        let unrelated = self.commit_unrelated().await;
        (original, unrelated)
    }

    /// Replays K after the race has settled.
    async fn replay(&self) -> CommitOutcome {
        join(
            "replay of the idempotency key",
            self.spawn_attempt("replay"),
        )
        .await
    }

    /// Every stored metadata file of the table, sorted. In this fixture a
    /// metadata location is also its storage path.
    fn metadata_files(&self) -> Vec<String> {
        let metadata_dir = format!("/warehouse/{}/metadata/", self.table);
        let mut files: Vec<String> = self
            .backend
            .inner
            .paths()
            .into_iter()
            .filter(|path| path.contains(&metadata_dir) && path.ends_with(".metadata.json"))
            .collect();
        files.sort();
        files
    }

    /// How many times the metadata file at `location` has been read so far.
    /// In this fixture a metadata location is also its storage path.
    fn metadata_reads(&self, location: &str) -> usize {
        self.backend
            .inner
            .operations()
            .iter()
            .filter(|op| matches!(op, StorageOp::Get { path } if path == location))
            .count()
    }

    /// The original attempt's metadata file, as JSON.
    async fn stored_original_metadata(&self) -> serde_json::Value {
        let bytes = self
            .storage
            .get(&self.backend.setup.original_metadata_path)
            .await
            .expect("read the original attempt's metadata file");
        serde_json::from_slice(&bytes).expect("decode the original attempt's metadata file")
    }

    /// The committed receipt stored for the commit at `location`.
    async fn committed_receipt(&self, location: &str) -> CommittedReceipt {
        let suffix = format!(
            "iceberg/committed/{}.json",
            CommitKey::from_metadata_location(location)
        );
        let path = self
            .backend
            .inner
            .paths()
            .into_iter()
            .find(|path| path.ends_with(&suffix))
            .expect("a committed receipt for the commit should be stored");
        let bytes = self
            .backend
            .inner
            .get(&path)
            .await
            .expect("read the committed receipt");
        serde_json::from_slice(&bytes).expect("decode the committed receipt")
    }

    /// Simulates legacy removal of an unresolved marker before #623.
    async fn remove_marker(&self) {
        self.storage
            .delete(&IdempotencyMarker::storage_path(
                &self.table_uuid,
                &self.key_hash,
            ))
            .await
            .expect("remove K's marker");
    }

    /// Rewrites K's in-progress marker with a `started_at` of now and returns
    /// it, so a retry finds it within the in-progress timeout, as when a
    /// client retries within seconds. The backend backdates every claim.
    async fn refresh_claim(&self) -> IdempotencyMarker {
        let (claimed, version) = self.marker_with_version().await;
        assert_eq!(claimed.status, IdempotencyStatus::InProgress);
        let refreshed = IdempotencyMarker {
            started_at: chrono::Utc::now(),
            ..claimed
        };
        assert!(
            matches!(
                IdempotencyStoreImpl::new(Arc::clone(&self.storage))
                    .finalize(&refreshed, &version)
                    .await
                    .expect("refresh K's marker"),
                FinalizeResult::Success { .. }
            ),
            "the refreshed marker should replace the original attempt's claim"
        );
        assert!(
            !refreshed.is_stale(chrono::Duration::minutes(10)),
            "a retry must find the refreshed marker within the in-progress timeout"
        );
        refreshed
    }

    /// Removes K's marker, as idempotency GC does after its grace period, and
    /// lets a different request claim and settle K. Returns the settled
    /// marker and its version.
    async fn reclaim_key_for_another_request(
        &self,
        claimed: &IdempotencyMarker,
    ) -> (IdempotencyMarker, ObjectVersion) {
        self.remove_marker().await;
        let store = IdempotencyStoreImpl::new(Arc::clone(&self.storage));
        let other = IdempotencyMarker::new_in_progress(
            self.idempotency_key.clone(),
            self.table_uuid,
            format!("other-{}", claimed.request_hash),
            claimed.base_metadata_location.clone(),
            claimed.metadata_location.clone(),
        );
        assert!(
            matches!(
                store
                    .claim(&other)
                    .await
                    .expect("claim K for another request"),
                ClaimResult::Success { .. }
            ),
            "K's marker was removed, so another request can claim K"
        );
        // The other request settles K. That also moves the marker past the
        // version K's earlier attempts read: the memory backend numbers the
        // versions of a re-created object from 1 again.
        let (_, other_version) = self.marker_with_version().await;
        let settled = other.finalize_failed(
            StatusCode::CONFLICT.as_u16(),
            arco_iceberg::error::IcebergErrorResponse::from(
                &arco_iceberg::error::IcebergError::commit_conflict("another request conflicted"),
            ),
        );
        assert!(
            matches!(
                store
                    .finalize(&settled, &other_version)
                    .await
                    .expect("settle K for another request"),
                FinalizeResult::Success { .. }
            ),
            "the other request should settle K"
        );
        self.marker_with_version().await
    }

    async fn pointer(&self) -> IcebergTablePointer {
        PointerStoreImpl::new(Arc::clone(&self.storage))
            .load(&self.table_uuid)
            .await
            .expect("load pointer")
            .expect("pointer exists")
            .0
    }

    async fn marker(&self) -> IdempotencyMarker {
        self.marker_with_version().await.0
    }

    async fn marker_with_version(&self) -> (IdempotencyMarker, ObjectVersion) {
        IdempotencyStoreImpl::new(Arc::clone(&self.storage))
            .load(&self.table_uuid, &self.key_hash)
            .await
            .expect("load marker")
            .expect("marker exists")
    }

    /// Stored metadata files written by takeover attempts for K.
    fn takeover_metadata_files(&self) -> Vec<String> {
        self.backend
            .inner
            .paths()
            .into_iter()
            .filter(|path| path.contains(&self.backend.setup.takeover_metadata_path_prefix))
            .collect()
    }

    /// Asserts that a replay of K, the table pointer and K's marker all name
    /// the committed `location`.
    async fn assert_committed_at(&self, location: &str) {
        let replay = self
            .replay()
            .await
            .expect("replay must return the committed response");
        assert_eq!(replay.metadata_location, location);
        assert_eq!(self.pointer().await.current_metadata_location, location);
        let marker = self.marker().await;
        assert_eq!(marker.status, IdempotencyStatus::Committed);
        assert_eq!(marker.response_metadata_location.as_deref(), Some(location));
    }
}

/// Awaits `future`, failing with `what` if it outlives
/// [`TAKEOVER_RACE_TIMEOUT`].
async fn within<F>(what: &str, future: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    tokio::time::timeout(TAKEOVER_RACE_TIMEOUT, future)
        .await
        .expect(what)
}

/// Joins a commit task within [`TAKEOVER_RACE_TIMEOUT`].
async fn join(what: &str, task: JoinHandle<CommitOutcome>) -> CommitOutcome {
    within(what, task).await.expect(what)
}

/// A fence write that advanced `updated_at` and kept every other field.
const fn state_preserving_fence(outcome: FenceWriteResult) -> FenceAttempt {
    FenceAttempt {
        timestamp_advanced: true,
        content_preserved: true,
        outcome,
    }
}

/// #360: the original attempt's pointer CAS lands after a takeover won K's
/// marker but before the takeover fenced the pointer. The takeover must
/// reconcile K to the landed commit instead of caching a 409.
#[tokio::test]
async fn test_stale_takeover_reconciles_original_writer_that_wins_pointer_race() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalWinsBeforeFence).await;
    let (original, takeover) = fixture.start_race().await;
    let takeover_result = join("takeover attempt", takeover).await;
    let original_result = join("original attempt", original).await;

    let takeover_response = takeover_result
        .expect("takeover should reconcile the landed original commit instead of caching 409");
    assert_eq!(
        takeover_response.metadata_location,
        fixture.original_metadata_location
    );
    let original_response =
        original_result.expect("original attempt should reconcile the marker the takeover rewrote");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![FenceAttempt {
            timestamp_advanced: true,
            content_preserved: true,
            outcome: FenceWriteResult::Rejected,
        }],
        "the takeover must try a byte-distinct fence that keeps the table state, \
         and lose it to the landed commit"
    );
    assert_eq!(
        fixture.takeover_metadata_files(),
        Vec::<String>::new(),
        "the takeover must reconcile before it writes its own metadata file"
    );
    fixture
        .assert_committed_at(&fixture.original_metadata_location)
        .await;
}

/// #360: when the original attempt's pointer CAS lands and the attempt then
/// stalls before it records its commit (or never comes back), the takeover's
/// fence-conflict reconcile is the only writer left to record K. It must
/// finalize K as `Committed` itself, so replays return the landed commit while
/// the original attempt is still held.
#[tokio::test]
async fn test_stale_takeover_records_landed_commit_while_original_writer_stalls() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalStallsAfterPointerCas).await;
    let (original, takeover) = fixture.start_race().await;
    let takeover_response = join("takeover attempt", takeover)
        .await
        .expect("takeover should reconcile the landed original commit");
    assert_eq!(
        takeover_response.metadata_location,
        fixture.original_metadata_location
    );
    assert!(
        !original.is_finished(),
        "the original attempt must still be held after its pointer CAS"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)],
        "the takeover's fence must lose to the landed commit"
    );
    // Only the takeover can have written K's marker so far.
    fixture
        .assert_committed_at(&fixture.original_metadata_location)
        .await;
    let (_, recorded_version) = fixture.marker_with_version().await;

    fixture.backend.latches.original_released.open();
    let original_response = join("original attempt", original)
        .await
        .expect("the released original attempt should find its commit recorded");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, recorded_version,
        "the released original attempt must leave the recorded marker alone"
    );
    assert_eq!(
        marker.response_metadata_location.as_deref(),
        Some(fixture.original_metadata_location.as_str())
    );
}

/// #360: once the takeover's fence lands, the original attempt's pointer CAS
/// fails, it cannot cache a verdict with its stale marker version, and the
/// takeover commits its own attempt.
#[tokio::test]
async fn test_stale_takeover_fence_blocks_superseded_writer_pointer_cas() {
    let fixture = TakeoverRaceFixture::new(RaceMode::FenceLandsFirst).await;
    let (original, takeover) = fixture.start_race().await;
    let takeover_result = join("takeover attempt", takeover).await;
    let original_result = join("original attempt", original).await;

    let takeover_response =
        takeover_result.expect("takeover should commit after fencing the superseded attempt");
    assert!(
        takeover_response
            .metadata_location
            .starts_with(&fixture.takeover_metadata_location_prefix),
        "takeover should publish its own attempt-unique location, got {}",
        takeover_response.metadata_location
    );
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the fenced-out original attempt must not cache a verdict, got {original_result:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![FenceAttempt {
            timestamp_advanced: true,
            content_preserved: true,
            outcome: FenceWriteResult::Applied,
        }],
        "the takeover must fence the pointer with a byte-distinct copy of the table state"
    );
    fixture
        .assert_committed_at(&takeover_response.metadata_location)
        .await;
}

/// #360 control: when an unrelated writer moves the pointer before the
/// takeover fences it, the takeover keeps and caches the commit conflict, so
/// reconciliation never reports a commit that did not land. It first fences
/// the pointer it reloads, so the original attempt cannot land afterwards.
#[tokio::test]
async fn test_stale_takeover_keeps_conflict_when_unrelated_writer_wins_pointer() {
    let fixture = TakeoverRaceFixture::new(RaceMode::UnrelatedWriterWinsBeforeFence).await;
    let (original, takeover) = fixture.start_race().await;
    within(
        "takeover attempt should reach its first pointer write",
        fixture.backend.latches.takeover_pointer_entered.wait(),
    )
    .await;
    let unrelated_key = Uuid::now_v7().to_string();
    let unrelated_response = join(
        "unrelated writer",
        fixture.spawn_commit(
            "unrelated-writer",
            &unrelated_key,
            UNRELATED_WRITER_SNAPSHOT_ID,
        ),
    )
    .await
    .expect("unrelated writer should commit");
    let takeover_result = join("takeover attempt", takeover).await;
    fixture.backend.latches.original_cas_released.open();
    let original_result = join("original attempt", original).await;

    assert!(
        matches!(
            takeover_result,
            Err(CommitError::Iceberg(
                arco_iceberg::error::IcebergError::Conflict { .. }
            ))
        ),
        "the takeover must keep the commit conflict, got {takeover_result:?}"
    );
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the superseded original attempt must not cache a verdict, got {original_result:?}"
    );
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated_response.metadata_location
    );
    let marker = fixture.marker().await;
    assert_eq!(marker.status, IdempotencyStatus::Failed);
    assert_eq!(
        marker.error_http_status,
        Some(StatusCode::CONFLICT.as_u16())
    );
    let replay = fixture.replay().await;
    assert!(
        matches!(replay, Err(CommitError::CachedFailure { status: 409, .. })),
        "a replay must return the cached conflict, got {replay:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![
            state_preserving_fence(FenceWriteResult::Rejected),
            state_preserving_fence(FenceWriteResult::Applied),
        ],
        "the takeover must fence the unrelated commit before it caches the conflict"
    );
}

/// #360, #526: an unrelated commit lands on top of the original attempt's
/// commit after the takeover won K's marker and before it fenced the pointer.
/// The takeover's fence loses, and the pointer it reloads names the unrelated
/// commit, but the metadata log of that commit's metadata file lists the
/// original attempt's location. The takeover must record the original commit
/// for K instead of fencing the unrelated commit and caching a conflict, and
/// the original attempt, once released, finds its commit recorded.
#[tokio::test]
async fn test_stale_takeover_reconciles_original_commit_covered_before_its_fence() {
    let fixture = TakeoverRaceFixture::new(RaceMode::UnrelatedWriterLandsOnOriginal).await;
    let (original, takeover) = fixture.start_race().await;
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    let unrelated_response = fixture.commit_unrelated().await;
    let takeover_response = join("takeover attempt", takeover).await.expect(
        "the takeover should find the original commit in the metadata log \
         instead of caching a conflict",
    );
    assert_eq!(
        takeover_response.metadata_location,
        fixture.original_metadata_location
    );
    assert_eq!(
        takeover_response.metadata,
        fixture.stored_original_metadata().await
    );
    assert!(
        !original.is_finished(),
        "the original attempt must still be held after its pointer CAS"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)],
        "the takeover must record the covered commit instead of fencing the unrelated one"
    );
    assert_eq!(
        fixture.takeover_metadata_files(),
        Vec::<String>::new(),
        "the takeover must settle before it writes its own metadata file"
    );
    // Only the takeover can have written K's marker so far.
    let (recorded, recorded_version) = fixture.marker_with_version().await;
    assert_eq!(recorded.status, IdempotencyStatus::Committed);
    assert_eq!(
        recorded.response_metadata_location.as_deref(),
        Some(fixture.original_metadata_location.as_str())
    );
    assert_eq!(
        recorded.metadata_location, fixture.original_metadata_location,
        "K must record the original attempt"
    );
    // The original attempt's own receipt write is still held, so the
    // takeover wrote this receipt.
    let receipt = fixture
        .committed_receipt(&fixture.original_metadata_location)
        .await;
    assert_eq!(receipt.event_id, recorded.event_id);
    assert_eq!(
        receipt.previous_metadata_location.as_deref(),
        Some(fixture.base_metadata_location.as_str()),
        "the receipt must link the covered commit to the commit it built on"
    );
    assert_eq!(receipt.snapshot_id, Some(TAKEOVER_RACE_SNAPSHOT_ID));

    fixture.backend.latches.original_released.open();
    let original_response = join("original attempt", original)
        .await
        .expect("the released original attempt should find its commit recorded");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    let (_, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, recorded_version,
        "the released original attempt must leave the recorded marker alone"
    );
    let replay = fixture
        .replay()
        .await
        .expect("a replay must return the original commit");
    assert_eq!(replay.metadata_location, fixture.original_metadata_location);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated_response.metadata_location
    );
}

/// #360: a takeover that wins K's marker and then fails before it fences the
/// pointer must not hide the original attempt's commit. The original attempt
/// reconciles the marker once its own pointer CAS has landed.
#[tokio::test]
async fn test_stale_takeover_original_writer_reconciles_when_takeover_fails_before_fence() {
    let fixture = TakeoverRaceFixture::new(RaceMode::TakeoverFailsBeforeFence).await;
    let (original, takeover) = fixture.start_race().await;
    let takeover_result = join("takeover attempt", takeover).await;
    let original_result = join("original attempt", original).await;

    assert!(
        matches!(
            takeover_result,
            Err(CommitError::Iceberg(
                arco_iceberg::error::IcebergError::Internal { .. }
            ))
        ),
        "the injected storage failure should surface as an internal error, \
         got {takeover_result:?}"
    );
    let original_response = original_result
        .expect("original attempt should reconcile the marker the failed takeover left behind");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![FenceAttempt {
            timestamp_advanced: true,
            content_preserved: true,
            outcome: FenceWriteResult::Failed,
        }],
        "the injected failure should hit the takeover's fence"
    );
    fixture
        .assert_committed_at(&fixture.original_metadata_location)
        .await;
}

/// #360, three attempts: the first takeover's fence lands late, after a
/// second takeover loaded the pointer and won K's marker. The second takeover
/// then loses its fence to a write that kept the table state, while the first
/// takeover now holds the pointer version and could still commit under K. The
/// second takeover must fence again and commit, not cache a conflict.
#[tokio::test]
async fn test_stale_takeover_fences_again_when_superseded_takeover_fences_late() {
    let fixture = TakeoverRaceFixture::new(RaceMode::SupersededTakeoverFencesLate).await;
    let (original, first, second) = fixture.start_chain().await;
    let second_response = join("second takeover", second)
        .await
        .expect("the second takeover should fence again and commit instead of caching 409");
    let takeover_locations = fixture.backend.takeover_locations();
    assert_eq!(
        takeover_locations.len(),
        2,
        "two takeovers should have won K's marker, got {takeover_locations:?}"
    );
    assert_eq!(
        takeover_locations.last(),
        Some(&second_response.metadata_location),
        "the second takeover should publish its own attempt-unique location"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![
            state_preserving_fence(FenceWriteResult::Applied),
            state_preserving_fence(FenceWriteResult::Rejected),
            state_preserving_fence(FenceWriteResult::Applied),
        ],
        "the first takeover's late fence lands, and the second takeover fences again"
    );

    fixture.backend.latches.superseded_released.open();
    let first_result = join("first takeover", first).await;
    assert!(
        matches!(first_result, Err(CommitError::RetryAfter { .. })),
        "the fenced-out first takeover must not cache a verdict, got {first_result:?}"
    );
    fixture.backend.latches.original_released.open();
    let original_result = join("original attempt", original).await;
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the fenced-out original attempt must not cache a verdict, got {original_result:?}"
    );
    fixture
        .assert_committed_at(&second_response.metadata_location)
        .await;
}

/// #360, three attempts: the second takeover's fence lands before the first
/// takeover's. The first takeover then loses its fence to a write that kept
/// the table state, but a later takeover owns K, so it must not fence again:
/// that would shut out the key's owner and let a superseded attempt commit.
#[tokio::test]
async fn test_superseded_stale_takeover_does_not_fence_again_after_losing_the_key() {
    let fixture = TakeoverRaceFixture::new(RaceMode::NewerTakeoverFencesFirst).await;
    let (original, first, second) = fixture.start_chain().await;
    let first_result = join("first takeover", first).await;
    assert!(
        matches!(first_result, Err(CommitError::RetryAfter { .. })),
        "the superseded first takeover must give up without fencing again, got {first_result:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![
            state_preserving_fence(FenceWriteResult::Applied),
            state_preserving_fence(FenceWriteResult::Rejected),
        ],
        "only the second takeover's fence may land"
    );

    fixture.backend.latches.second_takeover_released.open();
    let second_response = join("second takeover", second)
        .await
        .expect("the second takeover should commit against its fence");
    assert_eq!(
        fixture.backend.takeover_locations().last(),
        Some(&second_response.metadata_location)
    );
    fixture.backend.latches.original_released.open();
    let original_result = join("original attempt", original).await;
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the fenced-out original attempt must not cache a verdict, got {original_result:?}"
    );
    fixture
        .assert_committed_at(&second_response.metadata_location)
        .await;
}

/// The second takeover can follow the first takeover's link back to A.
#[tokio::test]
async fn second_takeover_recovers_original_that_lands_mid_chain() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsMidChain).await;
    let (original, first, second) = fixture.start_chain().await;
    let second_result = join("second takeover", second).await.unwrap();
    assert_eq!(
        second_result.metadata_location,
        fixture.original_metadata_location
    );
    assert_eq!(fixture.marker().await.status, IdempotencyStatus::Committed);

    fixture.backend.latches.original_released.open();
    let original_response = join("original attempt", original)
        .await
        .expect("the original attempt should record its landed commit");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    fixture.backend.latches.superseded_released.open();
    let first_response = join("first takeover", first)
        .await
        .expect("the first takeover should reconcile the landed original commit");
    assert_eq!(
        first_response.metadata_location,
        fixture.original_metadata_location
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![
            state_preserving_fence(FenceWriteResult::Rejected),
            state_preserving_fence(FenceWriteResult::Rejected),
        ],
        "both takeovers' fences should lose to the landed commit"
    );
    fixture
        .assert_committed_at(&fixture.original_metadata_location)
        .await;
}

impl TakeoverRaceFixture {
    fn object_versions(&self) -> HashMap<String, String> {
        let storage = &self.backend.inner;
        storage
            .paths()
            .into_iter()
            .map(|path| {
                let version = storage.version(&path).unwrap();
                (path, version)
            })
            .collect()
    }

    fn permit_path(&self, marker: &IdempotencyMarker) -> String {
        format!(
            "tenant={}/workspace={}/_catalog/iceberg_idempotency/{}/publication/v1/{}.permit",
            self.tenant, self.workspace, self.table_uuid, marker.event_id
        )
    }

    async fn assert_unresolved_on_restart(&self) {
        let (marker, _) = self.marker_with_version().await;
        assert!(marker.is_stale(chrono::Duration::minutes(10)));
        let before = self.object_versions();
        for _ in 0..2 {
            self.backend.inner.clear_operations();
            // replay() constructs a new CommitService on every call.
            assert!(matches!(
                self.replay().await,
                Err(CommitError::RetryAfter { seconds: 600 })
            ));
            assert_eq!(self.object_versions(), before);
            assert!(
                !self
                    .backend
                    .inner
                    .operations()
                    .iter()
                    .any(|op| matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
            );
        }
    }
}

#[tokio::test]
async fn stale_deterministic_reclaim_after_legacy_cleanup_and_pruning_is_ambiguous() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "K published",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    end_attempt("crash after pointer CAS", original).await;
    let claimed = fixture.marker().await;
    fixture.commit_unrelated().await;
    fixture.remove_marker().await;
    *fixture.backend.trim_next_log.lock().unwrap() = Some(0);
    let head = join(
        "pruning successor",
        fixture.spawn_commit("other", &Uuid::now_v7().to_string(), 909),
    )
    .await
    .unwrap();
    let current: TableMetadata = serde_json::from_slice(
        &fixture
            .backend
            .inner
            .get(&head.metadata_location)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(current.metadata_log.len(), 1);
    assert!(
        !current
            .metadata_log
            .iter()
            .any(|entry| entry.metadata_file == claimed.metadata_location)
    );
    assert_eq!(
        current
            .snapshots
            .iter()
            .filter(|s| s.snapshot_id == TAKEOVER_RACE_SNAPSHOT_ID)
            .count(),
        1
    );

    // Crash just after a new create-only claim for K on the later base.
    let reclaim = IdempotencyMarker::new_in_progress(
        fixture.idempotency_key.clone(),
        fixture.table_uuid,
        claimed.request_hash,
        head.metadata_location,
        format!(
            "{}/metadata/4-{}.metadata.json",
            current.location, fixture.key_hash
        ),
    );
    assert!(matches!(
        IdempotencyStoreImpl::new(Arc::clone(&fixture.storage))
            .claim(&reclaim)
            .await
            .unwrap(),
        ClaimResult::Success { .. }
    ));
    fixture.assert_unresolved_on_restart().await;
    assert_eq!(fixture.pointer().await.current_snapshot_id, Some(909));

    // Also exercise the current claim path, stopping before the metadata PUT.
    fixture.remove_marker().await;
    fixture
        .backend
        .inner
        .inject_failure(&reclaim.metadata_location);
    assert!(matches!(
        fixture.replay().await,
        Err(CommitError::Iceberg(
            arco_iceberg::error::IcebergError::Internal { .. }
        ))
    ));
    fixture.backend.inner.clear_failures();
    let fresh = fixture.marker().await;
    assert_ne!(fresh.event_id, reclaim.event_id);
    assert_eq!(fresh.metadata_location, reclaim.metadata_location);
    assert!(
        fixture
            .backend
            .inner
            .version(&fixture.permit_path(&fresh))
            .is_some()
    );
    fixture.assert_unresolved_on_restart().await;
    fixture.commit_unrelated().await;
    fixture.assert_unresolved_on_restart().await;
}

#[tokio::test]
async fn stale_claim_after_same_uuid_pointer_restore_is_ambiguous() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let base = fixture.pointer().await;
    assert_eq!(base.version, 1);
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "K published",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    end_attempt("crash before committed receipt", original).await;
    let store = PointerStoreImpl::new(Arc::clone(&fixture.storage));
    let (published, version) = store.load(&fixture.table_uuid).await.unwrap().unwrap();
    assert_eq!(
        published.current_metadata_location,
        fixture.marker().await.metadata_location
    );
    assert!(matches!(
        store
            .compare_and_swap(&fixture.table_uuid, &version, &base)
            .await
            .unwrap(),
        arco_iceberg::pointer::CasResult::Success { .. }
    ));
    assert_eq!(fixture.pointer().await, base);
    fixture.assert_unresolved_on_restart().await;
    let (_, version) = store.load(&fixture.table_uuid).await.unwrap().unwrap();
    assert!(matches!(
        store
            .compare_and_swap(&fixture.table_uuid, &version, &published)
            .await
            .unwrap(),
        arco_iceberg::pointer::CasResult::Success { .. }
    ));
    // Legacy v1 claims have no permit. Exact evidence still recovers them.
    fixture
        .backend
        .inner
        .delete(&fixture.permit_path(&fixture.marker().await))
        .await
        .unwrap();
    let replay = fixture.replay().await.unwrap();
    assert_eq!(
        replay.metadata_location,
        published.current_metadata_location
    );
    assert_eq!(replay.metadata, fixture.stored_original_metadata().await);
}

#[tokio::test]
async fn stale_append_replays_only_with_exact_retained_history() {
    for retained in [false, true] {
        let fixture = TakeoverRaceFixture::new(RaceMode::OriginalAppendBeforeTrim).await;
        let append = |id| fixture.spawn_commit("other", &Uuid::now_v7().to_string(), id);
        join("snapshot 1", append(1)).await.unwrap();
        let original = fixture.spawn_commit(ORIGINAL_CLIENT, &fixture.idempotency_key, 2);
        within(
            "snapshot 2 published",
            fixture.backend.latches.original_committed.wait(),
        )
        .await;
        end_attempt("crash after pointer CAS", original).await;
        let claimed = fixture.marker().await;
        let original = fixture.stored_original_metadata().await;
        let third = join("snapshot 3", append(3)).await.unwrap();
        if !retained {
            *fixture.backend.trim_next_log.lock().unwrap() = Some(0);
        }
        let fourth = join("snapshot 4", append(4)).await.unwrap();
        let before = fixture.object_versions();
        for _ in 0..2 {
            let retry = join(
                "fresh retry",
                fixture.spawn_commit("retry", &fixture.idempotency_key, 2),
            )
            .await;
            if retained {
                let response = retry.expect("replay snapshot 2");
                assert_eq!(response.metadata_location, claimed.metadata_location);
                assert_eq!(response.metadata, original);
                let marker = fixture.marker().await;
                assert_eq!(marker.status, IdempotencyStatus::Committed);
                assert_eq!(marker.event_id, claimed.event_id);
                let receipt = fixture.committed_receipt(&claimed.metadata_location).await;
                assert_eq!(receipt.event_id, claimed.event_id);
                assert_eq!(receipt.snapshot_id, Some(2));
                assert_eq!(
                    receipt.previous_metadata_location.as_ref(),
                    Some(&claimed.base_metadata_location)
                );
            } else {
                assert!(matches!(
                    retry,
                    Err(CommitError::RetryAfter { seconds: 600 })
                ));
                assert_eq!(fixture.object_versions(), before);
            }
            let pointer = fixture.pointer().await;
            assert_eq!(pointer.current_metadata_location, fourth.metadata_location);
            assert_eq!(
                pointer.previous_metadata_location.as_ref(),
                Some(&third.metadata_location)
            );
            assert_eq!(pointer.refs["main"].snapshot_id, 4);
            let head: TableMetadata = serde_json::from_slice(
                &fixture
                    .backend
                    .inner
                    .get(&pointer.current_metadata_location)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(head.current_snapshot_id, Some(4));
            assert_eq!(head.refs["main"].snapshot_id, 4);
            assert_eq!(
                head.snapshots.iter().filter(|s| s.snapshot_id == 2).count(),
                1
            );
            assert_eq!(fixture.stored_original_metadata().await, original);
        }
    }
}

#[tokio::test]
async fn restart_after_takeover_dies_before_fence_never_reapplies_an_earlier_attempt() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsBeforeRestart).await;
    let (original, takeover) = fixture.start_race().await;
    within(
        "original published after takeover",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    end_attempt("original before recording", original).await;
    end_attempt("takeover before fence", takeover).await;
    assert_ne!(
        fixture.marker().await.metadata_location,
        fixture.original_metadata_location
    );
    fixture.commit_unrelated().await;
    *fixture.backend.trim_next_log.lock().unwrap() = Some(0);
    let head = fixture.commit_unrelated().await;
    fixture.assert_unresolved_on_restart().await;

    // An older binary could have replaced the claim again *after* the trim.
    // Its own base is unchanged, but it already includes the original append.
    let (mut legacy, version) = fixture.marker_with_version().await;
    legacy.event_id = ulid::Ulid::new();
    legacy.base_metadata_location = head.metadata_location;
    legacy.metadata_location = format!(
        "{}/metadata/4-{}-{}.metadata.json",
        head.metadata["location"].as_str().unwrap(),
        fixture.key_hash,
        legacy.event_id
    );
    assert!(matches!(
        IdempotencyStoreImpl::new(Arc::clone(&fixture.storage))
            .finalize(&legacy, &version)
            .await
            .unwrap(),
        FinalizeResult::Success { .. }
    ));
    fixture.assert_unresolved_on_restart().await;
    assert!(fixture.backend.fence_attempts().is_empty());
}

#[tokio::test]
async fn lost_fence_with_a_gap_neither_refences_nor_caches_a_conflict() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsBeforeRestart).await;
    let (original, takeover) = fixture.start_race().await;
    within(
        "original published after takeover",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    end_attempt("original before recording", original).await;
    fixture.commit_unrelated().await;
    // Even a retained base is insufficient when the actual successor is missing.
    *fixture.backend.trim_next_log.lock().unwrap() = Some(1);
    fixture.commit_unrelated().await;
    let before = fixture.object_versions();
    fixture.backend.latches.superseded_released.open();
    assert!(matches!(
        join("lost fence", takeover).await,
        Err(CommitError::RetryAfter { .. })
    ));
    assert_eq!(fixture.object_versions(), before);
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)]
    );
    fixture.assert_unresolved_on_restart().await;
}

#[tokio::test]
async fn lost_fence_uses_transaction_visibility_for_the_log_check() {
    use arco_iceberg::pointer::PendingPointerUpdate;
    use arco_iceberg::transactions::TransactionRecord;

    for committed in [false, true] {
        let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsBeforeRestart).await;
        let (original, takeover) = fixture.start_race().await;
        within(
            "original published",
            fixture.backend.latches.original_committed.wait(),
        )
        .await;
        end_attempt("original before recording", original).await;
        let covered = fixture.commit_unrelated().await;
        let pointer = fixture.pointer().await;

        // Only the pending head has pruned the original. The raw current log
        // still proves it landed until the transaction record commits.
        let tx_id = Uuid::now_v7().to_string();
        let mut tx = TransactionRecord::new_preparing(tx_id.clone(), "tx-hash".into());
        if committed {
            tx = tx.commit();
        }
        let mut head: TableMetadata = serde_json::from_value(covered.metadata).unwrap();
        head.metadata_log = vec![arco_iceberg::types::MetadataLogEntry {
            extra: serde_json::Map::new(),
            metadata_file: covered.metadata_location,
            timestamp_ms: head.last_updated_ms,
        }];
        head.last_sequence_number += 1;
        let location = format!("{}/metadata/{tx_id}.metadata.json", head.location);
        fixture
            .backend
            .inner
            .put(
                &location,
                Bytes::from(serde_json::to_vec(&head).unwrap()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let pending = pointer.with_pending(PendingPointerUpdate {
            tx_id: tx_id.clone(),
            metadata_location: location,
            snapshot_id: head.current_snapshot_id,
            last_sequence_number: head.last_sequence_number,
            prepared_at: chrono::Utc::now(),
        });
        let tx_path = TransactionRecord::storage_path(&tx_id);
        fixture
            .storage
            .put(
                &tx_path,
                Bytes::from(serde_json::to_vec(&tx).unwrap()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        // Seed the prepare outside the backend's single-table fence gates.
        let pointer_path = format!(
            "tenant={}/workspace={}/{}",
            fixture.tenant, fixture.workspace, fixture.backend.setup.pointer_path
        );
        fixture
            .backend
            .inner
            .put(
                &pointer_path,
                Bytes::from(serde_json::to_vec(&pending).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        let before = fixture.object_versions();
        fixture.backend.latches.superseded_released.open();
        let result = join("lost fence", takeover).await;
        if committed {
            assert!(matches!(result, Err(CommitError::RetryAfter { .. })));
            assert_eq!(fixture.object_versions(), before);
            fixture.assert_unresolved_on_restart().await;
        } else {
            assert_eq!(
                result.unwrap().metadata_location,
                fixture.original_metadata_location
            );
            assert_eq!(fixture.marker().await.status, IdempotencyStatus::Committed);
        }
        assert_eq!(fixture.pointer().await, pending);
        assert_eq!(
            fixture.storage.get(&tx_path).await.unwrap(),
            serde_json::to_vec(&tx).unwrap()
        );
    }
}

// #526: simulate legacy marker removal after the original landed. This
// deliberately creates a later same-key publication without relying on the
// stale retry to duplicate a commit. Exercise current, covered and still
// unrecorded later attempts separately when the old fence loses.
#[tokio::test]
async fn test_superseded_takeover_leaves_the_key_to_a_later_commit_under_it() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsBeforeRestart).await;
    let (original, first) = fixture.start_race().await;
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    fixture.remove_marker().await;
    let second_response = join("later writer", fixture.spawn_attempt("later-writer"))
        .await
        .expect("the later writer should commit its own attempt");
    assert!(
        second_response
            .metadata_location
            .contains(&format!("/metadata/2-{}.metadata.json", fixture.key_hash)),
        "the later writer should commit on top of the original commit, got {}",
        second_response.metadata_location
    );
    let (_, recorded_version) = fixture.marker_with_version().await;

    fixture.backend.latches.superseded_released.open();
    let first_result = join("first takeover", first).await;
    assert!(
        matches!(first_result, Err(CommitError::RetryAfter { .. })),
        "the first takeover must leave K to the later commit under K, got {first_result:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)],
        "the first takeover's late fence loses"
    );
    let (_, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, recorded_version,
        "the first takeover must leave K's marker alone"
    );
    fixture
        .assert_committed_at(&second_response.metadata_location)
        .await;
    end_attempt("original attempt", original).await;
}

#[tokio::test]
async fn test_superseded_takeover_leaves_the_key_to_a_covered_later_commit_under_it() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsBeforeRestart).await;
    let (original, first) = fixture.start_race().await;
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    fixture.remove_marker().await;
    let second_response = join("later writer", fixture.spawn_attempt("later-writer"))
        .await
        .expect("the later writer should commit its own attempt");
    let unrelated = fixture.commit_unrelated().await;
    let covering: TableMetadata = serde_json::from_value(unrelated.metadata.clone())
        .expect("decode the unrelated commit's metadata");
    assert_eq!(
        covering
            .metadata_log
            .iter()
            .map(|entry| entry.metadata_file.as_str())
            .collect::<Vec<_>>(),
        vec![
            fixture.base_metadata_location.as_str(),
            fixture.original_metadata_location.as_str(),
            second_response.metadata_location.as_str(),
        ],
        "the unrelated commit should cover the later writer's commit on the original one"
    );
    let (_, recorded_version) = fixture.marker_with_version().await;

    fixture.backend.latches.superseded_released.open();
    let first_result = join("first takeover", first).await;
    assert!(
        matches!(first_result, Err(CommitError::RetryAfter { .. })),
        "the first takeover must leave K to the later commit under K that the metadata log \
         lists, got {first_result:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)],
        "the first takeover's late fence loses"
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, recorded_version,
        "the first takeover must leave K's marker alone"
    );
    assert_eq!(
        marker.response_metadata_location.as_deref(),
        Some(second_response.metadata_location.as_str())
    );
    let replay = fixture
        .replay()
        .await
        .expect("a replay must return the later writer's commit");
    assert_eq!(replay.metadata_location, second_response.metadata_location);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated.metadata_location
    );
    end_attempt("original attempt", original).await;
}

#[tokio::test]
async fn test_superseded_takeover_leaves_the_key_to_a_later_attempt_that_has_not_recorded_it() {
    let fixture = TakeoverRaceFixture::new(RaceMode::LaterTakeoverRecordHeld).await;
    let (original, first) = fixture.start_race().await;
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    fixture.remove_marker().await;
    let second = fixture.spawn_attempt("later-writer");
    within(
        "later writer should commit and reach its record of that commit",
        fixture.backend.latches.record_entered.wait(),
    )
    .await;
    let second_location = fixture.pointer().await.current_metadata_location;
    assert!(
        second_location.contains(&format!("/metadata/2-{}.metadata.json", fixture.key_hash)),
        "the later writer should commit on top of the original commit, got {second_location}"
    );
    let (owner, owner_version) = fixture.marker_with_version().await;
    assert_eq!(owner.status, IdempotencyStatus::InProgress);
    assert_eq!(
        owner.metadata_location, second_location,
        "K's marker must be the later writer's"
    );
    let unrelated = fixture.commit_unrelated().await;

    fixture.backend.latches.superseded_released.open();
    let first_result = join("first takeover", first).await;
    assert!(
        matches!(first_result, Err(CommitError::RetryAfter { .. })),
        "the first takeover must leave K to the later attempt under K that the metadata log \
         lists, got {first_result:?}"
    );
    let (_, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, owner_version,
        "the first takeover must leave the later writer's marker alone"
    );

    fixture.backend.latches.record_released.open();
    let second_response = join("later writer", second)
        .await
        .expect("the later writer should record its own commit");
    assert_eq!(second_response.metadata_location, second_location);
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)],
        "the first takeover's late fence loses"
    );
    let marker = fixture.marker().await;
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(
        marker.response_metadata_location.as_deref(),
        Some(second_location.as_str())
    );
    assert_eq!(marker.event_id, owner.event_id);
    let replay = fixture
        .replay()
        .await
        .expect("a replay must return the later writer's commit");
    assert_eq!(replay.metadata_location, second_location);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated.metadata_location
    );
    end_attempt("original attempt", original).await;
}

/// #526: the second takeover dies at its fence. The first no longer owns
/// the marker, but still holds the original location and can prove it landed.
#[tokio::test]
async fn test_superseded_takeover_records_a_covered_commit_after_a_later_takeover_dies() {
    let fixture = TakeoverRaceFixture::new(RaceMode::LaterTakeoverDiesAtFence).await;
    let (original, first) = fixture.start_race().await;
    within(
        "first takeover should reach its fence",
        fixture.backend.latches.takeover_pointer_entered.wait(),
    )
    .await;
    let second = fixture.spawn_attempt("second-takeover-writer");
    within(
        "second takeover should take K over and reach its fence",
        fixture.backend.latches.second_fence_entered.wait(),
    )
    .await;
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    let unrelated = fixture.commit_unrelated().await;
    let owner = fixture.marker().await;
    assert_eq!(owner.status, IdempotencyStatus::InProgress);
    assert_eq!(
        fixture.backend.takeover_locations().last(),
        Some(&owner.metadata_location),
        "K's marker must be the second takeover's"
    );
    end_attempt("second takeover", second).await;

    fixture.backend.latches.superseded_released.open();
    let first_response = join("first takeover", first).await.expect(
        "the first takeover should record the covered original commit \
         although a later takeover owns K",
    );
    assert_eq!(
        first_response.metadata_location,
        fixture.original_metadata_location
    );
    assert_eq!(
        first_response.metadata,
        fixture.stored_original_metadata().await
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected)],
        "only the first takeover's fence may run, and it loses"
    );
    let marker = fixture.marker().await;
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(
        marker.response_metadata_location.as_deref(),
        Some(fixture.original_metadata_location.as_str())
    );
    assert_eq!(
        marker.metadata_location, fixture.original_metadata_location,
        "K must record the original attempt"
    );
    let receipt = fixture
        .committed_receipt(&fixture.original_metadata_location)
        .await;
    assert_eq!(receipt.event_id, marker.event_id);
    assert_eq!(
        receipt.previous_metadata_location.as_deref(),
        Some(fixture.base_metadata_location.as_str())
    );
    assert_eq!(receipt.snapshot_id, Some(TAKEOVER_RACE_SNAPSHOT_ID));
    let replay = fixture
        .replay()
        .await
        .expect("a replay must return the original commit");
    assert_eq!(replay.metadata_location, fixture.original_metadata_location);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated.metadata_location
    );
    let mut expected_files = vec![
        fixture.base_metadata_location.clone(),
        fixture.original_metadata_location.clone(),
        unrelated.metadata_location.clone(),
    ];
    expected_files.sort();
    assert_eq!(
        fixture.metadata_files(),
        expected_files,
        "no takeover may write a metadata file of its own"
    );
    end_attempt("original attempt", original).await;
}

/// #360: the takeover loaded the pointer before an unrelated commit that the
/// original attempt then built on, so the original attempt holds a newer
/// pointer version than the one the takeover first fences. That fence loses to
/// the unrelated commit. Before the takeover caches the conflict it must land
/// a fence on the pointer it reloads; otherwise the original attempt can still
/// land under K while K replays the cached 409.
#[tokio::test]
async fn test_stale_takeover_fences_reloaded_pointer_before_caching_conflict() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalHoldsNewerVersion).await;
    let takeover = fixture.spawn_attempt("takeover-writer");
    within(
        "takeover attempt should load the pointer and hold",
        fixture.backend.latches.takeover_load_held.wait(),
    )
    .await;
    let unrelated_key = Uuid::now_v7().to_string();
    let unrelated_response = join(
        "unrelated writer",
        fixture.spawn_commit(
            "unrelated-writer",
            &unrelated_key,
            UNRELATED_WRITER_SNAPSHOT_ID,
        ),
    )
    .await
    .expect("unrelated writer should commit");
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "original attempt should claim the marker",
        fixture.backend.latches.claimed.wait(),
    )
    .await;
    fixture.backend.latches.takeover_load_released.open();
    let takeover_result = join("takeover attempt", takeover).await;
    assert!(
        matches!(
            takeover_result,
            Err(CommitError::Iceberg(
                arco_iceberg::error::IcebergError::Conflict { .. }
            ))
        ),
        "the takeover must keep the commit conflict, got {takeover_result:?}"
    );

    fixture.backend.latches.original_cas_released.open();
    within(
        "original attempt's permit CAS should run",
        fixture.backend.latches.original_attempted.wait(),
    )
    .await;
    let landed = fixture.pointer().await.current_metadata_location;
    let cached = fixture.marker().await;
    assert_ne!(
        landed, fixture.original_metadata_location,
        "K's request landed while K's marker holds {:?} {:?}: \
         replays would return the cached 409 for a live commit",
        cached.status, cached.error_http_status
    );
    assert_eq!(landed, unrelated_response.metadata_location);

    fixture.backend.latches.original_released.open();
    let original_result = join("original attempt", original).await;
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the fenced-out original attempt must not cache a verdict, got {original_result:?}"
    );
    let marker = fixture.marker().await;
    assert_eq!(marker.status, IdempotencyStatus::Failed);
    assert_eq!(
        marker.error_http_status,
        Some(StatusCode::CONFLICT.as_u16())
    );
    let replay = fixture.replay().await;
    assert!(
        matches!(replay, Err(CommitError::CachedFailure { status: 409, .. })),
        "a replay must return the cached conflict, got {replay:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![
            state_preserving_fence(FenceWriteResult::Rejected),
            state_preserving_fence(FenceWriteResult::Applied),
        ],
        "the fence at the version the takeover loaded loses to the unrelated commit, \
         and the fence of the pointer it reloads lands before it caches the conflict"
    );
    assert_eq!(
        fixture.takeover_metadata_files(),
        Vec::<String>::new(),
        "the takeover must settle before it writes its own metadata file"
    );
}

/// #360: a takeover that keeps losing its fence to writes that keep the table
/// state, while it still owns K, gives up after three fences. It holds no
/// fenced version, so it cannot commit, and it must not cache a verdict: the
/// attempt whose write won may still land under K.
#[tokio::test]
async fn test_stale_takeover_caches_no_verdict_after_losing_every_fence() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OwnerKeepsLosingFences).await;
    let (original, takeover) = fixture.start_race().await;
    let takeover_result = join("takeover attempt", takeover).await;
    assert!(
        matches!(takeover_result, Err(CommitError::RetryAfter { .. })),
        "the takeover must give up without a verdict, got {takeover_result:?}"
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Rejected); 3],
        "the takeover must stop after three lost fences"
    );
    let marker = fixture.marker().await;
    assert_eq!(
        marker.status,
        IdempotencyStatus::InProgress,
        "K must stay open, with no cached verdict"
    );
    assert_eq!(
        fixture.backend.takeover_locations(),
        vec![marker.metadata_location],
        "K's marker must still be the takeover's"
    );

    fixture.backend.latches.original_released.open();
    let original_result = join("original attempt", original).await;
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the superseded original attempt must not cache a verdict, got {original_result:?}"
    );
    assert_eq!(fixture.marker().await.status, IdempotencyStatus::InProgress);
    assert!(
        fixture
            .pointer()
            .await
            .current_metadata_location
            .ends_with("/metadata/00000.metadata.json"),
        "no attempt may commit"
    );
    assert_eq!(fixture.takeover_metadata_files(), Vec::<String>::new());
}

/// #360: an attempt whose pointer CAS landed records `Committed` only for its
/// own request. When K's marker has since been removed and a different
/// request has claimed and settled K (idempotency GC removes markers after
/// their grace period), the attempt must leave that marker alone.
#[tokio::test]
async fn test_landed_attempt_leaves_another_requests_marker_alone() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OtherRequestReclaimsKey).await;
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "original attempt should reach its pointer CAS",
        fixture.backend.latches.original_cas_entered.wait(),
    )
    .await;
    let claimed = fixture.marker().await;
    let (expected, expected_version) = fixture.reclaim_key_for_another_request(&claimed).await;

    fixture.backend.latches.original_cas_released.open();
    let original_result = join("original attempt", original).await;
    assert!(
        matches!(original_result, Err(CommitError::RetryAfter { .. })),
        "the original attempt must not record its commit over another request's marker, \
         got {original_result:?}"
    );
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        fixture.original_metadata_location,
        "the original attempt's commit should have landed"
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, expected_version,
        "the other request's marker must be left alone"
    );
    assert_eq!(marker.request_hash, expected.request_hash);
    assert_eq!(marker.status, IdempotencyStatus::Failed);
}

/// #360: an attempt whose own pointer CAS landed replaces a conflict cached
/// for its own request with its commit. A takeover caches a conflict only
/// after its own fence has landed, which shuts out the attempt it superseded,
/// so this takes a chain of takeovers; the test caches the conflict itself
/// while the original attempt is held at its pointer CAS.
#[tokio::test]
async fn test_landed_attempt_replaces_a_conflict_cached_for_its_request() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OtherRequestReclaimsKey).await;
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "original attempt should reach its pointer CAS",
        fixture.backend.latches.original_cas_entered.wait(),
    )
    .await;
    let (claimed, claimed_version) = fixture.marker_with_version().await;
    // The conflict a takeover of K caches: K's request, under the takeover's
    // own attempt.
    let mut takeover = IdempotencyMarker::new_in_progress(
        fixture.idempotency_key.clone(),
        fixture.table_uuid,
        claimed.request_hash.clone(),
        claimed.base_metadata_location.clone(),
        String::new(),
    );
    takeover.metadata_location = format!(
        "{}{}.metadata.json",
        fixture.takeover_metadata_location_prefix, takeover.event_id
    );
    let cached = takeover.finalize_failed(
        StatusCode::CONFLICT.as_u16(),
        arco_iceberg::error::IcebergErrorResponse::from(
            &arco_iceberg::error::IcebergError::commit_conflict(
                "Table pointer was updated by another writer",
            ),
        ),
    );
    assert!(
        matches!(
            IdempotencyStoreImpl::new(Arc::clone(&fixture.storage))
                .finalize(&cached, &claimed_version)
                .await
                .expect("cache a conflict for K's request"),
            FinalizeResult::Success { .. }
        ),
        "the cached conflict should replace the original attempt's marker"
    );

    fixture.backend.latches.original_cas_released.open();
    let original_response = join("original attempt", original)
        .await
        .expect("the original attempt should replace the cached conflict with its commit");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_committed_at(&fixture.original_metadata_location)
        .await;
    assert_eq!(
        fixture.marker().await.event_id,
        claimed.event_id,
        "K must record the original attempt"
    );
}

// Covered commits (#526).
//
// The original attempt's commit lands and newer commits cover it before a
// retry with K settles the key. The pointer then names a newer location, but
// the metadata log of the metadata file it names lists the original one.

/// The race request, guarded by a requirement that holds only while `main`
/// has no snapshot: it holds at the base commit, where the original attempt
/// validates it, and not once any commit has set `main`.
fn guarded_race_request() -> CommitTableRequest {
    let mut request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    request
        .requirements
        .push(UpdateRequirement::AssertRefSnapshotId {
            ref_name: "main".to_string(),
            snapshot_id: None,
        });
    request
}

/// Ends an attempt the backend holds, as if its process died there.
async fn end_attempt(what: &str, attempt: JoinHandle<CommitOutcome>) {
    attempt.abort();
    let ended = within(what, attempt).await;
    assert!(
        ended
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "{what} should still be held when it ends, got {ended:?}"
    );
}

impl TakeoverRaceFixture {
    /// Asserts that K records the original attempt's commit, which `claimed`
    /// describes, and that no attempt fenced the pointer, took K over or
    /// wrote a metadata file of its own. The pointer names the `covering`
    /// commit on top of the original one, or the original commit when there
    /// is none. A replay of `request` then returns the original commit.
    async fn assert_records_original(
        &self,
        request: &CommitTableRequest,
        claimed: &IdempotencyMarker,
        covering: Option<&CommitTableResponse>,
    ) {
        assert_eq!(
            self.backend.fence_attempts(),
            Vec::<FenceAttempt>::new(),
            "no attempt may fence the pointer"
        );
        assert_eq!(
            self.backend.takeover_locations(),
            Vec::<String>::new(),
            "no attempt may take K's marker over"
        );
        let mut expected_files = vec![
            self.base_metadata_location.clone(),
            self.original_metadata_location.clone(),
        ];
        expected_files.extend(covering.map(|commit| commit.metadata_location.clone()));
        expected_files.sort();
        assert_eq!(
            self.metadata_files(),
            expected_files,
            "no attempt may write a metadata file of its own"
        );
        assert_eq!(
            self.pointer().await.current_metadata_location,
            covering.map_or(self.original_metadata_location.as_str(), |commit| {
                commit.metadata_location.as_str()
            })
        );
        let marker = self.marker().await;
        assert_eq!(marker.status, IdempotencyStatus::Committed);
        assert_eq!(
            marker.response_metadata_location.as_deref(),
            Some(self.original_metadata_location.as_str())
        );
        assert_eq!(
            marker.event_id, claimed.event_id,
            "K must record the original attempt"
        );
        let receipt = self
            .committed_receipt(&self.original_metadata_location)
            .await;
        assert_eq!(receipt.event_id, claimed.event_id);
        assert_eq!(
            receipt.previous_metadata_location.as_deref(),
            Some(self.base_metadata_location.as_str()),
            "the receipt must link the original commit to the commit it built on"
        );
        assert_eq!(receipt.snapshot_id, Some(TAKEOVER_RACE_SNAPSHOT_ID));
        let replay = join(
            "replay of the idempotency key",
            self.spawn_request("replay", &self.idempotency_key, request.clone()),
        )
        .await
        .expect("a replay must return the original commit");
        assert_eq!(replay.metadata_location, self.original_metadata_location);
    }
}

/// The original attempt's commit lands and the attempt dies before it records
/// it, and no commit lands on top, so the pointer still names the original
/// commit when a retry with K finds the original attempt's marker. With
/// `fresh_claim`, the retry finds the marker within the in-progress timeout.
/// The retry must record the original commit for K and return it, without
/// taking the marker over, fencing the pointer or applying the request again.
async fn assert_retry_records_original_commit_on_the_pointer(fresh_claim: bool) {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let original =
        fixture.spawn_request(ORIGINAL_CLIENT, &fixture.idempotency_key, request.clone());
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    let claimed = if fresh_claim {
        fixture.refresh_claim().await
    } else {
        fixture.marker().await
    };

    let response = join(
        "retry",
        fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone()),
    )
    .await
    .expect("the retry should return the original commit");
    assert_eq!(
        response.metadata_location, fixture.original_metadata_location,
        "the retry must return the original commit instead of applying the request again"
    );
    assert_eq!(response.metadata, fixture.stored_original_metadata().await);
    fixture
        .assert_records_original(&request, &claimed, None)
        .await;
    end_attempt("original attempt", original).await;
}

/// #526: the most common crash and retry. The original attempt's commit lands
/// and the attempt dies before it records it, and a retry with K finds the
/// original attempt's marker stale while the pointer still names the original
/// commit.
#[tokio::test]
async fn test_retry_records_original_commit_still_on_the_pointer() {
    assert_retry_records_original_commit_on_the_pointer(false).await;
}

/// #526: as above, but the retry arrives within the in-progress timeout, as a
/// client that retries within seconds does. The retry checks the pointer
/// before it checks whether the marker is stale, so it records the commit
/// instead of answering 503.
#[tokio::test]
async fn test_retry_records_original_commit_on_the_pointer_before_the_marker_is_stale() {
    assert_retry_records_original_commit_on_the_pointer(true).await;
}

/// #526: the original attempt's commit lands and the attempt dies before it
/// records it, an unrelated commit lands on top, and only then does a retry
/// with K find the original attempt's marker stale. The pointer names the
/// unrelated commit, but the metadata log of its metadata file lists the
/// original location. The retry must record the original commit for K and
/// return it, without taking the marker over or applying the request again.
#[tokio::test]
async fn test_retry_records_original_commit_covered_by_a_later_commit() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let (original, unrelated) = fixture.cover_original_commit(&request).await;
    let (claimed, claim_version) = fixture.marker_with_version().await;
    assert_eq!(claimed.status, IdempotencyStatus::InProgress);
    let gc = IdempotencyGarbageCollector::with_config(
        Arc::clone(&fixture.storage),
        Arc::new(PointerStoreImpl::new(Arc::clone(&fixture.storage))),
        IdempotencyGcConfig {
            grace_period: chrono::Duration::zero(),
            ..IdempotencyGcConfig::default()
        },
    );
    assert!(gc.is_eligible_for_gc(&claimed, chrono::Utc::now()));
    assert_eq!(
        gc.clean_table(&fixture.table_uuid).await.unwrap().deleted,
        0
    );
    let (retained, version_after_gc) = fixture.marker_with_version().await;
    assert_eq!(version_after_gc, claim_version);
    assert_eq!(retained.status, IdempotencyStatus::InProgress);
    assert_eq!(retained.event_id, claimed.event_id);
    let reads_before = fixture.metadata_reads(&unrelated.metadata_location);

    let response = join(
        "retry",
        fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone()),
    )
    .await
    .expect("the retry should return the covered original commit");
    assert_eq!(
        response.metadata_location, fixture.original_metadata_location,
        "the retry must return the original commit instead of applying the request again"
    );
    assert_eq!(
        fixture.metadata_reads(&unrelated.metadata_location) - reads_before,
        1,
        "the retry must read the metadata file the pointer names once: the check of its \
         metadata log reuses the base metadata the retry loaded"
    );
    assert_eq!(response.metadata, fixture.stored_original_metadata().await);
    fixture
        .assert_records_original(&request, &claimed, Some(&unrelated))
        .await;
    end_attempt("original attempt", original).await;
}

/// #526: as above, but the request carries a requirement that the original
/// commit, and the unrelated commit on top of it, no longer meet. The retry
/// must return the original commit instead of caching a 409 for a request
/// that landed.
#[tokio::test]
async fn test_retry_returns_covered_original_commit_when_requirements_no_longer_hold() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let request = guarded_race_request();
    let (original, unrelated) = fixture.cover_original_commit(&request).await;
    let claimed = fixture.marker().await;

    let response = join(
        "retry",
        fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone()),
    )
    .await
    .expect("the retry should return the covered original commit instead of caching 409");
    assert_eq!(
        response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_records_original(&request, &claimed, Some(&unrelated))
        .await;
    end_attempt("original attempt", original).await;
}

/// #526: as `test_retry_records_original_commit_covered_by_a_later_commit`,
/// but the retry arrives within the in-progress timeout. The retry checks the
/// metadata log before it checks whether the marker is stale, so it records
/// the covered commit instead of answering 503.
#[tokio::test]
async fn test_retry_records_covered_original_commit_before_the_marker_is_stale() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let (original, unrelated) = fixture.cover_original_commit(&request).await;
    let claimed = fixture.refresh_claim().await;

    let response = join(
        "retry",
        fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone()),
    )
    .await
    .expect("the retry should return the covered original commit instead of answering 503");
    assert_eq!(
        response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_records_original(&request, &claimed, Some(&unrelated))
        .await;
    end_attempt("original attempt", original).await;
}

/// #526: the retry loads the pointer while it still names the original
/// commit, and the unrelated commit lands before the retry claims K. The
/// retry must check the metadata log of the metadata file the pointer it
/// reloads names, not reuse the file it loaded first, whose log does not list
/// the original location, and record the original commit. (A retry that
/// skipped the reload would find the original commit on the pointer it
/// loaded; `test_retry_reloads_the_pointer_after_claiming_the_key` covers the
/// reload.)
#[tokio::test]
async fn test_retry_checks_the_reloaded_pointers_metadata_log() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredWhileRetryLoads).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let original =
        fixture.spawn_request(ORIGINAL_CLIENT, &fixture.idempotency_key, request.clone());
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    let claimed = fixture.marker().await;
    let retry = fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone());
    within(
        "retry should load the pointer and hold reading its base metadata",
        fixture.backend.latches.takeover_load_held.wait(),
    )
    .await;
    let unrelated = fixture.commit_unrelated().await;
    fixture.backend.latches.takeover_load_released.open();

    let response = join("retry", retry)
        .await
        .expect("the retry should return the covered original commit");
    assert_eq!(
        response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_records_original(&request, &claimed, Some(&unrelated))
        .await;
    end_attempt("original attempt", original).await;
}

/// #526: the retry loads the pointer while the original attempt is held at
/// its pointer CAS, so the pointer it loaded shows no trace of the original
/// commit, and the original commit lands before the retry claims K. The retry
/// must check the pointer it reloads after its claim and record the original
/// commit there, instead of taking K over and finding the commit only when
/// its fence loses.
#[tokio::test]
async fn test_retry_reloads_the_pointer_after_claiming_the_key() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsWhileRetryLoads).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let original =
        fixture.spawn_request(ORIGINAL_CLIENT, &fixture.idempotency_key, request.clone());
    within(
        "original attempt should reach its pointer CAS",
        fixture.backend.latches.original_cas_entered.wait(),
    )
    .await;
    let claimed = fixture.marker().await;
    let retry = fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone());
    within(
        "retry should load the pointer and hold reading its base metadata",
        fixture.backend.latches.takeover_load_held.wait(),
    )
    .await;
    fixture.backend.latches.original_cas_released.open();
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    fixture.backend.latches.takeover_load_released.open();

    let response = join("retry", retry)
        .await
        .expect("the retry should return the original commit");
    assert_eq!(
        response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_records_original(&request, &claimed, None)
        .await;
    end_attempt("original attempt", original).await;
}

#[tokio::test]
async fn writer_inside_pointer_cas_stays_unresolved_until_it_lands() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OtherRequestReclaimsKey).await;
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "inside pointer CAS",
        fixture.backend.latches.original_cas_entered.wait(),
    )
    .await;
    fixture.assert_unresolved_on_restart().await;
    fixture.backend.latches.original_cas_released.open();
    let published = join("A publishes", original).await.unwrap();
    let after = fixture.object_versions();
    let replay = fixture.replay().await.unwrap();
    assert_eq!(replay.metadata_location, published.metadata_location);
    assert_eq!(replay.metadata, published.metadata);
    assert_eq!(fixture.object_versions(), after);
}

#[tokio::test]
async fn unreadable_or_mismatched_permit_cannot_authorize_takeover() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalDiesBeforePointerCas).await;
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "before grant",
        fixture.backend.latches.original_cas_entered.wait(),
    )
    .await;
    end_attempt("A crashes", original).await;
    let path = fixture.permit_path(&fixture.marker().await);
    let backend = &fixture.backend.inner;
    let gc = IdempotencyGarbageCollector::new(
        Arc::clone(&fixture.storage),
        Arc::new(PointerStoreImpl::new(Arc::clone(&fixture.storage))),
    );
    let markers = gc.list_all_markers().await.unwrap();
    assert_eq!(markers.total_count, 1);
    assert_eq!(
        markers.parse_errors + markers.path_mismatches + markers.read_errors,
        0
    );
    backend.inject_failure(&path);
    fixture.assert_unresolved_on_restart().await;
    backend.clear_failures();
    let mut permit: serde_json::Value =
        serde_json::from_slice(&backend.get(&path).await.unwrap()).unwrap();
    permit["request_hash"] = "different".into();
    backend
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&permit).unwrap()),
            WritePrecondition::MatchesVersion(backend.version(&path).unwrap()),
        )
        .await
        .unwrap();
    fixture.assert_unresolved_on_restart().await;
}

#[tokio::test]
async fn live_second_takeover_after_crash_before_fence_on_nonempty_table() {
    for advanced in [false, true] {
        for original_wins in [false, true] {
            let fixture = TakeoverRaceFixture::new(RaceMode::TakeoverCrash).await;
            fixture.commit_unrelated().await;
            let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
            within(
                "A ready",
                fixture.backend.latches.original_cas_entered.wait(),
            )
            .await;
            let a = fixture.marker().await;
            let first = fixture.spawn_attempt("T1");
            within(
                "T1 before fence",
                fixture.backend.latches.takeover_pointer_entered.wait(),
            )
            .await;
            end_attempt("T1 before fence", first).await;
            let t1 = fixture.marker().await;
            assert_ne!(a.event_id, t1.event_id);
            assert!(t1.is_stale(chrono::Duration::minutes(10)));
            if original_wins {
                fixture.backend.latches.original_cas_released.open();
                within(
                    "A publishes",
                    fixture.backend.latches.original_committed.wait(),
                )
                .await;
            }
            end_attempt("A crashes", original).await;
            if advanced {
                join(
                    "other",
                    fixture.spawn_commit("other", &Uuid::now_v7().to_string(), 909),
                )
                .await
                .unwrap();
            }
            let before = fixture.pointer().await;
            if original_wins {
                fixture
                    .backend
                    .inner
                    .inject_failure(fixture.permit_path(&a));
                fixture.assert_unresolved_on_restart().await;
                fixture.backend.inner.clear_failures();
            }
            let replay = fixture.replay().await.unwrap();
            let owner = fixture.marker().await;
            if original_wins {
                assert_eq!(replay.metadata_location, a.metadata_location);
                assert_eq!(replay.metadata, fixture.stored_original_metadata().await);
                assert_eq!(owner.event_id, a.event_id);
                assert_eq!(fixture.pointer().await, before);
                assert_eq!(fixture.backend.takeover_locations().len(), 1);
            } else {
                assert_eq!(fixture.backend.takeover_locations().len(), 2);
                assert_ne!(owner.event_id, a.event_id);
                assert_ne!(owner.event_id, t1.event_id);
                assert_eq!(
                    fixture.pointer().await.previous_metadata_location,
                    Some(before.current_metadata_location)
                );
            }
            assert_eq!(
                fixture
                    .committed_receipt(&replay.metadata_location)
                    .await
                    .event_id,
                owner.event_id
            );
            let after = fixture.object_versions();
            assert_eq!(
                fixture.replay().await.unwrap().metadata_location,
                replay.metadata_location
            );
            assert_eq!(fixture.object_versions(), after);
            let head = fixture.pointer().await;
            let visible: TableMetadata = serde_json::from_slice(
                &fixture
                    .backend
                    .inner
                    .get(&head.current_metadata_location)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                visible
                    .snapshots
                    .iter()
                    .filter(|s| s.snapshot_id == TAKEOVER_RACE_SNAPSHOT_ID)
                    .count(),
                1
            );
        }
    }
}

/// The unrelated commit directly replaced the original attempt's base.
#[tokio::test]
async fn test_retry_takes_over_after_a_proven_unrelated_successor() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalDiesBeforePointerCas).await;
    let original = fixture.spawn_attempt(ORIGINAL_CLIENT);
    within(
        "original attempt should reach its permit CAS",
        fixture.backend.latches.original_cas_entered.wait(),
    )
    .await;
    let unrelated = fixture.commit_unrelated().await;

    let response = join("retry", fixture.spawn_attempt("retry-writer"))
        .await
        .expect("the retry should take K over and commit its own attempt");
    assert!(
        response
            .metadata_location
            .contains(&format!("/metadata/2-{}-", fixture.key_hash)),
        "the retry should publish its own attempt-unique location on the unrelated commit, \
         got {}",
        response.metadata_location
    );
    assert_eq!(
        fixture.backend.takeover_locations(),
        vec![response.metadata_location.clone()]
    );
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![state_preserving_fence(FenceWriteResult::Applied)]
    );
    let committed: TableMetadata =
        serde_json::from_value(response.metadata.clone()).expect("decode committed metadata");
    assert_eq!(
        committed
            .metadata_log
            .iter()
            .map(|entry| entry.metadata_file.as_str())
            .collect::<Vec<_>>(),
        vec![
            fixture.base_metadata_location.as_str(),
            unrelated.metadata_location.as_str(),
        ],
        "the original location must never have been on the pointer"
    );
    fixture
        .assert_committed_at(&response.metadata_location)
        .await;
    end_attempt("original attempt", original).await;
}

/// #526: the metadata log lists the original location, but the metadata file
/// there cannot be read, as after metadata GC removed it. Readable metadata is
/// part of the proof, so the retry must fail without recording a verdict. It
/// must not take K over or apply the request again either: the log shows that
/// the request landed.
#[tokio::test]
async fn test_retry_records_nothing_when_covered_original_metadata_is_unreadable() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredBeforeRetry).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let (original, unrelated) = fixture.cover_original_commit(&request).await;
    let (claimed, claimed_version) = fixture.marker_with_version().await;
    fixture
        .storage
        .delete(&fixture.backend.setup.original_metadata_path)
        .await
        .expect("remove the original attempt's metadata file");

    let result = join(
        "retry",
        fixture.spawn_request("retry-writer", &fixture.idempotency_key, request),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(CommitError::Iceberg(
                arco_iceberg::error::IcebergError::Internal { .. }
            ))
        ),
        "the retry must fail instead of applying the request again, got {result:?}"
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, claimed_version,
        "K's marker must be left as the original attempt wrote it"
    );
    assert_eq!(marker.status, IdempotencyStatus::InProgress);
    assert_eq!(marker.event_id, claimed.event_id);
    assert_eq!(fixture.backend.fence_attempts(), Vec::<FenceAttempt>::new());
    assert_eq!(fixture.backend.takeover_locations(), Vec::<String>::new());
    let mut expected_files = vec![
        fixture.base_metadata_location.clone(),
        unrelated.metadata_location.clone(),
    ];
    expected_files.sort();
    assert_eq!(fixture.metadata_files(), expected_files);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated.metadata_location
    );
    end_attempt("original attempt", original).await;
}

/// #526: the retry loads the pointer while it names the original commit, and
/// the unrelated commit lands before the retry claims K, as in
/// `test_retry_checks_the_reloaded_pointers_metadata_log`, but the metadata
/// file the reloaded pointer names cannot be read. The retry cannot tell
/// whether that file's metadata log lists the original location, so it must
/// fail without recording a verdict or taking K over.
#[tokio::test]
async fn test_retry_records_nothing_when_the_reloaded_pointers_metadata_is_unreadable() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalCoveredWhileRetryLoads).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let original =
        fixture.spawn_request(ORIGINAL_CLIENT, &fixture.idempotency_key, request.clone());
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    let (claimed, claimed_version) = fixture.marker_with_version().await;
    let retry = fixture.spawn_request("retry-writer", &fixture.idempotency_key, request);
    within(
        "retry should load the pointer and hold reading its base metadata",
        fixture.backend.latches.takeover_load_held.wait(),
    )
    .await;
    let unrelated = fixture.commit_unrelated().await;
    fixture
        .backend
        .inner
        .inject_failure(unrelated.metadata_location.clone());
    fixture.backend.latches.takeover_load_released.open();

    let result = join("retry", retry).await;
    assert!(
        matches!(
            result,
            Err(CommitError::Iceberg(
                arco_iceberg::error::IcebergError::Internal { .. }
            ))
        ),
        "the retry must fail instead of taking K over, got {result:?}"
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, claimed_version,
        "K's marker must be left as the original attempt wrote it"
    );
    assert_eq!(marker.status, IdempotencyStatus::InProgress);
    assert_eq!(marker.event_id, claimed.event_id);
    assert_eq!(fixture.backend.fence_attempts(), Vec::<FenceAttempt>::new());
    assert_eq!(fixture.backend.takeover_locations(), Vec::<String>::new());
    let mut expected_files = vec![
        fixture.base_metadata_location.clone(),
        fixture.original_metadata_location.clone(),
        unrelated.metadata_location.clone(),
    ];
    expected_files.sort();
    assert_eq!(fixture.metadata_files(), expected_files);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated.metadata_location
    );
    end_attempt("original attempt", original).await;
}

/// #526: while the retry records the covered original commit, K's marker is
/// removed and a different request claims and settles K. The retry must not
/// record the original commit over the other request's marker: it answers 503
/// and leaves that marker alone.
#[tokio::test]
async fn test_retry_leaves_another_requests_marker_alone_when_recording_a_covered_commit() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsRecordHeld).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let (original, unrelated) = fixture.cover_original_commit(&request).await;
    let claimed = fixture.marker().await;
    let retry = fixture.spawn_request("retry-writer", &fixture.idempotency_key, request);
    within(
        "retry should reach its record of the covered commit",
        fixture.backend.latches.record_entered.wait(),
    )
    .await;
    let (expected, expected_version) = fixture.reclaim_key_for_another_request(&claimed).await;

    fixture.backend.latches.record_released.open();
    let result = join("retry", retry).await;
    assert!(
        matches!(result, Err(CommitError::RetryAfter { .. })),
        "the retry must not record the covered commit over another request's marker, \
         got {result:?}"
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, expected_version,
        "the other request's marker must be left alone"
    );
    assert_eq!(marker.request_hash, expected.request_hash);
    assert_eq!(marker.status, IdempotencyStatus::Failed);
    assert_eq!(fixture.backend.fence_attempts(), Vec::<FenceAttempt>::new());
    assert_eq!(fixture.backend.takeover_locations(), Vec::<String>::new());
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        unrelated.metadata_location
    );
    end_attempt("original attempt", original).await;
}

/// #526: while the retry records the original commit, which the pointer still
/// names, K's marker is removed, as idempotency GC removes a marker after its
/// grace period. The commit is proven live, so the retry must create K's
/// marker again as `Committed` and return the commit, rather than answer 503
/// and leave K free for the client's next retry to apply the request again.
#[tokio::test]
async fn test_retry_creates_a_removed_marker_again_when_recording_a_landed_commit() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsRecordHeld).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let original =
        fixture.spawn_request(ORIGINAL_CLIENT, &fixture.idempotency_key, request.clone());
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
    )
    .await;
    let claimed = fixture.marker().await;
    let retry = fixture.spawn_request("retry-writer", &fixture.idempotency_key, request.clone());
    within(
        "retry should reach its record of the original commit",
        fixture.backend.latches.record_entered.wait(),
    )
    .await;
    fixture.remove_marker().await;

    fixture.backend.latches.record_released.open();
    let response = join("retry", retry)
        .await
        .expect("the retry should record the original commit in a new marker");
    assert_eq!(
        response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_records_original(&request, &claimed, None)
        .await;
    end_attempt("original attempt", original).await;
}

impl TakeoverRaceFixture {
    /// Starts the original attempt with `request` under K and, once its
    /// pointer CAS lands, a retry with K. K's marker is removed while the
    /// retry's record of the original commit, which the pointer still names,
    /// is held, as in
    /// `test_retry_creates_a_removed_marker_again_when_recording_a_landed_commit`.
    /// Returns once the retry has found the marker gone and is held at the
    /// create-only claim that creates it again: the original attempt, the
    /// retry, and the marker the original attempt claimed.
    async fn hold_retry_at_marker_recreation(
        &self,
        request: &CommitTableRequest,
    ) -> (
        JoinHandle<CommitOutcome>,
        JoinHandle<CommitOutcome>,
        IdempotencyMarker,
    ) {
        let original = self.spawn_request(ORIGINAL_CLIENT, &self.idempotency_key, request.clone());
        within(
            "original attempt's pointer CAS should land",
            self.backend.latches.original_committed.wait(),
        )
        .await;
        let claimed = self.marker().await;
        let retry = self.spawn_request("retry-writer", &self.idempotency_key, request.clone());
        within(
            "retry should reach its record of the original commit",
            self.backend.latches.record_entered.wait(),
        )
        .await;
        self.remove_marker().await;
        self.backend.latches.record_released.open();
        within(
            "retry should find K's marker gone and reach the claim that creates it again",
            self.backend.latches.recreate_entered.wait(),
        )
        .await;
        (original, retry, claimed)
    }
}

/// #526: a different request claims and settles K after the retry found K's
/// marker gone and before its create-only claim creates the marker again.
/// That claim must read the other request's marker and leave it alone: the
/// retry answers 503, as when its finalize finds such a marker.
#[tokio::test]
async fn test_retry_leaves_another_requests_claim_alone_when_creating_a_removed_marker_again() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsRecreateHeld).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let (original, retry, claimed) = fixture.hold_retry_at_marker_recreation(&request).await;
    let (expected, expected_version) = fixture.reclaim_key_for_another_request(&claimed).await;

    fixture.backend.latches.recreate_released.open();
    let result = join("retry", retry).await;
    assert!(
        matches!(result, Err(CommitError::RetryAfter { .. })),
        "the retry must not record the original commit over another request's claim, \
         got {result:?}"
    );
    let (marker, version) = fixture.marker_with_version().await;
    assert_eq!(
        version, expected_version,
        "the other request's marker must be left alone"
    );
    assert_eq!(marker.request_hash, expected.request_hash);
    assert_eq!(marker.status, IdempotencyStatus::Failed);
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        fixture.original_metadata_location
    );
    end_attempt("original attempt", original).await;
}

/// #526: as above, but an attempt of K's own request claims K first, as the
/// client's next retry would once the marker is gone. The retry's create-only
/// claim must read that in-progress marker and record the original commit
/// over it, as its finalize would, so that K answers with the commit that
/// landed.
#[tokio::test]
async fn test_retry_records_a_landed_commit_over_a_new_claim_for_its_request() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsRecreateHeld).await;
    let request = commit_request(TAKEOVER_RACE_SNAPSHOT_ID);
    let (original, retry, claimed) = fixture.hold_retry_at_marker_recreation(&request).await;
    // The claim of an attempt that loaded the pointer naming the original
    // commit.
    let new_claim = IdempotencyMarker::new_in_progress(
        fixture.idempotency_key.clone(),
        fixture.table_uuid,
        claimed.request_hash.clone(),
        fixture.original_metadata_location.clone(),
        fixture
            .original_metadata_location
            .replace("/metadata/1-", "/metadata/2-"),
    );
    assert!(
        matches!(
            IdempotencyStoreImpl::new(Arc::clone(&fixture.storage))
                .claim(&new_claim)
                .await
                .expect("claim K for K's own request"),
            ClaimResult::Success { .. }
        ),
        "K's marker was removed, so a new attempt can claim K"
    );

    fixture.backend.latches.recreate_released.open();
    let response = join("retry", retry)
        .await
        .expect("the retry should record the original commit over the new claim");
    assert_eq!(
        response.metadata_location,
        fixture.original_metadata_location
    );
    fixture
        .assert_records_original(&request, &claimed, None)
        .await;
    end_attempt("original attempt", original).await;
}

#[tokio::test]
async fn test_transactions_commit_single_table_returns_204() {
    let fixture = SingleTableHttpFixture::new().await;
    let response = fixture
        .send_commit(Some(Uuid::now_v7().to_string()), 303)
        .await;

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn test_transactions_commit_single_table_without_idempotency_key_returns_204() {
    let fixture = SingleTableHttpFixture::new().await;
    let response = fixture.send_commit(None, 304).await;

    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "single-table transaction commit should accept a missing Idempotency-Key"
    );
}

struct SingleTableHttpFixture {
    app: Router,
    backend: Arc<TracingMemoryBackend>,
    storage: Arc<ScopedStorage>,
    table_uuid: Uuid,
    tenant: String,
    workspace: String,
    table_name: String,
}

impl SingleTableHttpFixture {
    async fn new() -> Self {
        let backend = Arc::new(TracingMemoryBackend::new());
        let tenant = "acme".to_string();
        let workspace = "analytics".to_string();
        let table_name = "orders".to_string();

        let storage_backend: Arc<dyn StorageBackend> = backend.clone();
        let catalog_storage =
            ScopedStorage::new(storage_backend.clone(), tenant.clone(), workspace.clone())
                .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(catalog_storage.clone()));
        let writer = CatalogWriter::new(catalog_storage.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace("sales", None, WriteOptions::default())
            .await
            .expect("create namespace");

        let table_location =
            format!("tenant={tenant}/workspace={workspace}/warehouse/{table_name}");

        let table = writer
            .register_table(
                arco_catalog::RegisterTableRequest {
                    namespace: "sales".to_string(),
                    name: table_name.clone(),
                    description: None,
                    location: Some(table_location.clone()),
                    format: Some("iceberg".to_string()),
                    columns: vec![],
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");

        let table_uuid = Uuid::parse_str(&table.id).expect("parse table uuid");
        let metadata_location = format!("{table_location}/metadata/00000.metadata.json");

        let metadata = base_metadata(table_uuid, table_location.clone());
        let metadata_path = format!("warehouse/{table_name}/metadata/00000.metadata.json");
        let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize metadata");
        catalog_storage
            .put(
                &metadata_path,
                Bytes::from(metadata_bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put metadata");

        let pointer = IcebergTablePointer::new(table_uuid, metadata_location);
        let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
        let pointer_bytes = serde_json::to_vec(&pointer).expect("serialize pointer");
        catalog_storage
            .put(
                &pointer_path,
                Bytes::from(pointer_bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put pointer");

        Self {
            app: Self::router(storage_backend),
            backend,
            storage: Arc::new(catalog_storage),
            table_uuid,
            tenant,
            workspace,
            table_name,
        }
    }

    fn router(storage_backend: Arc<dyn StorageBackend>) -> Router {
        let config = IcebergConfig {
            allow_write: true,
            ..Default::default()
        };
        let state = IcebergState::with_config(storage_backend, config)
            .with_compactor_factory(Arc::new(Tier1CompactorFactory));

        Router::new()
            .nest(
                "/v1/:prefix",
                arco_iceberg::routes::catalog::routes()
                    .merge(arco_iceberg::routes::tables::routes()),
            )
            .layer(axum::middleware::from_fn(
                arco_iceberg::context::context_middleware,
            ))
            .with_state(state)
    }

    fn request_body(&self, snapshot_id: i64) -> serde_json::Value {
        let snapshot = Snapshot {
            extra: serde_json::Map::new(),
            snapshot_id,
            parent_snapshot_id: None,
            sequence_number: 1,
            timestamp_ms: 1_700_000_010_000,
            manifest_list: "s3://bucket/manifests/snap.avro".to_string(),
            summary: HashMap::new(),
            schema_id: Some(0),
        };

        serde_json::json!({
            "table-changes": [{
                "identifier": {"namespace": ["sales"], "name": self.table_name},
                "requirements": [],
                "updates": [
                    {"action": "add-snapshot", "snapshot": snapshot},
                    {
                        "action": "set-snapshot-ref",
                        "ref-name": "main",
                        "type": "branch",
                        "snapshot-id": snapshot_id
                    }
                ]
            }]
        })
    }

    async fn send_commit(
        self,
        idempotency_key: Option<String>,
        snapshot_id: i64,
    ) -> Response<Body> {
        let req_body = self.request_body(snapshot_id);
        let mut builder = Request::builder()
            .method("POST")
            .uri("/v1/arco/transactions/commit")
            .header("X-Tenant-Id", &self.tenant)
            .header("X-Workspace-Id", &self.workspace)
            .header("Content-Type", "application/json");

        if let Some(key) = idempotency_key {
            builder = builder.header("Idempotency-Key", key);
        }

        self.app
            .oneshot(
                builder
                    .body(Body::from(serde_json::to_string(&req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response")
    }
}

#[tokio::test]
async fn single_table_routes_retry_ambiguous_claims_and_replay_proven_success() {
    for transaction in [false, true] {
        let fixture = SingleTableHttpFixture::new().await;
        let key = Uuid::now_v7().to_string();
        let body = fixture.request_body(2);
        let (uri, payload, success) = if transaction {
            (
                "/v1/arco/transactions/commit",
                &body,
                StatusCode::NO_CONTENT,
            )
        } else {
            (
                "/v1/arco/namespaces/sales/tables/orders",
                &body["table-changes"][0],
                StatusCode::OK,
            )
        };
        let send = || {
            fixture.app.clone().oneshot(
                Request::post(uri)
                    .header("X-Tenant-Id", &fixture.tenant)
                    .header("X-Workspace-Id", &fixture.workspace)
                    .header("Idempotency-Key", &key)
                    .header("Content-Type", "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
        };
        let pointers = PointerStoreImpl::new(Arc::clone(&fixture.storage));
        let (base, _) = pointers.load(&fixture.table_uuid).await.unwrap().unwrap();
        let response = send().await.unwrap();
        assert_eq!(response.status(), success);
        let original = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let markers = IdempotencyStoreImpl::new(Arc::clone(&fixture.storage));
        let (mut marker, version) = markers
            .load(&fixture.table_uuid, &IdempotencyMarker::hash_key(&key))
            .await
            .unwrap()
            .unwrap();
        marker.status = IdempotencyStatus::InProgress;
        marker.started_at -= chrono::Duration::hours(1);
        marker.committed_at = None;
        marker.response_metadata_location = None;
        let FinalizeResult::Success { version } =
            markers.finalize(&marker, &version).await.unwrap()
        else {
            unreachable!()
        };
        let (published, current) = pointers.load(&fixture.table_uuid).await.unwrap().unwrap();
        let arco_iceberg::pointer::CasResult::Success { new_version } = pointers
            .compare_and_swap(&fixture.table_uuid, &current, &base)
            .await
            .unwrap()
        else {
            unreachable!()
        };
        let response = send().await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["Retry-After"], "600");
        assert_eq!(
            markers
                .load(&fixture.table_uuid, &marker.idempotency_key_hash)
                .await
                .unwrap()
                .unwrap()
                .1,
            version
        );
        assert!(matches!(
            pointers
                .compare_and_swap(&fixture.table_uuid, &new_version, &published)
                .await
                .unwrap(),
            arco_iceberg::pointer::CasResult::Success { .. }
        ));
        let replay = send().await.unwrap();
        assert_eq!(replay.status(), success);
        assert_eq!(
            axum::body::to_bytes(replay.into_body(), usize::MAX)
                .await
                .unwrap(),
            original
        );
    }
}

struct MultiTableHttpFixture {
    app: Router,
    backend: Arc<TracingMemoryBackend>,
    tenant: String,
    workspace: String,
    table_names: Vec<String>,
    storage: Arc<ScopedStorage>,
    table_ids: Vec<Uuid>,
}

impl MultiTableHttpFixture {
    async fn new(config: IcebergConfig) -> Self {
        let backend = Arc::new(TracingMemoryBackend::new());
        let tenant = "acme".to_string();
        let workspace = "analytics".to_string();

        let storage_backend: Arc<dyn StorageBackend> = backend.clone();
        let state = IcebergState::with_config(storage_backend.clone(), config)
            .with_compactor_factory(Arc::new(Tier1CompactorFactory));

        let catalog_storage =
            ScopedStorage::new(storage_backend.clone(), tenant.clone(), workspace.clone())
                .expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(catalog_storage.clone()));
        let writer = CatalogWriter::new(catalog_storage.clone()).with_sync_compactor(compactor);
        writer.initialize().await.expect("init");
        writer
            .create_namespace("sales", None, WriteOptions::default())
            .await
            .expect("create namespace");

        let table_names = vec!["orders".to_string(), "customers".to_string()];
        let mut table_ids = Vec::new();
        for name in &table_names {
            let table_location = format!("tenant={tenant}/workspace={workspace}/warehouse/{name}");

            let table = writer
                .register_table(
                    arco_catalog::RegisterTableRequest {
                        namespace: "sales".to_string(),
                        name: name.clone(),
                        description: None,
                        location: Some(table_location.clone()),
                        format: Some("iceberg".to_string()),
                        columns: vec![],
                    },
                    WriteOptions::default(),
                )
                .await
                .expect("register table");

            let table_uuid = Uuid::parse_str(&table.id).expect("parse table uuid");
            table_ids.push(table_uuid);
            let metadata_location = format!("{table_location}/metadata/00000.metadata.json");

            let metadata = base_metadata(table_uuid, table_location.clone());
            let metadata_path = format!("warehouse/{name}/metadata/00000.metadata.json");
            let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize metadata");
            catalog_storage
                .put(
                    &metadata_path,
                    Bytes::from(metadata_bytes),
                    WritePrecondition::None,
                )
                .await
                .expect("put metadata");

            let pointer = IcebergTablePointer::new(table_uuid, metadata_location);
            let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
            let pointer_bytes = serde_json::to_vec(&pointer).expect("serialize pointer");
            catalog_storage
                .put(
                    &pointer_path,
                    Bytes::from(pointer_bytes),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .expect("put pointer");
        }

        let app = Router::new()
            .nest(
                "/v1/:prefix",
                arco_iceberg::routes::catalog::routes()
                    .merge(arco_iceberg::routes::tables::routes()),
            )
            .layer(axum::middleware::from_fn(
                arco_iceberg::context::context_middleware,
            ))
            .with_state(state);

        Self {
            app,
            backend,
            tenant,
            workspace,
            table_names,
            storage: Arc::new(catalog_storage),
            table_ids,
        }
    }

    fn multi_table_request_body(&self) -> serde_json::Value {
        let table_changes: Vec<_> = self
            .table_names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let snapshot_id = 1000 + i as i64;
                serde_json::json!({
                    "identifier": {"namespace": ["sales"], "name": name},
                    "requirements": [],
                    "updates": [
                        {
                            "action": "add-snapshot",
                            "snapshot": {
                                "snapshot-id": snapshot_id,
                                "sequence-number": 1,
                                "timestamp-ms": 1_700_000_010_000_i64,
                                "manifest-list": format!("s3://bucket/manifests/{name}.avro"),
                                "summary": {}
                            }
                        },
                        {
                            "action": "set-snapshot-ref",
                            "ref-name": "main",
                            "type": "branch",
                            "snapshot-id": snapshot_id
                        }
                    ]
                })
            })
            .collect();

        serde_json::json!({ "table-changes": table_changes })
    }

    async fn send_commit(self) -> Response<Body> {
        self.send_commit_with_idempotency_key(Some(Uuid::now_v7().to_string()))
            .await
    }

    async fn send_commit_with_idempotency_key(
        self,
        idempotency_key: Option<String>,
    ) -> Response<Body> {
        let req_body = self.multi_table_request_body();
        self.send_transaction("/v1/arco/transactions/commit", idempotency_key, &req_body)
            .await
    }

    // Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
    async fn send_transaction(
        &self,
        uri: &str,
        idempotency_key: Option<String>,
        req_body: &serde_json::Value,
    ) -> Response<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri(uri)
            .header("X-Tenant-Id", &self.tenant)
            .header("X-Workspace-Id", &self.workspace)
            .header("Content-Type", "application/json");

        if let Some(key) = idempotency_key {
            builder = builder.header("Idempotency-Key", key);
        }

        self.app
            .clone()
            .oneshot(
                builder
                    .body(Body::from(serde_json::to_string(req_body).unwrap()))
                    .expect("request"),
            )
            .await
            .expect("response")
    }
}

// Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
#[tokio::test]
async fn stopgap_replays_legacy_add_spec_hashes() {
    use arco_iceberg::transactions::{TransactionRecord, TransactionStore, TransactionStoreImpl};
    use serde_json::json;

    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..Default::default()
    })
    .await;
    let tx_path = "/v1/arco/transactions/commit";
    let spec = json!({"action": "add-partition-spec", "spec": {"spec-id": 4, "fields": []}});
    let order = json!({"identifier": {"namespace": ["sales"], "name": "orders"}, "requirements": [], "updates": [spec]});
    let customers = json!({"identifier": {"namespace": ["sales"], "name": "customers"}, "requirements": [], "updates": []});
    let stored_location = format!(
        "tenant={}/workspace={}/warehouse/orders/metadata/00000.metadata.json",
        fixture.tenant, fixture.workspace,
    );
    let markers = IdempotencyStoreImpl::new(Arc::clone(&fixture.storage));

    for path in ["/v1/arco/namespaces/sales/tables/orders", tx_path] {
        let key = Uuid::now_v7().to_string();
        let mut retry = order.clone();
        retry["updates"][0]["spec"]["previously-ignored"] = json!(true);
        let (legacy_hash, body, expected_status) = if path == tx_path {
            (
                canonical_request_hash(&order).unwrap(),
                json!({"table-changes": [retry]}),
                StatusCode::NO_CONTENT,
            )
        } else {
            (
                canonical_request_hash(&retry).unwrap(),
                retry,
                StatusCode::OK,
            )
        };
        let marker = IdempotencyMarker::new_in_progress(
            key.clone(),
            fixture.table_ids[0],
            legacy_hash,
            stored_location.clone(),
            stored_location.clone(),
        )
        .finalize_committed(stored_location.clone());
        assert!(matches!(
            markers.claim(&marker).await.unwrap(),
            ClaimResult::Success { .. }
        ));
        let response = fixture.send_transaction(path, Some(key), &body).await;
        assert_eq!(response.status(), expected_status, "{path}");
    }

    let key = Uuid::now_v7().to_string();
    let legacy_hash = canonical_request_hash(&json!([order, customers])).unwrap();
    let record = TransactionRecord::new_preparing(key.clone(), legacy_hash).commit();
    TransactionStoreImpl::new(Arc::clone(&fixture.storage))
        .create(&record)
        .await
        .unwrap();
    let mut retry = order;
    retry["updates"][0]["spec"]["previously-ignored"] = json!(true);
    let body = json!({"table-changes": [retry, customers]});
    assert_eq!(
        fixture
            .send_transaction(tx_path, Some(key), &body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn stopgap_transaction_hash_ignores_metadata_extensions() {
    use serde_json::json;

    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        ..Default::default()
    })
    .await;
    let key = Uuid::now_v7().to_string();
    let path = "/v1/arco/transactions/commit";
    let mut body = json!({"table-changes": [{
        "identifier": {"namespace": ["sales"], "name": "orders"},
        "updates": [{"action": "add-spec", "spec": {"spec-id": 3, "fields": []}}]
    }]});
    assert_eq!(
        fixture
            .send_transaction(path, Some(key.clone()), &body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    body["table-changes"][0]["updates"][0]["action"] = json!("add-partition-spec");
    assert_eq!(
        fixture
            .send_transaction(path, Some(key.clone()), &body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    body["table-changes"][0]["updates"][0]["spec"]["future-field"] = json!(true);
    assert_eq!(
        fixture
            .send_transaction(path, Some(key), &body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
}

// Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
#[tokio::test]
async fn stopgap_written_records_match_pre_pr_transaction_hashes() {
    use arco_iceberg::transactions::{TransactionStatus, TransactionStore, TransactionStoreImpl};
    use serde_json::json;

    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..Default::default()
    })
    .await;
    let path = "/v1/arco/transactions/commit";
    let single_key = Uuid::now_v7().to_string();
    let mut body = json!({"table-changes": [{
        "identifier": {"namespace": ["sales"], "name": "orders"},
        "updates": [{"action": "add-spec", "spec": {"spec-id": 3, "future-field": true}}]
    }]});
    let mut legacy_order = json!({
        "identifier": {"namespace": ["sales"], "name": "orders"}, "requirements": [],
        "updates": [{"action": "add-partition-spec", "spec": {"spec-id": 3, "fields": []}}]
    });
    assert_eq!(
        fixture
            .send_transaction(path, Some(single_key.clone()), &body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    let (marker, _) = IdempotencyStoreImpl::new(Arc::clone(&fixture.storage))
        .load(
            &fixture.table_ids[0],
            &IdempotencyMarker::hash_key(&single_key),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(
        marker.request_hash,
        canonical_request_hash(&legacy_order).unwrap()
    );

    let multi_key = Uuid::now_v7().to_string();
    body["table-changes"][0]["updates"][0]["spec"]["spec-id"] = json!(4);
    legacy_order["updates"][0]["spec"]["spec-id"] = json!(4);
    let customers = json!({
        "identifier": {"namespace": ["sales"], "name": "customers"}, "requirements": [], "updates": []
    });
    body["table-changes"]
        .as_array_mut()
        .unwrap()
        .push(customers.clone());
    assert_eq!(
        fixture
            .send_transaction(path, Some(multi_key.clone()), &body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    let (record, _) = TransactionStoreImpl::new(Arc::clone(&fixture.storage))
        .load(&multi_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.status, TransactionStatus::Committed);
    assert_eq!(
        record.request_hash,
        canonical_request_hash(&json!([legacy_order, customers])).unwrap()
    );
}

// Interim fix; removed when Arco adopts iceberg-rust's metadata layer. See ADR-047.
async fn stopgap_assert_row_lineage_guard(response: Response<Body>) {
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("ADR-047"));
}

#[tokio::test]
async fn stopgap_rejects_upgrade_to_v3_or_higher() {
    use serde_json::json;

    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        ..Default::default()
    })
    .await;
    for version in [3, 4] {
        let response = fixture
            .send_transaction(
                "/v1/arco/namespaces/sales/tables/orders",
                None,
                &json!({"updates": [{"action": "upgrade-format-version", "format-version": version}]}),
            )
            .await;
        stopgap_assert_row_lineage_guard(response).await;
    }
}

#[tokio::test]
async fn stopgap_rejects_snapshot_append_to_v3_or_higher() {
    use serde_json::json;

    for version in [3, 4] {
        let fixture = MultiTableHttpFixture::new(IcebergConfig {
            allow_write: true,
            ..Default::default()
        })
        .await;
        let mut metadata = base_metadata(
            fixture.table_ids[0],
            format!(
                "tenant={}/workspace={}/warehouse/orders",
                fixture.tenant, fixture.workspace
            ),
        );
        metadata.format_version = version;
        metadata.extra.insert("next-row-id".into(), json!(10));
        fixture
            .storage
            .put(
                "warehouse/orders/metadata/00000.metadata.json",
                Bytes::from(serde_json::to_vec(&metadata).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let response = fixture
            .send_transaction(
                "/v1/arco/namespaces/sales/tables/orders",
                None,
                &json!({"updates": [{"action": "add-snapshot", "snapshot": snapshot(101, None, 1)}]}),
            )
            .await;
        stopgap_assert_row_lineage_guard(response).await;
    }
}

#[tokio::test]
async fn test_transactions_commit_multi_table_returns_204() {
    let config = IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..Default::default()
    };
    let fixture = MultiTableHttpFixture::new(config).await;
    let response = fixture.send_commit().await;

    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "Multi-table transaction should return 204"
    );
}

#[tokio::test]
async fn commit_routes_validate_new_schema_types_before_publication() {
    use arco_iceberg::error::IcebergErrorResponse;
    use arco_iceberg::transactions::{TransactionRecord, TransactionStatus};
    use serde_json::{Value, json};

    let table_uri = "/v1/arco/namespaces/sales/tables/orders";
    let transaction_uri = "/v1/arco/transactions/commit";
    for (uri, table_count, success) in [
        (table_uri, 1, StatusCode::OK),
        (transaction_uri, 1, StatusCode::NO_CONTENT),
        (transaction_uri, 2, StatusCode::NO_CONTENT),
    ] {
        let fixture = MultiTableHttpFixture::new(IcebergConfig {
            allow_write: true,
            allow_multi_table_transactions: true,
            ..IcebergConfig::default()
        })
        .await;
        let pointers = PointerStoreImpl::new(Arc::clone(&fixture.storage));
        let mut heads = Vec::new();
        for uuid in &fixture.table_ids[..table_count] {
            heads.push(pointers.load(uuid).await.unwrap().unwrap());
        }

        let schema = json!({
            "schema-id": 27, "type": "struct", "fields": [
                {"id": 1, "name": "id", "required": false, "type": "string"},
                {"id": 2, "name": "tags", "required": false, "type": {
                    "type": "list", "element-id": 3, "element-required": false, "element": "string"
                }, "doc": "User tags"}
            ]
        });
        let mut request = fixture.multi_table_request_body();
        let changes = request["table-changes"].as_array_mut().unwrap();
        changes.truncate(table_count);
        for change in changes {
            change["updates"] = json!([
                {"action": "add-schema", "schema": schema, "last-column-id": 42},
                {"action": "set-current-schema", "schema-id": -1}
            ]);
        }
        // Make the last member in prepare order invalid so an earlier valid member cannot stage.
        let invalid_index = (0..table_count)
            .max_by_key(|&index| fixture.table_ids[index])
            .unwrap();
        let mut invalid = request.clone();
        invalid["table-changes"][invalid_index]["updates"][0]["schema"]["fields"][1]["type"]["element"] =
            json!("unknown-type");
        let invalid_body = if uri == table_uri {
            &invalid["table-changes"][0]
        } else {
            &invalid
        };
        let key = Uuid::now_v7().to_string();
        let scope = format!("tenant={}/workspace={}/", fixture.tenant, fixture.workspace);
        if table_count == 2 {
            let mut stale = invalid.clone();
            stale["table-changes"][1 - invalid_index]["requirements"] = json!([
                {"type": "assert-last-assigned-field-id", "last-assigned-field-id": 0}
            ]);
            let key = Uuid::now_v7().to_string();
            let path = format!("{scope}{}", TransactionRecord::storage_path(&key));
            fixture.backend.clear_operations();
            let rejection = fixture.send_transaction(uri, Some(key), &stale).await;
            assert_eq!(rejection.status(), StatusCode::CONFLICT);
            assert!(fixture.backend.operations().iter().all(|op| match op {
                StorageOp::Put { path: written, .. } => written == &path,
                StorageOp::Delete { .. } => false,
                _ => true,
            }));
        }
        fixture.backend.clear_operations();
        let rejection = fixture
            .send_transaction(uri, Some(key.clone()), invalid_body)
            .await;
        assert_eq!(rejection.status(), StatusCode::BAD_REQUEST, "{uri}");
        let error: IcebergErrorResponse = serde_json::from_slice(
            &axum::body::to_bytes(rejection.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(error.error.error_type, "BadRequestException");
        assert!(error.error.message.contains("field 2 in schema 27"));

        let allowed = if table_count == 2 {
            let path = TransactionRecord::storage_path(&key);
            let record: TransactionRecord =
                serde_json::from_slice(&fixture.storage.get(&path).await.unwrap()).unwrap();
            assert_eq!(record.status, TransactionStatus::Aborted);
            assert!(record.tables.is_empty());
            vec![format!("{scope}{path}")]
        } else {
            let uuid = fixture.table_ids[0];
            let path = IdempotencyMarker::storage_path(&uuid, &IdempotencyMarker::hash_key(&key));
            let marker: IdempotencyMarker =
                serde_json::from_slice(&fixture.storage.get(&path).await.unwrap()).unwrap();
            assert_eq!(marker.status, IdempotencyStatus::Failed);
            let prefix = arco_core::IcebergPaths::idempotency_table_prefix(&uuid);
            vec![
                format!("{scope}{path}"),
                format!("{scope}{prefix}publication/v1/{}.permit", marker.event_id),
            ]
        };
        let operations = fixture.backend.operations();
        assert!(
            operations.iter().all(|op| match op {
                StorageOp::Put { path, .. } => allowed.contains(path),
                StorageOp::Delete { .. } => false,
                _ => true,
            }),
            "{uri}: unexpected writes in {operations:?}"
        );
        fixture.backend.clear_operations();
        let replay = fixture.send_transaction(uri, Some(key), invalid_body).await;
        let replay_status = if table_count == 2 {
            StatusCode::CONFLICT
        } else {
            StatusCode::BAD_REQUEST
        };
        assert_eq!(replay.status(), replay_status, "{uri}");
        assert!(
            fixture
                .backend
                .operations()
                .iter()
                .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
        );
        for (pointer, version) in heads {
            assert_eq!(
                pointers.load(&pointer.table_uuid).await.unwrap().unwrap(),
                (pointer, version)
            );
        }

        let body = if uri == table_uri {
            &request["table-changes"][0]
        } else {
            &request
        };
        let response = fixture
            .send_transaction(uri, Some(Uuid::now_v7().to_string()), body)
            .await;
        assert_eq!(response.status(), success, "{uri}");
        for uuid in &fixture.table_ids[..table_count] {
            let (pointer, _) = pointers.load(uuid).await.unwrap().unwrap();
            let path = pointer
                .current_metadata_location
                .strip_prefix(&scope)
                .unwrap();
            let bytes = fixture.storage.get(path).await.unwrap();
            let metadata: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(metadata["current-schema-id"], 27);
            assert_eq!(metadata["last-column-id"], 42);
            assert_eq!(metadata["schemas"][1], schema);
            assert!(serde_json::from_slice::<iceberg::spec::TableMetadata>(&bytes).is_ok());
        }
    }
}

#[tokio::test]
async fn commit_routes_keep_historical_unknown_type_heads_readable_and_writable() {
    use serde_json::{Value, json};

    let table_uri = "/v1/arco/namespaces/sales/tables/orders";
    for multi_table in [false, true] {
        let fixture = MultiTableHttpFixture::new(IcebergConfig {
            allow_write: true,
            allow_multi_table_transactions: true,
            ..IcebergConfig::default()
        })
        .await;
        let path = "warehouse/orders/metadata/00000.metadata.json";
        let mut historical: Value =
            serde_json::from_slice(&fixture.storage.get(path).await.unwrap()).unwrap();
        historical["schemas"][0]["fields"][0]["type"] = json!("unknown-type");
        fixture
            .storage
            .put(
                path,
                Bytes::from(serde_json::to_vec(&historical).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        let mut request = fixture.multi_table_request_body();
        for change in request["table-changes"].as_array_mut().unwrap() {
            change["requirements"] = json!([
                {"type": "assert-last-assigned-field-id", "last-assigned-field-id": 1}
            ]);
            change["updates"] = json!([
                {"action": "set-properties", "updates": {"owner": "data-eng"}}
            ]);
        }
        let (uri, body, success) = if multi_table {
            (
                "/v1/arco/transactions/commit",
                &request,
                StatusCode::NO_CONTENT,
            )
        } else {
            (table_uri, &request["table-changes"][0], StatusCode::OK)
        };
        let response = fixture
            .send_transaction(uri, Some(Uuid::now_v7().to_string()), body)
            .await;
        assert_eq!(response.status(), success, "{uri}");

        let response = fixture
            .app
            .oneshot(
                Request::get(table_uri)
                    .header("X-Tenant-Id", &fixture.tenant)
                    .header("X-Workspace-Id", &fixture.workspace)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let loaded: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(loaded["metadata"]["schemas"], historical["schemas"]);
        assert_eq!(loaded["metadata"]["properties"]["owner"], "data-eng");
    }
}

#[tokio::test]
async fn rest_commit_reads_upstream_v2_without_properties() {
    commit_on_upstream_heads(false, 2).await;
}

#[tokio::test]
async fn multi_table_commit_reads_upstream_v2_without_properties() {
    commit_on_upstream_heads(true, 2).await;
}

#[tokio::test]
async fn commit_routes_check_upstream_v3_metadata() {
    commit_on_upstream_heads(false, 3).await;
    commit_on_upstream_heads(true, 3).await;
}

async fn commit_on_upstream_heads(multi_table: bool, format_version: i32) {
    use arco_iceberg::error::IcebergErrorResponse;
    use arco_iceberg::transactions::{TransactionRecord, TransactionStatus};
    use serde_json::{Value, json};

    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..IcebergConfig::default()
    })
    .await;
    let transaction = "/v1/arco/transactions/commit";
    let mut seed = fixture.multi_table_request_body();
    for change in seed
        .get_mut("table-changes")
        .unwrap()
        .as_array_mut()
        .unwrap()
    {
        *change.pointer_mut("/updates/0/snapshot/summary").unwrap() =
            json!({"operation": "append"});
    }
    seed.pointer_mut("/table-changes/1/updates")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .push(json!({"action": "set-properties", "updates": {"owner": "data-eng"}}));
    let response = fixture
        .send_transaction(transaction, Some(Uuid::now_v7().to_string()), &seed)
        .await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "{}",
        String::from_utf8_lossy(&body)
    );

    let pointers = PointerStoreImpl::new(Arc::clone(&fixture.storage));
    let scope = format!("tenant={}/workspace={}/", fixture.tenant, fixture.workspace);
    let read_path = |location: &str| location.strip_prefix(&scope).unwrap().to_string();
    let mut heads = Vec::new();
    for (index, uuid) in fixture.table_ids.iter().enumerate() {
        let (pointer, version) = pointers.load(uuid).await.unwrap().unwrap();
        let path = read_path(&pointer.current_metadata_location);
        let original = fixture.storage.get(&path).await.unwrap();
        let upstream: iceberg::spec::TableMetadata = if format_version == 3 {
            let mut wire: Value = serde_json::from_slice(&original).unwrap();
            let fields = wire.as_object_mut().unwrap();
            fields.insert("format-version".to_string(), json!(3));
            fields.insert("next-row-id".to_string(), json!(0));
            serde_json::from_value(wire).unwrap()
        } else {
            serde_json::from_slice(&original).unwrap()
        };
        let bytes = Bytes::from(serde_json::to_vec(&upstream).unwrap());
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire.get("format-version"), Some(&json!(format_version)));
        for key in ["snapshots", "snapshot-log", "metadata-log"] {
            assert!(
                !wire.get(key).unwrap().as_array().unwrap().is_empty(),
                "{key}"
            );
        }
        if index == 0 {
            assert!(wire.get("properties").is_none());
        } else {
            assert_eq!(wire.get("properties"), Some(&json!({"owner": "data-eng"})));
        }
        fixture
            .storage
            .put(&path, bytes.clone(), WritePrecondition::None)
            .await
            .unwrap();
        heads.push(((pointer, version), path, bytes));
    }

    let mut request = seed;
    for (change, ((pointer, _), _, _)) in request
        .get_mut("table-changes")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .zip(&heads)
    {
        *change.get_mut("requirements").unwrap() = json!([
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": pointer.current_snapshot_id}
        ]);
        *change.get_mut("updates").unwrap() =
            json!([{"action": "remove-properties", "removals": ["absent"]}]);
    }
    let (uri, body, status) = if multi_table {
        (transaction, &request, StatusCode::NO_CONTENT)
    } else {
        (
            "/v1/arco/namespaces/sales/tables/orders",
            request.pointer("/table-changes/0").unwrap(),
            StatusCode::OK,
        )
    };

    let (stale_index, ((stale_pointer, _), _, _)) = if multi_table {
        // Refuse the first UUID in prepare order, before staging metadata for any member.
        heads
            .iter()
            .enumerate()
            .min_by_key(|(_, ((pointer, _), _, _))| pointer.table_uuid)
            .unwrap()
    } else {
        (0, heads.first().unwrap())
    };
    let mut stale = request.clone();
    *stale
        .pointer_mut(&format!(
            "/table-changes/{stale_index}/requirements/0/snapshot-id"
        ))
        .unwrap() = json!(null);
    let stale_body = if multi_table {
        &stale
    } else {
        stale.pointer("/table-changes/0").unwrap()
    };
    let key = Uuid::now_v7().to_string();
    let expected = format!(
        "Ref 'main' snapshot mismatch: expected None, found {:?}",
        stale_pointer.current_snapshot_id
    );
    for replay in [false, true] {
        fixture.backend.clear_operations();
        let rejection = fixture
            .send_transaction(uri, Some(key.clone()), stale_body)
            .await;
        assert_eq!(rejection.status(), StatusCode::CONFLICT);
        let error: IcebergErrorResponse = serde_json::from_slice(
            &axum::body::to_bytes(rejection.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(error.error.error_type, "CommitFailedException");
        let message = if multi_table && replay {
            format!("Transaction aborted: Conflict: {expected}")
        } else {
            expected.clone()
        };
        assert_eq!(error.error.message, message);

        let mut allowed = Vec::new();
        if !replay && multi_table {
            let tx_path = TransactionRecord::storage_path(&key);
            let record: TransactionRecord =
                serde_json::from_slice(&fixture.storage.get(&tx_path).await.unwrap()).unwrap();
            assert_eq!(record.status, TransactionStatus::Aborted);
            assert!(record.tables.is_empty());
            allowed.push(format!("{scope}{tx_path}"));
        } else if !replay {
            let key_hash = IdempotencyMarker::hash_key(&key);
            let uuid = stale_pointer.table_uuid;
            let marker_path = IdempotencyMarker::storage_path(&uuid, &key_hash);
            let marker: IdempotencyMarker =
                serde_json::from_slice(&fixture.storage.get(&marker_path).await.unwrap()).unwrap();
            assert_eq!(marker.status, IdempotencyStatus::Failed);
            let prefix = arco_core::IcebergPaths::idempotency_table_prefix(&uuid);
            allowed.push(format!("{scope}{marker_path}"));
            allowed.push(format!(
                "{scope}{prefix}publication/v1/{}.permit",
                marker.event_id
            ));
        }
        let operations = fixture.backend.operations();
        assert!(
            operations.iter().all(|op| match op {
                StorageOp::Put { path, .. } => allowed.contains(path),
                StorageOp::Delete { .. } => false,
                _ => true,
            }),
            "{uri}: unexpected writes in {operations:?}"
        );
    }
    for (previous, path, bytes) in &heads {
        let published = pointers
            .load(&previous.0.table_uuid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&published, previous);
        assert_eq!(fixture.storage.get(path).await.unwrap(), *bytes);
    }

    let response = fixture
        .send_transaction(uri, Some(Uuid::now_v7().to_string()), body)
        .await;
    let actual = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(actual, status, "{}", String::from_utf8_lossy(&body));

    let changed_tables = if multi_table { 2 } else { 1 };
    for (index, ((previous, _), path, bytes)) in heads.iter().take(changed_tables).enumerate() {
        let (pointer, _) = pointers.load(&previous.table_uuid).await.unwrap().unwrap();
        assert_eq!(
            pointer.last_sequence_number,
            previous.last_sequence_number + 1
        );
        assert_eq!(
            pointer.previous_metadata_location.as_deref(),
            Some(previous.current_metadata_location.as_str())
        );
        assert_eq!(fixture.storage.get(path).await.unwrap(), *bytes);
        let written = fixture
            .storage
            .get(&read_path(&pointer.current_metadata_location))
            .await
            .unwrap();
        let written: Value = serde_json::from_slice(&written).unwrap();
        let expected = if index == 0 {
            json!({})
        } else {
            json!({"owner": "data-eng"})
        };
        assert_eq!(written.get("properties"), Some(&expected));
        if format_version == 3 {
            assert_eq!(written.get("next-row-id"), Some(&json!(0)));
        }
        if !multi_table {
            let response: CommitTableResponse = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                response.metadata_location,
                pointer.current_metadata_location
            );
            assert_eq!(response.metadata, written);
        }
    }
}

#[tokio::test]
async fn commit_routes_reject_omitted_properties_with_invalid_current_schema() {
    use arco_iceberg::transactions::{TransactionRecord, TransactionStatus};
    use serde_json::{Value, json};

    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..IcebergConfig::default()
    })
    .await;
    let pointers = PointerStoreImpl::new(Arc::clone(&fixture.storage));
    let mut heads = Vec::new();
    for uuid in &fixture.table_ids {
        heads.push(pointers.load(uuid).await.unwrap().unwrap());
    }
    // The coordinator prepares in UUID order, so fail before any table is prepared.
    let (index, (head, _)) = heads
        .iter()
        .enumerate()
        .min_by_key(|(_, (pointer, _))| pointer.table_uuid)
        .unwrap();
    let scope = format!("tenant={}/workspace={}/", fixture.tenant, fixture.workspace);
    let path = head.current_metadata_location.strip_prefix(&scope).unwrap();
    let mut metadata: Value =
        serde_json::from_slice(&fixture.storage.get(path).await.unwrap()).unwrap();
    assert_eq!(
        metadata.as_object_mut().unwrap().remove("properties"),
        Some(json!({}))
    );
    assert!(serde_json::from_value::<iceberg::spec::TableMetadata>(metadata.clone()).is_ok());
    metadata["current-schema-id"] = json!(999);
    let bytes = Bytes::from(metadata.to_string());
    fixture
        .storage
        .put(path, bytes.clone(), WritePrecondition::None)
        .await
        .unwrap();

    let mut request = fixture.multi_table_request_body();
    for change in request["table-changes"].as_array_mut().unwrap() {
        change["updates"] = json!([{"action": "set-properties", "updates": {"owner": "probe"}}]);
    }
    let table_uri = format!(
        "/v1/arco/namespaces/sales/tables/{}",
        fixture.table_names[index]
    );
    for (uri, payload, multi_table) in [
        (table_uri.as_str(), &request["table-changes"][index], false),
        ("/v1/arco/transactions/commit", &request, true),
    ] {
        let key = Uuid::now_v7().to_string();
        let tx_path = TransactionRecord::storage_path(&key);
        let scoped_tx_path = format!("{scope}{tx_path}");
        fixture.backend.clear_operations();
        let response = fixture.send_transaction(uri, Some(key), payload).await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let message = String::from_utf8_lossy(&body);
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{uri}: {message}"
        );
        assert!(
            message.contains("current schema id 999"),
            "{uri}: {message}"
        );

        let operations = fixture.backend.operations();
        assert!(
            operations.iter().all(|op| match op {
                StorageOp::Put { path, .. } => multi_table && path == &scoped_tx_path,
                StorageOp::Delete { .. } => false,
                _ => true,
            }),
            "{uri}: unexpected writes in {operations:?}"
        );
        if multi_table {
            let record: TransactionRecord =
                serde_json::from_slice(&fixture.storage.get(&tx_path).await.unwrap()).unwrap();
            assert_eq!(record.status, TransactionStatus::Aborted);
            assert!(record.tables.is_empty());
        }
        for (uuid, original) in fixture.table_ids.iter().zip(&heads) {
            assert_eq!(&pointers.load(uuid).await.unwrap().unwrap(), original);
        }
        assert_eq!(fixture.storage.get(path).await.unwrap(), bytes);
    }
}

#[tokio::test]
async fn test_transactions_commit_multi_table_without_idempotency_key_returns_400() {
    let config = IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..Default::default()
    };
    let fixture = MultiTableHttpFixture::new(config).await;
    let response = fixture.send_commit_with_idempotency_key(None).await;

    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "multi-table transaction commit should require Idempotency-Key"
    );
}

#[tokio::test]
async fn test_transactions_commit_multi_table_returns_406_when_disabled() {
    let config = IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: false,
        ..Default::default()
    };
    let fixture = MultiTableHttpFixture::new(config).await;
    let response = fixture.send_commit().await;

    assert_eq!(
        response.status(),
        StatusCode::NOT_ACCEPTABLE,
        "Multi-table transaction should return 406 when flag is disabled"
    );
}

mod multi_table_transactions {
    use super::*;
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, NewFormatPermit, PermittedBinding,
        publish_format_marker, require_new_format_writes,
    };

    /// Publishes the scope's format-capability marker and returns this
    /// binary's new-format permit there, from the real activation check.
    async fn new_format_permit(storage: &ScopedStorage) -> NewFormatPermit {
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .expect("marker");
        publish_format_marker(storage, &marker)
            .await
            .expect("publish");
        require_new_format_writes(storage).await.expect("permit")
    }
    use arco_iceberg::coordinator::{
        CoordinatorConfig, MultiTableCommitError, MultiTableTransactionCoordinator,
        TableCommitInput,
    };
    use arco_iceberg::pointer::resolve_effective_metadata_location;
    use arco_iceberg::transactions::{TransactionStore, TransactionStoreImpl};
    use chrono::Duration;

    struct MultiTableFixture {
        storage: ScopedStorage,
        tenant: String,
        workspace: String,
        table1_uuid: Uuid,
        table2_uuid: Uuid,
    }

    impl MultiTableFixture {
        async fn new() -> Self {
            Self::with_backend(Arc::new(TracingMemoryBackend::new())).await
        }

        async fn with_backend(backend: Arc<dyn StorageBackend>) -> Self {
            let tenant = "acme".to_string();
            let workspace = "analytics".to_string();
            let storage = ScopedStorage::new(backend, tenant.clone(), workspace.clone())
                .expect("scoped storage");

            let table1_uuid = Uuid::new_v4();
            let table1_location = format!("tenant={tenant}/workspace={workspace}/warehouse/orders");

            let table2_uuid = Uuid::new_v4();
            let table2_location =
                format!("tenant={tenant}/workspace={workspace}/warehouse/customers");

            for (uuid, location, name) in [
                (table1_uuid, &table1_location, "orders"),
                (table2_uuid, &table2_location, "customers"),
            ] {
                let metadata = base_metadata(uuid, location.clone());
                let metadata_path = format!("warehouse/{name}/metadata/00000.metadata.json");
                let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize metadata");
                storage
                    .put(
                        &metadata_path,
                        Bytes::from(metadata_bytes),
                        WritePrecondition::None,
                    )
                    .await
                    .expect("put metadata");

                let metadata_location = format!("{location}/metadata/00000.metadata.json");
                let pointer = IcebergTablePointer::new(uuid, metadata_location);
                let pointer_path = IcebergTablePointer::storage_path(&uuid);
                let pointer_bytes = serde_json::to_vec(&pointer).expect("serialize pointer");
                storage
                    .put(
                        &pointer_path,
                        Bytes::from(pointer_bytes),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .expect("put pointer");
            }

            Self {
                storage,
                tenant,
                workspace,
                table1_uuid,
                table2_uuid,
            }
        }
    }

    fn table_commit_input(
        uuid: Uuid,
        namespace: &str,
        name: &str,
        snapshot_id: i64,
    ) -> TableCommitInput {
        TableCommitInput {
            table_uuid: uuid,
            namespace: namespace.to_string(),
            table_name: name.to_string(),
            request: commit_request(snapshot_id),
        }
    }

    #[tokio::test]
    async fn test_tx_commit_two_tables_success_is_atomic() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));

        let tx_id = Uuid::now_v7().to_string();
        let inputs = vec![
            table_commit_input(fixture.table1_uuid, "sales", "orders", 1001),
            table_commit_input(fixture.table2_uuid, "sales", "customers", 2001),
        ];

        let result = coordinator
            .commit(
                tx_id.clone(),
                "hash123".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await
            .expect("commit should succeed");

        assert_eq!(result.tables.len(), 2);

        let (p1, _) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("exists");
        let (p2, _) = pointer_store
            .load(&fixture.table2_uuid)
            .await
            .expect("load")
            .expect("exists");

        assert!(p1.current_metadata_location.contains(&tx_id));
        assert!(p2.current_metadata_location.contains(&tx_id));
        assert!(p1.pending.is_none());
        assert!(p2.pending.is_none());
    }

    #[tokio::test]
    async fn test_tx_remove_snapshots_prunes_snapshot_log_before_removed_entry() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));

        let table_location = "tenant=acme/workspace=analytics/warehouse/orders";
        let mut metadata = base_metadata(fixture.table1_uuid, table_location.to_string());
        metadata.snapshots = vec![
            snapshot(4101, None, 1),
            snapshot(4102, Some(4101), 2),
            snapshot(4103, Some(4102), 3),
        ];
        metadata.snapshot_log = vec![
            SnapshotLogEntry {
                extra: serde_json::Map::new(),
                snapshot_id: 4101,
                timestamp_ms: 1_700_000_010_001,
            },
            SnapshotLogEntry {
                extra: serde_json::Map::new(),
                snapshot_id: 4102,
                timestamp_ms: 1_700_000_010_002,
            },
            SnapshotLogEntry {
                extra: serde_json::Map::new(),
                snapshot_id: 4103,
                timestamp_ms: 1_700_000_010_003,
            },
        ];
        metadata.current_snapshot_id = Some(4103);
        metadata.refs.insert(
            "main".to_string(),
            SnapshotRefMetadata {
                extra: serde_json::Map::new(),
                snapshot_id: 4103,
                ref_type: "branch".to_string(),
            },
        );
        storage
            .put(
                "warehouse/orders/metadata/00000.metadata.json",
                Bytes::from(serde_json::to_vec(&metadata).expect("serialize metadata")),
                WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let request = CommitTableRequest::builder()
            .add_update(TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![4102],
            })
            .build();
        let inputs = vec![TableCommitInput {
            table_uuid: fixture.table1_uuid,
            namespace: "sales".to_string(),
            table_name: "orders".to_string(),
            request,
        }];

        let result = coordinator
            .commit(
                Uuid::now_v7().to_string(),
                "remove_snapshot_log_gap".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await
            .expect("multi-table remove snapshots commit");
        let metadata_location = &result.tables[0].metadata_location;
        let storage_path = metadata_location
            .strip_prefix("tenant=acme/workspace=analytics/")
            .expect("metadata location is scoped");
        let updated_bytes = storage.get(storage_path).await.expect("read metadata");
        let updated: TableMetadata =
            serde_json::from_slice(&updated_bytes).expect("deserialize metadata");

        assert_eq!(
            updated
                .snapshot_log
                .iter()
                .map(|entry| entry.snapshot_id)
                .collect::<Vec<_>>(),
            vec![4103]
        );
    }

    #[tokio::test]
    async fn test_tx_commit_crash_before_commit_record_not_visible() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));

        let tx_id = Uuid::now_v7().to_string();
        let base_location = "tenant=acme/workspace=analytics/warehouse/orders";

        let mut pointer = IcebergTablePointer::new(
            fixture.table1_uuid,
            format!("{base_location}/metadata/00000.metadata.json"),
        );
        pointer.pending = Some(arco_iceberg::pointer::PendingPointerUpdate {
            tx_id: tx_id.clone(),
            metadata_location: format!("{base_location}/metadata/00001.metadata.json"),
            snapshot_id: Some(999),
            last_sequence_number: 1,
            prepared_at: chrono::Utc::now(),
        });

        let effective = resolve_effective_metadata_location(&pointer, &tx_store)
            .await
            .expect("resolve");

        assert_eq!(
            effective.metadata_location,
            format!("{base_location}/metadata/00000.metadata.json")
        );
        assert!(!effective.is_pending);
    }
    #[tokio::test]
    async fn test_tx_commit_crash_after_commit_record_visible() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));

        let tx_id = Uuid::now_v7().to_string();
        let base_location = "tenant=acme/workspace=analytics/warehouse/orders";
        let pending_location = format!("{base_location}/metadata/00001.metadata.json");

        let tx_record = arco_iceberg::transactions::TransactionRecord::new_preparing(
            tx_id.clone(),
            "hash".to_string(),
        )
        .commit();
        tx_store.create(&tx_record).await.expect("create tx");

        let mut pointer = IcebergTablePointer::new(
            fixture.table1_uuid,
            format!("{base_location}/metadata/00000.metadata.json"),
        );
        pointer.pending = Some(arco_iceberg::pointer::PendingPointerUpdate {
            tx_id: tx_id.clone(),
            metadata_location: pending_location.clone(),
            snapshot_id: Some(999),
            last_sequence_number: 1,
            prepared_at: chrono::Utc::now(),
        });

        let effective = resolve_effective_metadata_location(&pointer, &tx_store)
            .await
            .expect("resolve");

        assert_eq!(effective.metadata_location, pending_location);
        assert!(effective.is_pending);
    }

    #[tokio::test]
    async fn test_tx_idempotency_replay_returns_success() {
        let fixture = MultiTableFixture::new().await;
        let table1_uuid = fixture.table1_uuid;
        let tenant = fixture.tenant.clone();
        let workspace = fixture.workspace.clone();
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));

        let tx_id = Uuid::now_v7().to_string();
        let request_hash = "same_hash".to_string();
        let inputs = vec![table_commit_input(table1_uuid, "sales", "orders", 3001)];

        let result1 = coordinator
            .commit(
                tx_id.clone(),
                request_hash.clone(),
                inputs.clone(),
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &tenant,
                &workspace,
            )
            .await
            .expect("first commit");

        let result2 = coordinator
            .commit(
                tx_id.clone(),
                request_hash,
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &tenant,
                &workspace,
            )
            .await
            .expect("replay commit");

        assert_eq!(
            result1.tables[0].metadata_location,
            result2.tables[0].metadata_location
        );
    }

    /// ADR-045 P2: a transaction record written with a binding replays only
    /// for that binding; another principal, or none, gets the same conflict
    /// as a reused key with another request.
    #[tokio::test]
    async fn bound_transaction_records_replay_only_for_their_principal() {
        let fixture = MultiTableFixture::new().await;
        let table1_uuid = fixture.table1_uuid;
        let tenant = fixture.tenant.clone();
        let workspace = fixture.workspace.clone();
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));
        let binding = |principal: &str| {
            arco_core::ReplayBinding::new(
                storage.scope(),
                principal,
                "iceberg_multi_table_commit",
                "same_hash",
            )
            .expect("binding")
        };
        let permit = new_format_permit(&storage).await;
        let bindings = |principal: Option<&str>, record: bool| arco_catalog::ReplayBindings {
            request: principal.map(binding),
            record: record.then(|| {
                PermittedBinding::new(binding(principal.expect("principal")), &permit)
                    .expect("permitted")
            }),
        };
        let source = || UpdateSource::IcebergRest {
            client_info: None,
            principal: None,
        };

        let tx_id = Uuid::now_v7().to_string();
        let inputs = vec![table_commit_input(table1_uuid, "sales", "orders", 3101)];
        let first = coordinator
            .commit_with_bindings(
                tx_id.clone(),
                "same_hash".to_string(),
                inputs.clone(),
                source(),
                &tenant,
                &workspace,
                bindings(Some("alice"), true),
            )
            .await
            .expect("first commit");
        let replay = coordinator
            .commit_with_bindings(
                tx_id.clone(),
                "same_hash".to_string(),
                inputs.clone(),
                source(),
                &tenant,
                &workspace,
                bindings(Some("alice"), false),
            )
            .await
            .expect("same principal replays");
        assert_eq!(
            first.tables[0].metadata_location,
            replay.tables[0].metadata_location
        );
        for principal in [Some("bob"), None] {
            let error = coordinator
                .commit_with_bindings(
                    tx_id.clone(),
                    "same_hash".to_string(),
                    inputs.clone(),
                    source(),
                    &tenant,
                    &workspace,
                    bindings(principal, false),
                )
                .await
                .expect_err("binding mismatch");
            assert!(
                matches!(
                    &error,
                    MultiTableCommitError::Iceberg(arco_iceberg::error::IcebergError::Conflict {
                        message,
                        ..
                    })
                        if message == "Idempotency key reused with different request"
                ),
                "{principal:?}: {error:?}"
            );
        }
    }

    /// Writes `winner` at the transaction record path just before the next
    /// `DoesNotExist` write there, so the request under test loses the
    /// record create (`Exists`) to another request: a controlled race.
    struct TransactionCreateRaceBackend {
        inner: Arc<dyn StorageBackend>,
        winner: Mutex<Option<Bytes>>,
    }

    #[async_trait::async_trait]
    impl StorageBackend for TransactionCreateRaceBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            if path.contains("_catalog/iceberg_transactions/")
                && matches!(precondition, WritePrecondition::DoesNotExist)
            {
                let winner = self.winner.lock().expect("winner").take();
                if let Some(winner) = winner {
                    self.inner
                        .put(path, winner, WritePrecondition::None)
                        .await?;
                }
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    /// ADR-045 P2a review round 4 (blocker 3, backported from the writer
    /// commit): a request that loses the transaction record create to
    /// another request applies the same digest and binding admission as a
    /// found record. This reader's request has no principal, so a winner
    /// bound by a writer-level binary is the conflict, committed or still
    /// preparing, and its metadata locations and progress are never
    /// disclosed; an unbound winner with the same digest still answers.
    #[tokio::test]
    async fn the_loser_of_a_transaction_create_race_rechecks_the_winners_binding() {
        for (preparing, bound) in [(false, true), (true, true), (false, false), (true, false)] {
            let race = Arc::new(TransactionCreateRaceBackend {
                inner: Arc::new(TracingMemoryBackend::new()),
                winner: Mutex::new(None),
            });
            let fixture = MultiTableFixture::with_backend(race.clone()).await;
            let table1_uuid = fixture.table1_uuid;
            let tenant = fixture.tenant.clone();
            let workspace = fixture.workspace.clone();
            let storage = Arc::new(fixture.storage);
            let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
            let coordinator = MultiTableTransactionCoordinator::new(
                Arc::clone(&storage),
                Arc::clone(&pointer_store),
            );
            let tx_id = Uuid::now_v7().to_string();

            let preparing_winner = arco_iceberg::transactions::TransactionRecord::new_preparing(
                tx_id.clone(),
                "same_hash".into(),
            )
            .with_table(arco_iceberg::transactions::TransactionTableEntry {
                table_uuid: table1_uuid,
                namespace: "sales".into(),
                table_name: "orders".into(),
                base_pointer_version: "v1".into(),
                new_metadata_location:
                    "tenant=acme/workspace=analytics/warehouse/orders/metadata/alice.json".into(),
                new_snapshot_id: Some(1),
                new_last_sequence_number: 1,
            });
            let winner = if preparing {
                preparing_winner
            } else {
                preparing_winner.commit()
            };
            let mut winner = serde_json::to_value(&winner).expect("encode");
            if bound {
                // Alice's request, served by a writer-level binary, wrote it.
                winner["binding"] = serde_json::to_value(
                    arco_core::ReplayBinding::new(
                        &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
                        "alice",
                        "iceberg_multi_table_commit",
                        "same_hash",
                    )
                    .expect("binding"),
                )
                .expect("binding");
            }
            *race.winner.lock().expect("winner") =
                Some(Bytes::from(serde_json::to_vec(&winner).expect("encode")));

            let result = coordinator
                .commit(
                    tx_id,
                    "same_hash".to_string(),
                    vec![table_commit_input(table1_uuid, "sales", "orders", 3201)],
                    UpdateSource::IcebergRest {
                        client_info: None,
                        principal: None,
                    },
                    &tenant,
                    &workspace,
                )
                .await;
            match (bound, preparing) {
                (true, _) => {
                    let error = result.expect_err("binding mismatch");
                    assert!(
                        matches!(
                            &error,
                            MultiTableCommitError::Iceberg(arco_iceberg::error::IcebergError::Conflict {
                                message,
                                ..
                            }) if message == "Idempotency key reused with different request"
                        ),
                        "preparing={preparing}: {error:?}"
                    );
                }
                (false, true) => assert!(
                    matches!(result, Err(MultiTableCommitError::RetryAfter { .. })),
                    "{result:?}"
                ),
                (false, false) => assert_eq!(
                    result.expect("an unbound winner").tables[0].metadata_location,
                    "tenant=acme/workspace=analytics/warehouse/orders/metadata/alice.json"
                ),
            }
        }
    }

    /// Review round 2, blocker 2: a request that loses the transaction
    /// record create to another principal's request applies the same digest
    /// and binding checks as a found record, so it never receives the other
    /// principal's committed metadata locations or progress. The winner's
    /// own principal still receives its result. Review round 3 (non-blocking):
    /// the same holds while the winner is still preparing: another principal
    /// gets the conflict, not the in-progress status.
    #[tokio::test]
    async fn the_loser_of_a_create_race_never_sees_another_principals_record() {
        let binding = |principal: &str| {
            arco_core::ReplayBinding::new(
                &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
                principal,
                "iceberg_multi_table_commit",
                "same_hash",
            )
            .expect("binding")
        };
        for (preparing, requester, expect_conflict) in [
            (false, "bob", true),
            (false, "alice", false),
            (true, "bob", true),
            (true, "alice", false),
        ] {
            let race = Arc::new(TransactionCreateRaceBackend {
                inner: Arc::new(TracingMemoryBackend::new()),
                winner: Mutex::new(None),
            });
            let fixture = MultiTableFixture::with_backend(race.clone()).await;
            let table1_uuid = fixture.table1_uuid;
            let tenant = fixture.tenant.clone();
            let workspace = fixture.workspace.clone();
            let storage = Arc::new(fixture.storage);
            let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
            let coordinator = MultiTableTransactionCoordinator::new(
                Arc::clone(&storage),
                Arc::clone(&pointer_store),
            );
            let tx_id = Uuid::now_v7().to_string();

            // Alice's record, committed or still preparing, wins the create.
            let preparing_winner = arco_iceberg::transactions::TransactionRecord::new_preparing(
                tx_id.clone(),
                "same_hash".into(),
            )
            .with_table(arco_iceberg::transactions::TransactionTableEntry {
                table_uuid: table1_uuid,
                namespace: "sales".into(),
                table_name: "orders".into(),
                base_pointer_version: "v1".into(),
                new_metadata_location:
                    "tenant=acme/workspace=analytics/warehouse/orders/metadata/alice.json".into(),
                new_snapshot_id: Some(1),
                new_last_sequence_number: 1,
            });
            let winner = if preparing {
                preparing_winner
            } else {
                preparing_winner.commit()
            };
            // Alice's request wrote its record with her binding.
            let mut winner = serde_json::to_value(&winner).expect("encode");
            winner["binding"] = serde_json::to_value(binding("alice")).expect("binding");
            *race.winner.lock().expect("winner") =
                Some(Bytes::from(serde_json::to_vec(&winner).expect("encode")));
            let permit = new_format_permit(&storage).await;

            let result = coordinator
                .commit_with_bindings(
                    tx_id,
                    "same_hash".to_string(),
                    vec![table_commit_input(table1_uuid, "sales", "orders", 3201)],
                    UpdateSource::IcebergRest {
                        client_info: None,
                        principal: None,
                    },
                    &tenant,
                    &workspace,
                    arco_catalog::ReplayBindings {
                        request: Some(binding(requester)),
                        record: Some(
                            PermittedBinding::new(binding(requester), &permit).expect("permitted"),
                        ),
                    },
                )
                .await;
            if expect_conflict {
                let error = result.expect_err("binding mismatch");
                assert!(
                    matches!(
                        &error,
                        MultiTableCommitError::Iceberg(arco_iceberg::error::IcebergError::Conflict {
                            message,
                            ..
                        }) if message == "Idempotency key reused with different request"
                    ),
                    "preparing={preparing}: {error:?}"
                );
            } else if preparing {
                // The winner's own principal learns it is still in progress.
                let error = result.expect_err("in progress");
                assert!(
                    matches!(error, MultiTableCommitError::RetryAfter { .. }),
                    "{error:?}"
                );
            } else {
                let result = result.expect("the winner's own principal");
                assert_eq!(
                    result.tables[0].metadata_location,
                    "tenant=acme/workspace=analytics/warehouse/orders/metadata/alice.json"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_tx_request_hash_mismatch_returns_conflict() {
        let fixture = MultiTableFixture::new().await;
        let table1_uuid = fixture.table1_uuid;
        let tenant = fixture.tenant.clone();
        let workspace = fixture.workspace.clone();
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));

        let tx_id = Uuid::now_v7().to_string();
        let inputs = vec![table_commit_input(table1_uuid, "sales", "orders", 4001)];

        coordinator
            .commit(
                tx_id.clone(),
                "hash_1".to_string(),
                inputs.clone(),
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &tenant,
                &workspace,
            )
            .await
            .expect("first commit");

        let result = coordinator
            .commit(
                tx_id.clone(),
                "hash_2".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &tenant,
                &workspace,
            )
            .await;

        assert!(matches!(
            result,
            Err(MultiTableCommitError::Iceberg(
                arco_iceberg::error::IcebergError::Conflict { .. }
            ))
        ));
    }

    #[tokio::test]
    async fn test_max_tables_limit_returns_400() {
        let fixture = MultiTableFixture::new().await;
        let table1_uuid = fixture.table1_uuid;
        let table2_uuid = fixture.table2_uuid;
        let tenant = fixture.tenant.clone();
        let workspace = fixture.workspace.clone();
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let config = CoordinatorConfig {
            max_tables: 1,
            transaction_timeout: Duration::minutes(15),
        };
        let coordinator = MultiTableTransactionCoordinator::with_config(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            config,
        );

        let inputs = vec![
            table_commit_input(table1_uuid, "sales", "orders", 5001),
            table_commit_input(table2_uuid, "sales", "customers", 5002),
        ];

        let result = coordinator
            .commit(
                Uuid::now_v7().to_string(),
                "hash".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &tenant,
                &workspace,
            )
            .await;

        assert!(matches!(
            result,
            Err(MultiTableCommitError::Iceberg(
                arco_iceberg::error::IcebergError::BadRequest { .. }
            ))
        ));
    }

    #[tokio::test]
    async fn test_tx_commit_overlap_conflict() {
        // Setup: two coordinators sharing the same storage
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));

        // TX1: create transaction record in Preparing state and set pending on pointer
        let tx1_id = Uuid::now_v7().to_string();
        let tx1_record = arco_iceberg::transactions::TransactionRecord::new_preparing(
            tx1_id.clone(),
            "hash1".to_string(),
        );
        tx_store.create(&tx1_record).await.expect("create tx1");

        // Manually set pending on the pointer (simulating TX1's prepare phase)
        let (pointer, pointer_version) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("pointer exists");

        let mut pointer_with_pending = pointer.clone();
        pointer_with_pending.pending = Some(arco_iceberg::pointer::PendingPointerUpdate {
            tx_id: tx1_id.clone(),
            metadata_location: format!(
                "tenant={}/workspace={}/warehouse/orders/metadata/00001-{}.metadata.json",
                fixture.tenant, fixture.workspace, tx1_id
            ),
            snapshot_id: Some(1001),
            last_sequence_number: 1,
            prepared_at: chrono::Utc::now(),
        });

        let _ = pointer_store
            .compare_and_swap(
                &fixture.table1_uuid,
                &pointer_version,
                &pointer_with_pending,
            )
            .await
            .expect("set pending");

        // TX2: attempt to commit the same table while TX1 is still preparing
        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));
        let tx2_id = Uuid::now_v7().to_string();
        let inputs = vec![table_commit_input(
            fixture.table1_uuid,
            "sales",
            "orders",
            2001,
        )];

        let result = coordinator
            .commit(
                tx2_id,
                "hash2".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await;

        // TX2 should get RetryAfter since TX1 is still preparing (not stale)
        assert!(
            matches!(
                result,
                Err(MultiTableCommitError::RetryAfter { seconds: 30 })
            ),
            "Expected RetryAfter(30) when another transaction is preparing, got: {result:?}"
        );

        // Verify TX1's pending state is still intact
        let (final_pointer, _) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("pointer exists");
        assert!(final_pointer.pending.is_some());
        assert_eq!(final_pointer.pending.as_ref().unwrap().tx_id, tx1_id);
    }

    #[tokio::test]
    async fn test_stale_tx_record_aborted_on_retry() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));

        let tx_id = Uuid::now_v7().to_string();
        let mut stale_record = arco_iceberg::transactions::TransactionRecord::new_preparing(
            tx_id.clone(),
            "hash".to_string(),
        );
        stale_record.started_at = chrono::Utc::now() - Duration::minutes(20);
        tx_store
            .create(&stale_record)
            .await
            .expect("create stale tx");

        let config = CoordinatorConfig {
            max_tables: 10,
            transaction_timeout: Duration::minutes(15),
        };
        let coordinator = MultiTableTransactionCoordinator::with_config(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            config,
        );

        let inputs = vec![table_commit_input(
            fixture.table1_uuid,
            "sales",
            "orders",
            1001,
        )];
        let result = coordinator
            .commit(
                tx_id.clone(),
                "hash".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await;

        assert!(
            matches!(
                result,
                Err(MultiTableCommitError::RetryAfter { seconds: 1 })
            ),
            "Expected RetryAfter(1) after aborting stale tx, got: {result:?}"
        );

        let (aborted_record, _) = tx_store.load(&tx_id).await.expect("load").expect("exists");
        assert_eq!(
            aborted_record.status,
            arco_iceberg::transactions::TransactionStatus::Aborted
        );
    }

    #[tokio::test]
    async fn test_committed_pending_finalized_on_prepare() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));

        let old_tx_id = Uuid::now_v7().to_string();
        let committed_record = arco_iceberg::transactions::TransactionRecord::new_preparing(
            old_tx_id.clone(),
            "hash".to_string(),
        )
        .commit();
        tx_store
            .create(&committed_record)
            .await
            .expect("create committed tx");

        let new_metadata_location = format!(
            "tenant={}/workspace={}/warehouse/orders/metadata/00001-{}.metadata.json",
            fixture.tenant, fixture.workspace, old_tx_id
        );
        let (pointer, pointer_version) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("pointer exists");
        let pointer_with_pending =
            pointer
                .clone()
                .with_pending(arco_iceberg::pointer::PendingPointerUpdate {
                    tx_id: old_tx_id.clone(),
                    metadata_location: new_metadata_location.clone(),
                    snapshot_id: Some(999),
                    last_sequence_number: 1,
                    prepared_at: chrono::Utc::now(),
                });
        pointer_store
            .compare_and_swap(
                &fixture.table1_uuid,
                &pointer_version,
                &pointer_with_pending,
            )
            .await
            .expect("set pending");

        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));
        let new_tx_id = Uuid::now_v7().to_string();
        let inputs = vec![table_commit_input(
            fixture.table1_uuid,
            "sales",
            "orders",
            2001,
        )];

        let result = coordinator
            .commit(
                new_tx_id,
                "new_hash".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await;

        assert!(
            matches!(
                result,
                Err(MultiTableCommitError::RetryAfter { seconds: 1 })
            ),
            "Expected RetryAfter(1) after finalizing committed pending, got: {result:?}"
        );

        let (finalized_pointer, _) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("pointer exists");
        assert!(finalized_pointer.pending.is_none());
        assert_eq!(
            finalized_pointer.current_metadata_location,
            new_metadata_location
        );
    }

    #[tokio::test]
    async fn test_finalize_only_affects_current_tx_id() {
        let fixture = MultiTableFixture::new().await;
        let storage = Arc::new(fixture.storage);
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let tx_store = TransactionStoreImpl::new(Arc::clone(&storage));

        let tx1_id = Uuid::now_v7().to_string();
        let tx1_record = arco_iceberg::transactions::TransactionRecord::new_preparing(
            tx1_id.clone(),
            "hash1".to_string(),
        );
        tx_store.create(&tx1_record).await.expect("create tx1");

        let tx1_pending_location = format!(
            "tenant={}/workspace={}/warehouse/orders/metadata/00001-{}.metadata.json",
            fixture.tenant, fixture.workspace, tx1_id
        );
        let (pointer, pointer_version) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("pointer exists");
        let original_location = pointer.current_metadata_location.clone();
        let pointer_with_pending =
            pointer
                .clone()
                .with_pending(arco_iceberg::pointer::PendingPointerUpdate {
                    tx_id: tx1_id.clone(),
                    metadata_location: tx1_pending_location.clone(),
                    snapshot_id: Some(1001),
                    last_sequence_number: 1,
                    prepared_at: chrono::Utc::now(),
                });
        pointer_store
            .compare_and_swap(
                &fixture.table1_uuid,
                &pointer_version,
                &pointer_with_pending,
            )
            .await
            .expect("set pending");

        let coordinator =
            MultiTableTransactionCoordinator::new(Arc::clone(&storage), Arc::clone(&pointer_store));
        let tx2_id = Uuid::now_v7().to_string();
        let inputs = vec![table_commit_input(
            fixture.table2_uuid,
            "sales",
            "customers",
            2001,
        )];

        let _result = coordinator
            .commit(
                tx2_id,
                "hash2".to_string(),
                inputs,
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                &fixture.tenant,
                &fixture.workspace,
            )
            .await
            .expect("commit tx2");

        let (table1_pointer, _) = pointer_store
            .load(&fixture.table1_uuid)
            .await
            .expect("load")
            .expect("pointer exists");

        assert!(
            table1_pointer.pending.is_some(),
            "TX1's pending should NOT be finalized by TX2"
        );
        assert_eq!(table1_pointer.pending.as_ref().unwrap().tx_id, tx1_id);
        assert_eq!(table1_pointer.current_metadata_location, original_location);
    }
}
