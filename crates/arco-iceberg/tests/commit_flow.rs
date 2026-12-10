//! Integration tests for Iceberg write-path storage interactions.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::unwrap_used, clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::cast_possible_wrap, clippy::too_many_lines)]

#[path = "support/authz.rs"]
#[allow(dead_code)]
mod authz;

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
use arco_test_utils::storage::TracingMemoryBackend;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use bytes::Bytes;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use uuid::Uuid;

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
async fn test_stale_marker_takeover_uses_fresh_metadata_location_when_orphan_exists() {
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
    stale_marker.started_at = chrono::Utc::now() - chrono::Duration::minutes(20);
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
        .expect("stale takeover should commit with a fresh metadata location");

    assert_ne!(response.metadata_location, stale_metadata_location);
    assert!(
        response.metadata_location.starts_with(&format!(
            "{}/metadata/1-{key_hash}-",
            fixture.table_location
        )),
        "takeover metadata location should remain tied to the idempotency key"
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
        Some(response.metadata_location.as_str())
    );
}

// Stale-marker takeover races (#360).
//
// Attempts share idempotency key K. The original attempt claims K and stalls
// past the in-progress timeout (the backend backdates its claim), so a retry
// with K takes the marker over; some modes chain a second takeover the same
// way. A `RaceMode` then releases the remaining writes in one interleaving.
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
    /// commit CAS until the original attempt's pointer CAS has run.
    FenceLandsFirst,
    /// An unrelated writer commits while the takeover's first pointer write is
    /// held; the original attempt's pointer CAS runs after it.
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
    /// the second takeover's fence. The first takeover's commit CAS and the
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
    /// a newer pointer version than the takeover. It is held at its pointer
    /// CAS, and after it, until the test releases it.
    OriginalHoldsNewerVersion,
    /// Just before each of the takeover's fence writes, the backend rewrites
    /// the stored pointer with a later `updated_at`, as another attempt's
    /// fence would, so every fence loses while the takeover still owns K. The
    /// original attempt's metadata write is held until the test releases it.
    OwnerKeepsLosingFences,
    /// No takeover. The original attempt is held at its pointer CAS until the
    /// test releases it, and meanwhile the test replaces K's marker with one
    /// that a different request claimed and settled.
    OtherRequestReclaimsKey,
}

impl RaceMode {
    /// Whether a second takeover replaces the first one's marker.
    const fn chains_takeovers(self) -> bool {
        matches!(
            self,
            Self::SupersededTakeoverFencesLate
                | Self::NewerTakeoverFencesFirst
                | Self::OriginalLandsMidChain
        )
    }

    /// The sequence number of the metadata file the original attempt writes:
    /// it builds on the unrelated commit in `OriginalHoldsNewerVersion`, and
    /// on the base commit otherwise.
    const fn original_sequence(self) -> i64 {
        if matches!(self, Self::OriginalHoldsNewerVersion) {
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
    /// `FenceLandsFirst`: the takeover reached its commit CAS.
    takeover_cas_entered: Latch,
    /// `FenceLandsFirst`, and the modes that hold the original attempt at its
    /// pointer CAS: the original attempt's pointer CAS ran.
    original_attempted: Latch,
    /// The original attempt reached its pointer CAS, in the modes that hold
    /// it there.
    original_cas_entered: Latch,
    /// Opened by the test: the original attempt may run its pointer CAS, in
    /// the modes that hold it there.
    original_cas_released: Latch,
    /// `OriginalHoldsNewerVersion`: the takeover attempt is held reading its
    /// base metadata, after it loaded the pointer.
    takeover_load_held: Latch,
    /// `OriginalHoldsNewerVersion`: opened by the test: the takeover attempt
    /// may finish reading its base metadata.
    takeover_load_released: Latch,
    /// `UnrelatedWriterWinsBeforeFence`: the takeover reached its first
    /// pointer write.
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
    latches: Arc<RaceLatches>,
    fence_attempts: Arc<Mutex<Vec<FenceAttempt>>>,
    /// Fence writes seen so far, whatever their outcome.
    fence_writes: Arc<AtomicUsize>,
    /// Metadata location of each takeover that won K's marker, in order.
    takeover_locations: Arc<Mutex<Vec<String>>>,
    /// Every pointer state stored, with the version it was stored at, oldest
    /// first, starting from the base pointer.
    stored_pointers: Arc<Mutex<Vec<(String, IcebergTablePointer)>>>,
    /// `OriginalHoldsNewerVersion`: the takeover's base-metadata read was
    /// held.
    base_read_held: Arc<AtomicBool>,
}

impl TakeoverRaceBackend {
    fn new(setup: TakeoverRaceSetup) -> Self {
        Self {
            inner: TracingMemoryBackend::new(),
            setup: Arc::new(setup),
            enabled: Arc::new(AtomicBool::new(false)),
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
            (RaceMode::OriginalLandsMidChain, MetadataWrite::Original) => Gate {
                wait_for: Some(&latches.second_takeover),
                ..Gate::default()
            },
            (
                RaceMode::OriginalHoldsNewerVersion | RaceMode::OtherRequestReclaimsKey,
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
                | RaceMode::OriginalLandsMidChain,
                PointerWrite::Original,
            ) => Gate {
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
                RaceMode::OriginalHoldsNewerVersion | RaceMode::OtherRequestReclaimsKey,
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
            (RaceMode::UnrelatedWriterWinsBeforeFence, PointerWrite::Original)
            | (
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
            | (RaceMode::OriginalLandsMidChain, PointerWrite::Fence { nth: 0 }) => Gate {
                wait_for: Some(&latches.superseded_released),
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
            | RaceMode::UnrelatedWriterLandsOnOriginal
            | RaceMode::OriginalLandsMidChain
            | RaceMode::OriginalHoldsNewerVersion => Gate {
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

    /// `OriginalHoldsNewerVersion`: whether to hold this read. The takeover
    /// attempt starts first, so the first read of the base metadata once
    /// gating starts is its own.
    fn holds_base_metadata_read(&self, path: &str) -> bool {
        self.setup.mode == RaceMode::OriginalHoldsNewerVersion
            && self.enabled.load(Ordering::SeqCst)
            && path.ends_with(&self.setup.base_metadata_path)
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
                WritePrecondition::None,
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
        let service = CommitService::new(Arc::clone(&self.storage));
        let request = commit_request(snapshot_id);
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

    /// Replays K after the race has settled.
    async fn replay(&self) -> CommitOutcome {
        join(
            "replay of the idempotency key",
            self.spawn_attempt("replay"),
        )
        .await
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

/// #360: an attempt whose own pointer CAS landed must replace a conflict that
/// a takeover cached for the same request. Here an unrelated commit lands on
/// top of the original attempt's commit before the takeover fences, so the
/// pointer no longer names the superseded location and the takeover fences the
/// unrelated commit and keeps the conflict (a residual risk the design note
/// records). The original attempt then records its landed commit over that
/// cached failure.
#[tokio::test]
async fn test_stale_takeover_cached_conflict_is_replaced_by_landed_original_writer() {
    let fixture = TakeoverRaceFixture::new(RaceMode::UnrelatedWriterLandsOnOriginal).await;
    let (original, takeover) = fixture.start_race().await;
    within(
        "original attempt's pointer CAS should land",
        fixture.backend.latches.original_committed.wait(),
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
    .expect("unrelated writer should commit on top of the original commit");
    let takeover_result = join("takeover attempt", takeover).await;
    assert!(
        matches!(
            takeover_result,
            Err(CommitError::Iceberg(
                arco_iceberg::error::IcebergError::Conflict { .. }
            ))
        ),
        "the takeover cannot see the covered commit and keeps the conflict, \
         got {takeover_result:?}"
    );
    let cached = fixture.marker().await;
    assert_eq!(cached.status, IdempotencyStatus::Failed);
    assert_eq!(
        cached.error_http_status,
        Some(StatusCode::CONFLICT.as_u16())
    );

    fixture.backend.latches.original_released.open();
    let original_response = join("original attempt", original)
        .await
        .expect("the original attempt should replace the cached conflict with its commit");
    assert_eq!(
        original_response.metadata_location,
        fixture.original_metadata_location
    );
    let marker = fixture.marker().await;
    assert_eq!(marker.status, IdempotencyStatus::Committed);
    assert_eq!(
        marker.response_metadata_location.as_deref(),
        Some(fixture.original_metadata_location.as_str())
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
    assert_eq!(
        fixture.backend.fence_attempts(),
        vec![
            state_preserving_fence(FenceWriteResult::Rejected),
            state_preserving_fence(FenceWriteResult::Applied),
        ]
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

/// #360, three attempts: the original attempt's commit lands after a second
/// takeover loaded the pointer, while the first takeover's fence is still
/// held. The second takeover only holds the first takeover's location, so it
/// cannot prove which attempt landed, but the landed location carries K's key
/// hash. It must answer 503 without caching a conflict, and the original
/// attempt and the first takeover then record the landed commit.
#[tokio::test]
async fn test_stale_takeover_does_not_cache_conflict_when_original_lands_mid_chain() {
    let fixture = TakeoverRaceFixture::new(RaceMode::OriginalLandsMidChain).await;
    let (original, first, second) = fixture.start_chain().await;
    let second_result = join("second takeover", second).await;
    assert!(
        matches!(second_result, Err(CommitError::RetryAfter { .. })),
        "the second takeover must not cache a conflict for a commit under its key, \
         got {second_result:?}"
    );
    let open_marker = fixture.marker().await;
    assert_eq!(
        open_marker.status,
        IdempotencyStatus::InProgress,
        "K must stay open for the landed attempt to record"
    );
    assert_eq!(
        fixture.pointer().await.current_metadata_location,
        fixture.original_metadata_location
    );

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
        "original attempt's pointer CAS should run",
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
    fixture
        .storage
        .delete(&IdempotencyMarker::storage_path(
            &fixture.table_uuid,
            &fixture.key_hash,
        ))
        .await
        .expect("remove K's marker");
    let store = IdempotencyStoreImpl::new(Arc::clone(&fixture.storage));
    let other = IdempotencyMarker::new_in_progress(
        fixture.idempotency_key.clone(),
        fixture.table_uuid,
        format!("other-{}", claimed.request_hash),
        claimed.base_metadata_location.clone(),
        claimed.metadata_location,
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
    // The other request settles K. That also moves the marker past the version
    // the original attempt read: the memory backend numbers the versions of a
    // re-created object from 1 again.
    let (_, other_version) = fixture.marker_with_version().await;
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
    let (expected, expected_version) = fixture.marker_with_version().await;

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
        let config = IcebergConfig {
            allow_write: true,
            ..Default::default()
        };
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

        let app = authz::authorized_router(state);

        Self {
            app,
            tenant,
            workspace,
            table_name,
        }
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

struct MultiTableHttpFixture {
    app: Router,
    tenant: String,
    workspace: String,
    table_names: Vec<String>,
    storage: Arc<ScopedStorage>,
    table_ids: Vec<Uuid>,
    state: IcebergState,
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

        let app = authz::authorized_router(state.clone());

        Self {
            app,
            tenant,
            workspace,
            table_names,
            storage: Arc::new(catalog_storage),
            table_ids,
            state,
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
async fn multi_table_transaction_requires_modify_on_every_table_before_writing() {
    let fixture = MultiTableHttpFixture::new(IcebergConfig {
        allow_write: true,
        allow_multi_table_transactions: true,
        ..Default::default()
    })
    .await;
    let versions = || async {
        fixture
            .storage
            .backend()
            .list("")
            .await
            .expect("list storage")
            .into_iter()
            .map(|object| (object.path, object.version))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = versions().await;
    let req = Request::builder()
        .method("POST")
        .uri("/v1/arco/transactions/commit")
        .header("X-Tenant-Id", &fixture.tenant)
        .header("X-Workspace-Id", &fixture.workspace)
        .header("Content-Type", "application/json")
        .header("Idempotency-Key", Uuid::now_v7().to_string())
        .body(Body::from(fixture.multi_table_request_body().to_string()))
        .expect("request");
    let response = authz::call_with_grants(
        arco_iceberg::iceberg_router(fixture.state.clone()),
        req,
        &[authz::owned(fixture.table_ids[0].to_string(), "TABLE")],
    )
    .await;

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(versions().await, before);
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
