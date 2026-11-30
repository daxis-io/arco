//! Integration tests for Iceberg write-path storage interactions.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::unwrap_used, clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::cast_possible_wrap, clippy::too_many_lines)]

use std::collections::HashMap;
use std::sync::Arc;

use arco_catalog::write_options::WriteOptions;
use arco_catalog::{CatalogWriter, Tier1Compactor};
use arco_core::ScopedStorage;
use arco_core::storage::{StorageBackend, WritePrecondition};
use arco_iceberg::commit::{CommitError, CommitService};
use arco_iceberg::governance::TableLocationGovernance;
use arco_iceberg::idempotency::{
    IdempotencyMarker, IdempotencyStatus, IdempotencyStore, IdempotencyStoreImpl,
    canonical_request_hash,
};
use arco_iceberg::pointer::{IcebergTablePointer, PointerStore, PointerStoreImpl, UpdateSource};
use arco_iceberg::state::{IcebergConfig, IcebergState, Tier1CompactorFactory};
use arco_iceberg::types::commit::{
    CommitTableRequest, SnapshotRefType, TableUpdate, UpdateRequirement,
};
use arco_iceberg::types::{
    CommitKey, PartitionSpec, Schema, SchemaField, Snapshot, SnapshotLogEntry, SnapshotRefMetadata,
    SortOrder, TableMetadata, TableUuid,
};
use arco_test_utils::storage::TracingMemoryBackend;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use bytes::Bytes;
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
        format_version: 2,
        table_uuid: TableUuid::new(table_uuid),
        location,
        last_sequence_number: 0,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 1,
        current_schema_id: 0,
        schemas: vec![Schema {
            schema_id: 0,
            schema_type: "struct".to_string(),
            fields: vec![SchemaField {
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
            spec_id: 0,
            fields: vec![],
        }],
        last_partition_id: 0,
        refs: HashMap::new(),
        default_sort_order_id: 0,
        sort_orders: vec![SortOrder {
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
        snapshot_id,
        parent_snapshot_id,
        sequence_number,
        timestamp_ms: 1_700_000_010_000 + sequence_number,
        manifest_list: format!("s3://bucket/manifests/snap-{snapshot_id}.avro"),
        summary: HashMap::new(),
        schema_id: Some(0),
    }
}

#[tokio::test]
async fn test_commit_table_success_persists_state() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(
        Arc::clone(&fixture.storage),
        TableLocationGovernance::new((*fixture.storage).clone(), &fixture.workspace),
    );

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
    let service = CommitService::new(
        Arc::clone(&fixture.storage),
        TableLocationGovernance::new((*fixture.storage).clone(), &fixture.workspace),
    );

    // base_metadata has snapshots: vec![], so snapshot_id 999 can never be valid
    let request = CommitTableRequest::builder()
        .add_update(TableUpdate::SetSnapshotRef {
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

#[tokio::test]
async fn test_commit_table_idempotent_replay_returns_cached_response() {
    let fixture = Fixture::new().await;
    let service = CommitService::new(
        Arc::clone(&fixture.storage),
        TableLocationGovernance::new((*fixture.storage).clone(), &fixture.workspace),
    );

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
    let service = CommitService::new(
        Arc::clone(&fixture.storage),
        TableLocationGovernance::new((*fixture.storage).clone(), &fixture.workspace),
    );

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
    let service = CommitService::new(
        Arc::clone(&fixture.storage),
        TableLocationGovernance::new((*fixture.storage).clone(), &fixture.workspace),
    );

    let mut metadata = base_metadata(fixture.table_uuid, fixture.table_location.clone());
    metadata.snapshots = vec![
        snapshot(401, None, 1),
        snapshot(402, Some(401), 2),
        snapshot(403, Some(402), 3),
    ];
    metadata.snapshot_log = vec![
        SnapshotLogEntry {
            snapshot_id: 401,
            timestamp_ms: 1_700_000_010_001,
        },
        SnapshotLogEntry {
            snapshot_id: 402,
            timestamp_ms: 1_700_000_010_002,
        },
        SnapshotLogEntry {
            snapshot_id: 403,
            timestamp_ms: 1_700_000_010_003,
        },
    ];
    metadata.current_snapshot_id = Some(403);
    metadata.refs.insert(
        "main".to_string(),
        SnapshotRefMetadata {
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
    let service = CommitService::new(
        Arc::clone(&fixture.storage),
        TableLocationGovernance::new((*fixture.storage).clone(), &fixture.workspace),
    );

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

        let app = Router::new()
            .nest("/v1/:prefix", arco_iceberg::routes::catalog::routes())
            .layer(axum::middleware::from_fn(
                arco_iceberg::context::context_middleware,
            ))
            .with_state(state);

        Self {
            app,
            tenant,
            workspace,
            table_name,
        }
    }

    fn request_body(&self, snapshot_id: i64) -> serde_json::Value {
        let snapshot = Snapshot {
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
            .nest("/v1/:prefix", arco_iceberg::routes::catalog::routes())
            .layer(axum::middleware::from_fn(
                arco_iceberg::context::context_middleware,
            ))
            .with_state(state);

        Self {
            app,
            tenant,
            workspace,
            table_names,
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
        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );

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
        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );

        let table_location = "tenant=acme/workspace=analytics/warehouse/orders";
        let mut metadata = base_metadata(fixture.table1_uuid, table_location.to_string());
        metadata.snapshots = vec![
            snapshot(4101, None, 1),
            snapshot(4102, Some(4101), 2),
            snapshot(4103, Some(4102), 3),
        ];
        metadata.snapshot_log = vec![
            SnapshotLogEntry {
                snapshot_id: 4101,
                timestamp_ms: 1_700_000_010_001,
            },
            SnapshotLogEntry {
                snapshot_id: 4102,
                timestamp_ms: 1_700_000_010_002,
            },
            SnapshotLogEntry {
                snapshot_id: 4103,
                timestamp_ms: 1_700_000_010_003,
            },
        ];
        metadata.current_snapshot_id = Some(4103);
        metadata.refs.insert(
            "main".to_string(),
            SnapshotRefMetadata {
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
        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );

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
        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );
        let binding = |principal: &str| {
            arco_core::ReplayBinding::new(
                storage.scope(),
                principal,
                "iceberg_multi_table_commit",
                "same_hash",
            )
            .expect("binding")
        };
        let bindings = |principal: Option<&str>, record: bool| arco_catalog::ReplayBindings {
            request: principal.map(binding),
            record: record.then(|| binding(principal.expect("principal"))),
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
        winner: std::sync::Mutex<Option<Bytes>>,
    }

    #[async_trait::async_trait]
    impl StorageBackend for TransactionCreateRaceBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<arco_core::storage::WriteResult> {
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

        async fn list(
            &self,
            prefix: &str,
        ) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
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

    /// Review round 2, blocker 2: a request that loses the transaction
    /// record create to another principal's request applies the same digest
    /// and binding checks as a found record, so it never receives the other
    /// principal's committed metadata locations or progress. The winner's
    /// own principal still receives its result.
    #[tokio::test]
    async fn the_loser_of_a_transaction_create_race_rechecks_the_winners_binding() {
        let binding = |principal: &str| {
            arco_core::ReplayBinding::new(
                &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
                principal,
                "iceberg_multi_table_commit",
                "same_hash",
            )
            .expect("binding")
        };
        for (requester, expect_conflict) in [("bob", true), ("alice", false)] {
            let race = Arc::new(TransactionCreateRaceBackend {
                inner: Arc::new(TracingMemoryBackend::new()),
                winner: std::sync::Mutex::new(None),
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
                TableLocationGovernance::new((*storage).clone(), "analytics"),
            );
            let tx_id = Uuid::now_v7().to_string();

            // Alice's committed record wins the create.
            let mut winner = arco_iceberg::transactions::TransactionRecord::new_preparing(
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
            })
            .commit();
            winner.binding = Some(binding("alice"));
            *race.winner.lock().expect("winner") =
                Some(Bytes::from(serde_json::to_vec(&winner).expect("encode")));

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
                        record: Some(binding(requester)),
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
        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );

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
            TableLocationGovernance::new((*storage).clone(), "analytics"),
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
        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );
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
            TableLocationGovernance::new((*storage).clone(), "analytics"),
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

        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );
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

        let coordinator = MultiTableTransactionCoordinator::new(
            Arc::clone(&storage),
            Arc::clone(&pointer_store),
            TableLocationGovernance::new((*storage).clone(), "analytics"),
        );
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
