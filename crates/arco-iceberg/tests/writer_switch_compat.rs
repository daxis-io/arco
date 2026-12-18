//! Fixture-only v2 metadata handoff between iceberg-rust and Arco's current writer.
//!
//! The test supplies append update lists with placeholder manifest-list paths
//! and stores serialized table metadata in scoped memory. Data and manifest
//! I/O and engine handoff are outside this test.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "fixture assertions index known JSON shapes and fail fast on unexpected metadata"
)]

use std::collections::BTreeSet;
use std::sync::Arc;

use arco_core::ScopedStorage;
use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_iceberg::commit::{CommitError, CommitService};
use arco_iceberg::idempotency::canonical_request_hash;
use arco_iceberg::pointer::{
    CasResult, IcebergTablePointer, PointerStore, PointerStoreImpl, SnapshotRef, UpdateSource,
};
use arco_iceberg::types::ObjectVersion;
use arco_iceberg::types::commit::CommitTableResponse;
use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
use bytes::Bytes;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use serde_json::{Value, json};
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const SCOPE: &str = "tenant=acme/workspace=analytics/";
const KEY: &str = "01a24a08-3333-7ab1-9398-b8c446005150";

const BRANCHED: &[u8] =
    include_bytes!("fixtures/metadata-corpus/commit-branch-and-tag.metadata.json");
const EMPTY: &[u8] = include_bytes!("fixtures/metadata-corpus/create-unpartitioned.metadata.json");

// Recorded as predecessors in the frozen commit-schema-evolution and commit-empty-summary logs.
const BRANCHED_LOCATION: &str = concat!(
    "tenant=acme/workspace=analytics/warehouse/sales/orders/metadata/",
    "2-f3acff69c27bd35a9ad97f571deafe804c214c80309cb6d5bbfe44286de2f0fb.metadata.json"
);
const EMPTY_LOCATION: &str = concat!(
    "tenant=acme/workspace=analytics/warehouse/sales/events/metadata/",
    "00000-01a24a08-332a-7012-bad1-84d69a6935cd.metadata.json"
);
const BRANCHED_TIMESTAMP: i64 = 1_796_538_381_119;
const EMPTY_TIMESTAMP: i64 = 1_796_538_381_104;

fn append_request(
    uuid: Uuid,
    parent: Option<i64>,
    id: i64,
    sequence: i64,
    timestamp: i64,
) -> Value {
    let mut snapshot = json!({
        "snapshot-id": id, "sequence-number": sequence, "timestamp-ms": timestamp,
        "manifest-list": format!("{SCOPE}warehouse/manifests/snap-{id}.avro"),
        "summary": {"operation": "append", "added-data-files": "1"},
        "schema-id": 0
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = json!(parent);
    }
    json!({
        "requirements": [
            {"type": "assert-table-uuid", "uuid": uuid},
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent}
        ],
        "updates": [
            {"action": "add-snapshot", "snapshot": snapshot},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": id}
        ]
    })
}

fn build_upstream_head(base: &TableMetadata, location: &str, request: &Value) -> Bytes {
    let requirements: Vec<TableRequirement> =
        serde_json::from_value(request["requirements"].clone()).expect("upstream requirements");
    let updates: Vec<TableUpdate> =
        serde_json::from_value(request["updates"].clone()).expect("upstream updates");
    for requirement in requirements {
        requirement
            .check(Some(base))
            .expect("check upstream requirement");
    }
    let mut builder = base.clone().into_builder(Some(location.to_owned()));
    for update in updates {
        builder = update.apply(builder).expect("apply upstream update");
    }
    let built = builder.build().expect("build upstream metadata");
    assert!(
        built.expired_metadata_logs.is_empty(),
        "{:?}",
        built.expired_metadata_logs
    );
    let bytes = serde_json::to_vec(&built.metadata).expect("serialize upstream metadata");
    let decoded: TableMetadata = serde_json::from_slice(&bytes).unwrap_or_else(|err| {
        panic!(
            "upstream round trip failed: {err}\n{}",
            String::from_utf8_lossy(&bytes)
        )
    });
    assert_eq!(
        decoded,
        built.metadata,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    Bytes::from(bytes)
}

fn assert_predecessor(before: &Value, after: &Value, location: &str, timestamp: i64) {
    let mut expected = before["metadata-log"]
        .as_array()
        .expect("base metadata log")
        .clone();
    expected.push(json!({"metadata-file": location, "timestamp-ms": timestamp}));
    assert_eq!(after["metadata-log"], json!(expected));
}

fn assert_stable_fields(before: &Value, after: &Value) {
    for field in [
        "format-version",
        "table-uuid",
        "location",
        "current-schema-id",
        "default-spec-id",
        "default-sort-order-id",
        "properties",
    ] {
        assert_eq!(after[field], before[field], "{field}");
    }
    for name in ["audit", "v1"] {
        assert_eq!(after["refs"][name], before["refs"][name], "{name}");
    }
}

struct PublishedTable {
    backend: Arc<TracingMemoryBackend>,
    storage: Arc<ScopedStorage>,
    uuid: Uuid,
    name: &'static str,
    metadata_prefix: String,
}

impl PublishedTable {
    async fn new(name: &'static str, location: &str, bytes: Bytes) -> Self {
        let backend = Arc::new(TracingMemoryBackend::new());
        let storage = Arc::new(
            ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped memory"),
        );
        let raw: Value = serde_json::from_slice(&bytes).expect("raw metadata");
        let uuid = serde_json::from_value(raw["table-uuid"].clone()).expect("table UUID");
        let mut pointer = IcebergTablePointer::new(uuid, location.to_owned());
        pointer.current_snapshot_id = raw["current-snapshot-id"].as_i64();
        pointer.last_sequence_number = raw["last-sequence-number"].as_i64().expect("sequence");
        // The pointer has its own wire format for refs. Store the metadata bytes as emitted.
        pointer.refs = raw["refs"]
            .as_object()
            .expect("metadata refs")
            .iter()
            .map(|(name, reference)| {
                for field in [
                    "max-ref-age-ms",
                    "max-snapshot-age-ms",
                    "min-snapshots-to-keep",
                ] {
                    assert!(
                        reference.get(field).is_none(),
                        "{name}: {field} in fixture ref"
                    );
                }
                let pointer_ref = SnapshotRef {
                    snapshot_id: reference["snapshot-id"].as_i64().expect("ref snapshot ID"),
                    ref_type: serde_json::from_value(reference["type"].clone()).expect("ref type"),
                    max_ref_age_ms: None,
                    max_snapshot_age_ms: None,
                    min_snapshots_to_keep: None,
                };
                (name.clone(), pointer_ref)
            })
            .collect();
        pointer.previous_metadata_location = raw["metadata-log"]
            .as_array()
            .and_then(|log| log.last())
            .and_then(|entry| entry["metadata-file"].as_str())
            .map(str::to_owned);
        let metadata_prefix = format!(
            "{}/metadata/",
            raw["location"].as_str().expect("table location")
        );
        let table = Self {
            backend,
            storage,
            uuid,
            name,
            metadata_prefix,
        };
        table.put_metadata(location, bytes).await;
        let created = PointerStoreImpl::new(Arc::clone(&table.storage))
            .create(&uuid, &pointer)
            .await
            .expect("seed pointer");
        assert!(matches!(created, CasResult::Success { .. }));
        table.backend.clear_operations();
        table
    }

    async fn put_metadata(&self, location: &str, bytes: Bytes) {
        let path = location
            .strip_prefix(SCOPE)
            .expect("scoped metadata location");
        let result = self
            .storage
            .put(path, bytes, WritePrecondition::DoesNotExist)
            .await
            .expect("seed metadata");
        assert!(matches!(result, WriteResult::Success { .. }));
    }

    async fn metadata(&self, location: &str) -> Bytes {
        let path = location
            .strip_prefix(SCOPE)
            .expect("scoped metadata location");
        self.storage.get(path).await.expect("read metadata")
    }

    async fn pointer(&self) -> (IcebergTablePointer, ObjectVersion) {
        PointerStoreImpl::new(Arc::clone(&self.storage))
            .load(&self.uuid)
            .await
            .expect("load pointer")
            .expect("published pointer")
    }

    fn pointer_puts(&self) -> usize {
        let path = format!("{SCOPE}{}", IcebergTablePointer::storage_path(&self.uuid));
        self.backend
            .operations()
            .iter()
            .filter(|op| matches!(op, StorageOp::Put { path: written, .. } if written == &path))
            .count()
    }

    fn metadata_locations(&self) -> BTreeSet<String> {
        self.backend
            .paths()
            .into_iter()
            .filter(|path| path.starts_with(&self.metadata_prefix))
            .collect()
    }

    fn metadata_puts(&self) -> usize {
        self.backend
            .operations()
            .iter()
            .filter(|op| {
                matches!(op, StorageOp::Put { path, .. } if path.starts_with(&self.metadata_prefix))
            })
            .count()
    }

    async fn commit(&self, request: &Value) -> Result<CommitTableResponse, CommitError> {
        CommitService::new(Arc::clone(&self.storage))
            .commit_table(
                self.uuid,
                "sales",
                self.name,
                serde_json::from_value(request.clone()).expect("Arco request"),
                canonical_request_hash(request).expect("request hash"),
                KEY.to_owned(),
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                TENANT,
                WORKSPACE,
            )
            .await
    }
}

#[tokio::test]
async fn branched_v2_upstream_metadata_hands_off_to_arco_and_replays() {
    let base: TableMetadata = serde_json::from_slice(BRANCHED).expect("frozen branch and tag");
    let before: Value = serde_json::from_slice(BRANCHED).expect("frozen JSON");
    let append_ms = BRANCHED_TIMESTAMP + 1;
    let bytes = build_upstream_head(
        &base,
        BRANCHED_LOCATION,
        &append_request(base.uuid(), Some(2), 3, 3, append_ms),
    );
    let candidate: Value = serde_json::from_slice(&bytes).expect("raw upstream output");
    assert_stable_fields(&before, &candidate);
    assert_predecessor(&before, &candidate, BRANCHED_LOCATION, BRANCHED_TIMESTAMP);
    assert_eq!(candidate["last-updated-ms"], append_ms);
    assert_eq!(candidate["last-sequence-number"], 3);
    assert_eq!(candidate["current-snapshot-id"], 3);
    assert_eq!(
        candidate["refs"]["main"],
        json!({"snapshot-id": 3, "type": "branch"})
    );
    let upstream: TableMetadata = serde_json::from_slice(&bytes).expect("upstream head");
    assert_eq!(upstream.snapshots().len(), base.snapshots().len() + 1);
    for snapshot in base.snapshots() {
        assert_eq!(
            upstream.snapshot_by_id(snapshot.snapshot_id()),
            Some(snapshot)
        );
    }
    let snapshot = upstream.current_snapshot().expect("upstream snapshot");
    assert_eq!(snapshot.snapshot_id(), 3);
    assert_eq!(snapshot.parent_snapshot_id(), Some(2));
    assert_eq!(snapshot.sequence_number(), 3);
    assert_eq!(snapshot.timestamp_ms(), append_ms);

    let location = format!("{}/metadata/3-upstream.metadata.json", base.location());
    let table = PublishedTable::new("orders", &location, bytes.clone()).await;
    table
        .put_metadata(BRANCHED_LOCATION, Bytes::from_static(BRANCHED))
        .await;
    assert_eq!(table.metadata(&location).await, bytes);
    let (initial_pointer, initial_version) = table.pointer().await;
    assert_eq!(initial_pointer.current_metadata_location, location);
    assert_eq!(initial_pointer.current_snapshot_id, Some(3));
    assert!(initial_pointer.pending.is_none());
    let mut expected_locations = table.metadata_locations();

    let request = append_request(base.uuid(), Some(3), 4, 4, append_ms + 1);
    let response = table.commit(&request).await.unwrap_or_else(|err| {
        panic!(
            "Arco refused the upstream head: {err:?}\n{}",
            String::from_utf8_lossy(&bytes)
        )
    });
    let (published, version) = table.pointer().await;
    assert_ne!(version, initial_version);
    assert_eq!(table.pointer_puts(), 1);
    assert_eq!(
        published.current_metadata_location,
        response.metadata_location
    );
    assert_eq!(
        published.previous_metadata_location.as_deref(),
        Some(location.as_str())
    );
    assert_eq!(published.current_snapshot_id, Some(4));
    assert_eq!(published.last_sequence_number, 4);
    assert!(expected_locations.insert(response.metadata_location.clone()));
    assert_eq!(table.metadata_locations(), expected_locations);
    assert_stable_fields(&candidate, &response.metadata);
    assert_predecessor(&candidate, &response.metadata, &location, append_ms);
    assert_eq!(response.metadata["current-snapshot-id"], 4);
    assert_eq!(response.metadata["last-sequence-number"], 4);
    assert_eq!(
        response.metadata["refs"]["main"],
        json!({"snapshot-id": 4, "type": "branch"})
    );
    let mut snapshots = candidate["snapshots"]
        .as_array()
        .expect("upstream snapshots")
        .clone();
    snapshots.push(request["updates"][0]["snapshot"].clone());
    assert_eq!(response.metadata["snapshots"], json!(snapshots));
    let persisted: Value =
        serde_json::from_slice(&table.metadata(&response.metadata_location).await)
            .expect("persisted Arco metadata");
    assert_eq!(response.metadata, persisted);

    let replay = table
        .commit(&request)
        .await
        .expect("replay original key and payload");
    assert_eq!(replay.metadata_location, response.metadata_location);
    assert_eq!(replay.metadata, response.metadata);
    assert_eq!(table.pointer().await, (published, version));
    assert_eq!(table.pointer_puts(), 1);
    assert_eq!(table.metadata_locations(), expected_locations);
    assert_eq!(table.metadata(&location).await, bytes);
}

#[tokio::test]
async fn arco_commits_and_replays_raw_head_with_omitted_empty_properties() {
    let base: TableMetadata = serde_json::from_slice(EMPTY).expect("frozen empty table");
    let before: Value = serde_json::from_slice(EMPTY).expect("frozen JSON");
    assert_eq!(before["properties"], json!({}));
    let append_ms = EMPTY_TIMESTAMP + 1;
    let bytes = build_upstream_head(
        &base,
        EMPTY_LOCATION,
        &append_request(base.uuid(), None, 1, 1, append_ms),
    );
    let candidate: Value = serde_json::from_slice(&bytes).expect("raw upstream output");
    assert!(
        candidate.get("properties").is_none(),
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    for field in ["snapshots", "snapshot-log", "metadata-log"] {
        assert_eq!(
            candidate[field].as_array().expect(field).len(),
            1,
            "{field}"
        );
    }
    assert_predecessor(&before, &candidate, EMPTY_LOCATION, EMPTY_TIMESTAMP);
    assert_eq!(candidate["last-updated-ms"], append_ms);
    assert_eq!(candidate["current-snapshot-id"], 1);
    assert_eq!(candidate["last-sequence-number"], 1);
    assert_eq!(candidate["snapshots"][0]["snapshot-id"], 1);
    assert_eq!(candidate["snapshots"][0]["sequence-number"], 1);
    assert_eq!(candidate["snapshots"][0]["timestamp-ms"], append_ms);

    let location = format!("{}/metadata/1-upstream.metadata.json", base.location());
    let table = PublishedTable::new("events", &location, bytes.clone()).await;
    table
        .put_metadata(EMPTY_LOCATION, Bytes::from_static(EMPTY))
        .await;
    assert_eq!(table.metadata(&location).await, bytes);
    let (initial_pointer, initial_version) = table.pointer().await;
    assert_eq!(initial_pointer.current_metadata_location, location);
    assert_eq!(initial_pointer.current_snapshot_id, Some(1));
    assert!(initial_pointer.pending.is_none());
    let mut expected_locations = table.metadata_locations();
    let request = append_request(base.uuid(), Some(1), 2, 2, append_ms + 1);
    table.backend.clear_operations();
    let response = table.commit(&request).await.unwrap_or_else(|err| {
        panic!(
            "Arco refused the raw upstream head: {err:?}\n{}",
            String::from_utf8_lossy(&bytes)
        )
    });
    assert_eq!(table.metadata_puts(), 1);
    let (published, version) = table.pointer().await;
    assert_ne!(version, initial_version);
    assert_eq!(table.pointer_puts(), 1);
    assert_eq!(
        published.current_metadata_location,
        response.metadata_location
    );
    assert_eq!(
        published.previous_metadata_location.as_deref(),
        Some(location.as_str())
    );
    assert_eq!(published.current_snapshot_id, Some(2));
    assert_eq!(published.last_sequence_number, 2);
    assert!(published.pending.is_none());
    assert!(expected_locations.insert(response.metadata_location.clone()));
    assert_eq!(table.metadata_locations(), expected_locations);
    assert_eq!(response.metadata["current-snapshot-id"], 2);
    assert_eq!(response.metadata["last-sequence-number"], 2);
    assert_eq!(response.metadata["properties"], before["properties"]);
    assert_eq!(
        response.metadata["snapshots"],
        json!([candidate["snapshots"][0], request["updates"][0]["snapshot"]])
    );
    assert_predecessor(&candidate, &response.metadata, &location, append_ms);
    let persisted: Value =
        serde_json::from_slice(&table.metadata(&response.metadata_location).await)
            .expect("persisted Arco metadata");
    assert_eq!(response.metadata, persisted);

    let replay = table
        .commit(&request)
        .await
        .expect("replay original key and payload");
    assert_eq!(table.metadata_puts(), 1);
    assert_eq!(replay.metadata_location, response.metadata_location);
    assert_eq!(replay.metadata, response.metadata);
    assert_eq!(table.pointer().await, (published, version));
    assert_eq!(table.pointer_puts(), 1);
    assert_eq!(table.metadata_locations(), expected_locations);
    assert_eq!(table.metadata(&location).await, bytes);
}

#[tokio::test]
async fn v2_metadata_only_commit_advances_arco_sequence_but_not_upstream_sequence() {
    let base: TableMetadata = serde_json::from_slice(BRANCHED).expect("frozen branch and tag");
    let before: Value = serde_json::from_slice(BRANCHED).expect("frozen JSON");
    let request = json!({
        "requirements": [{"type": "assert-table-uuid", "uuid": base.uuid()}],
        "updates": [{"action": "set-properties", "updates": {"owner": "new-owner"}}]
    });

    let bytes = build_upstream_head(&base, BRANCHED_LOCATION, &request);
    let upstream: Value = serde_json::from_slice(&bytes).expect("raw upstream output");
    let table =
        PublishedTable::new("orders", BRANCHED_LOCATION, Bytes::from_static(BRANCHED)).await;
    let arco = table
        .commit(&request)
        .await
        .expect("Arco metadata-only commit");
    for head in [&upstream, &arco.metadata] {
        assert_eq!(head["properties"]["owner"], "new-owner");
        assert_eq!(head["current-snapshot-id"], before["current-snapshot-id"]);
        assert_eq!(head["snapshots"].as_array().expect("snapshots").len(), 2);
        assert_eq!(head["snapshot-log"], before["snapshot-log"]);
        assert_predecessor(&before, head, BRANCHED_LOCATION, BRANCHED_TIMESTAMP);
    }

    assert_eq!(before["last-sequence-number"], 2);
    assert_eq!(upstream["last-sequence-number"], 2);
    assert_eq!(arco.metadata["last-sequence-number"], 3);
    assert_eq!(table.pointer().await.0.last_sequence_number, 3);
}
