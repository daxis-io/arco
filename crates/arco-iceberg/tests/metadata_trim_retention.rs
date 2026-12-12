//! ADR-047 I2 qualification against iceberg-rust 0.11.0.
//!
//! I2 needs to account for the two retention property names and preserve
//! timestamp-based GC retention, the reconciler's
//! transitive reads and #526's direct proof of covered commits. The builder's
//! expired list cannot authorize deletion, and a readable metadata chain
//! alone cannot recover an in-progress key once its direct log entry is trimmed.
//! All storage in this harness is in memory.

#![allow(
    clippy::expect_used,
    reason = "qualification fixtures fail immediately when setup or a storage operation fails"
)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{IcebergPaths, ScopedStorage};
use arco_iceberg::commit::{CommitError, CommitService};
use arco_iceberg::events::{CommittedReceipt, PendingReceipt};
use arco_iceberg::gc::{MetadataGcPlan, MetadataGcPlanner, OrphanGcConfig};
use arco_iceberg::idempotency::{
    ClaimResult, IdempotencyMarker, IdempotencyStatus, IdempotencyStore, IdempotencyStoreImpl,
    canonical_request_hash,
};
use arco_iceberg::pointer::{
    CasResult, IcebergTablePointer, PendingPointerUpdate, PointerStore, PointerStoreImpl,
    SnapshotRef, SnapshotRefType, UpdateSource,
};
use arco_iceberg::reconciler::{IcebergReconciler, MetadataLogWalker, Reconciler};
use arco_iceberg::transactions::{
    CreateTransactionResult, TransactionCasResult, TransactionRecord, TransactionStore,
    TransactionStoreImpl, TransactionTableEntry,
};
use arco_iceberg::types::{CommitKey, CommitTableRequest};
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use iceberg::spec::{
    MetadataLog, Operation, Snapshot, Summary, TableMetadata, TableMetadataBuildResult,
    TableMetadataBuilder,
};
use serde_json::{Value, json};
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "prod";
const TABLE: Uuid = Uuid::from_u128(0x6c0c_0a74_3d30_4f14_a56b_0551_eaa0_961e);
const LOCATION: &str = "warehouse/table";
const EPOCH_MS: i64 = 1_704_067_200_000;
const ARCO_MAX: &str = "metadata.previous-versions-max";
const ICEBERG_MAX: &str = "write.metadata.previous-versions-max";

fn path(version: i64) -> String {
    format!("{LOCATION}/metadata/v{version}.metadata.json")
}

fn timestamp(version: i64) -> i64 {
    EPOCH_MS + version * 1_000
}

fn history(versions: impl IntoIterator<Item = i64>) -> Vec<(i64, i64)> {
    versions.into_iter().map(|v| (v, timestamp(v))).collect()
}

fn log_json(log: &[(i64, i64)]) -> Vec<Value> {
    log.iter()
        .map(|&(v, ts)| json!({"metadata-file": path(v), "timestamp-ms": ts}))
        .collect()
}

fn snapshot(version: i64) -> Value {
    json!({
        "snapshot-id": version,
        "sequence-number": version,
        "timestamp-ms": timestamp(version),
        "manifest-list": format!("{LOCATION}/metadata/snap-{version}.avro"),
        "schema-id": 0,
        "summary": {"operation": "append"}
    })
}

fn metadata(version: i64, log: &[(i64, i64)], max: Option<&str>, delete: bool) -> Value {
    let mut properties = HashMap::from([("metadata.delete-after-commit", delete.to_string())]);
    if let Some(max) = max {
        // Match the two limits to isolate selection and recovery behavior.
        properties.insert(ARCO_MAX, max.to_owned());
        properties.insert(ICEBERG_MAX, max.to_owned());
    }
    json!({
        "format-version": 2,
        "table-uuid": TABLE,
        "location": LOCATION,
        "last-sequence-number": version,
        "last-updated-ms": timestamp(version),
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
        ]}],
        "current-snapshot-id": version,
        "snapshots": [snapshot(version)],
        "snapshot-log": [{"snapshot-id": version, "timestamp-ms": timestamp(version)}],
        "metadata-log": log_json(log),
        "properties": properties,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "refs": {"main": {"snapshot-id": version, "type": "branch"}}
    })
}

fn build_next(base: TableMetadata, version: i64) -> TableMetadataBuildResult {
    let next = Snapshot::builder()
        .with_snapshot_id(version)
        .with_parent_snapshot_id(Some(version - 1))
        .with_sequence_number(version)
        .with_timestamp_ms(timestamp(version))
        .with_manifest_list(format!("{LOCATION}/metadata/snap-{version}.avro"))
        .with_schema_id(0)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    TableMetadataBuilder::new_from_metadata(base, Some(path(version - 1)))
        .set_branch_snapshot(next, "main")
        .expect("append snapshot with a fixed commit timestamp")
        .build()
        .expect("build metadata using the pinned Iceberg dependency")
}

fn with_untrimmed_log(built: &TableMetadata, log: &[(i64, i64)]) -> Value {
    let mut fixture = serde_json::to_value(built).expect("serialize built metadata");
    fixture
        .as_object_mut()
        .expect("metadata is a JSON object")
        .insert("metadata-log".into(), json!(log_json(log)));
    fixture
}

fn assert_log(actual: &[MetadataLog], expected: &[(i64, i64)]) {
    let actual: Vec<_> = actual
        .iter()
        .map(|entry| (entry.metadata_file.clone(), entry.timestamp_ms))
        .collect();
    let expected: Vec<_> = expected.iter().map(|&(v, ts)| (path(v), ts)).collect();
    assert_eq!(actual, expected);
}

struct Catalog {
    storage: Arc<ScopedStorage>,
}

impl Catalog {
    fn new() -> Self {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("create fixture scope");
        Self {
            storage: Arc::new(storage),
        }
    }

    fn pointer_store(&self) -> Arc<PointerStoreImpl<ScopedStorage>> {
        Arc::new(PointerStoreImpl::new(Arc::clone(&self.storage)))
    }

    fn gc(&self) -> MetadataGcPlanner<ScopedStorage, PointerStoreImpl<ScopedStorage>> {
        MetadataGcPlanner::with_config(
            Arc::clone(&self.storage),
            self.pointer_store(),
            OrphanGcConfig {
                min_age: Duration::zero(),
            },
        )
    }

    async fn put(&self, version: i64, metadata: &(impl serde::Serialize + Sync)) {
        let result = self
            .storage
            .put(
                &path(version),
                Bytes::from(serde_json::to_vec(metadata).expect("serialize fixture metadata")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write fixture metadata");
        assert!(matches!(result, WriteResult::Success { .. }));
    }

    async fn point(&self, pointer: &IcebergTablePointer) {
        let result = self
            .pointer_store()
            .create(&TABLE, pointer)
            .await
            .expect("install fixture pointer");
        assert!(matches!(result, CasResult::Success { .. }));
    }

    async fn assert_plan(
        &self,
        effective: i64,
        keep: impl IntoIterator<Item = i64>,
    ) -> MetadataGcPlan {
        let plan = self
            .gc()
            .plan_for_table(&TABLE, TENANT, WORKSPACE)
            .await
            .expect("plan metadata GC");
        assert_eq!(plan.current_metadata_location, path(effective));
        assert_eq!(
            plan.allowlist,
            keep.into_iter().map(path).collect::<HashSet<_>>()
        );
        plan
    }

    async fn object_versions(&self) -> HashMap<String, String> {
        self.storage
            .list_meta("")
            .await
            .expect("inventory fixture scope")
            .into_iter()
            .map(|object| (object.path.to_string(), object.version))
            .collect()
    }

    async fn assert_walk(&self, root: i64, reachable: &[i64], missing: usize) {
        let walk = MetadataLogWalker::new(Arc::clone(&self.storage), TENANT, WORKSPACE)
            .walk_with_report(&path(root))
            .await
            .expect("walk metadata history");
        let locations: Vec<_> = walk
            .entries
            .into_iter()
            .map(|entry| entry.metadata_location)
            .collect();
        assert_eq!(
            locations,
            reachable.iter().copied().map(path).collect::<Vec<_>>()
        );
        assert_eq!(walk.stats.read_errors, missing);
        assert_eq!(walk.stats.parse_errors, 0);
        assert!(!walk.stats.depth_limit_reached);
    }
}

#[tokio::test]
async fn default_limit_retains_the_same_hundred_log_entries_as_gc() {
    let base = serde_json::from_value(metadata(101, &history(0..101), None, true))
        .expect("decode default-limit base");
    let built = build_next(base, 102);
    assert_log(built.metadata.metadata_log(), &history(2..=101));
    assert_log(&built.expired_metadata_logs, &history(0..2));

    let untrimmed = Catalog::new();
    untrimmed
        .put(102, &with_untrimmed_log(&built.metadata, &history(0..=101)))
        .await;
    let trimmed = Catalog::new();
    trimmed.put(102, &built.metadata).await;
    for catalog in [&untrimmed, &trimmed] {
        catalog
            .point(&IcebergTablePointer::new(TABLE, path(102)))
            .await;
        let plan = catalog.assert_plan(102, 2..=102).await;
        assert_eq!(plan.policy.previous_versions_max, 100);
    }
}

#[tokio::test]
async fn gc_and_builder_read_different_retention_property_names() {
    for (property, retained, expired, keep, gc_limit) in [
        (
            ARCO_MAX,
            [1, 2, 3].as_slice(),
            [].as_slice(),
            [3, 4].as_slice(),
            1,
        ),
        (
            ICEBERG_MAX,
            [3].as_slice(),
            [1, 2].as_slice(),
            [1, 2, 3, 4].as_slice(),
            100,
        ),
    ] {
        let mut fixture = metadata(3, &history([1, 2]), None, true);
        fixture
            .as_object_mut()
            .expect("metadata is a JSON object")
            .insert(
                "properties".into(),
                json!({ (property): "1", "metadata.delete-after-commit": "true" }),
            );
        let built = build_next(
            serde_json::from_value(fixture).expect("decode single-property base"),
            4,
        );
        assert_log(
            built.metadata.metadata_log(),
            &history(retained.iter().copied()),
        );
        assert_log(
            &built.expired_metadata_logs,
            &history(expired.iter().copied()),
        );

        let pointer = IcebergTablePointer::new(TABLE, path(4));
        let baseline = Catalog::new();
        baseline
            .put(4, &with_untrimmed_log(&built.metadata, &history([1, 2, 3])))
            .await;
        baseline.point(&pointer).await;
        let plan = baseline.assert_plan(4, keep.iter().copied()).await;
        assert_eq!(plan.policy.previous_versions_max, gc_limit);

        let candidate = Catalog::new();
        candidate.put(4, &built.metadata).await;
        candidate.point(&pointer).await;
        candidate.assert_plan(4, [3, 4]).await;
    }
}

#[tokio::test]
async fn clock_skew_changes_which_file_is_retained() {
    // The older position has a timestamp one second newer than the next entry.
    let [first, second] = [(1, timestamp(2)), (2, timestamp(1))];
    let base = serde_json::from_value(metadata(3, &[first, second], Some("2"), true))
        .expect("decode base with tolerated clock skew");
    let built = build_next(base, 4);
    assert_log(built.metadata.metadata_log(), &[second, (3, timestamp(3))]);
    assert_log(&built.expired_metadata_logs, &[first]);

    let pointer = IcebergTablePointer::new(TABLE, path(4));
    let untrimmed = Catalog::new();
    untrimmed
        .put(
            4,
            &with_untrimmed_log(&built.metadata, &[first, second, (3, timestamp(3))]),
        )
        .await;
    untrimmed.point(&pointer).await;
    untrimmed.assert_plan(4, [1, 3, 4]).await;

    let trimmed = Catalog::new();
    trimmed.put(4, &built.metadata).await;
    trimmed.point(&pointer).await;
    trimmed.assert_plan(4, [2, 3, 4]).await;
}

#[tokio::test]
async fn zero_limit_keeps_one_builder_entry_but_no_gc_log_only_file() {
    let base = serde_json::from_value(metadata(2, &history([1]), Some("0"), true))
        .expect("decode zero-limit base");
    let built = build_next(base, 3);
    assert_log(built.metadata.metadata_log(), &history([2]));
    assert_log(&built.expired_metadata_logs, &history([1]));

    // The builder log alone cannot protect v2 at zero. A previous pointer root can.
    for (previous, surviving, missing) in [
        (None, [3].as_slice(), 1),
        (Some(path(2)), [3, 2].as_slice(), 0),
    ] {
        let catalog = Catalog::new();
        catalog.put(3, &built.metadata).await;
        catalog.put(2, &metadata(2, &[], Some("0"), true)).await;
        let mut pointer = IcebergTablePointer::new(TABLE, path(3));
        pointer.previous_metadata_location = previous;
        catalog.point(&pointer).await;
        let plan = catalog.assert_plan(3, surviving.iter().copied()).await;
        assert_eq!(plan.policy.previous_versions_max, 0);
        catalog.assert_walk(3, &[3, 2], 0).await;
        let gc = catalog
            .gc()
            .clean_table(&TABLE, TENANT, WORKSPACE)
            .await
            .expect("run in-memory GC");
        assert_eq!(
            gc.orphan_result.expect("deletion enabled").orphans_deleted,
            missing
        );
        catalog.assert_walk(3, surviving, missing).await;
    }
}

#[tokio::test]
async fn covered_commit_retry_loses_direct_proof_when_history_is_trimmed() {
    let second = metadata(2, &history([1]), Some("1"), true);
    let base = serde_json::from_value(second.clone()).expect("decode covered history");
    let built = build_next(base, 3);
    assert_log(built.metadata.metadata_log(), &history([2]));
    assert_log(&built.expired_metadata_logs, &history([1]));
    let trimmed = serde_json::to_value(&built.metadata).expect("serialize trimmed metadata");
    let untrimmed = with_untrimmed_log(&built.metadata, &history([1, 2]));
    let request = json!({"requirements": [], "updates": []});
    let request_hash = canonical_request_hash(&request).expect("hash retry request");
    let request: CommitTableRequest =
        serde_json::from_value(request).expect("decode retry request");
    let key = "018cc251-f400-7000-8000-000000000002";

    for (current, covered) in [(untrimmed, true), (trimmed, false)] {
        let catalog = Catalog::new();
        catalog.put(1, &metadata(1, &[], Some("1"), true)).await;
        catalog.put(2, &second).await;
        catalog.put(3, &current).await;
        let mut pointer = IcebergTablePointer::new(TABLE, path(3));
        pointer.previous_metadata_location = Some(path(2));
        pointer.last_sequence_number = 3;
        catalog.point(&pointer).await;
        catalog.assert_walk(3, &[3, 2, 1], 0).await;

        let markers = IdempotencyStoreImpl::new(Arc::clone(&catalog.storage));
        let claimed = IdempotencyMarker::new_in_progress(
            key.into(),
            TABLE,
            request_hash.clone(),
            path(0),
            path(1),
        );
        let claim = markers
            .claim(&claimed)
            .await
            .expect("seed fresh in-progress marker");
        assert!(matches!(claim, ClaimResult::Success { .. }));
        let retry = CommitService::new(Arc::clone(&catalog.storage))
            .commit_table(
                TABLE,
                "fixture",
                "table",
                request.clone(),
                request_hash.clone(),
                key.into(),
                UpdateSource::Unknown,
                TENANT,
                WORKSPACE,
            )
            .await;
        let (marker, _) = markers
            .load(&TABLE, &claimed.idempotency_key_hash)
            .await
            .expect("load marker after retry")
            .expect("marker still exists");
        if covered {
            let response = retry.expect("direct membership lets the retry recover v1");
            assert_eq!(response.metadata_location, path(1));
            assert_eq!(marker.status, IdempotencyStatus::Committed);
        } else {
            assert!(matches!(retry, Err(CommitError::RetryAfter { .. })));
            assert_eq!(marker.status, IdempotencyStatus::InProgress);
            catalog.assert_plan(3, [2, 3]).await;
            let gc = catalog
                .gc()
                .clean_table(&TABLE, TENANT, WORKSPACE)
                .await
                .expect("run in-memory GC while the recovery marker still names v1");
            assert_eq!(
                gc.orphan_result.expect("deletion enabled").orphans_deleted,
                1
            );
            catalog.assert_walk(3, &[3, 2], 1).await;
            let (after_gc, _) = markers
                .load(&TABLE, &claimed.idempotency_key_hash)
                .await
                .expect("load marker after metadata GC")
                .expect("metadata GC must leave marker intact");
            assert_eq!(after_gc.status, IdempotencyStatus::InProgress);
            assert_eq!(after_gc.metadata_location, path(1));
        }
        assert_eq!(marker.event_id, claimed.event_id);
    }
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "keep the paired setup and durable replay assertions together"
)]
async fn stale_covered_commit_retry_characterizes_writer_switch_defect_after_trim() {
    let first = metadata(1, &[], Some("1"), false);
    let second = build_next(
        serde_json::from_value(first.clone()).expect("decode base"),
        2,
    );
    let original = serde_json::to_value(&second.metadata).expect("serialize original commit");
    let original_snapshot = original["snapshots"]
        .as_array()
        .expect("original snapshots")
        .iter()
        .find(|snapshot| snapshot["snapshot-id"] == 2)
        .expect("original append");
    let third = build_next(second.metadata, 3);
    let fourth = build_next(third.metadata.clone(), 4);
    assert_log(fourth.metadata.metadata_log(), &history([3]));
    assert_log(&fourth.expired_metadata_logs, &history([2]));
    let untrimmed = with_untrimmed_log(&fourth.metadata, &history([2, 3]));
    let trimmed_writer_switch_defect =
        serde_json::to_value(&fourth.metadata).expect("serialize trimmed metadata");

    let request = json!({
        "requirements": [{"type": "assert-table-uuid", "uuid": TABLE}],
        "updates": [
            {"action": "add-snapshot", "snapshot": original_snapshot},
            {"action": "set-snapshot-ref", "type": "branch", "ref-name": "main", "snapshot-id": 2}
        ]
    });
    let request_hash = canonical_request_hash(&request).expect("hash append request");
    let request: CommitTableRequest = serde_json::from_value(request).expect("decode append");
    let mut claimed = IdempotencyMarker::new_in_progress(
        "018cc251-f400-7000-8000-000000000003".into(),
        TABLE,
        request_hash.clone(),
        path(1),
        path(2),
    );
    // Backdate both claims to the original commit's fixed fixture timestamp.
    claimed.started_at = DateTime::from_timestamp_millis(timestamp(2)).expect("fixture timestamp");
    claimed.event_id = ulid::Ulid::from_parts(timestamp(2).cast_unsigned(), 0);
    let pending = PendingReceipt {
        table_uuid: TABLE,
        commit_key: CommitKey::from_metadata_location(&claimed.metadata_location),
        event_id: claimed.event_id,
        metadata_location: claimed.metadata_location.clone(),
        base_metadata_location: claimed.base_metadata_location.clone(),
        snapshot_id: Some(2),
        source: UpdateSource::Unknown,
        started_at: claimed.started_at,
    };
    let pending_path =
        PendingReceipt::storage_path(pending.started_at.date_naive(), &pending.commit_key);
    let marker_path = IdempotencyMarker::storage_path(&TABLE, &claimed.idempotency_key_hash);
    let pointer_path = IcebergPaths::pointer_path(&TABLE);
    let mut pointer = IcebergTablePointer::new(TABLE, path(4));
    pointer.updated_at = DateTime::from_timestamp_millis(timestamp(4)).expect("fixture timestamp");
    pointer.previous_metadata_location = Some(path(3));
    pointer.last_sequence_number = 4;
    pointer.current_snapshot_id = Some(4);
    pointer.refs.insert(
        "main".into(),
        SnapshotRef {
            snapshot_id: 4,
            ref_type: SnapshotRefType::Branch,
            max_ref_age_ms: None,
            max_snapshot_age_ms: None,
            min_snapshots_to_keep: None,
        },
    );

    for (current, retained) in [(untrimmed, true), (trimmed_writer_switch_defect, false)] {
        let catalog = Catalog::new();
        catalog.put(1, &first).await;
        catalog.put(2, &original).await;
        catalog.put(3, &third.metadata).await;
        catalog.put(4, &current).await;
        catalog.point(&pointer).await;
        catalog.assert_walk(4, &[4, 3, 2, 1], 0).await;

        // Later commits superseded the original pointer publication, leaving its pending receipt and claim.
        let result = catalog
            .storage
            .put(
                &pending_path,
                Bytes::from(serde_json::to_vec(&pending).expect("serialize pending receipt")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed original pending receipt");
        let WriteResult::Success {
            version: pending_version,
        } = result
        else {
            unreachable!("fixture pending receipt already exists");
        };
        let markers = IdempotencyStoreImpl::new(Arc::clone(&catalog.storage));
        assert!(matches!(
            markers.claim(&claimed).await.expect("seed stale claim"),
            ClaimResult::Success { .. }
        ));
        let (before_marker, before_marker_version) = markers
            .load(&TABLE, &claimed.idempotency_key_hash)
            .await
            .expect("load original marker")
            .expect("original marker exists");
        assert!(before_marker.is_stale(Duration::minutes(10)));
        assert_eq!(json!(before_marker), json!(claimed));

        let pointers = catalog.pointer_store();
        let before_pointer = pointers
            .load(&TABLE)
            .await
            .expect("load pointer")
            .expect("pointer exists");
        assert_eq!(before_pointer.0, pointer);
        assert_eq!(current["current-snapshot-id"], 4);
        assert_eq!(current["refs"]["main"]["snapshot-id"], 4);
        let current_snapshots = current["snapshots"].as_array().expect("current snapshots");
        assert!(current_snapshots.contains(original_snapshot));
        assert_eq!(
            current_snapshots
                .iter()
                .filter(|snapshot| snapshot["snapshot-id"] == 2)
                .count(),
            1
        );
        let mut expected = catalog.object_versions().await;
        assert_eq!(expected.len(), 7);
        assert_eq!(expected.get(&pending_path), Some(&pending_version));

        let service = CommitService::new(Arc::clone(&catalog.storage));
        let replay = || {
            service.commit_table(
                TABLE,
                "fixture",
                "table",
                request.clone(),
                request_hash.clone(),
                claimed.idempotency_key.clone(),
                UpdateSource::Unknown,
                TENANT,
                WORKSPACE,
            )
        };
        let response = replay().await.expect("replay stale append");
        let (marker, marker_version) = markers
            .load(&TABLE, &claimed.idempotency_key_hash)
            .await
            .expect("load replay marker")
            .expect("replay marker exists");
        let after_pointer = pointers
            .load(&TABLE)
            .await
            .expect("load replay pointer")
            .expect("pointer exists");
        let after = catalog.object_versions().await;

        assert_eq!(marker.status, IdempotencyStatus::Committed);
        assert_eq!(marker.table_uuid, TABLE);
        assert_eq!(marker.idempotency_key, claimed.idempotency_key);
        assert_eq!(marker.idempotency_key_hash, claimed.idempotency_key_hash);
        assert_eq!(marker.request_hash, claimed.request_hash);
        assert_eq!(
            marker.response_metadata_location.as_deref(),
            Some(response.metadata_location.as_str())
        );
        assert_eq!(marker.metadata_location, response.metadata_location);
        assert_ne!(marker_version, before_marker_version);
        expected.insert(marker_path.clone(), marker_version.0);

        let version_of = |path: &str| after.get(path).expect("replay object exists").clone();
        let commit_key = CommitKey::from_metadata_location(&response.metadata_location);
        // Discover the receipt date from storage so a retry across midnight needs no clock seam.
        let receipt_path = |status| {
            let suffix = format!("/iceberg/{status}/{commit_key}.json");
            after
                .keys()
                .find(|path| path.starts_with("events/") && path.ends_with(&suffix))
                .expect("receipt for replay result")
                .clone()
        };
        let committed_path = receipt_path("committed");
        let committed: CommittedReceipt = serde_json::from_slice(
            &catalog
                .storage
                .get(&committed_path)
                .await
                .expect("read committed receipt"),
        )
        .expect("decode committed receipt");
        assert_eq!(committed.commit_key, commit_key);
        assert_eq!(committed.table_uuid, TABLE);
        assert_eq!(committed.event_id, marker.event_id);
        assert_eq!(committed.metadata_location, response.metadata_location);
        assert_eq!(
            committed.previous_metadata_location.as_deref(),
            Some(marker.base_metadata_location.as_str())
        );
        assert_eq!(committed.snapshot_id, Some(2));
        expected.insert(committed_path.clone(), version_of(&committed_path));

        if retained {
            assert_eq!(response.metadata_location, path(2));
            assert_eq!(response.metadata, original);
            assert_eq!(marker.event_id, claimed.event_id);
            assert_eq!(
                marker.base_metadata_location,
                claimed.base_metadata_location
            );
            assert_eq!(marker.started_at, claimed.started_at);
            assert_eq!(after_pointer, before_pointer);
        } else {
            // Negative writer-switch qualification: the UUID still matches, so takeover
            // reapplies the append. Replace these defect assertions when replay is fixed.
            assert_ne!(response.metadata_location, claimed.metadata_location);
            assert_ne!(marker.event_id, claimed.event_id);
            assert_ne!(commit_key, pending.commit_key);
            assert_eq!(marker.base_metadata_location, path(4));
            let (published, version) = after_pointer;
            assert_ne!(version, before_pointer.1);
            assert_eq!(
                published.current_metadata_location,
                response.metadata_location
            );
            assert_eq!(published.previous_metadata_location, Some(path(4)));
            assert_eq!(published.last_sequence_number, 5);
            assert_eq!(published.current_snapshot_id, Some(2));
            assert_eq!(published.refs.get("main").expect("main ref").snapshot_id, 2);

            let stored: Value = serde_json::from_slice(
                &catalog
                    .storage
                    .get(&published.current_metadata_location)
                    .await
                    .expect("read published takeover metadata"),
            )
            .expect("decode published JSON");
            assert_eq!(stored, response.metadata);
            assert_eq!(stored["last-sequence-number"], 5);
            assert_eq!(stored["current-snapshot-id"], 2);
            assert_eq!(stored["refs"]["main"]["snapshot-id"], 2);
            let published_snapshots = stored["snapshots"].as_array().expect("published snapshots");
            assert_eq!(
                published_snapshots
                    .iter()
                    .filter(|snapshot| snapshot["snapshot-id"] == 2)
                    .count(),
                2,
                "writer-switch defect: the published metadata repeats the original snapshot ID"
            );
            assert_eq!(published_snapshots.len(), current_snapshots.len() + 1);
            assert!(published_snapshots.starts_with(current_snapshots));
            assert_eq!(published_snapshots.last(), Some(original_snapshot));

            let takeover_pending_path = receipt_path("pending");
            let takeover_pending: PendingReceipt = serde_json::from_slice(
                &catalog
                    .storage
                    .get(&takeover_pending_path)
                    .await
                    .expect("read takeover receipt"),
            )
            .expect("decode takeover receipt");
            assert_eq!(
                json!(takeover_pending),
                json!(PendingReceipt {
                    table_uuid: TABLE,
                    commit_key,
                    event_id: marker.event_id,
                    metadata_location: marker.metadata_location,
                    base_metadata_location: path(4),
                    snapshot_id: Some(2),
                    source: UpdateSource::Unknown,
                    started_at: marker.started_at,
                })
            );
            expected.insert(
                takeover_pending_path.clone(),
                version_of(&takeover_pending_path),
            );
            expected.insert(pointer_path.clone(), version.0);
            expected.insert(
                response.metadata_location.clone(),
                version_of(&response.metadata_location),
            );
        }
        // The original pending receipt and all four original metadata objects keep their versions.
        assert_eq!(after, expected);
        let again = replay().await.expect("replay finalized marker");
        assert_eq!(again.metadata_location, response.metadata_location);
        assert_eq!(again.metadata, response.metadata);
        assert_eq!(catalog.object_versions().await, after);
    }
}

#[tokio::test]
async fn future_reconciliation_depends_on_files_outside_the_trimmed_log() {
    for delete in [false, true] {
        let catalog = Catalog::new();
        for version in 1..=3 {
            catalog
                .put(
                    version,
                    &metadata(version, &history(1..version), Some("2"), delete),
                )
                .await;
        }
        catalog.put(6, &metadata(6, &[], Some("2"), delete)).await;

        let base = serde_json::from_value(metadata(3, &history([1, 2]), Some("2"), delete))
            .expect("decode pre-switch base");
        let fourth = build_next(base, 4);
        assert_log(fourth.metadata.metadata_log(), &history([2, 3]));
        assert_log(&fourth.expired_metadata_logs, &history([1]));
        catalog.put(4, &fourth.metadata).await;

        let fifth = build_next(fourth.metadata, 5);
        assert_log(fifth.metadata.metadata_log(), &history([3, 4]));
        assert_log(&fifth.expired_metadata_logs, &history([2]));
        catalog.put(5, &fifth.metadata).await;

        let mut pointer = IcebergTablePointer::new(TABLE, path(4));
        pointer.previous_metadata_location = Some(path(3));
        pointer.last_sequence_number = 4;
        let tx_id = "018cc251-f400-7000-8000-000000000001";
        let tx = TransactionRecord::new_preparing(tx_id.into(), "synthetic-request".into())
            .with_table(TransactionTableEntry {
                table_uuid: TABLE,
                namespace: "fixture".into(),
                table_name: "table".into(),
                base_pointer_version: "fixture-pointer-version".into(),
                new_metadata_location: path(5),
                new_snapshot_id: Some(5),
                new_last_sequence_number: 5,
            });
        let tx_store = TransactionStoreImpl::scoped(Arc::clone(&catalog.storage));
        let created = tx_store
            .create(&tx)
            .await
            .expect("create preparing transaction");
        let CreateTransactionResult::Success { version } = created else {
            unreachable!("fixture transaction already exists")
        };
        catalog
            .point(&pointer.with_pending(PendingPointerUpdate {
                tx_id: tx_id.into(),
                metadata_location: path(5),
                snapshot_id: Some(5),
                last_sequence_number: 5,
                prepared_at:
                    DateTime::from_timestamp_millis(timestamp(5)).expect("fixture timestamp"),
            }))
            .await;

        catalog.assert_plan(4, [2, 3, 4, 5]).await;
        catalog.assert_walk(4, &[4, 3, 2, 1], 0).await;

        let committed = tx_store
            .compare_and_swap(&tx.commit(), &version)
            .await
            .expect("commit fixture transaction");
        assert!(matches!(committed, TransactionCasResult::Success { .. }));
        catalog.assert_plan(5, [3, 4, 5]).await;
        catalog.assert_walk(5, &[5, 4, 3, 2, 1], 0).await;

        let gc = catalog
            .gc()
            .clean_table(&TABLE, TENANT, WORKSPACE)
            .await
            .expect("run in-memory GC");
        assert_eq!(gc.skipped_due_to_policy, !delete);
        if delete {
            let swept = gc.orphan_result.expect("deletion enabled");
            assert_eq!(swept.orphans_found, 3);
            assert_eq!(swept.orphans_deleted, 3);
            assert_eq!(swept.orphans_failed, 0);
        } else {
            assert!(gc.orphan_result.is_none());
        }
        assert_future_reconciliation(&catalog, delete).await;
    }
}

async fn assert_future_reconciliation(catalog: &Catalog, delete: bool) {
    let (reachable, missing): (&[i64], _) = if delete {
        (&[5, 4, 3], 2)
    } else {
        (&[5, 4, 3, 2, 1], 0)
    };
    for version in 1..=6 {
        let location = path(version);
        let file = catalog
            .storage
            .head(&location)
            .await
            .expect("head metadata");
        assert_eq!(
            file.is_some(),
            !delete || reachable.contains(&version),
            "{location}"
        );
    }
    catalog.assert_walk(5, reachable, missing).await;

    let reconciler = IcebergReconciler::new(Arc::clone(&catalog.storage), catalog.pointer_store());
    let result = reconciler
        .reconcile_table(&TABLE, TENANT, WORKSPACE)
        .await
        .expect("reconcile future pointer");
    assert_eq!(result.metadata_entries_found, reachable.len());
    assert_eq!(result.receipts_created, reachable.len());
    assert_eq!(result.receipts_existing, 0);
    assert_eq!(result.receipts_failed, 0);
    assert_eq!(result.metadata_read_errors, missing);
    assert_eq!(result.metadata_parse_errors, 0);
    assert!(result.error.is_none());
    assert!(!result.depth_limit_reached);

    for version in 1..=6 {
        let location = path(version);
        let date = DateTime::<Utc>::from_timestamp_millis(timestamp(version))
            .expect("fixture timestamp")
            .date_naive();
        let key = CommitKey::from_metadata_location(&location);
        let receipt_path = CommittedReceipt::storage_path(date, &key);
        if reachable.contains(&version) {
            let bytes = catalog
                .storage
                .get(&receipt_path)
                .await
                .expect("read backfilled receipt");
            let receipt: CommittedReceipt =
                serde_json::from_slice(&bytes).expect("decode backfilled receipt");
            assert_eq!(receipt.table_uuid, TABLE);
            assert_eq!(receipt.commit_key, key);
            assert_eq!(receipt.metadata_location, location);
            assert_eq!(receipt.snapshot_id, Some(version));
            assert_eq!(
                receipt.previous_metadata_location,
                (version > 1).then(|| path(version - 1))
            );
        } else {
            assert!(
                catalog
                    .storage
                    .head(&receipt_path)
                    .await
                    .expect("head receipt")
                    .is_none(),
                "{location} should have no committed receipt"
            );
        }
    }
}
