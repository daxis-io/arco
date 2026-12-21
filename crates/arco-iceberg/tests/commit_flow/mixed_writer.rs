//! ADR-047 v2 mixed-writer qualification through the single-table REST route.

use super::*;
use arco_iceberg::pointer::CasResult;
use iceberg::spec::{FormatVersion, TableMetadata as UpstreamMetadata};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const KEY: &str = "018f0000-0000-7000-8000-000000000001";
const OTHER_KEY: &str = "018f0000-0000-7000-8000-000000000002";
const URI: &str = "/v1/arco/namespaces/sales/tables/orders";
const SNAPSHOT: i64 = 101;

async fn post(app: Router, key: &str, body: Value) -> (StatusCode, Option<String>, Value) {
    let response = app
        .oneshot(
            Request::post(URI)
                .header("X-Tenant-Id", "acme")
                .header("X-Workspace-Id", "analytics")
                .header("Idempotency-Key", key)
                .header("User-Agent", ORIGINAL_CLIENT)
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let retry = response
        .headers()
        .get("Retry-After")
        .map(|v| v.to_str().unwrap().to_owned());
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, retry, serde_json::from_slice(&body).unwrap())
}

async fn commit(app: Router, key: &str, body: Value) -> CommitTableResponse {
    let (status, retry, response) = post(app, key, body).await;
    assert_eq!((status, retry), (StatusCode::OK, None), "{response}");
    serde_json::from_value(response).unwrap()
}

fn main_requirement() -> Value {
    json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": SNAPSHOT})
}

fn set_owner(owner: &str) -> Value {
    json!({"action": "set-properties", "updates": {"owner": owner}})
}

fn change_owner(owner: &str) -> Value {
    json!({"requirements": [main_requirement()], "updates": [set_owner(owner)]})
}

struct InterruptedCommit {
    fixture: SingleTableHttpFixture,
    base: CommitTableResponse,
}

impl InterruptedCommit {
    async fn new(published: bool) -> Self {
        let fixture = SingleTableHttpFixture::new().await;
        let mut seed = commit_request(SNAPSHOT);
        let Some(TableUpdate::AddSnapshot { snapshot }) = seed.updates.first_mut() else {
            unreachable!("seed starts with an append");
        };
        snapshot
            .summary
            .insert("operation".to_string(), "append".to_string());
        seed.updates
            .push(serde_json::from_value(set_owner("base")).unwrap());
        let base = commit(
            fixture.app.clone(),
            &Uuid::now_v7().to_string(),
            serde_json::to_value(seed).unwrap(),
        )
        .await;

        let pointers = PointerStoreImpl::new(Arc::clone(&fixture.storage));
        let (pointer, version) = pointers.load(&fixture.table_uuid).await.unwrap().unwrap();
        assert_eq!(pointer.last_sequence_number, 1);
        assert_eq!(pointer.current_snapshot_id, Some(SNAPSHOT));
        assert_eq!(
            base.metadata
                .get("metadata-log")
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let key_hash = IdempotencyMarker::hash_key(KEY);
        let dir = base.metadata_location.rsplit_once('/').unwrap().0;
        let original = format!("{dir}/2-{key_hash}.metadata.json");
        let takeover_prefix = format!("{dir}/{}-{key_hash}-", if published { 3 } else { 2 });
        let backend = TakeoverRaceBackend {
            inner: (*fixture.backend).clone(),
            ..TakeoverRaceBackend::new(TakeoverRaceSetup {
                mode: if published {
                    RaceMode::OriginalCoveredBeforeRetry
                } else {
                    RaceMode::OriginalDiesBeforePointerCas
                },
                marker_path: IdempotencyMarker::storage_path(&fixture.table_uuid, &key_hash),
                pointer_path: IcebergTablePointer::storage_path(&fixture.table_uuid),
                base_metadata_path: base.metadata_location.clone(),
                original_metadata_path: original.clone(),
                original_metadata_location: original.clone(),
                takeover_metadata_path_prefix: takeover_prefix.clone(),
                takeover_metadata_location_prefix: takeover_prefix,
            })
        };
        backend.record_stored_pointer(version.as_str().to_owned(), pointer.clone());
        backend.enable();
        let backend = Arc::new(backend);
        let app = SingleTableHttpFixture::router(backend.clone());
        let attempt = tokio::spawn(post(app, KEY, change_owner("original")));
        if published {
            within(
                "REST writer published",
                backend.latches.original_committed.wait(),
            )
            .await;
        } else {
            within(
                "REST writer at grant CAS",
                backend.latches.original_cas_entered.wait(),
            )
            .await;
        }
        attempt.abort();
        assert!(
            within("abort REST request", attempt)
                .await
                .unwrap_err()
                .is_cancelled()
        );

        let interrupted = Self { fixture, base };
        let (marker, _) = interrupted.marker().await;
        assert_eq!(
            marker.base_metadata_location,
            interrupted.base.metadata_location
        );
        assert_eq!(marker.metadata_location, original);
        assert_eq!(marker.status, IdempotencyStatus::InProgress);
        assert!(marker.is_stale(chrono::Duration::minutes(10)));
        assert!(marker.response_metadata_location.is_none());
        assert_eq!(
            interrupted
                .permit(&marker)
                .await
                .get("state")
                .and_then(Value::as_str),
            Some(if published { "Publishing" } else { "Open" })
        );
        assert_eq!(
            interrupted
                .metadata(&original)
                .await
                .pointer("/properties/owner")
                .and_then(Value::as_str),
            Some("original")
        );
        let head = interrupted.pointer().await;
        if published {
            assert_ne!(head.1, version);
            assert_eq!(head.0.current_metadata_location, original);
        } else {
            assert_eq!(head, (pointer, version));
        }
        interrupted
    }

    fn restart(&self) -> Router {
        SingleTableHttpFixture::router(self.fixture.backend.clone())
    }

    async fn pointer(&self) -> (IcebergTablePointer, ObjectVersion) {
        PointerStoreImpl::new(Arc::clone(&self.fixture.storage))
            .load(&self.fixture.table_uuid)
            .await
            .unwrap()
            .unwrap()
    }

    async fn marker(&self) -> (IdempotencyMarker, ObjectVersion) {
        IdempotencyStoreImpl::new(Arc::clone(&self.fixture.storage))
            .load(&self.fixture.table_uuid, &IdempotencyMarker::hash_key(KEY))
            .await
            .unwrap()
            .unwrap()
    }

    fn scope(&self, path: &str) -> String {
        format!(
            "tenant={}/workspace={}/{path}",
            self.fixture.tenant, self.fixture.workspace
        )
    }

    async fn permit(&self, marker: &IdempotencyMarker) -> Value {
        let path = self.scope(&format!(
            "_catalog/iceberg_idempotency/{}/publication/v1/{}.permit",
            self.fixture.table_uuid, marker.event_id
        ));
        serde_json::from_slice(&self.fixture.backend.get(&path).await.unwrap()).unwrap()
    }

    async fn metadata(&self, location: &str) -> Value {
        serde_json::from_slice(&self.fixture.backend.get(location).await.unwrap()).unwrap()
    }

    async fn publish_upstream(&self, update: Value) -> (String, Bytes) {
        self.publish_successor("upstream.metadata.json", update, None)
            .await
    }

    /// Publishes `update` over the current head as `file`. `dropped` removes
    /// that entry from the successor's metadata log, a synthetic pruning of
    /// the publication proof. Every other log entry is kept.
    async fn publish_successor(
        &self,
        file: &str,
        update: Value,
        dropped: Option<&str>,
    ) -> (String, Bytes) {
        let (base_pointer, version) = self.pointer().await;
        let base_bytes = self
            .fixture
            .backend
            .get(&base_pointer.current_metadata_location)
            .await
            .unwrap();
        let base: UpstreamMetadata = serde_json::from_slice(&base_bytes).unwrap();
        let requirement: iceberg::TableRequirement =
            serde_json::from_value(main_requirement()).unwrap();
        requirement.check(Some(&base)).unwrap();
        let update: iceberg::TableUpdate = serde_json::from_value(update).unwrap();
        let built = update
            .apply(
                base.clone()
                    .into_builder(Some(base_pointer.current_metadata_location.clone())),
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(built.expired_metadata_logs.is_empty());
        // Unpruned successors keep the library's exact serialization. Only the
        // synthetic pruning path rewrites the document, and it does so as a Value.
        let bytes = match dropped {
            None => Bytes::from(serde_json::to_vec(&built.metadata).unwrap()),
            Some(dropped) => {
                let mut pruned = serde_json::to_value(&built.metadata).unwrap();
                let log = pruned
                    .get_mut("metadata-log")
                    .unwrap()
                    .as_array_mut()
                    .unwrap();
                let before = log.len();
                log.retain(|entry| {
                    entry.get("metadata-file").and_then(Value::as_str) != Some(dropped)
                });
                assert_eq!(log.len() + 1, before, "exactly one entry is dropped");
                Bytes::from(serde_json::to_vec(&pruned).unwrap())
            }
        };
        let json: Value = serde_json::from_slice(&bytes).unwrap();
        let candidate: UpstreamMetadata = serde_json::from_slice(&bytes).unwrap();
        if dropped.is_none() {
            assert_eq!(candidate, built.metadata);
        }
        assert_eq!(candidate.format_version(), FormatVersion::V2);
        assert_eq!(candidate.uuid(), base.uuid());
        assert_eq!(
            candidate.last_sequence_number(),
            base.last_sequence_number()
        );
        assert_eq!(candidate.current_snapshot_id(), Some(SNAPSHOT));
        if dropped.is_none() {
            assert!(candidate.metadata_log().starts_with(base.metadata_log()));
        }
        self.assert_snapshot_state(&json);
        let log = json.get("metadata-log").unwrap().as_array().unwrap();
        assert_eq!(
            log.len(),
            base.metadata_log().len() + 1 - usize::from(dropped.is_some())
        );
        if let Some(dropped) = dropped {
            assert!(
                log.iter().all(
                    |entry| entry.get("metadata-file").and_then(Value::as_str) != Some(dropped)
                )
            );
        }
        assert_eq!(
            log.last().unwrap(),
            &json!({
                "metadata-file": base_pointer.current_metadata_location,
                "timestamp-ms": base.last_updated_ms()
            })
        );

        // Fixture-only publication of exact library bytes through Arco's pointer store.
        let location = format!("{}/metadata/{file}", base.location());
        let pointer = IcebergTablePointer {
            current_metadata_location: location.clone(),
            previous_metadata_location: Some(base_pointer.current_metadata_location),
            updated_at: chrono::Utc::now(),
            updated_by: UpdateSource::Unknown,
            selected_publication: None,
            ..base_pointer
        };
        self.install_head(pointer, &version, bytes.clone()).await;
        assert_eq!(self.fixture.backend.get(&location).await.unwrap(), bytes);
        (location, bytes)
    }

    async fn install_head(
        &self,
        pointer: IcebergTablePointer,
        version: &ObjectVersion,
        bytes: Bytes,
    ) {
        let prefix = self.scope("");
        assert!(matches!(
            self.fixture
                .storage
                .put(
                    pointer
                        .current_metadata_location
                        .strip_prefix(&prefix)
                        .unwrap(),
                    bytes,
                    WritePrecondition::DoesNotExist
                )
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
        let pointers = PointerStoreImpl::new(Arc::clone(&self.fixture.storage));
        let CasResult::Success { new_version } = pointers
            .compare_and_swap(&self.fixture.table_uuid, version, &pointer)
            .await
            .unwrap()
        else {
            unreachable!("install fixture head against the observed version");
        };
        assert_ne!(&new_version, version);
        assert_eq!(self.pointer().await, (pointer, new_version));
    }

    fn assert_snapshot_state(&self, metadata: &Value) {
        for field in ["current-snapshot-id", "snapshots", "snapshot-log", "refs"] {
            assert_eq!(
                metadata.get(field).unwrap(),
                self.base.metadata.get(field).unwrap(),
                "{field}"
            );
        }
        assert_eq!(
            metadata
                .pointer("/refs/main/snapshot-id")
                .and_then(Value::as_i64),
            Some(SNAPSHOT)
        );
    }

    /// Every stored object path with its version, sorted.
    fn object_versions(&self) -> Vec<(String, String)> {
        let mut versions: Vec<_> = self
            .fixture
            .backend
            .paths()
            .into_iter()
            .map(|path| {
                let version = self.fixture.backend.version(&path).unwrap();
                (path, version)
            })
            .collect();
        versions.sort();
        versions
    }

    fn assert_no_mutations(&self) {
        assert!(
            self.fixture
                .backend
                .operations()
                .iter()
                .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
        );
    }

    async fn assert_committed(&self, marker_event: ulid::Ulid, result: &CommitTableResponse) {
        let (marker, _) = self.marker().await;
        assert_eq!(marker.status, IdempotencyStatus::Committed);
        assert_eq!(marker.event_id, marker_event);
        assert_eq!(
            marker.response_metadata_location.as_deref(),
            Some(result.metadata_location.as_str())
        );
        assert_eq!(
            self.metadata(&result.metadata_location).await,
            result.metadata
        );
        self.assert_snapshot_state(&result.metadata);
    }

    async fn assert_read_only_replay(&self, expected: &CommitTableResponse) {
        let head = self.pointer().await;
        let (_, marker_version) = self.marker().await;
        self.fixture.backend.clear_operations();
        let replay = commit(self.restart(), KEY, change_owner("original")).await;
        assert_eq!(replay.metadata_location, expected.metadata_location);
        assert_eq!(replay.metadata, expected.metadata);
        assert_eq!(self.pointer().await, head);
        assert_eq!(self.marker().await.1, marker_version);
        self.assert_no_mutations();
    }
}

#[tokio::test]
async fn mixed_writer_arco_successor_allows_unpublished_takeover() {
    let run = InterruptedCommit::new(false).await;
    let (original, original_version) = run.marker().await;
    let other = commit(run.restart(), OTHER_KEY, change_owner("other")).await;
    let (head, version) = run.pointer().await;
    assert_eq!(head.current_metadata_location, other.metadata_location);
    assert_eq!(
        head.previous_metadata_location.as_deref(),
        Some(run.base.metadata_location.as_str())
    );
    assert_eq!(head.last_sequence_number, 2);
    run.assert_snapshot_state(&other.metadata);

    run.fixture.backend.clear_operations();
    let result = commit(run.restart(), KEY, change_owner("original")).await;
    let (settled, settled_version) = run.marker().await;
    assert_ne!(settled.event_id, original.event_id);
    assert_ne!(settled_version, original_version);
    assert_ne!(result.metadata_location, original.metadata_location);
    assert_eq!(run.permit(&original).await["state"], "Retired");
    assert_eq!(run.permit(&settled).await["state"], "Publishing");
    run.assert_committed(settled.event_id, &result).await;
    let (new_head, new_version) = run.pointer().await;
    assert_ne!(new_version, version);
    assert_eq!(new_head.current_metadata_location, result.metadata_location);
    assert_eq!(
        new_head.previous_metadata_location,
        Some(other.metadata_location)
    );
    assert_eq!(new_head.last_sequence_number, 3);
    assert_eq!(new_head.current_snapshot_id, head.current_snapshot_id);
    assert_eq!(new_head.refs, head.refs);
    assert_eq!(result.metadata["properties"]["owner"], "original");
    let pointer_path = run.scope(&IcebergTablePointer::storage_path(&run.fixture.table_uuid));
    let pointer_writes = run.fixture.backend.operations().iter().filter(|op| {
        matches!(op, StorageOp::Put { path, precondition: WritePrecondition::MatchesVersion(_), .. } if path == &pointer_path)
    }).count();
    assert_eq!(pointer_writes, 2, "fence and publication");
    run.assert_read_only_replay(&result).await;
}

#[tokio::test]
async fn mixed_writer_equal_sequence_blocks_unpublished_takeover() {
    let run = InterruptedCommit::new(false).await;
    let (location, bytes) = run.publish_upstream(set_owner("upstream")).await;
    let head = run.pointer().await;
    assert_eq!(head.0.last_sequence_number, 1);
    assert_eq!(
        run.metadata(&location).await["properties"]["owner"],
        "upstream"
    );
    let (original, marker_version) = run.marker().await;

    for _ in 0..2 {
        run.fixture.backend.clear_operations();
        let (status, retry, body) = post(run.restart(), KEY, change_owner("original")).await;
        assert_eq!(
            (status, retry.as_deref()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("600")),
            "{body}"
        );
        // Check the retry's own trace before any verification read below.
        let trace = run.fixture.backend.operations();
        assert!(
            trace.iter().any(|op| {
                matches!(op, StorageOp::Get { path } if path == &run.base.metadata_location)
            }),
            "retry reads the pointer-anchored predecessor"
        );
        assert!(
            trace
                .iter()
                .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. })),
            "retry records no puts or deletes"
        );
        assert_eq!(run.pointer().await, head);
        let (retained, version) = run.marker().await;
        assert_eq!(version, marker_version);
        assert_eq!(retained.event_id, original.event_id);
        assert_eq!(retained.status, IdempotencyStatus::InProgress);
        assert_eq!(run.permit(&retained).await["state"], "Open");
        assert_eq!(run.fixture.backend.get(&location).await.unwrap(), bytes);
    }
    run.assert_no_mutations();

    // A distinct, unrelated operation shows the natural head is readable by REST commit.
    let probe = commit(run.restart(), OTHER_KEY, change_owner("probe")).await;
    let (new_head, _) = run.pointer().await;
    assert_eq!(
        new_head.previous_metadata_location.as_deref(),
        Some(location.as_str())
    );
    assert_eq!(probe.metadata["properties"]["owner"], "probe");
    run.assert_snapshot_state(&probe.metadata);
    assert_eq!(run.marker().await.1, marker_version);
}

#[tokio::test]
async fn mixed_writer_equal_sequence_replays_covered_publication() {
    let run = InterruptedCommit::new(true).await;
    let (original, marker_version) = run.marker().await;
    let (location, bytes) = run.publish_upstream(set_owner("upstream")).await;
    let head = run.pointer().await;
    assert_eq!(head.0.last_sequence_number, 2);
    assert_eq!(
        head.0.previous_metadata_location.as_deref(),
        Some(original.metadata_location.as_str())
    );

    run.fixture.backend.clear_operations();
    let replayed = commit(run.restart(), KEY, change_owner("original")).await;
    assert_eq!(replayed.metadata_location, original.metadata_location);
    assert_eq!(replayed.metadata["properties"]["owner"], "original");
    run.assert_committed(original.event_id, &replayed).await;
    let receipt_key = CommitKey::from_metadata_location(&original.metadata_location);
    let receipt_suffix = format!("/iceberg/committed/{receipt_key}.json");
    let receipt_path = run
        .fixture
        .backend
        .paths()
        .into_iter()
        .find(|path| path.ends_with(&receipt_suffix))
        .expect("recovered receipt");
    let receipt: CommittedReceipt =
        serde_json::from_slice(&run.fixture.backend.get(&receipt_path).await.unwrap()).unwrap();
    assert_eq!(receipt.event_id, original.event_id);
    assert_eq!(receipt.metadata_location, original.metadata_location);
    assert_eq!(
        receipt.previous_metadata_location.as_deref(),
        Some(run.base.metadata_location.as_str())
    );
    assert_eq!(receipt.snapshot_id, Some(SNAPSHOT));
    assert_ne!(run.marker().await.1, marker_version);
    assert_eq!(run.pointer().await, head);
    assert_eq!(run.fixture.backend.get(&location).await.unwrap(), bytes);
    assert_eq!(
        run.metadata(&location).await["properties"]["owner"],
        "upstream"
    );
    assert!(run.fixture.backend.operations().iter().all(|op| {
        !matches!(op, StorageOp::Put { path, .. } if path.ends_with(".metadata.json") || path.ends_with(&IcebergTablePointer::storage_path(&run.fixture.table_uuid)))
    }));
    run.assert_read_only_replay(&replayed).await;
}

#[tokio::test]
async fn mixed_writer_omitted_empty_properties_blocks_equal_sequence_takeover() {
    let run = InterruptedCommit::new(false).await;
    let (location, bytes) = run
        .publish_upstream(json!({
            "action": "remove-properties", "removals": ["owner"]
        }))
        .await;
    assert!(run.metadata(&location).await.get("properties").is_none());
    assert!(
        !String::from_utf8_lossy(&bytes).contains("\"properties\""),
        "raw upstream bytes omit the field"
    );
    let head = run.pointer().await;
    let (original, marker_version) = run.marker().await;

    for _ in 0..2 {
        run.fixture.backend.clear_operations();
        let (status, retry, body) = post(run.restart(), KEY, change_owner("original")).await;
        assert_eq!(
            (status, retry.as_deref()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("600")),
            "{body}"
        );
        assert!(!body.to_string().contains("missing field"), "{body}");
        assert!(
            run.fixture.backend.operations().iter().any(|op| {
                matches!(op, StorageOp::Get { path } if path == &run.base.metadata_location)
            }),
            "retry reads the pointer-anchored predecessor"
        );
        run.assert_no_mutations();
        assert_eq!(run.pointer().await, head);
        let (retained, version) = run.marker().await;
        assert_eq!(version, marker_version);
        assert_eq!(retained.event_id, original.event_id);
        assert_eq!(retained.status, IdempotencyStatus::InProgress);
        assert_eq!(run.permit(&retained).await["state"], "Open");
        assert_eq!(run.fixture.backend.get(&location).await.unwrap(), bytes);
        run.assert_snapshot_state(&run.metadata(&location).await);
    }

    // A distinct, unrelated operation shows the omitted-properties head is readable.
    let probe = commit(run.restart(), OTHER_KEY, change_owner("probe")).await;
    let (new_head, _) = run.pointer().await;
    assert_eq!(
        new_head.previous_metadata_location.as_deref(),
        Some(location.as_str())
    );
    assert_eq!(probe.metadata["properties"]["owner"], "probe");
    run.assert_snapshot_state(&probe.metadata);
    assert_eq!(run.marker().await.1, marker_version);
}

#[tokio::test]
async fn mixed_writer_pruned_history_fresh_claim_blocks_equal_sequence_redo() {
    // Setup is synthetic where marked: K publishes once, K's historical marker
    // is deleted, and the publication proof is pruned from the metadata log.
    // Then K is claimed afresh with an Open permit and an equal-sequence
    // successor links that claim's base. Only the sequence check stands between
    // this retry and a second publication of K.
    let run = InterruptedCommit::new(true).await;
    let (original, _) = run.marker().await;
    let other = commit(run.restart(), OTHER_KEY, change_owner("other")).await;
    // Creation, seed and original entries precede other.
    assert_eq!(other.metadata["metadata-log"].as_array().unwrap().len(), 3);
    let key_hash = IdempotencyMarker::hash_key(KEY);

    let (pruned_location, pruned_bytes) = run
        .publish_successor(
            "pruned.metadata.json",
            set_owner("pruned"),
            Some(&original.metadata_location),
        )
        .await;
    let pruned_head = run.pointer().await;
    assert_eq!(pruned_head.0.current_metadata_location, pruned_location);
    assert_eq!(pruned_head.0.last_sequence_number, 3);
    let pruned_metadata = run.metadata(&pruned_location).await;
    let pruned_log = pruned_metadata["metadata-log"].as_array().unwrap();
    assert_eq!(pruned_log.len(), 3, "creation, seed and other remain");
    assert!(
        pruned_log
            .iter()
            .all(|entry| entry["metadata-file"] != original.metadata_location.as_str())
    );

    // Synthetic: delete K's historical marker, as if its record were lost.
    run.fixture
        .storage
        .delete(&IdempotencyMarker::storage_path(
            &run.fixture.table_uuid,
            &key_hash,
        ))
        .await
        .expect("delete historical marker");

    // Claim K afresh. The metadata PUT fails, so the claim keeps an Open permit.
    let dir = pruned_location.rsplit_once('/').unwrap().0;
    let claim_location = format!("{dir}/4-{key_hash}.metadata.json");
    run.fixture.backend.inject_failure(&claim_location);
    let (status, retry, body) = post(run.restart(), KEY, change_owner("original")).await;
    assert_eq!(
        (status, retry),
        (StatusCode::INTERNAL_SERVER_ERROR, None),
        "{body}"
    );
    run.fixture.backend.clear_failures();
    let (claim, claim_version) = run.marker().await;
    assert_ne!(claim.event_id, original.event_id);
    assert_eq!(claim.base_metadata_location, pruned_location);
    assert_eq!(claim.metadata_location, claim_location);
    assert_eq!(claim.status, IdempotencyStatus::InProgress);
    assert_eq!(run.permit(&claim).await["state"], "Open");

    // Synthetic: backdate the fresh claim so the retry takes the stale-claim
    // path. An in-progress claim would return the same 503 for any reason.
    let backdated = IdempotencyMarker {
        started_at: chrono::Utc::now() - chrono::Duration::minutes(20),
        ..claim
    };
    assert!(matches!(
        IdempotencyStoreImpl::new(Arc::clone(&run.fixture.storage))
            .finalize(&backdated, &claim_version)
            .await
            .unwrap(),
        FinalizeResult::Success { .. }
    ));
    let (marker, marker_version) = run.marker().await;
    assert!(marker.is_stale(chrono::Duration::minutes(10)));

    // Parseable equal-sequence successor that directly links the claim's base.
    let (equal_location, equal_bytes) = run
        .publish_successor("equal.metadata.json", set_owner("upstream"), None)
        .await;
    let head = run.pointer().await;
    assert_eq!(head.0.last_sequence_number, 3);
    assert_eq!(
        head.0.previous_metadata_location.as_deref(),
        Some(pruned_location.as_str())
    );

    let before_objects = run.object_versions();
    for _ in 0..2 {
        run.fixture.backend.clear_operations();
        let (status, retry, body) = post(run.restart(), KEY, change_owner("original")).await;
        assert_eq!(
            (status, retry.as_deref()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("600")),
            "{body}"
        );
        // Inspect the retry's own trace before any verification read below,
        // so the predecessor read cannot be the fixture's own get.
        let trace = run.fixture.backend.operations();
        assert!(
            trace
                .iter()
                .any(|op| matches!(op, StorageOp::Get { path } if path == &pruned_location)),
            "retry reads the pointer-anchored predecessor"
        );
        assert!(
            trace
                .iter()
                .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. })),
            "retry records no puts or deletes"
        );

        assert_eq!(run.pointer().await, head);
        let (retained, version) = run.marker().await;
        assert_eq!(version, marker_version);
        assert_eq!(retained.event_id, marker.event_id);
        assert_eq!(retained.status, IdempotencyStatus::InProgress);
        assert_eq!(run.permit(&retained).await["state"], "Open");
        assert_eq!(
            run.fixture.backend.get(&pruned_location).await.unwrap(),
            pruned_bytes
        );
        assert_eq!(
            run.fixture.backend.get(&equal_location).await.unwrap(),
            equal_bytes
        );
        run.assert_snapshot_state(&run.metadata(&equal_location).await);
        assert_eq!(run.object_versions(), before_objects);
    }
    run.assert_no_mutations();
}

#[derive(Clone, Copy)]
enum PublicationCasFault {
    BeforeApply,
    AfterApply,
    ConditionalRefusal,
}

/// Injects a pointer CAS fault and, for one successor, a pruned
/// log in the metadata builder's input. Stored metadata and its digest are
/// always produced together by the real REST writer.
struct PublicationBackend {
    inner: Arc<TracingMemoryBackend>,
    pointer_path: String,
    next_cas_fault: Mutex<Option<PublicationCasFault>>,
    prune_on_read: Mutex<Option<(String, String)>>,
}

impl PublicationBackend {
    fn new(fixture: &SingleTableHttpFixture, fault: Option<PublicationCasFault>) -> Self {
        let pointer = IcebergTablePointer::storage_path(&fixture.table_uuid);
        let pointer_path = format!(
            "tenant={}/workspace={}/{pointer}",
            fixture.tenant, fixture.workspace
        );
        Self {
            inner: fixture.backend.clone(),
            pointer_path,
            next_cas_fault: Mutex::new(fault),
            prune_on_read: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for PublicationBackend {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        let bytes = self.inner.get(path).await?;
        let prune = self
            .prune_on_read
            .lock()
            .unwrap()
            .take_if(|(head, _)| head == path);
        let Some((_, removed)) = prune else {
            return Ok(bytes);
        };
        let mut metadata: Value = serde_json::from_slice(&bytes).unwrap();
        let log = metadata
            .get_mut("metadata-log")
            .and_then(Value::as_array_mut)
            .unwrap();
        let before = log.len();
        log.retain(|entry| {
            entry.get("metadata-file").and_then(Value::as_str) != Some(removed.as_str())
        });
        assert_eq!(log.len() + 1, before);
        Ok(Bytes::from(serde_json::to_vec(&metadata).unwrap()))
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> CoreResult<(Bytes, ObjectMeta)> {
        self.inner.get_snapshot(path, max_bytes).await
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
        let fault = if path == self.pointer_path {
            assert!(matches!(precondition, WritePrecondition::MatchesVersion(_)));
            self.next_cas_fault.lock().unwrap().take()
        } else {
            None
        };
        if matches!(fault, Some(PublicationCasFault::BeforeApply)) {
            return Err(CoreError::Internal {
                message: "pointer CAS never reached storage".into(),
            });
        }
        if matches!(fault, Some(PublicationCasFault::ConditionalRefusal)) {
            let pointer: IcebergTablePointer = serde_json::from_slice(&data).unwrap();
            let selected = pointer.selected_publication.unwrap();
            let suffix = format!("/publication/v1/{}.receipt", selected.event_id);
            assert!(self.inner.paths().iter().any(|key| key.ends_with(&suffix)));
            let version = self.inner.version(path).unwrap();
            let WritePrecondition::MatchesVersion(expected) = precondition else {
                unreachable!("publication CAS has a version precondition");
            };
            assert_eq!(version, expected);
            // S3 can reject every If-Match contender with ConditionalRequestConflict.
            return Ok(WriteResult::PreconditionFailed {
                current_version: version,
            });
        }
        let result = self.inner.put(path, data, precondition).await?;
        if matches!(fault, Some(PublicationCasFault::AfterApply)) {
            assert!(matches!(result, WriteResult::Success { .. }));
            return Err(CoreError::Internal {
                message: "lost pointer CAS acknowledgement".into(),
            });
        }
        Ok(result)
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

async fn publication_fixture(
    fault: PublicationCasFault,
) -> (InterruptedCommit, Arc<PublicationBackend>) {
    let fixture = SingleTableHttpFixture::new().await;
    let mut seed = commit_request(SNAPSHOT);
    let Some(TableUpdate::AddSnapshot { snapshot }) = seed.updates.first_mut() else {
        unreachable!();
    };
    snapshot.summary.insert("operation".into(), "append".into());
    let base = commit(
        fixture.app.clone(),
        &Uuid::now_v7().to_string(),
        serde_json::to_value(seed).unwrap(),
    )
    .await;
    let backend = Arc::new(PublicationBackend::new(&fixture, Some(fault)));
    let run = InterruptedCommit { fixture, base };
    let head_before = run.pointer().await;
    let (status, retry, body) = post(
        SingleTableHttpFixture::router_with_receipts(backend.clone(), true),
        KEY,
        change_owner("original"),
    )
    .await;
    assert_eq!(retry, None);
    let (marker, _) = run.marker().await;
    if matches!(fault, PublicationCasFault::ConditionalRefusal) {
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body.pointer("/error/message").and_then(Value::as_str),
            Some("Table pointer was updated by another writer")
        );
        assert_eq!(marker.status, IdempotencyStatus::Failed);
    } else {
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(marker.status, IdempotencyStatus::InProgress);
    }
    assert_eq!(
        run.permit(&marker)
            .await
            .get("state")
            .and_then(Value::as_str),
        Some("Publishing")
    );
    let head = run.pointer().await;
    if matches!(fault, PublicationCasFault::AfterApply) {
        assert_eq!(head.0.current_metadata_location, marker.metadata_location);
        assert_eq!(
            head.0.selected_publication.unwrap().event_id,
            marker.event_id
        );
    } else {
        assert_eq!(head, head_before);
    }
    (run, backend)
}

async fn participating_pruned_head(
    run: &InterruptedCommit,
    backend: &Arc<PublicationBackend>,
    original: &IdempotencyMarker,
) -> CommitTableResponse {
    let app = SingleTableHttpFixture::router_with_receipts(backend.clone(), true);
    let successor = commit(app.clone(), OTHER_KEY, change_owner("successor")).await;
    assert!(
        successor
            .metadata
            .get("metadata-log")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .any(|entry| entry.get("metadata-file").and_then(Value::as_str)
                == Some(original.metadata_location.as_str()))
    );
    *backend.prune_on_read.lock().unwrap() = Some((
        successor.metadata_location,
        original.metadata_location.clone(),
    ));
    let pruned = commit(app, &Uuid::now_v7().to_string(), change_owner("pruned")).await;
    assert!(backend.prune_on_read.lock().unwrap().is_none());
    assert!(
        pruned
            .metadata
            .get("metadata-log")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .all(|entry| entry.get("metadata-file").and_then(Value::as_str)
                != Some(original.metadata_location.as_str()))
    );
    assert_eq!(
        run.metadata(&pruned.metadata_location).await,
        pruned.metadata
    );
    pruned
}

async fn committed_event(
    fixture: &SingleTableHttpFixture,
    response: &CommitTableResponse,
) -> CommittedReceipt {
    let date = chrono::DateTime::from_timestamp_millis(
        response
            .metadata
            .get("last-updated-ms")
            .and_then(Value::as_i64)
            .unwrap(),
    )
    .unwrap()
    .date_naive();
    let key = CommitKey::from_metadata_location(&response.metadata_location);
    let path = CommittedReceipt::storage_path(date, &key);
    serde_json::from_slice(&fixture.storage.get(&path).await.unwrap()).unwrap()
}

#[tokio::test]
async fn selected_publication_replays_lost_ack_after_participating_pruning() {
    let (run, backend) = publication_fixture(PublicationCasFault::AfterApply).await;
    let (original, _) = run.marker().await;
    let original_metadata = run.metadata(&original.metadata_location).await;
    let pruned = participating_pruned_head(&run, &backend, &original).await;
    let head = run.pointer().await;
    assert_eq!(head.0.current_metadata_location, pruned.metadata_location);

    let writes = run
        .fixture
        .backend
        .operations()
        .into_iter()
        .filter(|op| {
            matches!(op, StorageOp::Put { path, precondition: WritePrecondition::DoesNotExist, .. }
            if path.ends_with(".receipt"))
        })
        .count();
    assert_eq!(
        writes, 3,
        "one immutable receipt write per participating attempt"
    );

    let marker_before = run.marker().await.1;
    let objects_before = run.object_versions();
    run.fixture.backend.clear_operations();
    let app = SingleTableHttpFixture::router_with_receipts(backend, true);
    let (status, retry, body) = post(app.clone(), KEY, change_owner("different")).await;
    assert_eq!((status, retry), (StatusCode::CONFLICT, None), "{body}");
    assert_eq!(
        body.pointer("/error/message").and_then(Value::as_str),
        Some("Idempotency-Key reused with different request payload")
    );
    assert!(body.get("metadata-location").is_none());
    assert!(body.get("metadata").is_none());
    run.assert_no_mutations();
    assert_eq!(run.object_versions(), objects_before);
    let (unsettled, version) = run.marker().await;
    assert_eq!(version, marker_before);
    assert_eq!(unsettled.event_id, original.event_id);
    assert_eq!(unsettled.status, IdempotencyStatus::InProgress);
    assert!(unsettled.response_metadata_location.is_none());

    run.fixture.backend.clear_operations();
    let result = commit(app.clone(), KEY, change_owner("original")).await;
    let writes: Vec<_> = run
        .fixture
        .backend
        .operations()
        .into_iter()
        .filter(|op| matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
        .collect();
    assert_eq!(writes.len(), 2, "{writes:?}");
    assert!(writes.iter().any(|op| matches!(op,
        StorageOp::Put { path, precondition: WritePrecondition::MatchesVersion(_), .. }
            if path.ends_with(&IdempotencyMarker::storage_path(&original.table_uuid, &original.idempotency_key_hash))
    )));
    assert!(writes.iter().any(|op| matches!(op,
        StorageOp::Put { path, precondition: WritePrecondition::DoesNotExist, .. }
            if path.contains("/committed/")
    )));
    assert_eq!(result.metadata_location, original.metadata_location);
    assert_eq!(result.metadata, original_metadata);
    assert_eq!(run.pointer().await, head);
    run.assert_committed(original.event_id, &result).await;
    let event = committed_event(&run.fixture, &result).await;
    assert_eq!(event.event_id, original.event_id);
    assert_eq!(event.metadata_location, original.metadata_location);
    assert_eq!(
        event.previous_metadata_location,
        Some(original.base_metadata_location)
    );

    run.fixture.backend.clear_operations();
    let replay = commit(app, KEY, change_owner("original")).await;
    assert_eq!(replay.metadata, result.metadata);
    assert_eq!(replay.metadata_location, result.metadata_location);
    run.assert_no_mutations();

    let legacy = commit(
        run.restart(),
        &Uuid::now_v7().to_string(),
        change_owner("legacy"),
    )
    .await;
    let legacy_head = run.pointer().await.0;
    assert_eq!(
        legacy_head.current_metadata_location,
        legacy.metadata_location
    );
    assert!(legacy_head.selected_publication.is_none());
}

async fn assert_unresolved_selected(run: &InterruptedCommit, app: Router) {
    let before = run.object_versions();
    run.fixture.backend.clear_operations();
    let (status, retry, body) = post(app, KEY, change_owner("original")).await;
    assert_eq!(
        (status, retry.as_deref()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("600")),
        "{body}"
    );
    run.assert_no_mutations();
    assert_eq!(run.object_versions(), before);
}

#[tokio::test]
async fn selected_publication_ignores_unselected_candidate_and_requires_coherent_pointer() {
    let (run, backend) = publication_fixture(PublicationCasFault::BeforeApply).await;
    let (marker, _) = run.marker().await;
    assert!(
        run.fixture
            .backend
            .paths()
            .iter()
            .any(|path| path.ends_with(&format!("{}.receipt", marker.event_id)))
    );
    assert_unresolved_selected(
        &run,
        SingleTableHttpFixture::router_with_receipts(backend, true),
    )
    .await;

    // The plain tracing backend reports the exact unsupported signal.
    run.fixture.backend.clear_operations();
    let (status, _, body) = post(
        SingleTableHttpFixture::router_with_receipts(run.fixture.backend.clone(), true),
        OTHER_KEY,
        change_owner("another"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    run.assert_no_mutations();
}

#[tokio::test]
async fn selected_publication_requires_intact_chain_target_and_exact_attempt() {
    let (run, backend) = publication_fixture(PublicationCasFault::AfterApply).await;
    let (original, version) = run.marker().await;
    participating_pruned_head(&run, &backend, &original).await;
    let app = SingleTableHttpFixture::router_with_receipts(backend, true);
    let (head, _) = run.pointer().await;
    let head_path = IcebergTablePointer::storage_path(&head.table_uuid);
    let mut detached = head.clone();
    detached.selected_publication = None;
    run.fixture
        .storage
        .put(
            &head_path,
            Bytes::from(serde_json::to_vec(&detached).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert_unresolved_selected(&run, app.clone()).await;
    run.fixture
        .storage
        .put(
            &head_path,
            Bytes::from(serde_json::to_vec(&head).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();

    let selected = head.selected_publication.as_ref().unwrap();
    let path = run.scope(&format!(
        "_catalog/iceberg_idempotency/{}/publication/v1/{}.receipt",
        head.table_uuid, selected.event_id
    ));
    let bytes = run.fixture.backend.get(&path).await.unwrap();
    run.fixture
        .backend
        .put(&path, Bytes::from_static(b"{}"), WritePrecondition::None)
        .await
        .unwrap();
    assert_unresolved_selected(&run, app.clone()).await;
    // A receipt whose digest matches but whose body has the wrong type.
    let mut mistyped = head.clone();
    mistyped.selected_publication.as_mut().unwrap().sha256 = hex::encode(Sha256::digest(b"{}"));
    run.fixture
        .storage
        .put(
            &head_path,
            Bytes::from(serde_json::to_vec(&mistyped).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert_unresolved_selected(&run, app.clone()).await;
    run.fixture
        .storage
        .put(
            &head_path,
            Bytes::from(serde_json::to_vec(&head).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    run.fixture
        .backend
        .put(&path, bytes, WritePrecondition::None)
        .await
        .unwrap();

    let bytes = run
        .fixture
        .backend
        .get(&original.metadata_location)
        .await
        .unwrap();
    let mut changed = bytes.to_vec();
    changed.push(b' ');
    run.fixture
        .backend
        .put(
            &original.metadata_location,
            Bytes::from(changed),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert_unresolved_selected(&run, app.clone()).await;
    run.fixture
        .backend
        .put(&original.metadata_location, bytes, WritePrecondition::None)
        .await
        .unwrap();

    let wrong_attempt = IdempotencyMarker {
        event_id: ulid::Ulid::new(),
        ..original
    };
    let store = IdempotencyStoreImpl::new(run.fixture.storage.clone());
    assert!(matches!(
        store.finalize(&wrong_attempt, &version).await.unwrap(),
        FinalizeResult::Success { .. }
    ));
    assert_unresolved_selected(&run, app).await;
}

#[tokio::test]
async fn selected_publication_conditional_refusal_caches_conflict_without_selecting_receipt() {
    let (run, backend) = publication_fixture(PublicationCasFault::ConditionalRefusal).await;
    let head = run.pointer().await;
    let (failed, failed_version) = run.marker().await;
    let staged_path = run.scope(&format!(
        "_catalog/iceberg_idempotency/{}/publication/v1/{}.receipt",
        failed.table_uuid, failed.event_id
    ));
    let staged_bytes = run.fixture.backend.get(&staged_path).await.unwrap();
    let staged_version = run.fixture.backend.version(&staged_path).unwrap();
    assert!(head.0.selected_publication.is_none());
    assert!(failed.response_metadata_location.is_none());

    let app = SingleTableHttpFixture::router_with_receipts(backend, true);
    run.fixture.backend.clear_operations();
    let (status, retry, body) = post(app.clone(), KEY, change_owner("original")).await;
    assert_eq!((status, retry), (StatusCode::CONFLICT, None), "{body}");
    assert_eq!(
        body.pointer("/error/message").and_then(Value::as_str),
        Some("Table pointer was updated by another writer")
    );
    run.assert_no_mutations();
    assert_eq!(run.marker().await.1, failed_version);

    // Model expiry of the failed marker. This is the same key and base,
    // so the new event cannot replace the previous attempt's metadata.
    run.fixture
        .storage
        .delete(&IdempotencyMarker::storage_path(
            &failed.table_uuid,
            &failed.idempotency_key_hash,
        ))
        .await
        .unwrap();
    run.fixture.backend.clear_operations();
    let (status, retry, body) = post(app.clone(), KEY, change_owner("original")).await;
    assert_eq!((status, retry), (StatusCode::CONFLICT, None), "{body}");
    assert_eq!(
        body.pointer("/error/message").and_then(Value::as_str),
        Some("Metadata file already exists for this commit")
    );
    let (fresh, fresh_version) = run.marker().await;
    assert_ne!(fresh.event_id, failed.event_id);
    assert_eq!(fresh.metadata_location, failed.metadata_location);
    assert_eq!(fresh.status, IdempotencyStatus::Failed);
    assert!(!run.fixture.backend.operations().iter().any(|operation| {
        matches!(operation, StorageOp::Put { path, .. }
            if path.ends_with(".receipt") || path.contains("/committed/") || path.ends_with(&IcebergTablePointer::storage_path(&failed.table_uuid)))
    }));
    run.fixture.backend.clear_operations();
    let (status, retry, body) = post(app, KEY, change_owner("original")).await;
    assert_eq!((status, retry), (StatusCode::CONFLICT, None), "{body}");
    assert_eq!(
        body.pointer("/error/message").and_then(Value::as_str),
        Some("Metadata file already exists for this commit")
    );
    run.assert_no_mutations();
    assert_eq!(run.marker().await.1, fresh_version);
    assert_eq!(run.pointer().await, head);
    assert_eq!(
        run.fixture.backend.version(&staged_path).unwrap(),
        staged_version
    );
    assert_eq!(
        run.fixture.backend.get(&staged_path).await.unwrap(),
        staged_bytes
    );

    let storage = Arc::clone(&run.fixture.storage);
    let gc =
        IdempotencyGarbageCollector::new(storage.clone(), Arc::new(PointerStoreImpl::new(storage)));
    run.fixture.backend.clear_operations();
    let table_markers = gc.list_markers(&failed.table_uuid).await.unwrap();
    assert_eq!(table_markers.len(), 2);
    let all_markers = gc.list_all_markers().await.unwrap();
    assert_eq!(all_markers.total_count, 2);
    assert_eq!(
        (
            all_markers.read_errors,
            all_markers.parse_errors,
            all_markers.path_mismatches
        ),
        (0, 0, 0)
    );
    assert!(!run.fixture.backend.operations().iter().any(|operation| {
        matches!(operation, StorageOp::Get { path } if path.contains("/publication/v1/"))
    }));
}

#[tokio::test]
async fn selected_publication_projects_no_snapshot_for_v1_sentinel() {
    let fixture = SingleTableHttpFixture::new().await;
    let pointers = PointerStoreImpl::new(Arc::clone(&fixture.storage));
    let (pointer, _) = pointers.load(&fixture.table_uuid).await.unwrap().unwrap();
    let bytes = fixture
        .backend
        .get(&pointer.current_metadata_location)
        .await
        .unwrap();
    let mut base: TableMetadata = serde_json::from_slice(&bytes).unwrap();
    base.format_version = 1;
    base.current_snapshot_id = Some(-1);
    fixture
        .backend
        .put(
            &pointer.current_metadata_location,
            Bytes::from(serde_json::to_vec(&base).unwrap()),
            WritePrecondition::None,
        )
        .await
        .unwrap();

    let backend = Arc::new(PublicationBackend::new(&fixture, None));
    let app = SingleTableHttpFixture::router_with_receipts(backend.clone(), true);
    let original = commit(
        app.clone(),
        OTHER_KEY,
        json!({"updates": [set_owner("original")]}),
    )
    .await;
    assert_eq!(original.metadata["current-snapshot-id"], -1);
    assert_eq!(committed_event(&fixture, &original).await.snapshot_id, None);

    let request = json!({"updates": [set_owner("lost-ack")]});
    *backend.next_cas_fault.lock().unwrap() = Some(PublicationCasFault::AfterApply);
    let (status, _, body) = post(app.clone(), KEY, request.clone()).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    let replay = commit(app, KEY, request).await;
    assert_eq!(replay.metadata["current-snapshot-id"], -1);
    assert_eq!(committed_event(&fixture, &replay).await.snapshot_id, None);
}
