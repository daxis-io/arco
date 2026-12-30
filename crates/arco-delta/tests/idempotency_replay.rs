//! Regression tests for idempotency replay around transient write failures.

#![allow(clippy::expect_used, clippy::unwrap_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::significant_drop_tightening)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker, require_new_format_writes,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{DeltaPaths, Error as CoreError, Result as CoreResult, ScopedStorage};
use arco_delta::{
    CommitDeltaRequest, DeltaCommitCoordinator, DeltaCoordinatorState, DeltaError, InflightCommit,
};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";

#[tokio::test]
async fn owner_replacement_fences_the_observed_head_and_replays_the_selected_log() {
    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).expect("scope");
    let coordinator = DeltaCommitCoordinator::new(storage, Uuid::now_v7());
    let key = Uuid::now_v7().to_string();
    let payload = Bytes::from_static(b"{\"commitInfo\":{}}\n");
    let first = coordinator
        .commit_owner_replacement(&key, -1, payload.clone(), Utc::now())
        .await
        .expect("first owner write");
    assert_eq!(first.version, 0);
    assert!(matches!(
        coordinator
            .commit_owner_replacement(&Uuid::now_v7().to_string(), -1, payload.clone(), Utc::now())
            .await,
        Err(DeltaError::Conflict { .. })
    ));
    assert_eq!(
        coordinator
            .recover_owner_replacement(&key)
            .await
            .expect("original receipt"),
        Some((0, payload))
    );
    assert_eq!(coordinator.finalized_version().await.expect("head"), 0);
}

#[tokio::test]
async fn owner_replacement_receipt_is_readable_after_coordinator_recovery() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scope");
    let table_id = Uuid::now_v7();
    let paths = DeltaPaths::legacy(table_id);
    let log_storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("analytical scope")
        .with_storage_prefix("approved")
        .expect("approved prefix");
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone())
        .with_log_storage(log_storage.clone());
    let key = Uuid::now_v7().to_string();
    let log = Bytes::from_static(b"{\"commitInfo\":{}}\n");
    // Root binding and reservation precede finalization.
    backend
        .fail_future_put_on_exact_path(&scoped_path(&coordinator_state_relative_path(table_id)), 3);

    assert!(
        coordinator
            .commit_owner_replacement(&key, -1, log.clone(), Utc::now())
            .await
            .is_err()
    );
    assert_eq!(
        coordinator
            .read_owner_replacement(&key)
            .await
            .expect("pending receipt"),
        None
    );
    assert_eq!(
        coordinator.finalized_version().await.expect("pending head"),
        -1
    );

    let receipt = Some((0, log));
    assert_eq!(
        coordinator
            .recover_owner_replacement(&key)
            .await
            .expect("recover"),
        receipt
    );
    assert_eq!(
        coordinator
            .read_owner_replacement(&key)
            .await
            .expect("read finalized"),
        receipt
    );
    let path = paths.delta_log_json(0).expect("log path");
    assert!(
        storage
            .head_raw(&path)
            .await
            .expect("catalog head")
            .is_none()
    );
    assert!(
        log_storage
            .head_raw(&path)
            .await
            .expect("analytical head")
            .is_some()
    );
}

#[derive(Debug, Default)]
struct FailOnceBackend {
    inner: MemoryBackend,
    fail_once_put_paths: Arc<Mutex<HashSet<String>>>,
    fail_put_attempts: Arc<Mutex<HashMap<String, VecDeque<usize>>>>,
    put_attempts: Arc<Mutex<HashMap<String, usize>>>,
}

impl FailOnceBackend {
    fn new() -> Self {
        Self::default()
    }

    fn fail_next_put_on_exact_path(&self, path: &str) {
        self.fail_once_put_paths
            .lock()
            .expect("lock")
            .insert(path.to_string());
    }

    fn fail_future_put_on_exact_path(&self, path: &str, offset: usize) {
        assert!(offset > 0, "offset must be 1-based");
        let completed_attempts = self
            .put_attempts
            .lock()
            .expect("lock")
            .get(path)
            .copied()
            .unwrap_or_default();
        let mut fail_put_attempts = self.fail_put_attempts.lock().expect("lock");
        fail_put_attempts
            .entry(path.to_string())
            .or_default()
            .push_back(completed_attempts + offset);
    }

    fn should_fail_put(&self, path: &str) -> bool {
        if self.fail_once_put_paths.lock().expect("lock").remove(path) {
            return true;
        }

        let attempt = {
            let mut put_attempts = self.put_attempts.lock().expect("lock");
            let current = put_attempts.entry(path.to_string()).or_insert(0);
            *current += 1;
            *current
        };

        let mut fail_put_attempts = self.fail_put_attempts.lock().expect("lock");
        let should_fail = fail_put_attempts
            .get(path)
            .and_then(|attempts| attempts.front().copied())
            == Some(attempt);
        if should_fail {
            let attempts = fail_put_attempts.get_mut(path).expect("attempt queue");
            let _ = attempts.pop_front();
            if attempts.is_empty() {
                fail_put_attempts.remove(path);
            }
            return true;
        }

        false
    }
}

#[async_trait]
impl StorageBackend for FailOnceBackend {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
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
        if self.should_fail_put(path) {
            return Err(CoreError::storage(format!(
                "injected write failure: {path}"
            )));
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

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn scoped_path(path: &str) -> String {
    format!("tenant={TENANT}/workspace={WORKSPACE}/{path}")
}

fn idempotency_record_relative_path(table_id: Uuid, idempotency_key: &str) -> String {
    let hash = sha256_hex(idempotency_key.as_bytes());
    let prefix = hash.get(0..2).unwrap_or("00");
    format!("delta/idempotency/{table_id}/{prefix}/{hash}.json")
}

fn coordinator_state_relative_path(table_id: Uuid) -> String {
    format!("delta/coordinator/{table_id}.json")
}

fn delta_log_relative_path(table_id: Uuid, version: i64) -> String {
    format!("tables/{table_id}/_delta_log/{version:020}.json")
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

#[tokio::test]
async fn owner_append_recovers_the_log_before_acknowledgement_and_keeps_its_version() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    let event_id = Uuid::now_v7().to_string();
    let payload = Bytes::from_static(b"{\"commitInfo\":{\"ts\":1}}\n");
    let record_path = idempotency_record_relative_path(table_id, &event_id);
    backend.fail_next_put_on_exact_path(&scoped_path(&record_path));

    assert!(
        coordinator
            .commit_owner_append(&event_id, payload.clone(), Utc::now())
            .await
            .is_err()
    );
    let log_path = delta_log_relative_path(table_id, 0);
    assert_eq!(storage.get_raw(&log_path).await.unwrap(), payload);
    assert_eq!(coordinator.finalized_version().await.unwrap(), -1);

    let recovered = DeltaCommitCoordinator::new(storage, table_id);
    let receipt = recovered
        .commit_owner_append(&event_id, payload.clone(), Utc::now())
        .await
        .unwrap();
    assert_eq!(receipt.version, 0);
    assert_eq!(receipt.delta_log_path, log_path);

    let other_id = Uuid::now_v7().to_string();
    assert_eq!(
        recovered
            .commit_owner_append(&other_id, payload.clone(), Utc::now())
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        recovered
            .commit_owner_append(&event_id, payload, Utc::now())
            .await
            .unwrap(),
        receipt
    );
    let changed = Bytes::from_static(b"{\"commitInfo\":{\"ts\":2}}\n");
    assert!(matches!(
        recovered
            .commit_owner_append(&event_id, changed, Utc::now())
            .await,
        Err(DeltaError::Conflict { .. })
    ));
    assert_eq!(recovered.finalized_version().await.unwrap(), 1);
}

#[tokio::test]
async fn owner_recovery_rejects_mismatched_log_beyond_pinned_versions() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    let payload = Bytes::from_static(b"{\"commitInfo\":{\"ts\":1}}\n");
    let pinned_max = arco_delta::coordinator::MAX_PINNED_DELTA_VERSION;
    for version in 0..=pinned_max {
        let key = Uuid::now_v7().to_string();
        let response = coordinator
            .commit_owner_append(&key, payload.clone(), Utc::now())
            .await
            .unwrap();
        assert_eq!(response.version, version);
    }

    let event = Uuid::now_v7().to_string();
    let record = idempotency_record_relative_path(table_id, &event);
    backend.fail_next_put_on_exact_path(&scoped_path(&record));
    assert!(
        coordinator
            .commit_owner_append(&event, payload.clone(), Utc::now())
            .await
            .is_err()
    );

    let log = delta_log_relative_path(table_id, pinned_max + 1);
    assert_eq!(storage.get_raw(&log).await.unwrap(), payload);
    storage
        .put_raw(
            &log,
            Bytes::from_static(b"{\"commitInfo\":{\"ts\":2}}\n"),
            WritePrecondition::None,
        )
        .await
        .unwrap();

    let recovered = coordinator
        .commit_owner_append(&event, payload, Utc::now())
        .await;
    assert!(
        matches!(recovered, Err(DeltaError::Conflict { .. })),
        "{recovered:?}"
    );
    assert_eq!(coordinator.finalized_version().await.unwrap(), pinned_max);
    assert!(storage.head_raw(&record).await.unwrap().is_none());
}

#[tokio::test]
async fn owner_append_group_recovers_one_version_and_every_member_receipt() {
    for interrupted_at in ["log", "member_receipt", "finalize"] {
        let backend = Arc::new(FailOnceBackend::new());
        let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
        let analytical_backend = Arc::new(FailOnceBackend::new());
        let log_storage =
            ScopedStorage::new(analytical_backend.clone(), TENANT, WORKSPACE).unwrap();
        let table_id = Uuid::now_v7();
        let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id)
            .with_log_storage(log_storage.clone());
        coordinator.ensure_root_authority().await.unwrap();
        let mut events = [
            (
                Uuid::now_v7(),
                Bytes::from_static(b"{\"add\":{\"path\":\"first.parquet\"}}\n"),
            ),
            (
                Uuid::now_v7(),
                Bytes::from_static(b"{\"add\":{\"path\":\"second.parquet\"}}\n"),
            ),
        ];
        events.sort_by_key(|(id, _)| *id);
        let log_path = delta_log_relative_path(table_id, 0);
        let marker = idempotency_record_relative_path(table_id, &events[1].0.to_string());
        match interrupted_at {
            "log" => analytical_backend.fail_next_put_on_exact_path(&scoped_path(&log_path)),
            "member_receipt" => backend.fail_next_put_on_exact_path(&scoped_path(&marker)),
            "finalize" => backend.fail_future_put_on_exact_path(
                &scoped_path(&coordinator_state_relative_path(table_id)),
                2,
            ),
            _ => unreachable!(),
        }
        assert!(
            coordinator
                .commit_owner_appends(&events, Utc::now())
                .await
                .is_err()
        );
        assert_eq!(
            coordinator.finalized_version().await.unwrap(),
            -1,
            "{interrupted_at}"
        );
        assert_native_commit_rejects_owner_batch(&coordinator, &storage, table_id).await;

        let other = (
            Uuid::now_v7(),
            Bytes::from_static(b"{\"add\":{\"path\":\"third.parquet\"}}\n"),
        );
        let next = DeltaCommitCoordinator::new(storage.clone(), table_id)
            .with_log_storage(log_storage.clone());
        let overlap = next
            .commit_owner_appends(&[events[1].clone(), other.clone()], Utc::now())
            .await
            .unwrap();
        assert_eq!(overlap[&events[1].0].version, 0, "{interrupted_at}");
        assert_eq!(overlap[&other.0].version, 1);
        let replays = next
            .commit_owner_appends(&events, Utc::now())
            .await
            .unwrap();
        assert_eq!(replays[&events[0].0], overlap[&events[1].0]);
        assert_eq!(replays[&events[1].0], overlap[&events[1].0]);
        assert_eq!(next.finalized_version().await.unwrap(), 1);

        assert!(storage.head_raw(&log_path).await.unwrap().is_none());
        let published = log_storage.get_raw(&log_path).await.unwrap();
        assert_eq!(
            published.as_ref(),
            [events[0].1.as_ref(), events[1].1.as_ref()].concat()
        );
        let ids = [events[0].0, events[1].0];
        next.verify_owner_appends(&ids, 0, &published)
            .await
            .unwrap();
        assert!(matches!(
            next.verify_owner_appends(&ids[..1], 0, &events[0].1).await,
            Err(DeltaError::Conflict { .. })
        ));
        assert!(matches!(
            next.commit_owner_appends(&[(events[1].0, other.1.clone())], Utc::now())
                .await,
            Err(DeltaError::Conflict { .. })
        ));
    }
}

async fn assert_native_commit_rejects_owner_batch(
    coordinator: &DeltaCommitCoordinator,
    storage: &ScopedStorage,
    table_id: Uuid,
) {
    let state: DeltaCoordinatorState = serde_json::from_slice(
        &storage
            .get_raw(&coordinator_state_relative_path(table_id))
            .await
            .unwrap(),
    )
    .unwrap();
    let pending = state.inflight.unwrap();
    assert!(matches!(
        coordinator
            .commit(
                CommitDeltaRequest {
                    read_version: -1,
                    staged_path: pending.staged_path,
                    staged_version: pending.staged_version,
                    idempotency_key: pending.commit_id,
                },
                Utc::now()
            )
            .await,
        Err(DeltaError::BadRequest { .. })
    ));
}

#[tokio::test]
async fn owner_group_replays_finalized_receipt_during_an_unrelated_reservation() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage, table_id);
    let event = (
        Uuid::now_v7(),
        Bytes::from_static(b"{\"add\":{\"path\":\"event.parquet\"}}\n"),
    );
    let receipt = coordinator
        .commit_owner_appends(std::slice::from_ref(&event), Utc::now())
        .await
        .unwrap();
    let pending_log = delta_log_relative_path(table_id, 1);
    backend.fail_next_put_on_exact_path(&scoped_path(&pending_log));
    let unrelated = Uuid::now_v7().to_string();
    assert!(
        coordinator
            .commit_owner_append(
                &unrelated,
                Bytes::from_static(b"{\"commitInfo\":{\"ts\":1}}\n"),
                Utc::now(),
            )
            .await
            .is_err()
    );

    assert_eq!(
        coordinator
            .commit_owner_appends(&[event], Utc::now())
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(coordinator.finalized_version().await.unwrap(), 0);
}

#[tokio::test]
async fn crash_after_reservation_before_delta_log_write_replays_same_version_and_path() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);

    let staged = coordinator
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"ts\":1}}\n"))
        .await
        .expect("stage payload");

    let idempotency_key = Uuid::now_v7().to_string();
    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: idempotency_key.clone(),
    };

    let delta_log_path = delta_log_relative_path(table_id, 0);
    backend.fail_next_put_on_exact_path(&scoped_path(&delta_log_path));

    let first = coordinator.commit(request.clone(), Utc::now()).await;
    assert!(
        first.is_err(),
        "first attempt should fail on injected delta-log write"
    );

    let replay = coordinator
        .commit(request.clone(), Utc::now())
        .await
        .expect("retry should complete reserved inflight commit");
    assert_eq!(replay.version, 0);
    assert_eq!(replay.delta_log_path, delta_log_path);

    let replay_again = coordinator
        .commit(request, Utc::now())
        .await
        .expect("replay should remain stable");
    assert_eq!(replay_again.version, replay.version);
    assert_eq!(replay_again.delta_log_path, replay.delta_log_path);
}

/// Characterizes today's behaviour, which is not the wanted end state. The old
/// Unity Catalog preview route staged an object that Arco built, without the
/// client's file actions. If it stopped after the reservation, an unrelated
/// native commit can publish that object. In this case the native writer gets a
/// conflict for its stale read version and no stored bytes are replaced.
/// Follow-up in #894: inventory unfinished legacy reservations and decide how to
/// retire them.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_native_commit_publishes_an_expired_legacy_preview_reservation() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    let now = Utc::now();
    let reserved_at = now - chrono::Duration::minutes(10);

    let first_payload = Bytes::from_static(b"{\"commitInfo\":{\"ts\":0}}\n");
    let first = coordinator
        .stage_commit_payload(first_payload.clone())
        .await
        .expect("stage version 0");
    coordinator
        .commit(
            CommitDeltaRequest {
                read_version: -1,
                staged_path: first.staged_path,
                staged_version: first.staged_version,
                idempotency_key: Uuid::now_v7().to_string(),
            },
            reserved_at,
        )
        .await
        .expect("commit version 0");

    // The old route's envelope, staged under its idempotency key.
    let legacy_key = Uuid::now_v7().to_string();
    let legacy_path = format!("delta/staging/{table_id}/{legacy_key}.json");
    let envelope = serde_json::json!({
        "commitInfo": {
            "version": 1, "timestamp": 1, "file_name": "00000000000000000001.json",
            "file_size": 42, "file_modification_timestamp": 1
        },
        "tableUri": format!("tables/{table_id}")
    });
    let envelope = Bytes::from(format!("{envelope}\n"));
    let WriteResult::Success { version } = storage
        .put_raw(
            &legacy_path,
            envelope.clone(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("stage legacy envelope")
    else {
        panic!("legacy envelope already staged");
    };
    let log_v1 = delta_log_relative_path(table_id, 1);
    backend.fail_next_put_on_exact_path(&scoped_path(&log_v1));
    coordinator
        .commit(
            CommitDeltaRequest {
                read_version: 0,
                staged_path: legacy_path,
                staged_version: version,
                idempotency_key: legacy_key.clone(),
            },
            reserved_at,
        )
        .await
        .expect_err("the old process stops before the log write");
    assert!(storage.head_raw(&log_v1).await.expect("head").is_none());
    let state_path = coordinator_state_relative_path(table_id);
    let state: DeltaCoordinatorState =
        serde_json::from_slice(&storage.get_raw(&state_path).await.expect("state"))
            .expect("decode state");
    let inflight = state.inflight.expect("unfinished legacy reservation");
    assert_eq!((inflight.commit_id, inflight.version), (legacy_key, 1));
    assert!(inflight.expires_at_ms <= now.timestamp_millis());

    let native_payload = Bytes::from_static(b"{\"add\":{\"path\":\"native.parquet\"}}\n");
    let native = coordinator
        .stage_commit_payload(native_payload.clone())
        .await
        .expect("stage native payload");
    let mut request = CommitDeltaRequest {
        read_version: 0,
        staged_path: native.staged_path,
        staged_version: native.staged_version,
        idempotency_key: Uuid::now_v7().to_string(),
    };
    let refused = coordinator
        .commit(request.clone(), now)
        .await
        .expect_err("recovery moves the head past the native read version");
    assert!(
        matches!(&refused, DeltaError::Conflict { message } if message.starts_with("stale read_version")),
        "{refused}"
    );
    // Today's behaviour: the table gains a version without any file action.
    assert_eq!(storage.get_raw(&log_v1).await.expect("version 1"), envelope);

    // A caller refreshes the head, revalidates its transaction and sends a new
    // key: the HTTP API binds a key to a digest that includes read_version.
    request.read_version = 1;
    request.idempotency_key = Uuid::now_v7().to_string();
    let committed = coordinator
        .commit(request, now)
        .await
        .expect("native commit on the new head");
    assert_eq!(committed.version, 2);
    for (version, expected) in [(0, first_payload), (1, envelope), (2, native_payload)] {
        assert_eq!(
            storage
                .get_raw(&delta_log_relative_path(table_id, version))
                .await
                .expect("published log"),
            expected
        );
    }
}

#[tokio::test]
async fn crash_after_delta_log_write_before_idempotency_replays_same_version_and_path() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);

    let staged = coordinator
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"ts\":1}}\n"))
        .await
        .expect("stage payload");

    let idempotency_key = Uuid::now_v7().to_string();
    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: idempotency_key.clone(),
    };

    let record_path = idempotency_record_relative_path(table_id, &idempotency_key);
    backend.fail_next_put_on_exact_path(&scoped_path(&record_path));

    let first = coordinator.commit(request.clone(), Utc::now()).await;
    assert!(
        first.is_err(),
        "first attempt should fail on injected write"
    );

    let replay = coordinator
        .commit(request.clone(), Utc::now())
        .await
        .expect("retry should replay committed response");
    assert_eq!(replay.version, 0);
    assert_eq!(replay.delta_log_path, delta_log_relative_path(table_id, 0));

    let replay_again = coordinator
        .commit(request, Utc::now())
        .await
        .expect("repeat replay should remain stable");
    assert_eq!(replay_again.version, replay.version);
    assert_eq!(replay_again.delta_log_path, replay.delta_log_path);

    assert!(
        storage
            .head_raw(&record_path)
            .await
            .expect("head idempotency record")
            .is_some()
    );
}

#[tokio::test]
async fn crash_after_idempotency_marker_before_finalize_recovers_and_clears_inflight() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);

    let payload = Bytes::from_static(b"{\"commitInfo\":{\"ts\":2}}\n");
    let staged = coordinator
        .stage_commit_payload(payload.clone())
        .await
        .expect("stage payload");

    let idempotency_key = Uuid::now_v7().to_string();
    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: idempotency_key.clone(),
    };

    let state_path = coordinator_state_relative_path(table_id);
    backend.fail_future_put_on_exact_path(&scoped_path(&state_path), 2);

    let first = coordinator.commit(request.clone(), Utc::now()).await;
    assert!(
        first.is_err(),
        "first attempt should fail on injected finalize write"
    );
    assert!(
        storage
            .head_raw(&idempotency_record_relative_path(
                table_id,
                &idempotency_key
            ))
            .await
            .expect("look up idempotency marker")
            .is_some(),
        "the marker must already be durable when finalization fails"
    );

    assert!(matches!(
        coordinator.pinned_log_digests(0).await,
        Err(DeltaError::NotFound { .. })
    ));
    let pending = storage.get_raw(&state_path).await.expect("pending state");
    assert!(
        coordinator
            .replay_finalized_commit(&request)
            .await
            .expect("read-only receipt check")
            .is_none()
    );
    assert_eq!(
        storage.get_raw(&state_path).await.expect("pending state"),
        pending
    );
    let replay = coordinator
        .replay_committed(&request)
        .await
        .expect("native retry should recover the finalization")
        .expect("retry should replay committed response");
    assert_eq!(replay.version, 0);
    assert_eq!(replay.delta_log_path, delta_log_relative_path(table_id, 0));

    let state_bytes = storage
        .get_raw(&state_path)
        .await
        .expect("read coordinator state");
    let state: DeltaCoordinatorState =
        serde_json::from_slice(&state_bytes).expect("deserialize coordinator state");
    assert_eq!(state.latest_version, 0);
    assert!(state.inflight.is_none(), "replay must clear stale inflight");
    assert_eq!(
        coordinator
            .pinned_log_digests(0)
            .await
            .expect("finalized digests"),
        vec![sha256_hex(&payload)]
    );

    let replay_again = coordinator
        .commit(request, Utc::now())
        .await
        .expect("repeat replay should remain stable");
    assert_eq!(replay_again.version, replay.version);
    assert_eq!(replay_again.delta_log_path, replay.delta_log_path);
}

#[tokio::test]
async fn repeated_replay_returns_same_version_and_path() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage, table_id);

    let staged = coordinator
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"ts\":3}}\n"))
        .await
        .expect("stage payload");

    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: Uuid::now_v7().to_string(),
    };

    let first = coordinator
        .commit(request.clone(), Utc::now())
        .await
        .expect("first commit");
    assert_eq!(first.version, 0);
    assert_eq!(first.delta_log_path, delta_log_relative_path(table_id, 0));

    for _ in 0..3 {
        let replay = coordinator
            .commit(request.clone(), Utc::now())
            .await
            .expect("replay commit");
        assert_eq!(replay.version, first.version);
        assert_eq!(replay.delta_log_path, first.delta_log_path);
    }
}

#[tokio::test]
async fn replay_allows_recreated_staging_version_for_same_payload_only() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);
    let payload = Bytes::from_static(b"{\"commitInfo\":{\"ts\":4}}\n");

    let staged = coordinator
        .stage_commit_payload(payload.clone())
        .await
        .expect("stage payload");
    let idempotency_key = Uuid::now_v7().to_string();
    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: idempotency_key.clone(),
    };

    let first = coordinator
        .commit(request, Utc::now())
        .await
        .expect("first commit");
    assert_eq!(first.version, 0);

    storage
        .delete(&staged.staged_path)
        .await
        .expect("delete staged payload");
    let recreated = storage
        .put_raw(
            &staged.staged_path,
            payload,
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("recreate staged payload");
    let WriteResult::Success {
        version: recreated_version,
    } = recreated
    else {
        panic!("recreated staged payload should be written");
    };
    assert_ne!(recreated_version, staged.staged_version);

    let replay = coordinator
        .commit(
            CommitDeltaRequest {
                read_version: -1,
                staged_path: staged.staged_path.clone(),
                staged_version: recreated_version,
                idempotency_key: idempotency_key.clone(),
            },
            Utc::now(),
        )
        .await
        .expect("same payload replay should ignore incidental staging version");
    assert_eq!(replay.version, first.version);
    assert_eq!(replay.delta_log_path, first.delta_log_path);

    storage
        .delete(&staged.staged_path)
        .await
        .expect("delete recreated staged payload");
    let changed = storage
        .put_raw(
            &staged.staged_path,
            Bytes::from_static(b"{\"commitInfo\":{\"ts\":5}}\n"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("write changed staged payload");
    let WriteResult::Success {
        version: changed_version,
    } = changed
    else {
        panic!("changed staged payload should be written");
    };

    let changed_replay = coordinator
        .commit(
            CommitDeltaRequest {
                read_version: -1,
                staged_path: staged.staged_path,
                staged_version: changed_version,
                idempotency_key,
            },
            Utc::now(),
        )
        .await;
    assert!(
        changed_replay.is_err(),
        "same key with changed payload must remain a conflict"
    );
}

#[tokio::test]
async fn recover_retry_replays_after_transient_idempotency_write_failure() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scoped storage");
    let table_id = Uuid::now_v7();
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id);

    let staged = coordinator
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"ts\":2}}\n"))
        .await
        .expect("stage payload");

    let idempotency_key = Uuid::now_v7().to_string();
    let now_ms = Utc::now().timestamp_millis();
    let seed_state = DeltaCoordinatorState {
        latest_version: -1,
        inflight: Some(InflightCommit {
            commit_id: idempotency_key.clone(),
            read_version: Some(-1),
            version: 0,
            staged_path: staged.staged_path.clone(),
            staged_version: staged.staged_version.clone(),
            started_at_ms: now_ms - 30_000,
            expires_at_ms: now_ms - 10_000,
        }),
    };
    let mut persisted = serde_json::to_value(seed_state).expect("serialize seed state");
    persisted["table_root"] = serde_json::json!(format!("tables/{table_id}"));
    storage
        .put_raw(
            &format!("delta/coordinator/{table_id}.json"),
            Bytes::from(persisted.to_string()),
            WritePrecondition::None,
        )
        .await
        .expect("seed coordinator state");

    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: idempotency_key.clone(),
    };

    let record_path = idempotency_record_relative_path(table_id, &idempotency_key);
    backend.fail_next_put_on_exact_path(&scoped_path(&record_path));

    let first = coordinator.commit(request.clone(), Utc::now()).await;
    assert!(
        first.is_err(),
        "first recovery attempt should fail on injected idempotency write"
    );

    let replay = coordinator
        .commit(request, Utc::now())
        .await
        .expect("retry should replay recovered commit");
    assert_eq!(replay.version, 0);
    assert_eq!(
        replay.delta_log_path,
        format!("tables/{table_id}/_delta_log/00000000000000000000.json")
    );

    let state_bytes = storage
        .get_raw(&format!("delta/coordinator/{table_id}.json"))
        .await
        .expect("read coordinator state");
    let state: DeltaCoordinatorState =
        serde_json::from_slice(&state_bytes).expect("deserialize coordinator state");
    assert_eq!(state.latest_version, 0);
    assert!(state.inflight.is_none());
    assert!(matches!(
        coordinator.pinned_log_digests(0).await,
        Err(DeltaError::Conflict { message }) if message == "delta_read_commit_identity_unavailable"
    ));
}

/// ADR-045 P2b review (receipt evidence): a receipt records the request's
/// fingerprint (idempotency key, read version, staged path and staged object
/// version), so a retry of the committed request replays from durable
/// evidence after its staged object is deleted or recreated. A different
/// request under the key is not answered. Legacy receipts need the staged payload
/// only when their request hash is a payload hash.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_receipt_replays_its_request_without_the_staged_payload() {
    let table_id = Uuid::now_v7();
    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).expect("scope");
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    publish_format_marker(&storage, &marker)
        .await
        .expect("publish marker");
    let permit = require_new_format_writes(&storage).await.expect("permit");
    let coordinator = DeltaCommitCoordinator::new(storage.clone(), table_id)
        .with_new_format_permit(&permit)
        .expect("matching scope");
    let staged = coordinator
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":1}}\n"))
        .await
        .expect("stage");
    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: Uuid::now_v7().to_string(),
    };
    let committed = coordinator
        .commit(request.clone(), Utc::now())
        .await
        .expect("commit");
    let receipt_path = idempotency_record_relative_path(table_id, &request.idempotency_key);
    let receipt: serde_json::Value =
        serde_json::from_slice(&storage.get_raw(&receipt_path).await.expect("receipt"))
            .expect("receipt json");
    assert!(receipt["request_fingerprint"].is_string(), "{receipt}");

    storage
        .delete(&request.staged_path)
        .await
        .expect("delete the staged object");
    assert_eq!(
        coordinator
            .replay_committed(&request)
            .await
            .expect("replay without the staged object"),
        Some(committed.clone())
    );
    storage
        .put_raw(
            &request.staged_path,
            Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":2}}\n"),
            WritePrecondition::None,
        )
        .await
        .expect("recreate the staged object");
    assert_eq!(
        coordinator
            .replay_committed(&request)
            .await
            .expect("replay with a recreated staged object"),
        Some(committed.clone())
    );

    let other = CommitDeltaRequest {
        staged_version: "another-staged-version".into(),
        ..request.clone()
    };
    assert!(
        coordinator.replay_committed(&other).await.is_err(),
        "another request under the key is never answered by the receipt"
    );

    let mut old = receipt;
    let fingerprint = old
        .as_object_mut()
        .expect("object")
        .remove("request_fingerprint")
        .expect("recorded fingerprint");
    storage
        .put_raw(
            &receipt_path,
            Bytes::from(serde_json::to_vec(&old).expect("encode")),
            WritePrecondition::None,
        )
        .await
        .expect("an older receipt");
    assert!(
        coordinator.replay_committed(&request).await.is_err(),
        "an older payload-hash receipt needs the original staged payload"
    );
    old["request_hash"] = fingerprint;
    storage
        .put_raw(
            &receipt_path,
            Bytes::from(serde_json::to_vec(&old).expect("encode")),
            WritePrecondition::None,
        )
        .await
        .expect("an older exact-hash receipt");
    assert_eq!(
        coordinator
            .replay_committed(&request)
            .await
            .expect("historical exact hash"),
        Some(committed)
    );
}

/// ADR-045 P2b review (non-blocking): a coordinator accepts a new-format
/// permit only for its own catalog scope; a permit issued for another scope
/// is refused, so receipts never record a fingerprint under a foreign permit.
#[tokio::test]
async fn a_coordinator_refuses_a_permit_for_another_scope() {
    let backend: Arc<MemoryBackend> = Arc::new(MemoryBackend::new());
    let other = ScopedStorage::new(backend.clone(), TENANT, "other").expect("scope");
    let marker = FormatCapabilityMarkerV1::new(
        other.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    publish_format_marker(&other, &marker)
        .await
        .expect("publish marker");
    let foreign = require_new_format_writes(&other).await.expect("permit");
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scope");
    assert!(matches!(
        DeltaCommitCoordinator::new(storage, Uuid::now_v7()).with_new_format_permit(&foreign),
        Err(DeltaError::BadRequest { .. })
    ));
    assert!(
        DeltaCommitCoordinator::new(other, Uuid::now_v7())
            .with_new_format_permit(&foreign)
            .is_ok()
    );
}

/// ADR-045 P2b review (UC retry): a native client-staged commit records its
/// exact fingerprint with its reservation. When it crashes after its Delta
/// log write but before its receipt, a server-staged (UC preview)
/// coordinator that recovers the in-flight writes the receipt with that
/// native fingerprint, so the native retry settles without its staged
/// object; the server-staged coordinator's own commit records no exact
/// fingerprint; and a present native fingerprint still refuses another
/// staged version under the same key.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_server_staged_coordinator_recovers_a_native_inflight_with_its_fingerprint() {
    let backend = Arc::new(FailOnceBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("scope");
    let table_id = Uuid::now_v7();
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    publish_format_marker(&storage, &marker)
        .await
        .expect("publish marker");
    let permit = require_new_format_writes(&storage).await.expect("permit");
    let native = DeltaCommitCoordinator::new(storage.clone(), table_id)
        .with_new_format_permit(&permit)
        .expect("native coordinator");
    let server_staged = DeltaCommitCoordinator::new(storage.clone(), table_id)
        .with_server_managed_staging()
        .with_new_format_permit(&permit)
        .expect("server-staged coordinator");

    let staged = native
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":1}}\n"))
        .await
        .expect("stage");
    let request = CommitDeltaRequest {
        read_version: -1,
        staged_path: staged.staged_path.clone(),
        staged_version: staged.staged_version.clone(),
        idempotency_key: Uuid::now_v7().to_string(),
    };
    let receipt_path = idempotency_record_relative_path(table_id, &request.idempotency_key);
    backend.fail_next_put_on_exact_path(&scoped_path(&receipt_path));
    assert!(
        native.commit(request.clone(), Utc::now()).await.is_err(),
        "the receipt write fails after the Delta log write"
    );
    let state: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw(&coordinator_state_relative_path(table_id))
            .await
            .expect("state"),
    )
    .expect("state json");
    assert!(
        state["inflight_request_fingerprint"].is_string(),
        "the reservation records the native fingerprint: {state}"
    );

    // The server-staged coordinator's own commit recovers the native
    // in-flight first (recovery verifies the log against the in-flight's
    // staged payload).
    let own = server_staged
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":2}}\n"))
        .await
        .expect("stage");
    let own_request = CommitDeltaRequest {
        read_version: 0,
        staged_path: own.staged_path.clone(),
        staged_version: own.staged_version.clone(),
        idempotency_key: Uuid::now_v7().to_string(),
    };
    let own_committed = server_staged
        .commit(own_request.clone(), Utc::now())
        .await
        .expect("server-staged commit after recovering the native in-flight");
    assert_eq!(own_committed.version, 1);

    let receipt: serde_json::Value =
        serde_json::from_slice(&storage.get_raw(&receipt_path).await.expect("receipt"))
            .expect("receipt json");
    assert_eq!(
        receipt["request_fingerprint"], state["inflight_request_fingerprint"],
        "the recovered receipt carries the native fingerprint: {receipt}"
    );
    let own_receipt: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw(&idempotency_record_relative_path(
                table_id,
                &own_request.idempotency_key,
            ))
            .await
            .expect("own receipt"),
    )
    .expect("own receipt json");
    assert!(
        own_receipt.get("request_fingerprint").is_none(),
        "a server-staged commit records no exact fingerprint: {own_receipt}"
    );

    // The native retry settles from the receipt without its staged object.
    storage
        .delete(&request.staged_path)
        .await
        .expect("delete the native staged object");
    let replayed = native
        .replay_committed(&request)
        .await
        .expect("native retry without the staged object")
        .expect("committed");
    assert_eq!(replayed.version, 0);

    // A present native fingerprint refuses another staged version under the
    // same key, even with the same bytes staged again.
    let restaged = native
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":1}}\n"))
        .await
        .expect("restage");
    let other = CommitDeltaRequest {
        staged_path: restaged.staged_path,
        staged_version: restaged.staged_version,
        ..request.clone()
    };
    assert!(matches!(
        native.replay_committed(&other).await,
        Err(DeltaError::Conflict { .. })
    ));
}
