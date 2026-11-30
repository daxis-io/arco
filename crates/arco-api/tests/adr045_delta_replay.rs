//! ADR-045 P2 (writer commit review, blocker 2): a native Delta commit binds
//! its idempotency key to its principal before any result can be committed or
//! replayed, through the HTTP route:
//!
//! - of two principals committing with one key at once, exactly one is
//!   admitted and the other gets the idempotency conflict; an anonymous
//!   request is refused by today's `MODIFY` check first;
//! - an interrupted commit, whether it crashed before or after the
//!   coordinator committed, keeps the key bound to its principal, and only
//!   that principal's retry completes it;
//! - before the marker nothing is bound and replays are unchanged.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arco_api::server::ServerBuilder;
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::delta_replay_index::{
    DELTA_COMMIT_OPERATION_FAMILY, DeltaReplayEntryState, DeltaReplayIndexEntryV1,
    delta_replay_index_path, load_delta_replay_index,
};
use arco_catalog::idempotency::canonical_request_hash;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{AuthorityScope, ControlPlaneScope, ReplayBinding, ScopedStorage};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";

struct Fixture {
    router: Router,
    storage: ScopedStorage,
    table_id: String,
    commit_path: String,
    commit_body: Value,
    faults: Arc<Faults>,
    inner: Arc<MemoryBackend>,
}

/// Faults the wrapping backend injects at the real write boundaries.
#[derive(Default)]
struct Faults {
    /// Fail the replay index reservation write (`DoesNotExist`).
    fail_reservation: AtomicBool,
    /// Fail the replay index completion write.
    fail_completion: AtomicBool,
    /// Never return from the replay index completion write, so the request is
    /// interrupted between the coordinator commit and the completion.
    hang_completion: AtomicBool,
    /// Fail the next Delta log write once: an ambiguous coordinator failure.
    fail_log_once: AtomicBool,
}

struct FaultBackend {
    inner: Arc<MemoryBackend>,
    faults: Arc<Faults>,
}

#[async_trait::async_trait]
impl StorageBackend for FaultBackend {
    async fn get(&self, path: &str) -> arco_core::Result<bytes::Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> arco_core::Result<bytes::Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: bytes::Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let index = path.contains("delta/replay-index/");
        let completion = index && String::from_utf8_lossy(&data).contains("committedVersion");
        if index
            && matches!(precondition, WritePrecondition::DoesNotExist)
            && self.faults.fail_reservation.load(Ordering::SeqCst)
        {
            return Err(arco_core::Error::storage("injected reservation failure"));
        }
        if completion && self.faults.fail_completion.load(Ordering::SeqCst) {
            return Err(arco_core::Error::storage("injected completion failure"));
        }
        if completion && self.faults.hang_completion.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        if path.contains("_delta_log/")
            && matches!(precondition, WritePrecondition::DoesNotExist)
            && self.faults.fail_log_once.swap(false, Ordering::SeqCst)
        {
            return Err(arco_core::Error::storage("injected Delta log failure"));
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

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

async fn call(
    router: &Router,
    uri: &str,
    principal: Option<&str>,
    key: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(principal) = principal {
        builder = builder.header("X-User-Id", principal);
    }
    if let Some(key) = key {
        builder = builder.header("Idempotency-Key", key);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Grants `principal` `MODIFY` on the table in the permission ledger.
async fn grant_modify(storage: &ScopedStorage, table_id: &str, principal: &str) {
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).expect("scope");
    let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
    let sequence = ledger
        .latest_watermark()
        .await
        .expect("watermark")
        .map_or(1, |watermark| watermark.sequence + 1);
    let mutations = [
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal.to_string(),
            name: principal.to_string(),
            principal_kind: PrincipalKind::User,
            owner: principal.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: sequence.cast_signed(),
            properties: BTreeMap::new(),
        }),
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: format!("modify_{principal}"),
            object_id: table_id.to_string(),
            object_type: "TABLE".to_string(),
            principal_id: principal.to_string(),
            privilege: "MODIFY".to_string(),
            owner: principal.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: (sequence + 1).cast_signed(),
            properties: BTreeMap::new(),
            identity_cut: None,
        }),
    ];
    for (sequence, mutation) in (sequence..).zip(mutations) {
        ledger
            .append_event(&MetastoreEvent::new_scoped(
                &scope,
                format!("modify_{principal}_{sequence}"),
                sequence,
                mutation,
            ))
            .await
            .expect("append");
    }
}

async fn publish_marker(storage: &ScopedStorage) {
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
}

/// A Delta table that both `alice` and `bob` may modify, with one staged
/// commit, optionally after the scope's format-capability marker.
async fn fixture(marker: bool) -> Fixture {
    let inner = Arc::new(MemoryBackend::new());
    let faults = Arc::new(Faults::default());
    let backend: Arc<dyn StorageBackend> = Arc::new(FaultBackend {
        inner: Arc::clone(&inner),
        faults: Arc::clone(&faults),
    });
    let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE).expect("storage");
    let router = ServerBuilder::new()
        .debug(true)
        .storage_backend(backend)
        .build()
        .test_router();
    let (status, body) = call(
        &router,
        "/api/v1/namespaces",
        Some("alice"),
        None,
        json!({"name": "sales"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, table) = call(
        &router,
        "/api/v1/namespaces/sales/tables",
        Some("alice"),
        None,
        json!({"name": "orders", "columns": []}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{table}");
    let table_id = table["id"].as_str().expect("table id").to_string();
    arco_test_utils::seed_table_owner(&storage, &table_id, "alice").await;
    grant_modify(&storage, &table_id, "bob").await;
    if marker {
        publish_marker(&storage).await;
    }

    let commit_path = format!("/api/v1/delta/tables/{table_id}/commits");
    let (status, staged) = call(
        &router,
        &format!("{commit_path}/stage"),
        Some("alice"),
        None,
        json!({"payload": "{\"commitInfo\":{\"timestamp\":42}}\n"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{staged}");
    let commit_body = json!({
        "read_version": -1,
        "staged_path": staged["staged_path"],
        "staged_version": staged["staged_version"],
    });
    Fixture {
        router,
        storage,
        table_id,
        commit_path,
        commit_body,
        faults,
        inner,
    }
}

impl Fixture {
    /// Stages another payload and returns its commit body at `read_version`.
    async fn stage(&self, read_version: i64) -> Value {
        let (status, staged) = call(
            &self.router,
            &format!("{}/stage", self.commit_path),
            Some("alice"),
            None,
            json!({"payload": "{\"commitInfo\":{\"timestamp\":43}}\n"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{staged}");
        json!({
            "read_version": read_version,
            "staged_path": staged["staged_path"],
            "staged_version": staged["staged_version"],
        })
    }

    async fn commit_body(
        &self,
        principal: Option<&str>,
        key: &str,
        body: &Value,
    ) -> (StatusCode, Value) {
        call(
            &self.router,
            &self.commit_path,
            principal,
            Some(key),
            body.clone(),
        )
        .await
    }

    /// Drops the table through the native API: its placement is gone.
    async fn drop_table(&self) {
        let request = Request::builder()
            .method(Method::DELETE)
            .uri("/api/v1/namespaces/sales/tables/orders")
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE)
            .header("X-User-Id", "alice")
            .body(Body::empty())
            .expect("request");
        let response = self
            .router
            .clone()
            .oneshot(request)
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    /// Whether any Delta log version was written.
    async fn committed_any_log(&self) -> bool {
        self.inner
            .list("")
            .await
            .expect("list")
            .iter()
            .any(|meta| meta.path.contains("_delta_log/"))
    }

    async fn state(&self, key: &str) -> Option<DeltaReplayEntryState> {
        self.entry(key).await.map(|entry| entry.state())
    }

    async fn commit(&self, principal: Option<&str>, key: &str) -> (StatusCode, Value) {
        call(
            &self.router,
            &self.commit_path,
            principal,
            Some(key),
            self.commit_body.clone(),
        )
        .await
    }

    /// The binding the route computes for this commit body.
    fn binding(&self, principal: &str) -> ReplayBinding {
        let digest = canonical_request_hash(&json!({
            "read_version": self.commit_body["read_version"],
            "staged_path": self.commit_body["staged_path"],
            "staged_version": self.commit_body["staged_version"],
        }))
        .expect("digest");
        ReplayBinding::new(
            &AuthorityScope::workspace(TENANT, WORKSPACE).expect("scope"),
            principal,
            DELTA_COMMIT_OPERATION_FAMILY,
            digest,
        )
        .expect("binding")
    }

    /// Leaves a pending reservation for `principal`, as a crash right after
    /// the reservation (or right before the completion) would.
    async fn leave_pending(&self, principal: &str, key: &str) {
        let pending =
            DeltaReplayIndexEntryV1::reserve(self.binding(principal), &self.table_id, key, 1)
                .expect("pending");
        self.storage
            .put_raw(
                &delta_replay_index_path(&self.table_id, key),
                serde_json::to_vec(&pending).expect("encode").into(),
                WritePrecondition::None,
            )
            .await
            .expect("write pending");
    }

    /// After the drop, an anonymous request is the table's 404: today's
    /// `MODIFY` check runs first and discloses nothing.
    async fn assert_anonymous_refused_after_drop(&self, key: &str) {
        let (status, body) = self.commit(None, key).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    }

    /// An anonymous request has no `MODIFY`, so today's check refuses it
    /// before the binding check runs, without disclosing the commit.
    async fn assert_anonymous_refused(&self, key: &str) {
        let before = self.entry(key).await;
        let (status, body) = self.commit(None, key).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["message"], "delta_modify_required");
        assert_eq!(self.entry(key).await, before, "nothing is written");
    }

    async fn entry(&self, key: &str) -> Option<DeltaReplayIndexEntryV1> {
        load_delta_replay_index(&self.storage, &self.table_id, key)
            .await
            .expect("load")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commits_with_one_key_bind_exactly_one_principal() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    let ((alice, alice_body), (bob, bob_body)) = tokio::join!(
        fixture.commit(Some("alice"), &key),
        fixture.commit(Some("bob"), &key),
    );
    let mut statuses = [alice, bob];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::CONFLICT],
        "alice: {alice_body}, bob: {bob_body}"
    );
    let winner = if alice == StatusCode::OK {
        "alice"
    } else {
        "bob"
    };
    let loser = if winner == "alice" { "bob" } else { "alice" };
    let committed = if winner == "alice" {
        alice_body
    } else {
        bob_body
    };

    let entry = fixture.entry(&key).await.expect("entry");
    assert_eq!(entry.binding.principal_id, winner);
    assert_eq!(entry.committed_version, committed["version"].as_i64());

    let (status, replayed) = fixture.commit(Some(winner), &key).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replayed, committed);
    let (status, body) = fixture.commit(Some(loser), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    fixture.assert_anonymous_refused(&key).await;
}

#[tokio::test]
async fn an_interrupted_commit_keeps_the_key_bound_to_its_principal() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();

    // Crash after the reservation, before the coordinator committed: the key
    // is bound, so another principal is refused and nothing is committed.
    fixture.leave_pending("alice", &key).await;
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    fixture.assert_anonymous_refused(&key).await;
    assert_eq!(
        fixture.entry(&key).await.expect("entry").committed_version,
        None,
        "a refused request never completes the reservation"
    );

    // Only the reserving principal's retry commits, and it completes the
    // reservation.
    let (status, committed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert_eq!(committed["version"], 0);
    assert_eq!(
        fixture.entry(&key).await.expect("entry").committed_version,
        Some(0)
    );

    // Crash after the coordinator committed, before the completion: the
    // committed result stays bound to its principal.
    fixture.leave_pending("alice", &key).await;
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    fixture.assert_anonymous_refused(&key).await;
    let (status, replayed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replayed, committed);
    assert_eq!(
        fixture.entry(&key).await.expect("entry").committed_version,
        Some(0)
    );
}

#[tokio::test]
async fn before_the_marker_nothing_is_bound_and_replays_are_unchanged() {
    let fixture = fixture(false).await;
    let key = Uuid::now_v7().to_string();
    let (status, committed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    let (status, replayed) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed, committed);
    assert!(fixture.entry(&key).await.is_none());
}

/// Review round 2, blockers 5 and 6: a failed reservation write fails the
/// request with the index error, before anything is committed.
#[tokio::test]
async fn a_failed_reservation_write_fails_the_request_before_the_commit() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    fixture
        .faults
        .fail_reservation
        .store(true, Ordering::SeqCst);
    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "DELTA_REPLAY_INDEX_UNAVAILABLE");
    assert!(fixture.entry(&key).await.is_none());
    assert!(!fixture.committed_any_log().await, "nothing is committed");

    fixture
        .faults
        .fail_reservation
        .store(false, Ordering::SeqCst);
    let (status, committed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Completed {
            committed_version: 0
        })
    );
}

/// Review round 2, blockers 5 and 6: a failed completion write fails the
/// request with the same index error. The commit is durable, the key stays
/// bound, and the same principal's identical retry completes it.
#[tokio::test]
async fn a_failed_completion_write_fails_the_request_and_keeps_the_key_bound() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    fixture.faults.fail_completion.store(true, Ordering::SeqCst);
    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "DELTA_REPLAY_INDEX_UNAVAILABLE");
    assert!(fixture.committed_any_log().await, "the commit is durable");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    fixture
        .faults
        .fail_completion
        .store(false, Ordering::SeqCst);
    let (status, replayed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["version"], 0);
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Completed {
            committed_version: 0
        })
    );
}

/// Review round 2, blockers 4 and 6: a request interrupted between the
/// coordinator commit and the index completion leaves the key bound and
/// pending. Once the table is gone, its outcome is unavailable rather than
/// reported as complete, and another principal still learns nothing.
#[tokio::test]
async fn an_interrupted_completion_leaves_the_outcome_unavailable_after_the_drop() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    fixture.faults.hang_completion.store(true, Ordering::SeqCst);
    let interrupted =
        tokio::time::timeout(Duration::from_secs(2), fixture.commit(Some("alice"), &key)).await;
    assert!(interrupted.is_err(), "the request is interrupted");
    fixture
        .faults
        .hang_completion
        .store(false, Ordering::SeqCst);
    assert!(fixture.committed_any_log().await, "the commit is durable");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    fixture.drop_table().await;
    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DELTA_COMMIT_OUTCOME_UNAVAILABLE");
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "CONFLICT");
    fixture.assert_anonymous_refused_after_drop(&key).await;
}

/// Review round 2, blocker 4: once the table and its placement are gone, a
/// completed key replays status only for its own principal: the committed
/// version, without the log path.
#[tokio::test]
async fn a_completed_commit_replays_status_only_after_its_table_is_gone() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    let (status, committed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert!(committed.get("delta_log_path").is_some());

    fixture.drop_table().await;
    let (status, replayed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed, json!({"version": 0, "status": "committed"}));
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    fixture.assert_anonymous_refused_after_drop(&key).await;
}

/// Review round 2, blocker 3: a definitive pre-commit failure (a stale read
/// version) aborts the reservation. The identical retry re-opens it and
/// fails the same way, another principal or another payload under the key
/// is still a conflict, and a corrected retry under a new key commits.
#[tokio::test]
async fn a_definitive_pre_commit_failure_aborts_the_reservation() {
    let fixture = fixture(true).await;
    let first = Uuid::now_v7().to_string();
    let (status, body) = fixture.commit(Some("alice"), &first).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let stale = fixture.stage(-1).await;
    let key = Uuid::now_v7().to_string();
    let (status, body) = fixture.commit_body(Some("alice"), &key, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Aborted {
            code: "delta_commit_conflict".into()
        })
    );
    // The identical retry re-drives and fails the same way.
    let (status, body) = fixture.commit_body(Some("alice"), &key, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(matches!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Aborted { .. })
    ));
    // Another principal, and another payload under the same key, conflict.
    let (status, body) = fixture.commit_body(Some("bob"), &key, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["message"],
        "Idempotency-Key already used with different request body"
    );
    let corrected = fixture.stage(0).await;
    let (status, body) = fixture.commit_body(Some("alice"), &key, &corrected).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["message"],
        "Idempotency-Key already used with different request body"
    );
    // The corrected retry under a new key commits.
    let fresh = Uuid::now_v7().to_string();
    let (status, body) = fixture.commit_body(Some("alice"), &fresh, &corrected).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["version"], 1);
}

/// Review round 2, blocker 3: a malformed request is refused before any
/// reservation is written.
#[tokio::test]
async fn a_malformed_request_writes_no_reservation() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    let bad = json!({
        "read_version": -1,
        "staged_path": "delta/staging/someone-else/payload.json",
        "staged_version": "1",
    });
    let (status, body) = fixture.commit_body(Some("alice"), &key, &bad).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(fixture.entry(&key).await.is_none());
}

/// Review round 2, blocker 3: an ambiguous failure (a storage error while
/// writing the Delta log) leaves the reservation pending; it is never aborted,
/// another principal is still refused, and the same principal's identical
/// retry resolves it.
#[tokio::test]
async fn an_ambiguous_failure_stays_pending_until_the_same_principal_retries() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    fixture.faults.fail_log_once.store(true, Ordering::SeqCst);
    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert!(status.is_server_error(), "{status}: {body}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );
    let (status, body) = fixture.commit(Some("bob"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    let (status, committed) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Completed {
            committed_version: 0
        })
    );
}
