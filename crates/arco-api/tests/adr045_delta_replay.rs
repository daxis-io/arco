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
//! - before the marker nothing is bound and replays are unchanged;
//! - a refused attempt never settles a key: the entry stays pending, a
//!   refused identical retry is `DELTA_IDEMPOTENCY_KEY_UNSETTLED`, and a key
//!   another attempt committed is never reported aborted;
//! - index failures are logged only through the diagnostic redactor.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::pin::Pin;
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
    AzureAuthority, ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition,
    WriteResult,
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
    /// Interrupt once after the Delta log is durable, before the receipt.
    fail_receipt_once: AtomicBool,
    /// Hide an existing receipt from the initial replay lookup, but not from commit.
    hide_receipt_once: AtomicBool,
    /// Hold the first Delta log write until [`Faults::log_release`], and
    /// answer the next one as if another writer had already written that
    /// version: one attempt is mid-commit while another sees no log yet.
    hold_log: AtomicBool,
    log_held: AtomicBool,
    log_reached: tokio::sync::Notify,
    log_release: tokio::sync::Notify,
    /// Hold the next write to a path containing this text, before it lands,
    /// until [`Faults::write_release`].
    hold_write: std::sync::Mutex<Option<&'static str>>,
    write_reached: tokio::sync::Notify,
    write_release: tokio::sync::Notify,
    /// Report the storage as this Azure account and container.
    azure: Option<(&'static str, &'static str)>,
}

/// An injected storage failure whose text carries a provider URL with
/// credentials, as a real provider error can: logs must never show it.
const CREDENTIAL_SENTINEL: &str =
    "https://AKIAEXAMPLE:SENTINEL-SECRET@bucket.example.com/key?X-Amz-Signature=SENTINEL-SIGNATURE";

struct FaultBackend {
    inner: Arc<MemoryBackend>,
    faults: Arc<Faults>,
}

#[async_trait::async_trait]
impl StorageBackend for FaultBackend {
    fn azure_authority(&self) -> Option<AzureAuthority<'_>> {
        let (account, container) = self.faults.azure?;
        Some(AzureAuthority {
            account: Some(account),
            container,
        })
    }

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
        let held = {
            let mut hold = self.faults.hold_write.lock().expect("hold");
            hold.take_if(|text| path.contains(*text)).is_some()
        };
        if held {
            self.faults.write_reached.notify_one();
            self.faults.write_release.notified().await;
        }
        if path.contains("delta/idempotency/")
            && self.faults.fail_receipt_once.swap(false, Ordering::SeqCst)
        {
            return Err(arco_core::Error::storage("injected Delta receipt failure"));
        }
        let index = path.contains("delta/replay-index/");
        let completion = index && String::from_utf8_lossy(&data).contains("committedVersion");
        if index
            && matches!(precondition, WritePrecondition::DoesNotExist)
            && self.faults.fail_reservation.load(Ordering::SeqCst)
        {
            return Err(arco_core::Error::storage(format!(
                "injected reservation failure at {CREDENTIAL_SENTINEL}"
            )));
        }
        if completion && self.faults.fail_completion.load(Ordering::SeqCst) {
            return Err(arco_core::Error::storage(format!(
                "injected completion failure at {CREDENTIAL_SENTINEL}"
            )));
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
        if path.contains("_delta_log/")
            && matches!(precondition, WritePrecondition::DoesNotExist)
            && self.faults.hold_log.load(Ordering::SeqCst)
        {
            if self.faults.log_held.swap(true, Ordering::SeqCst) {
                return Ok(WriteResult::PreconditionFailed {
                    current_version: "held".to_string(),
                });
            }
            self.faults.log_reached.notify_one();
            self.faults.log_release.notified().await;
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        if path.contains("delta/idempotency/")
            && self.faults.hide_receipt_once.swap(false, Ordering::SeqCst)
        {
            return Ok(None);
        }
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
    // alice creates the namespace and the table, so she administers this
    // fixture's metastore. The commit path below stays authorized by the
    // table ownership and MODIFY grants this fixture seeds.
    arco_test_utils::seed_metastore_admin(&storage, "alice").await;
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

    /// Commits `key` for alice and interrupts the request between the
    /// coordinator commit and the index completion: the commit and its
    /// receipt are durable, the index entry stays pending.
    async fn commit_and_lose_the_completion(&self, key: &str) {
        self.faults.hang_completion.store(true, Ordering::SeqCst);
        let interrupted =
            tokio::time::timeout(Duration::from_secs(2), self.commit(Some("alice"), key)).await;
        assert!(interrupted.is_err(), "the request is interrupted");
        self.faults.hang_completion.store(false, Ordering::SeqCst);
        assert!(self.committed_any_log().await, "the commit is durable");
        assert!(
            self.storage
                .head_raw(&self.receipt_path(key))
                .await
                .expect("head")
                .is_some(),
            "the commit receipt is durable"
        );
        assert_eq!(self.state(key).await, Some(DeltaReplayEntryState::Pending));
    }

    /// The coordinator's commit receipt for `key`, in catalog scope.
    fn receipt_path(&self, key: &str) -> String {
        use sha2::Digest as _;
        let hash = hex::encode(sha2::Sha256::digest(key.as_bytes()));
        format!(
            "delta/idempotency/{}/{}/{hash}.json",
            self.table_id,
            &hash[..2]
        )
    }

    fn staged_path(&self) -> String {
        self.commit_body["staged_path"]
            .as_str()
            .expect("staged path")
            .to_string()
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

#[tokio::test]
async fn new_delta_receipt_fingerprint_requires_an_active_marker() {
    assert_delta_receipt_fingerprint_gate(false).await;
}

#[tokio::test]
async fn recovered_delta_receipt_fingerprint_requires_an_active_marker() {
    assert_delta_receipt_fingerprint_gate(true).await;
}

async fn assert_delta_receipt_fingerprint_gate(recover: bool) {
    for marker in [false, true] {
        let fixture = fixture(marker).await;
        let key = Uuid::now_v7().to_string();
        let path = fixture.receipt_path(&key);
        if recover {
            fixture
                .faults
                .fail_receipt_once
                .store(true, Ordering::SeqCst);
            let (status, body) = fixture.commit(Some("alice"), &key).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
            assert!(fixture.committed_any_log().await);
            assert!(
                fixture
                    .storage
                    .head_raw(&path)
                    .await
                    .expect("head")
                    .is_none()
            );
        }

        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "marker={marker} recover={recover}: {body}"
        );
        let receipt: Value =
            serde_json::from_slice(&fixture.storage.get_raw(&path).await.expect("receipt"))
                .expect("decode receipt");
        if marker {
            assert!(receipt["request_fingerprint"].is_string(), "{receipt}");
        } else {
            assert!(receipt.get("request_fingerprint").is_none(), "{receipt}");
        }
    }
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

/// Review round 3, blocker 1: a refused commit (a stale read version) leaves
/// the reservation pending, since a refusal seen by one attempt proves
/// nothing about the key. The identical retry is refused again with the
/// stable `DELTA_IDEMPOTENCY_KEY_UNSETTLED`; another principal, or another
/// payload under the key, is still a conflict; the corrected request commits
/// under a new key. Once the table is gone, the key's outcome is unavailable,
/// never a 404.
#[tokio::test]
async fn a_refused_commit_stays_pending_and_its_refused_retry_is_unsettled() {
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
        Some(DeltaReplayEntryState::Pending)
    );
    // The identical retry re-drives, is refused again, and is told to use a
    // new key for a corrected request.
    let (status, body) = fixture.commit_body(Some("alice"), &key, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DELTA_IDEMPOTENCY_KEY_UNSETTLED", "{body}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );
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
    // The corrected request under a new key commits.
    let fresh = Uuid::now_v7().to_string();
    let (status, body) = fixture.commit_body(Some("alice"), &fresh, &corrected).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["version"], 1);

    fixture.drop_table().await;
    let (status, body) = fixture.commit_body(Some("alice"), &key, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DELTA_COMMIT_OUTCOME_UNAVAILABLE", "{body}");
}

/// Review round 3, blocker 1: two attempts share one key. Attempt A is
/// writing the Delta log when attempt B, an identical request, is refused by
/// the coordinator (it finds the version taken but no log yet) and settles
/// its failure; B never aborts the key. A then commits and is interrupted
/// before the index completion. After the table is removed, the key's
/// outcome is unavailable: never a 404, never an abort.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_attempt_never_settles_a_key_another_attempt_commits() {
    let fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    fixture.faults.hold_log.store(true, Ordering::SeqCst);

    let attempt_a = {
        let router = fixture.router.clone();
        let path = fixture.commit_path.clone();
        let body = fixture.commit_body.clone();
        let key = key.clone();
        tokio::spawn(async move { call(&router, &path, Some("alice"), Some(&key), body).await })
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        fixture.faults.log_reached.notified(),
    )
    .await
    .expect("attempt A reaches its Delta log write");

    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "attempt B is refused: {body}");
    assert_eq!(body["code"], "DELTA_IDEMPOTENCY_KEY_UNSETTLED", "{body}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending),
        "a refused attempt leaves the key pending"
    );

    // A commits, and is interrupted before the index completion.
    fixture.faults.hang_completion.store(true, Ordering::SeqCst);
    fixture.faults.log_release.notify_one();
    let mut attempt_a = attempt_a;
    let interrupted = tokio::time::timeout(Duration::from_secs(3), &mut attempt_a).await;
    assert!(interrupted.is_err(), "attempt A hangs in its completion");
    // Interrupt it for real: abort the task and wait until it is gone, so it
    // can no longer write anything after this point.
    attempt_a.abort();
    assert!(
        attempt_a.await.expect_err("aborted").is_cancelled(),
        "attempt A is cancelled"
    );
    fixture
        .faults
        .hang_completion
        .store(false, Ordering::SeqCst);
    fixture.faults.hold_log.store(false, Ordering::SeqCst);
    assert!(fixture.committed_any_log().await, "attempt A committed");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );

    fixture.drop_table().await;
    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DELTA_COMMIT_OUTCOME_UNAVAILABLE", "{body}");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );
}

/// Review round 3, blocker 3: a replay index failure is logged only through
/// the diagnostic redactor. A storage error carrying a provider URL with
/// credentials reaches neither the response nor the captured log.
#[tokio::test]
async fn index_failures_never_log_provider_credentials() {
    // A process-wide subscriber: a thread-scoped one can miss events whose
    // callsite interest other tests in this binary cached first. Only this
    // test installs one, and other tests' events are harmless here: every
    // injected failure carries the same sentinel.
    let capture = LogCapture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(capture.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only global subscriber");

    let fixture = fixture(true).await;
    fixture
        .faults
        .fail_reservation
        .store(true, Ordering::SeqCst);
    let (status, reserve_body) = fixture
        .commit(Some("alice"), &Uuid::now_v7().to_string())
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reserve_body}");
    fixture
        .faults
        .fail_reservation
        .store(false, Ordering::SeqCst);
    fixture.faults.fail_completion.store(true, Ordering::SeqCst);
    let (status, complete_body) = fixture
        .commit(Some("alice"), &Uuid::now_v7().to_string())
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{complete_body}");

    let logs = capture.text();
    assert!(
        logs.matches("Delta replay index unavailable").count() >= 2,
        "both failures are logged: {logs}"
    );
    for secret in ["SENTINEL-SECRET", "SENTINEL-SIGNATURE", "AKIAEXAMPLE:"] {
        assert!(
            !logs.contains(secret),
            "{secret} leaked into the log: {logs}"
        );
        for body in [&reserve_body, &complete_body] {
            assert!(!body.to_string().contains(secret), "{body}");
        }
    }
}

/// Captures formatted log output for [`index_failures_never_log_provider_credentials`].
#[derive(Clone, Default)]
struct LogCapture {
    bytes: Arc<std::sync::Mutex<Vec<u8>>>,
}

impl LogCapture {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes.lock().expect("log capture")).into_owned()
    }
}

impl std::io::Write for LogCapture {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.bytes
            .lock()
            .map_err(|_| std::io::Error::other("log capture poisoned"))?
            .extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for LogCapture {
    type Writer = Self;

    fn make_writer(&'writer self) -> Self::Writer {
        self.clone()
    }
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

/// Review round 5 (blocker): after the coordinator commits and the index
/// completion is lost, the durable commit receipt settles the pending key for
/// an identical retry by the same principal, even when the staged object was
/// deleted or recreated at another version: the receipt records the
/// request's fingerprint (key, read version, staged path and staged object
/// version), which the pending entry's binding digest covers. Another
/// principal is still refused, and once the table is gone the key replays
/// status only.
#[tokio::test]
async fn a_receipt_settles_a_pending_key_without_the_staged_object() {
    for case in ["deleted", "recreated"] {
        let fixture = fixture(true).await;
        let key = Uuid::now_v7().to_string();
        fixture.commit_and_lose_the_completion(&key).await;
        let staged = fixture.staged_path();
        fixture
            .storage
            .delete(&staged)
            .await
            .expect("delete staged");
        if case == "recreated" {
            fixture
                .storage
                .put_raw(
                    &staged,
                    bytes::Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":99}}\n"),
                    WritePrecondition::None,
                )
                .await
                .expect("recreate staged");
        }

        let (status, body) = fixture.commit(Some("bob"), &key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
        assert_eq!(body["version"], 0, "{case}: {body}");
        assert_eq!(
            fixture.state(&key).await,
            Some(DeltaReplayEntryState::Completed {
                committed_version: 0
            }),
            "{case}"
        );

        fixture.drop_table().await;
        let (status, replayed) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{case}: {replayed}");
        assert_eq!(
            replayed,
            json!({"version": 0, "status": "committed"}),
            "{case}"
        );
        let (status, body) = fixture.commit(Some("bob"), &key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
    }
}

/// Review round 5 (blocker): a receipt is adopted only when its durable
/// evidence proves it answers the bound request. A receipt whose recorded
/// fingerprint does not match, or an older receipt without one, cannot be
/// checked once the staged object is gone: the key stays pending, the
/// identical retry is `DELTA_IDEMPOTENCY_KEY_UNSETTLED`, and after the table
/// is gone the outcome is unavailable, never claimed.
#[tokio::test]
async fn a_receipt_without_matching_evidence_is_not_adopted() {
    for case in ["mismatched", "older"] {
        let fixture = fixture(true).await;
        let key = Uuid::now_v7().to_string();
        fixture.commit_and_lose_the_completion(&key).await;
        let path = fixture.receipt_path(&key);
        let mut receipt: Value =
            serde_json::from_slice(&fixture.storage.get_raw(&path).await.expect("receipt"))
                .expect("receipt json");
        assert!(receipt["request_fingerprint"].is_string(), "{receipt}");
        let receipt_object = receipt.as_object_mut().expect("object");
        if case == "mismatched" {
            receipt_object.insert("request_fingerprint".into(), json!("0".repeat(64)));
            receipt_object.insert("request_hash".into(), json!("1".repeat(64)));
        } else {
            receipt_object.remove("request_fingerprint");
        }
        fixture
            .storage
            .put_raw(
                &path,
                serde_json::to_vec(&receipt).expect("encode").into(),
                WritePrecondition::None,
            )
            .await
            .expect("rewrite receipt");
        fixture
            .storage
            .delete(&fixture.staged_path())
            .await
            .expect("delete staged");

        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        assert_eq!(
            body["code"], "DELTA_IDEMPOTENCY_KEY_UNSETTLED",
            "{case}: {body}"
        );
        assert_eq!(
            fixture.state(&key).await,
            Some(DeltaReplayEntryState::Pending),
            "{case}"
        );
        fixture.drop_table().await;
        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        assert_eq!(
            body["code"], "DELTA_COMMIT_OUTCOME_UNAVAILABLE",
            "{case}: {body}"
        );
    }
}

#[tokio::test]
async fn a_receipt_for_another_staged_version_does_not_settle_a_bound_key() {
    assert_other_staged_version_is_refused(false).await;
}

#[tokio::test]
async fn a_receipt_found_during_commit_does_not_settle_a_different_bound_request() {
    assert_other_staged_version_is_refused(true).await;
}

async fn assert_other_staged_version_is_refused(hide_initial_receipt: bool) {
    let mut fixture = fixture(true).await;
    let key = Uuid::now_v7().to_string();
    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Keep the staged path and bytes identical so the legacy payload hash matches.
    let staged = fixture.staged_path();
    let bytes = fixture.storage.get_raw(&staged).await.expect("stage");
    fixture.storage.delete(&staged).await.expect("delete stage");
    let write = fixture
        .storage
        .put_raw(&staged, bytes, WritePrecondition::DoesNotExist)
        .await
        .expect("recreate staged bytes");
    let version = match write {
        WriteResult::Success { version } => Some(version),
        WriteResult::PreconditionFailed { .. } => None,
    }
    .expect("stage should be recreated");
    assert_ne!(fixture.commit_body["staged_version"], version);
    fixture.commit_body["staged_version"] = json!(version);
    fixture.leave_pending("alice", &key).await;
    fixture
        .faults
        .hide_receipt_once
        .store(hide_initial_receipt, Ordering::SeqCst);

    let (status, body) = fixture.commit(Some("alice"), &key).await;
    assert!(!fixture.faults.hide_receipt_once.load(Ordering::SeqCst));
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "hidden={hide_initial_receipt}: {body}"
    );
    assert_eq!(body["code"], "DELTA_IDEMPOTENCY_KEY_UNSETTLED");
    assert_eq!(
        fixture.state(&key).await,
        Some(DeltaReplayEntryState::Pending)
    );
}

// Native coordinator ownership: stage and commit write a Delta log in Arco
// storage, so they are only for tables whose log Arco owns.

/// The bucket this deployment stores workspaces in.
const ARCO_BUCKET: &str = "s3://arco-owned";
const CUSTOMER_LOCATION: &str = "s3://customer-lake/sales/orders";
const OWNERSHIP_REFUSAL: &str = "native Delta commits require a managed Delta table";
const UNTYPED_REFUSAL: &str = "has no table type and its location is not in this workspace";

/// A table at `location` that `alice` owns and `bob` may modify: registered
/// through Unity Catalog with `table_type`, or through the native API, which
/// records no type.
async fn located_fixture(table_type: Option<&str>, location: &str, marker: bool) -> Fixture {
    located_fixture_in(ARCO_BUCKET, Faults::default(), table_type, location, marker).await
}

async fn located_fixture_in(
    bucket: &str,
    faults: Faults,
    table_type: Option<&str>,
    location: &str,
    marker: bool,
) -> Fixture {
    let inner = Arc::new(MemoryBackend::new());
    let faults = Arc::new(faults);
    let backend: Arc<dyn StorageBackend> = Arc::new(FaultBackend {
        inner: Arc::clone(&inner),
        faults: Arc::clone(&faults),
    });
    let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE).expect("storage");
    arco_test_utils::seed_metastore_admin(&storage, "alice").await;
    let mut config = arco_api::config::Config {
        debug: true,
        ..Default::default()
    };
    config.storage.bucket = Some(bucket.to_string());
    config.unity_catalog.enabled = true;
    let router = ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router();
    for (uri, name) in [
        ("/api/v1/catalogs", "lake"),
        ("/api/v1/catalogs/lake/schemas", "sales"),
    ] {
        let (status, body) = call(&router, uri, Some("alice"), None, json!({"name": name})).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }
    let (status, body) = register(&router, table_type, location).await;
    assert!(status.is_success(), "{location}: {status}: {body}");
    let table_id = current_table_id(&storage).await;
    arco_test_utils::seed_table_owner(&storage, &table_id, "alice").await;
    grant_modify(&storage, &table_id, "bob").await;
    if marker {
        publish_marker(&storage).await;
    }
    Fixture {
        router,
        storage,
        commit_path: format!("/api/v1/delta/tables/{table_id}/commits"),
        table_id,
        commit_body: Value::Null,
        faults,
        inner,
    }
}

/// Registers `lake.sales.orders`.
async fn register(
    router: &Router,
    table_type: Option<&str>,
    location: &str,
) -> (StatusCode, Value) {
    if let Some(table_type) = table_type {
        call(
            router,
            "/api/2.1/unity-catalog/tables",
            Some("alice"),
            None,
            json!({
                "name": "orders", "catalog_name": "lake", "schema_name": "sales",
                "table_type": table_type, "data_source_format": "DELTA",
                "columns": [], "storage_location": location,
            }),
        )
        .await
    } else {
        call(
            router,
            "/api/v1/catalogs/lake/schemas/sales/tables",
            Some("alice"),
            None,
            json!({"name": "orders", "format": "delta", "columns": [], "location": location}),
        )
        .await
    }
}

/// The ID behind `lake.sales.orders`; the Unity Catalog response names none.
async fn current_table_id(storage: &ScopedStorage) -> String {
    arco_catalog::CatalogReader::new(storage.clone())
        .list_tables_in_schema("lake", "sales")
        .await
        .expect("tables")
        .remove(0)
        .id
}

impl Fixture {
    fn catalog(&self) -> arco_catalog::CatalogAuthority {
        arco_catalog::CatalogAuthority::legacy_existing(
            self.storage.clone(),
            Arc::new(arco_catalog::Tier1Compactor::new(self.storage.clone())),
        )
    }

    /// Moves the table as the transaction API's location patch does.
    async fn relocate(&self, location: &str) {
        self.catalog()
            .update_table(
                "lake",
                "sales",
                "orders",
                arco_catalog::TablePatch {
                    location: Some(Some(location.to_string())),
                    ..Default::default()
                },
                arco_catalog::WriteOptions::default(),
            )
            .await
            .expect("relocate");
    }

    /// Runs `request` up to its first write to a path containing `text`, then
    /// `change`, then the rest of `request`.
    fn interleave<'a, T: 'a>(
        &'a self,
        text: &'static str,
        request: impl Future<Output = T> + 'a,
        change: impl Future<Output = ()> + 'a,
    ) -> Pin<Box<dyn Future<Output = T> + 'a>> {
        let (request, change) = (Box::pin(request), Box::pin(change));
        Box::pin(async move {
            *self.faults.hold_write.lock().expect("hold") = Some(text);
            let changed = async {
                self.faults.write_reached.notified().await;
                change.await;
                self.faults.write_release.notify_one();
            };
            let both = async { tokio::join!(request, changed) };
            tokio::time::timeout(Duration::from_secs(30), both)
                .await
                .expect("the held write is reached")
                .0
        })
    }

    async fn delta_logs(&self) -> Vec<String> {
        self.delta_objects()
            .await
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| path.contains("_delta_log/"))
            .collect()
    }

    /// The coordinator an earlier release bound for this table without
    /// checking who owns its log.
    fn earlier_release(&self, location: &str) -> arco_delta::DeltaCommitCoordinator {
        let paths = arco_core::DeltaPaths::from_table_location(
            self.table_id.parse().expect("table id"),
            Some(location),
            TENANT,
            WORKSPACE,
        )
        .expect("paths");
        arco_delta::DeltaCommitCoordinator::with_paths(self.storage.clone(), paths)
    }

    /// Leaves a payload staged by an earlier release as this commit body.
    async fn staged_by_earlier_release(&mut self, location: &str) {
        let staged = self
            .earlier_release(location)
            .stage_commit_payload(bytes::Bytes::from_static(b"{\"commitInfo\":{}}\n"))
            .await
            .expect("stage");
        self.commit_body = json!({
            "read_version": -1,
            "staged_path": staged.staged_path,
            "staged_version": staged.staged_version,
        });
    }

    /// Commits the staged body as an earlier release did, and returns the
    /// response that release sent.
    async fn committed_by_earlier_release(&mut self, location: &str, key: &str) -> Value {
        self.staged_by_earlier_release(location).await;
        let committed = self
            .earlier_release(location)
            .commit(
                arco_delta::CommitDeltaRequest {
                    read_version: -1,
                    staged_path: self.staged_path(),
                    staged_version: self.commit_body["staged_version"]
                        .as_str()
                        .expect("staged version")
                        .to_string(),
                    idempotency_key: key.to_string(),
                },
                chrono::Utc::now(),
            )
            .await
            .expect("commit");
        json!({"version": committed.version, "delta_log_path": committed.delta_log_path})
    }

    /// Every Delta object: staging, coordinator, receipts, replay index, logs.
    async fn delta_objects(&self) -> Vec<(String, String)> {
        let mut objects: Vec<_> = self
            .inner
            .list("")
            .await
            .expect("list")
            .into_iter()
            .filter(|meta| meta.path.contains("/delta/") || meta.path.contains("_delta_log/"))
            .map(|meta| (meta.path, meta.version))
            .collect();
        objects.sort();
        objects
    }

    async fn assert_commit_refused(&self, principal: &str, key: &str, message: &str) {
        let before = self.delta_objects().await;
        let (status, body) = self.commit(Some(principal), key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let actual = body["message"].as_str().expect("message");
        assert!(actual.contains(message), "{actual}");
        assert_eq!(self.delta_objects().await, before, "nothing is written");
    }

    async fn assert_stage_refused(&self, message: &str) {
        let before = self.delta_objects().await;
        let (status, body) = call(
            &self.router,
            &format!("{}/stage", self.commit_path),
            Some("alice"),
            None,
            json!({"payload": "{\"commitInfo\":{}}\n"}),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let actual = body["message"].as_str().expect("message");
        assert!(actual.contains(message), "{actual}");
        assert_eq!(self.delta_objects().await, before, "nothing is written");
    }
}

#[tokio::test]
async fn an_external_table_is_refused_before_stage_or_commit_writes() {
    for marker in [false, true] {
        let mut fixture = located_fixture(Some("EXTERNAL"), CUSTOMER_LOCATION, marker).await;
        fixture.assert_stage_refused(OWNERSHIP_REFUSAL).await;
        assert!(fixture.delta_objects().await.is_empty());

        fixture.staged_by_earlier_release(CUSTOMER_LOCATION).await;
        let key = Uuid::now_v7().to_string();
        fixture
            .assert_commit_refused("alice", &key, OWNERSHIP_REFUSAL)
            .await;
        assert!(!fixture.committed_any_log().await);
        // Authorization still answers first.
        let (status, body) = fixture.commit(Some("mallory"), &key).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    }
}

#[tokio::test]
async fn an_untyped_table_outside_the_workspace_is_refused() {
    for location in [
        CUSTOMER_LOCATION,
        // Scoped like a workspace, in a bucket that is not Arco's.
        "s3://customer-lake/tenant=acme/workspace=analytics/warehouse/orders",
        // Arco's bucket, but not where the coordinator would write.
        "s3://arco-owned/warehouse/orders",
    ] {
        let mut fixture = located_fixture(None, location, true).await;
        fixture.assert_stage_refused(UNTYPED_REFUSAL).await;
        fixture.staged_by_earlier_release(location).await;
        fixture
            .assert_commit_refused("alice", &Uuid::now_v7().to_string(), UNTYPED_REFUSAL)
            .await;
    }
}

#[tokio::test]
async fn managed_and_workspace_untyped_tables_still_stage_and_commit() {
    let scoped = "s3://arco-owned/tenant=acme/workspace=analytics/warehouse/orders";
    for (table_type, location) in [
        (Some("MANAGED"), scoped),
        (None, scoped),
        (None, "warehouse/orders"),
    ] {
        let mut fixture = located_fixture(table_type, location, true).await;
        fixture.commit_body = fixture.stage(-1).await;
        let key = Uuid::now_v7().to_string();
        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{table_type:?} {location}: {body}");
        assert_eq!(
            body,
            json!({
                "version": 0,
                "delta_log_path": "warehouse/orders/_delta_log/00000000000000000000.json",
            })
        );
    }
}

/// A commit an earlier release finalized for a table it did not own is
/// answered to the identical retry as before, read-only. It admits nothing
/// new.
#[tokio::test]
async fn a_finalized_receipt_replays_on_an_external_table_without_writes() {
    for marker in [false, true] {
        let mut fixture = located_fixture(Some("EXTERNAL"), CUSTOMER_LOCATION, marker).await;
        let key = Uuid::now_v7().to_string();
        let committed = fixture
            .committed_by_earlier_release(CUSTOMER_LOCATION, &key)
            .await;
        if marker {
            // The key is bound to alice, and its completion was lost.
            fixture.leave_pending("alice", &key).await;
        }
        let before = fixture.delta_objects().await;
        let (status, replayed) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{replayed}");
        assert_eq!(replayed, committed);
        assert_eq!(fixture.delta_objects().await, before, "nothing is written");

        let (status, body) = fixture.commit(Some("mallory"), &key).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        if marker {
            fixture
                .assert_commit_refused("bob", &key, "Idempotency-Key already used")
                .await;
        }
        fixture
            .assert_commit_refused("alice", &Uuid::now_v7().to_string(), OWNERSHIP_REFUSAL)
            .await;
        fixture.commit_body["read_version"] = json!(0);
        let message = if marker {
            "Idempotency-Key already used"
        } else {
            OWNERSHIP_REFUSAL
        };
        fixture.assert_commit_refused("alice", &key, message).await;
    }
}

#[tokio::test]
async fn an_unfinalized_key_does_not_bypass_the_ownership_guard() {
    for case in [
        "reservation",
        "completed index",
        "conflicting index",
        "unfinalized receipt",
    ] {
        let mut fixture = located_fixture(Some("EXTERNAL"), CUSTOMER_LOCATION, true).await;
        let key = Uuid::now_v7().to_string();
        if case == "conflicting index" {
            fixture
                .committed_by_earlier_release(CUSTOMER_LOCATION, &key)
                .await;
        } else if case == "unfinalized receipt" {
            fixture
                .committed_by_earlier_release(CUSTOMER_LOCATION, &key)
                .await;
            let path = format!("delta/coordinator/{}.json", fixture.table_id);
            let mut state: Value =
                serde_json::from_slice(&fixture.storage.get_raw(&path).await.expect("state"))
                    .expect("state json");
            assert_eq!(state["latest_version"], 0, "{state}");
            state["latest_version"] = json!(-1);
            fixture
                .storage
                .put_raw(
                    &path,
                    serde_json::to_vec(&state).expect("encode").into(),
                    WritePrecondition::None,
                )
                .await
                .expect("rewrite state");
        } else {
            fixture.staged_by_earlier_release(CUSTOMER_LOCATION).await;
        }
        fixture.leave_pending("alice", &key).await;
        if case.ends_with(" index") {
            // An index entry without the coordinator's receipt, or with
            // another version, proves nothing.
            let version = if case == "completed index" { 0 } else { 7 };
            let path = delta_replay_index_path(&fixture.table_id, &key);
            let mut entry: Value =
                serde_json::from_slice(&fixture.storage.get_raw(&path).await.expect("entry"))
                    .expect("entry json");
            entry["committedVersion"] = json!(version);
            entry["committedAtMs"] = json!(2);
            fixture
                .storage
                .put_raw(
                    &path,
                    serde_json::to_vec(&entry).expect("encode").into(),
                    WritePrecondition::None,
                )
                .await
                .expect("rewrite entry");
            assert_eq!(
                fixture.state(&key).await,
                Some(DeltaReplayEntryState::Completed {
                    committed_version: version
                })
            );
        }
        fixture
            .assert_commit_refused("alice", &key, OWNERSHIP_REFUSAL)
            .await;
    }
}

const SCOPED_LOCATION: &str = "s3://arco-owned/tenant=acme/workspace=analytics/warehouse/orders";
const ORDERS_LOG: &str =
    "tenant=acme/workspace=analytics/warehouse/orders/_delta_log/00000000000000000000.json";

fn azure() -> Faults {
    Faults {
        azure: Some(("arcoacct", "arco")),
        ..Faults::default()
    }
}

#[tokio::test]
async fn an_untyped_table_in_the_azure_workspace_still_stages_and_commits() {
    for root in [
        "az://arco",
        "azure://arco",
        "abfss://arco",
        "abfss://arco@arcoacct.dfs.core.windows.net",
        "abfss://arco@arcoacct.blob.core.windows.net",
    ] {
        let location = format!("{root}/tenant=acme/workspace=analytics/warehouse/orders");
        let mut fixture = located_fixture_in("az://arco", azure(), None, &location, true).await;
        fixture.commit_body = fixture.stage(-1).await;
        let (status, body) = fixture
            .commit(Some("alice"), &Uuid::now_v7().to_string())
            .await;
        assert_eq!(status, StatusCode::OK, "{location}: {body}");
        assert_eq!(fixture.delta_logs().await, [ORDERS_LOG], "{location}");
    }
}

#[tokio::test]
async fn an_untyped_azure_table_outside_the_workspace_is_refused() {
    for location in [
        // Another container, account, host or provider.
        "az://other/tenant=acme/workspace=analytics/warehouse/orders",
        "abfss://other@arcoacct.dfs.core.windows.net/tenant=acme/workspace=analytics/orders",
        "abfss://arco@other.dfs.core.windows.net/tenant=acme/workspace=analytics/orders",
        "abfss://arco@arcoacct.dfs.core.windows.net.example/tenant=acme/workspace=analytics/o",
        "abfss://arco@arcoacct/tenant=acme/workspace=analytics/orders",
        "https://arcoacct.blob.core.windows.net/arco/tenant=acme/workspace=analytics/orders",
        "s3://arco/tenant=acme/workspace=analytics/warehouse/orders",
        // Another workspace, or no table under this one.
        "az://arco/tenant=acme/workspace=other/warehouse/orders",
        "az://arco/tenant=acme/workspace=analytics-2/warehouse/orders",
        "az://arco/tenant=acme/workspace=analytics",
        "az://arco/warehouse/orders",
        // An extra separator names another key than the coordinator's.
        "az://arco//tenant=acme/workspace=analytics/warehouse/orders",
    ] {
        let fixture = located_fixture_in("az://arco", azure(), None, location, false).await;
        fixture.assert_stage_refused(UNTYPED_REFUSAL).await;
    }
}

#[tokio::test]
async fn an_untyped_path_is_owned_unless_it_names_another_scope() {
    for location in [
        "warehouse/orders",
        "/warehouse/orders",
        "tenant=acme/workspace=analytics/warehouse/orders",
    ] {
        let mut fixture = located_fixture(None, location, false).await;
        fixture.commit_body = fixture.stage(-1).await;
        let (status, body) = fixture
            .commit(Some("alice"), &Uuid::now_v7().to_string())
            .await;
        assert_eq!(status, StatusCode::OK, "{location}: {body}");
        assert_eq!(fixture.delta_logs().await, [ORDERS_LOG], "{location}");
    }
    for location in [
        "tenant=acme/workspace=other/warehouse/orders",
        "tenant=acme/workspace=analytics",
        "/tenant=acme/workspace=analytics/warehouse/orders",
    ] {
        let fixture = located_fixture(None, location, false).await;
        fixture.assert_stage_refused(UNTYPED_REFUSAL).await;
    }
    // Dot segments never reach the guard: registration refuses them.
    let fixture = located_fixture(None, "warehouse/orders", false).await;
    fixture
        .catalog()
        .drop_table(
            "lake",
            "sales",
            "orders",
            arco_catalog::WriteOptions::default(),
        )
        .await
        .expect("drop");
    for location in [
        "./warehouse/orders",
        "warehouse/../orders",
        "az://arco/tenant=acme/workspace=analytics/../other/orders",
    ] {
        let (status, body) = register(&fixture.router, None, location).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{location}: {body}");
    }
}

/// The catalog and the coordinator share no fence, so a stage admitted before
/// a relocation still stages. Its payload cannot be published afterwards.
#[tokio::test]
async fn a_stage_that_races_a_relocation_cannot_be_committed() {
    let mut fixture = located_fixture(None, SCOPED_LOCATION, true).await;
    let staged = fixture
        .interleave(
            "delta/coordinator/",
            fixture.stage(-1),
            fixture.relocate(CUSTOMER_LOCATION),
        )
        .await;
    fixture.commit_body = staged;
    fixture
        .assert_commit_refused("alice", &Uuid::now_v7().to_string(), UNTYPED_REFUSAL)
        .await;
    assert!(fixture.delta_logs().await.is_empty());
}

/// The accepted race: a commit admitted before a relocation finishes at the
/// Arco root it was admitted for, whichever durable write the relocation
/// precedes. Its lost response is replayed without writes, and nothing new is
/// admitted.
#[tokio::test]
async fn a_commit_that_races_a_relocation_stays_at_its_admitted_root() {
    for (marker, first_write) in [
        (false, "delta/coordinator/"),
        (true, "delta/replay-index/"),
        (true, "_delta_log/"),
    ] {
        let mut fixture = located_fixture(None, SCOPED_LOCATION, marker).await;
        fixture.commit_body = fixture.stage(-1).await;
        let key = Uuid::now_v7().to_string();
        let (status, committed) = fixture
            .interleave(
                first_write,
                fixture.commit(Some("alice"), &key),
                fixture.relocate(CUSTOMER_LOCATION),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{first_write}: {committed}");
        assert_eq!(fixture.delta_logs().await, [ORDERS_LOG], "{first_write}");

        let before = fixture.delta_objects().await;
        let (status, replayed) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{first_write}: {replayed}");
        assert_eq!(replayed, committed);
        assert_eq!(fixture.delta_objects().await, before);
        fixture.assert_stage_refused(UNTYPED_REFUSAL).await;
        fixture
            .assert_commit_refused("alice", &Uuid::now_v7().to_string(), UNTYPED_REFUSAL)
            .await;
    }
}

/// A table replaced by an external one under the same name has another ID: a
/// commit admitted for the old table never writes for the new one.
#[tokio::test]
async fn a_commit_that_races_a_replacement_never_writes_for_the_external_table() {
    let mut fixture = located_fixture(None, SCOPED_LOCATION, true).await;
    fixture.commit_body = fixture.stage(-1).await;
    let key = Uuid::now_v7().to_string();
    let replace = async {
        fixture
            .catalog()
            .drop_table(
                "lake",
                "sales",
                "orders",
                arco_catalog::WriteOptions::default(),
            )
            .await
            .expect("drop");
        let (status, body) = register(&fixture.router, Some("EXTERNAL"), CUSTOMER_LOCATION).await;
        assert!(status.is_success(), "{status}: {body}");
    };
    let (status, body) = fixture
        .interleave(
            "delta/replay-index/",
            fixture.commit(Some("alice"), &key),
            replace,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fixture.delta_logs().await, [ORDERS_LOG]);

    let replacement = current_table_id(&fixture.storage).await;
    assert_ne!(replacement, fixture.table_id);
    arco_test_utils::seed_table_owner(&fixture.storage, &replacement, "alice").await;
    fixture.commit_path = format!("/api/v1/delta/tables/{replacement}/commits");
    fixture.assert_stage_refused(OWNERSHIP_REFUSAL).await;
    assert!(
        fixture
            .delta_objects()
            .await
            .iter()
            .all(|(path, _)| !path.contains(&replacement))
    );
}

/// A reservation left by an interrupted commit is not resumed while the table
/// is not owned, and is resumed by the identical retry once it is.
#[tokio::test]
async fn a_reservation_resumes_only_while_the_table_is_owned() {
    for marker in [false, true] {
        let mut fixture = located_fixture(None, SCOPED_LOCATION, marker).await;
        fixture.commit_body = fixture.stage(-1).await;
        let key = Uuid::now_v7().to_string();
        fixture.faults.fail_log_once.store(true, Ordering::SeqCst);
        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert!(status.is_server_error(), "{status}: {body}");
        assert!(fixture.delta_logs().await.is_empty());

        fixture.relocate(CUSTOMER_LOCATION).await;
        fixture
            .assert_commit_refused("alice", &key, UNTYPED_REFUSAL)
            .await;

        fixture.relocate(SCOPED_LOCATION).await;
        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "marker={marker}: {body}");
        assert_eq!(body["version"], 0);
        assert_eq!(fixture.delta_logs().await, [ORDERS_LOG]);
    }
}

/// Who a finalized receipt answers after the table moved out of Arco: always
/// a principal with `MODIFY`, and only the bound one when the key was bound.
/// A receipt from before the marker is unbound, as when the table is gone.
#[tokio::test]
async fn a_finalized_receipt_keeps_its_admission_after_a_relocation() {
    for (at_commit, at_replay) in [(false, false), (false, true), (true, true)] {
        let mut fixture = located_fixture(None, SCOPED_LOCATION, at_commit).await;
        fixture.commit_body = fixture.stage(-1).await;
        let key = Uuid::now_v7().to_string();
        let (status, committed) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{committed}");
        if at_replay && !at_commit {
            publish_marker(&fixture.storage).await;
        }
        fixture.relocate(CUSTOMER_LOCATION).await;

        let before = fixture.delta_objects().await;
        let (status, replayed) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::OK, "{replayed}");
        assert_eq!(replayed, committed);
        let (status, body) = fixture.commit(Some("bob"), &key).await;
        if at_commit {
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
        } else {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body, committed);
        }
        for principal in [Some("mallory"), None] {
            let (status, body) = fixture.commit(principal, &key).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        }
        assert_eq!(fixture.delta_objects().await, before, "nothing is written");

        // Between two owned roots, today's root binding still refuses.
        fixture.relocate("warehouse/moved").await;
        let (status, body) = fixture.commit(Some("alice"), &key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(fixture.delta_logs().await, [ORDERS_LOG]);
    }
}
