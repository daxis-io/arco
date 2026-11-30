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

use arco_api::server::ServerBuilder;
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::delta_replay_index::{
    DELTA_COMMIT_OPERATION_FAMILY, DeltaReplayIndexEntryV1, delta_replay_index_path,
    load_delta_replay_index,
};
use arco_catalog::idempotency::canonical_request_hash;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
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
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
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
    }
}

impl Fixture {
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
