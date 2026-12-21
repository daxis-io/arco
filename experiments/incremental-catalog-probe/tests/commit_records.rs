//! Production receipt, binding, expiry and audit records selected in the indexed journal.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "../examples/support/commit.rs"]
mod commit;
#[path = "../examples/support/production.rs"]
mod production;
mod support;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::commit_records::{FrozenSchemaCommit, freeze_schema_commit};
use arco_catalog::catalog_authority::schema_point_txn::schema_fixture_rows;
use arco_catalog::{CatalogError, WriteOptions};
use arco_core::storage::WritePrecondition;
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_incremental_catalog_probe::Authority;
use std::sync::Arc;
use support::Backend;

fn frozen(name: &str, idempotency: &str, principal: Option<&str>) -> FrozenSchemaCommit {
    let mut options = WriteOptions::default().with_idempotency_key(idempotency);
    if let Some(principal) = principal {
        options = options.with_caller(CatalogCaller::new(
            principal,
            ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
            None,
        ));
    }
    freeze_schema_commit(production::command(name, Some("untrusted-owner")), options).unwrap()
}
async fn fixture(active: bool, count: usize) -> (Arc<Backend>, ScopedStorage, Authority) {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    if active {
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "fixture".into(),
                drain_attestation: "fixture-only".into(),
                attested_at_ms: 1,
            },
        )
        .unwrap();
        storage
            .put_raw(
                FORMAT_MARKER_PATH,
                serde_json::to_vec(&marker).unwrap().into(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
    }
    let authority = Authority::new(storage.clone());
    authority
        .initialize_rows_fixture(production::rows(&schema_fixture_rows(count).unwrap()))
        .await
        .unwrap();
    backend.counts.reset();
    (backend, storage, authority)
}

#[tokio::test]
async fn production_bound_receipt_audit_and_expiry_publish_together_and_replay_after_packing() {
    let (backend, storage, authority) = fixture(true, 100).await;
    let request = frozen("new", "retry-key", Some("alice"));
    let pending = commit::prepare(&authority, &storage, &request)
        .await
        .unwrap();
    assert_eq!(pending.records.len(), 4);
    assert_eq!(backend.counts.snapshot()[4], 0);
    let records = pending.records.clone();
    let first = pending.publish().await.unwrap();
    assert_eq!(backend.counts.snapshot()[4], 1);
    assert!(!first.duplicate);
    let response: serde_json::Value = serde_json::from_slice(&first.response).unwrap();
    assert_eq!(response["value"]["ownerPrincipalId"], "alice");
    let (_, receipt, expiry) = &records[2];
    let receipt: serde_json::Value = serde_json::from_slice(receipt).unwrap();
    assert_eq!(receipt["version"], 3);
    assert_eq!(receipt["authorityManifestId"], first.token.logical_id());
    assert_eq!(receipt["binding"]["principalId"], "alice");
    assert!(expiry.is_some());
    let intent: serde_json::Value = serde_json::from_slice(&records[3].1).unwrap();
    assert_eq!(
        intent["sourceAuthorityManifestId"],
        first.token.logical_id()
    );
    let payload: Vec<u8> = serde_json::from_value(intent["payload"].clone()).unwrap();
    let audit: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(audit["actor"], "alice");
    authority.pack().await.unwrap();
    let fresh = Authority::new(storage.clone());
    let keys: Vec<_> = records.iter().map(|(key, _, _)| key.as_str()).collect();
    backend.counts.reset();
    let (values, work) = fresh.get_many_at(&first.token, &keys).await.unwrap();
    assert_eq!(work.head_reads, 1);
    assert_eq!(backend.counts.snapshot()[0], 1);
    assert_eq!(backend.counts.snapshot()[4], 0);
    for ((key, bytes, expiry), value) in records.into_iter().zip(values) {
        assert_eq!(value.unwrap(), bytes);
        let mut txn = fresh.begin_points().await.unwrap();
        assert_eq!(txn.get_with_expiry(&key).await.unwrap().unwrap().2, expiry);
    }
    backend.counts.reset();
    let replay = commit::execute(&fresh, &storage, &request).await.unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.token, first.token);
    assert_eq!(replay.response, first.response);
    assert_eq!(backend.counts.snapshot()[4], 0);
    for rejected in [
        frozen("new", "retry-key", Some("bob")),
        frozen("changed", "retry-key", Some("alice")),
        frozen("new", "retry-key", None),
    ] {
        assert!(commit::execute(&fresh, &storage, &rejected).await.is_err());
    }
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn marker_absence_keeps_old_owner_and_receipt_rules_and_wrong_root_fails() {
    let (backend, storage, authority) = fixture(false, 100).await;
    let result = commit::execute(
        &authority,
        &storage,
        &frozen("new", "old-key", Some("alice")),
    )
    .await
    .unwrap();
    let response: serde_json::Value = serde_json::from_slice(&result.response).unwrap();
    assert!(response["value"].get("ownerPrincipalId").is_none());
    backend.counts.reset();
    assert!(
        commit::prepare(
            &authority,
            &Arc::new(Backend::default()).storage("workspace"),
            &frozen("other", "other", None)
        )
        .await
        .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn lost_ack_with_a_successor_recovers_the_original_bound_result_without_a_second_put() {
    let (backend, storage, authority) = fixture(true, 100).await;
    let request = Arc::new(frozen("new", "lost-key", Some("alice")));
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn({
        let authority = authority.clone();
        let storage = storage.clone();
        let request = request.clone();
        async move { commit::execute(&authority, &storage, &request).await }
    });
    reached.await.unwrap();
    let mut command = production::command("successor", None);
    command.id = "successor-id";
    let next = freeze_schema_commit(
        command,
        WriteOptions::default().with_idempotency_key("next-key"),
    )
    .unwrap();
    let successor = commit::execute(&authority, &storage, &next).await.unwrap();
    release.send(()).unwrap();
    let original = task.await.unwrap().unwrap();
    assert!(original.duplicate);
    assert_eq!(original.work.put_attempts, 1);
    assert_eq!(original.work.head_reads, 2);
    assert_eq!(original.token.revision() + 1, successor.token.revision());
    assert_eq!(backend.counts.snapshot()[4], 2);
    assert_eq!(
        commit::execute(&authority, &storage, &request)
            .await
            .unwrap()
            .token,
        original.token
    );
}

#[tokio::test]
async fn failed_or_conflicting_publication_never_acknowledges_unselected_records() {
    let (backend, storage, authority) = fixture(true, 100).await;
    let one = commit::prepare(&authority, &storage, &frozen("one", "one", Some("alice")))
        .await
        .unwrap();
    let two = commit::prepare(&authority, &storage, &frozen("two", "two", Some("alice")))
        .await
        .unwrap();
    one.publish().await.unwrap();
    assert!(two.publish().await.is_err());
    backend.counts.reset();
    backend
        .fail_head
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut command = production::command("failed", None);
    command.id = "failed-id";
    let request = freeze_schema_commit(
        command,
        WriteOptions::default().with_idempotency_key("failed"),
    )
    .unwrap();
    assert!(matches!(
        commit::execute(&authority, &storage, &request).await,
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert_eq!(backend.counts.snapshot()[4], 1);
}

#[tokio::test]
async fn complete_commit_work_is_bounded_with_caller_bound_records() {
    let mut report = Vec::new();
    for count in [100, 1000, 100_000] {
        let (backend, storage, authority) = fixture(true, count).await;
        let cold = commit::execute(
            &authority,
            &storage,
            &frozen("first", "first", Some("alice")),
        )
        .await
        .unwrap();
        let cold_counts = backend.counts.snapshot();
        assert_eq!(cold.work.put_attempts, 1);
        assert_eq!(cold_counts[4], 1);
        assert!(cold.work.range_reads <= 24);
        assert!(cold.work.rows_examined <= 256);
        backend.counts.reset();
        let mut command = production::command("second", None);
        command.id = "second-id";
        let warm_request = freeze_schema_commit(
            command,
            WriteOptions::default()
                .with_idempotency_key("second")
                .with_caller(CatalogCaller::new(
                    "alice",
                    ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
                    None,
                )),
        )
        .unwrap();
        let warm = commit::execute(&authority, &storage, &warm_request)
            .await
            .unwrap();
        report.push(serde_json::json!({"schemas":count,"cold_index_work":cold.work,"cold_total_backend":cold_counts,
            "warm_index_work":warm.work,"warm_total_backend":backend.counts.snapshot()}));
    }
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    if let Ok(path) = std::env::var("ARCO_COMMIT_RECORD_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn malformed_marker_and_foreign_caller_scope_refuse_before_publication() {
    let (backend, storage, authority) = fixture(true, 100).await;
    let wrong = freeze_schema_commit(
        production::command("new", None),
        WriteOptions::default()
            .with_idempotency_key("wrong")
            .with_caller(CatalogCaller::new(
                "alice",
                ControlPlaneScope::workspace_alias("tenant", "different").unwrap(),
                None,
            )),
    )
    .unwrap();
    assert!(commit::execute(&authority, &storage, &wrong).await.is_err());
    assert_eq!(backend.counts.snapshot()[4], 0);
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            bytes::Bytes::from_static(b"{}"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    backend.counts.reset();
    assert!(
        commit::execute(&authority, &storage, &frozen("new", "key", Some("alice")))
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn unselected_receipt_source_and_retained_intent_conflicts_fail_closed() {
    let (backend, storage, authority) = fixture(true, 100).await;
    let request = frozen("new", "identity", Some("alice"));
    let pending = commit::prepare(&authority, &storage, &request)
        .await
        .unwrap();
    let records = pending.records.clone();
    pending.publish().await.unwrap();
    let mut receipt: serde_json::Value = serde_json::from_slice(&records[2].1).unwrap();
    receipt["authorityManifestId"] = "0".repeat(64).into();
    let mut damage = authority.begin_points().await.unwrap();
    damage
        .put_with_expiry(
            &records[2].0,
            serde_json::to_vec(&receipt).unwrap(),
            records[2].2.unwrap(),
        )
        .await
        .unwrap();
    damage.publish().await.unwrap();
    backend.counts.reset();
    assert!(
        commit::execute(&authority, &storage, &request)
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);

    let (backend, storage, authority) = fixture(true, 100).await;
    let pending = commit::prepare(&authority, &storage, &request)
        .await
        .unwrap();
    let intent = pending.records[3].clone();
    drop(pending);
    let mut retained = authority.begin_points().await.unwrap();
    retained.put(&intent.0, intent.1).await.unwrap();
    retained.publish().await.unwrap();
    backend.counts.reset();
    assert!(matches!(
        commit::execute(&authority, &storage, &request).await,
        Err(CatalogError::AlreadyExists { .. })
    ));
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn active_marker_reuse_removes_only_marker_reads_and_keeps_binding_checks() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let request = frozen("first", "cached-first", Some("alice"));
    commit::execute_cached(&authority, &context, &request)
        .await
        .unwrap();
    backend.counts.reset();
    let mut command = production::command("second", None);
    command.id = "cached-second-id";
    let options = WriteOptions::default()
        .with_idempotency_key("cached-second")
        .with_caller(CatalogCaller::new(
            "alice",
            ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
            None,
        ));
    let warm = commit::prepare_cached(
        &authority,
        &context,
        &freeze_schema_commit(command, options).unwrap(),
    )
    .await
    .unwrap();
    let warm = warm.publish().await.unwrap();
    let calls = backend.counts.snapshot();
    assert_eq!(&calls[..5], &[1, 0, 0, 0, 1]);
    assert_eq!(warm.work.head_reads, 1);
    assert_eq!(warm.work.put_bytes, calls[6]);
    backend.counts.reset();
    assert!(
        commit::execute_cached(
            &authority,
            &context,
            &frozen("first", "cached-first", Some("bob"))
        )
        .await
        .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
    let foreign = SchemaCommitContext::new(Arc::new(Backend::default()).storage("workspace"));
    assert!(
        commit::execute_cached(&authority, &foreign, &request)
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn pre_marker_context_reloads_until_activation_and_new_context_rejects_corruption() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(false, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let before = commit::execute_cached(
        &authority,
        &context,
        &frozen("first", "pre-marker", Some("alice")),
    )
    .await
    .unwrap();
    assert!(
        serde_json::from_slice::<serde_json::Value>(&before.response).unwrap()["value"]
            .get("ownerPrincipalId")
            .is_none()
    );
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "fixture".into(),
            drain_attestation: "fixture-only".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let mut command = production::command("activated", None);
    command.id = "activated-id";
    let options = WriteOptions::default()
        .with_idempotency_key("activated")
        .with_caller(CatalogCaller::new(
            "alice",
            ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
            None,
        ));
    let after = commit::execute_cached(
        &authority,
        &context,
        &freeze_schema_commit(command, options).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&after.response).unwrap()["value"]["ownerPrincipalId"],
        "alice"
    );
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            bytes::Bytes::from_static(b"{}"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    backend.counts.reset();
    assert!(
        commit::execute_cached(
            &authority,
            &SchemaCommitContext::new(storage.clone()),
            &frozen("bad", "bad", Some("alice"))
        )
        .await
        .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
    // An already admitted immutable active marker follows the production writer cache contract.
    assert!(
        commit::execute_cached(
            &authority,
            &context,
            &frozen("first", "pre-marker", Some("alice"))
        )
        .await
        .unwrap()
        .duplicate
    );
}

#[tokio::test]
async fn complete_records_stay_warm_across_three_packs_and_fresh_reads_stay_exact() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    commit::execute_cached(&authority, &context, &frozen("seed", "seed", Some("alice")))
        .await
        .unwrap();
    let mut revisions = Vec::new();
    for index in 0..6 {
        let name = format!("next-{index}");
        let mut command = production::command(&name, None);
        let id = format!("id-{index}");
        command.id = &id;
        let options = WriteOptions::default()
            .with_idempotency_key(&name)
            .with_caller(CatalogCaller::new(
                "alice",
                ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
                None,
            ));
        let request = freeze_schema_commit(command, options).unwrap();
        backend.counts.reset();
        let pending = commit::prepare_cached(&authority, &context, &request)
            .await
            .unwrap();
        let records = pending.records.clone();
        let outcome = pending.publish().await.unwrap();
        assert_eq!(
            &backend.counts.snapshot()[..5],
            &[1, 0, 0, 0, 1],
            "create {index}"
        );
        assert_eq!(outcome.work.range_reads, 0);
        revisions.push((outcome.token, records));
        if index % 2 == 1 {
            authority.pack().await.unwrap();
        }
        assert!(authority.cached_bytes().unwrap() <= 2 * 1024 * 1024);
    }
    let fresh = Authority::new(storage);
    backend.counts.reset();
    for (token, rows) in revisions {
        for (key, bytes, _) in rows {
            assert_eq!(fresh.get_at(&token, &key).await.unwrap().0.unwrap(), bytes);
        }
    }
    assert!(backend.counts.snapshot()[1] > 0);
    assert_eq!(backend.counts.snapshot()[4], 0);
}

fn continuation_request(
    name: &str,
    idempotency: &str,
    principal: Option<&str>,
) -> FrozenSchemaCommit {
    let mut command = production::command(name, None);
    command.id = name;
    let options = WriteOptions::default()
        .with_idempotency_key(idempotency)
        .with_caller(CatalogCaller::new(
            principal.unwrap_or("alice"),
            ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap(),
            None,
        ));
    freeze_schema_commit(command, options).unwrap()
}

#[tokio::test]
async fn successor_commits_once_without_get_and_conflicts_after_an_independent_write() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let first = commit::prepare_cached(
        &authority,
        &context,
        &continuation_request("first", "first", Some("alice")),
    )
    .await
    .unwrap();
    let (_, successor) = first.publish_successor().await.unwrap();
    backend.counts.reset();
    let pending = commit::prepare_successor(
        &authority,
        &context,
        &continuation_request("second", "second", Some("alice")),
        successor,
    )
    .await
    .unwrap();
    let rows = pending.records.clone();
    let (outcome, successor) = pending.publish_successor().await.unwrap();
    assert_eq!(&backend.counts.snapshot()[..5], &[0, 0, 0, 0, 1]);
    assert_eq!(outcome.work.head_reads, 0);
    assert_eq!(outcome.work.put_attempts, 1);
    let fresh = Authority::new(storage.clone());
    for (key, bytes, _) in rows {
        assert_eq!(
            fresh.get_at(&outcome.token, &key).await.unwrap().0.unwrap(),
            bytes
        );
    }
    commit::execute_cached(
        &fresh,
        &context,
        &continuation_request("other", "other", Some("alice")),
    )
    .await
    .unwrap();
    backend.counts.reset();
    let loser = commit::prepare_successor(
        &authority,
        &context,
        &continuation_request("third", "third", Some("alice")),
        successor,
    )
    .await
    .unwrap();
    assert!(matches!(
        loser.publish_successor().await,
        Err(arco_incremental_catalog_probe::Error::Conflict)
    ));
    assert_eq!(&backend.counts.snapshot()[..5], &[0, 0, 0, 0, 1]);
    let recovered = commit::execute_cached(
        &authority,
        &context,
        &continuation_request("third", "third", Some("alice")),
    )
    .await
    .unwrap();
    assert!(!recovered.duplicate);
}

#[tokio::test]
async fn successor_replay_refreshes_and_foreign_authority_is_rejected() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let request = continuation_request("first", "first", Some("alice"));
    let (_, successor) = commit::prepare_cached(&authority, &context, &request)
        .await
        .unwrap()
        .publish_successor()
        .await
        .unwrap();
    backend.counts.reset();
    let replay = commit::prepare_successor(&authority, &context, &request, successor)
        .await
        .unwrap()
        .publish()
        .await
        .unwrap();
    assert!(replay.duplicate);
    assert_eq!(backend.counts.snapshot()[0], 1);
    assert_eq!(backend.counts.snapshot()[4], 0);
    let (_, successor) = commit::prepare_cached(
        &authority,
        &context,
        &continuation_request("next", "next", Some("alice")),
    )
    .await
    .unwrap()
    .publish_successor()
    .await
    .unwrap();
    let foreign = Authority::new(storage);
    backend.counts.reset();
    assert!(
        commit::prepare_successor(
            &foreign,
            &context,
            &continuation_request("bad", "bad", Some("alice")),
            successor
        )
        .await
        .is_err()
    );
    assert_eq!(&backend.counts.snapshot()[..5], &[0, 0, 0, 0, 0]);
}

#[tokio::test]
async fn successor_is_invalidated_by_packing_and_lost_ack_requires_fresh_recovery() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let (_, successor) = commit::prepare_cached(
        &authority,
        &context,
        &continuation_request("seed", "seed", Some("alice")),
    )
    .await
    .unwrap()
    .publish_successor()
    .await
    .unwrap();
    authority.pack().await.unwrap();
    let request = continuation_request("after", "after", Some("alice"));
    let stale = commit::prepare_successor(&authority, &context, &request, successor)
        .await
        .unwrap();
    assert!(matches!(
        stale.publish_successor().await,
        Err(arco_incremental_catalog_probe::Error::Conflict)
    ));
    let (_, successor) = commit::prepare_cached(&authority, &context, &request)
        .await
        .unwrap()
        .publish_successor()
        .await
        .unwrap();
    let lost = continuation_request("lost", "lost", Some("alice"));
    let pending = commit::prepare_successor(&authority, &context, &lost, successor)
        .await
        .unwrap();
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn(async move { pending.publish_successor().await });
    reached.await.unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        task.await.unwrap(),
        Err(arco_incremental_catalog_probe::Error::Ambiguous)
    ));
    backend.counts.reset();
    let recovered = commit::execute_cached(&authority, &context, &lost)
        .await
        .unwrap();
    assert!(recovered.duplicate);
    assert_eq!(backend.counts.snapshot()[0], 1);
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn successor_validation_error_refreshes_before_returning() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage);
    let (_, successor) = commit::prepare_cached(
        &authority,
        &context,
        &continuation_request("taken", "first", Some("alice")),
    )
    .await
    .unwrap()
    .publish_successor()
    .await
    .unwrap();
    backend.counts.reset();
    let error = commit::prepare_successor(
        &authority,
        &context,
        &continuation_request("taken", "different", Some("alice")),
        successor,
    )
    .await;
    assert!(matches!(error, Err(CatalogError::AlreadyExists { .. })));
    assert_eq!(&backend.counts.snapshot()[..5], &[1, 0, 0, 0, 0]);
}

#[tokio::test]
async fn capacity_ledger_preserves_every_admitted_revision_across_packing() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    use arco_core::storage::StorageBackend;
    let (backend, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let objects = backend
        .inner
        .list("tenant=tenant/workspace=workspace/experiments/")
        .await
        .unwrap();
    let head_path = &objects
        .iter()
        .find(|object| object.path.ends_with("/head.json"))
        .unwrap()
        .path;
    let mut revisions = Vec::new();
    let mut ledger = Vec::new();
    let mut stopped = None;
    for index in 0..8 {
        let name = format!("capacity-{index}");
        let request = continuation_request(&name, &name, Some("alice"));
        backend.counts.reset();
        let pending = commit::prepare_cached(&authority, &context, &request)
            .await
            .unwrap();
        let records = pending.records.clone();
        match pending.publish().await {
            Ok(result) => {
                let put_counts = backend.counts.snapshot();
                let head_bytes = backend.inner.get(head_path).await.unwrap();
                let head: serde_json::Value = serde_json::from_slice(&head_bytes).unwrap();
                let inline = head["inline"].as_object().unwrap();
                let encoded: usize = inline.values().map(|v| v.as_str().unwrap().len()).sum();
                let page_bytes: usize = inline
                    .values()
                    .map(|v| {
                        let text = v.as_str().unwrap();
                        if head["format"] == "arco-indexed-journal-probe-v2" {
                            text.len() / 2
                        } else {
                            text.len() / 4 * 3
                                - text.bytes().rev().take_while(|b| *b == b'=').count()
                        }
                    })
                    .sum();
                ledger.push(serde_json::json!({"revision":index+1,"format":head["format"],"head_bytes":head_bytes.len(),
                    "inline_pages":inline.len(),"inline_encoded_bytes":encoded,"inline_page_bytes":page_bytes,
                    "head_nonpayload_bytes":head_bytes.len()-encoded,
                    "new_record_value_bytes":records.iter().map(|(_,b,_)|b.len()).sum::<usize>(),
                    "put_bytes":result.work.put_bytes,"backend_puts":put_counts[4]}));
                revisions.push((result.token, records));
            }
            Err(arco_incremental_catalog_probe::Error::Backpressure(reason)) => {
                assert_eq!(backend.counts.snapshot()[4], 0);
                stopped = Some(reason);
                break;
            }
            Err(error) => panic!("unexpected publication: {error}"),
        }
    }
    assert!(revisions.len() >= 2);
    let before = Authority::new(storage.clone());
    for (token, rows) in &revisions {
        for (key, bytes, _) in rows {
            assert_eq!(
                before.get_at(token, key).await.unwrap().0.as_ref(),
                Some(bytes)
            );
        }
    }
    let packing = authority.pack().await.unwrap();
    let fresh = Authority::new(storage);
    for (token, rows) in &revisions {
        for (key, bytes, _) in rows {
            assert_eq!(
                fresh.get_at(token, key).await.unwrap().0.as_ref(),
                Some(bytes)
            );
        }
    }
    let report = serde_json::json!({"base_schemas":100,"admitted":revisions.len(),"stopped":stopped,
        "samples":ledger,"packing":packing,"exact_records_verified_before_and_after":revisions.len()*4});
    if let Ok(path) = std::env::var("ARCO_CODEC_CAPACITY_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn consolidation_preserves_complete_records_and_bound_original_result_replay() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (_, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let mut revisions = Vec::new();
    for i in 0..12 {
        let name = format!("merge-{i}");
        let request = continuation_request(&name, &name, Some("alice"));
        let pending = commit::prepare_cached(&authority, &context, &request)
            .await
            .unwrap();
        let records = pending.records.clone();
        let outcome = pending.publish().await.unwrap();
        revisions.push((outcome.token, records, request));
        if i % 2 == 1 {
            if i >= 9 {
                authority.consolidate().await.unwrap();
            }
            authority.pack().await.unwrap();
        }
    }
    let fresh = Authority::new(storage);
    for (token, rows, request) in revisions {
        for (key, bytes, _) in rows {
            assert_eq!(fresh.get_at(&token, &key).await.unwrap().0.unwrap(), bytes);
        }
        let replay = commit::execute_cached(&fresh, &context, &request)
            .await
            .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.token, token);
    }
}

#[tokio::test]
async fn checkpoint_preserves_complete_records_and_caller_bound_retry_beyond_thirty_two_roots() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (_, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let mut revisions = Vec::new();
    for i in 0..48 {
        let name = format!("archive-{i}");
        let request = continuation_request(&name, &name, Some("alice"));
        let pending = commit::prepare_cached(&authority, &context, &request)
            .await
            .unwrap();
        let records = pending.records.clone();
        let result = pending.publish().await.unwrap();
        revisions.push((result.token, records, request));
        if i >= 4 {
            authority.checkpoint().await.unwrap();
        }
        authority.pack().await.unwrap();
    }
    let fresh = Authority::new(storage.clone());
    let context = SchemaCommitContext::new(storage);
    for (token, rows, request) in revisions {
        for (key, bytes, _) in rows {
            assert_eq!(fresh.get_at(&token, &key).await.unwrap().0.unwrap(), bytes);
        }
        let replay = commit::execute_cached(&fresh, &context, &request)
            .await
            .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.token, token);
    }
}

#[tokio::test]
async fn combined_maintenance_preserves_complete_records_and_bound_original_results() {
    use arco_catalog::catalog_authority::commit_records::SchemaCommitContext;
    let (_, storage, authority) = fixture(true, 100).await;
    let context = SchemaCommitContext::new(storage.clone());
    let mut revisions = Vec::new();
    let mut successor = None;
    for i in 0..48 {
        let name = format!("archive-{i}");
        let request = continuation_request(&name, &name, Some("alice"));
        let pending = if let Some(next) = successor.take() {
            commit::prepare_successor(&authority, &context, &request, next)
                .await
                .unwrap()
        } else {
            commit::prepare_cached(&authority, &context, &request)
                .await
                .unwrap()
        };
        let records = pending.records.clone();
        let result = pending.publish().await.unwrap();
        assert_eq!(result.work.head_reads, u64::from(i == 0));
        revisions.push((result.token, records, request, result.response));
        successor = authority.pack_with_checkpoint_successor().await.unwrap().1;
        assert!(successor.is_some());
    }
    let fresh = Authority::new(storage.clone());
    let context = SchemaCommitContext::new(storage);
    for (token, rows, request, response) in revisions {
        for (key, bytes, _) in rows {
            assert_eq!(fresh.get_at(&token, &key).await.unwrap().0.unwrap(), bytes);
        }
        let replay = commit::execute_cached(&fresh, &context, &request)
            .await
            .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.token, token);
        assert_eq!(replay.response, response);
    }
}
