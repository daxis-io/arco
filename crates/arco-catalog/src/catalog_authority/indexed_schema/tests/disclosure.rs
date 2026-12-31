//! Interleave an independent publisher with schema publication and recovery.

use super::*;

fn assert_status_only(result: &IndexedSchemaCommit, source: &Token) {
    assert_eq!(&result.revision, source);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.response.get()).unwrap(),
        serde_json::json!({"status": "committed", "replayed": true})
    );
}

fn released_schema(id: &str) -> (String, Vec<u8>) {
    let (_, bytes) = guard_row("alice", "released");
    (format!("guard/{SCHEMA_KIND}/{id}"), bytes)
}

async fn wait_for_barrier(reached: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn revoke_during_packed_proof_prevents_disclosure_of_a_lost_reply() {
    let fixture = allocated_command().await;
    let other = Authority::new(fixture.storage.clone(), ALLOCATION);
    let writer = Arc::new(fixture.writer);
    let task = writer.clone();
    let last_position = Arc::new(AtomicUsize::new(0));
    let seen = last_position.clone();
    let (selected, lose_reply) = fixture.catalog.arm("/indexed/head", true);
    let active = tokio::spawn(async move {
        task.create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            move |_, named| {
                seen.store(usize::try_from(named.sequence).unwrap(), Ordering::SeqCst);
                std::future::ready(Ok(authorizer_at(&named, named == position())))
            },
        )
        .await
    });
    wait_for_barrier(selected).await;
    let original = other.capture_current().await.unwrap();
    // Packing makes recovery read an immutable object after seeing HEAD.
    other.pack().await.unwrap();
    let (reading, resume) = fixture.catalog.arm("read:/indexed/packs/", false);
    lose_reply.send(()).unwrap();
    wait_for_barrier(reading).await;
    publish_position(
        &other,
        MetastoreLedgerWatermark {
            sequence: 2,
            event_id: "revoked".into(),
        },
    )
    .await;
    let after_revoke = fixture.catalog.counts.snapshot()[4];
    resume.send(()).unwrap();
    assert!(matches!(
        active.await.unwrap(),
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert_eq!(last_position.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.catalog.counts.snapshot()[4], after_revoke);
    // The revoke did not change the revision. Comparing tokens alone misses it.
    assert_eq!(
        other.capture_current().await.unwrap().token(),
        original.token()
    );
    publish_position(
        &other,
        MetastoreLedgerWatermark {
            sequence: 3,
            event_id: "restored".into(),
        },
    )
    .await;
    let replay = writer
        .create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            |_, named| async move {
                assert_eq!(named.sequence, 3);
                Ok(authorizer_at(&named, true))
            },
        )
        .await
        .unwrap();
    assert_eq!(&replay.revision, original.token());
    assert_eq!(replay.work.put_attempts, 0);
    assert_commit_records(fixture.storage, &replay, Some("sales")).await;
}

#[tokio::test]
async fn status_only_replay_uses_the_original_schema_guard_even_after_name_reuse() {
    let fixture = allocated_command().await;
    let create = || {
        fixture.writer.create_schema(
            "parent",
            "sales",
            Some("private"),
            options("alice", "sales"),
            permitted(),
        )
    };
    let first = create().await.unwrap();
    let id = schema(&first).id;
    let released = released_schema(&id);
    put_rows(&fixture.storage, [released.clone()]).await;
    let replay = create().await.unwrap();
    assert_status_only(&replay, &first.revision);
    assert_eq!(replay.work.put_attempts, 0);

    // Reuse the name with a guard visible to the same caller. That guard
    // cannot grant visibility of the old response, even if its guard is gone.
    let name = key(&name_index_key(SCHEMA_KIND, Some("parent-id"), "sales"));
    let mut txn = fixture.writer.authority.begin_points().await.unwrap();
    assert!(txn.remove(&released.0).await.unwrap());
    txn.put(&name, br#"{"version":1,"id":"replacement"}"#.to_vec())
        .await
        .unwrap();
    stage_guard(&mut txn, SCHEMA_KIND, "replacement", "alice")
        .await
        .unwrap();
    txn.publish().await.unwrap();
    fixture.catalog.counts.reset();
    assert_status_only(&create().await.unwrap(), &first.revision);
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn unkeyed_lost_reply_checks_the_created_schema_before_returning_content() {
    let fixture = allocated_command().await;
    let other = Authority::new(fixture.storage.clone(), ALLOCATION);
    let (selected, lose_reply) = fixture.catalog.arm("/indexed/head", true);
    let active = tokio::spawn(async move {
        fixture
            .writer
            .create_schema("parent", "sales", None, without_key("alice"), permitted())
            .await
    });
    wait_for_barrier(selected).await;
    let mut txn = other.begin_points().await.unwrap();
    let source = txn.base_token().clone();
    let name = key(&name_index_key(SCHEMA_KIND, Some("parent-id"), "sales"));
    let (row, _) = txn.get(&name).await.unwrap().unwrap();
    let row: serde_json::Value = serde_json::from_slice(&row).unwrap();
    let (guard, bytes) = released_schema(row["id"].as_str().unwrap());
    txn.put(&guard, bytes).await.unwrap();
    txn.publish().await.unwrap();
    let after_release = fixture.catalog.counts.snapshot()[4];
    lose_reply.send(()).unwrap();
    let recovered = active.await.unwrap().unwrap();
    assert_status_only(&recovered, &source);
    assert_eq!(recovered.work.put_attempts, 1);
    assert_eq!(fixture.catalog.counts.snapshot()[4], after_release);
}

fn fail_after_admission()
-> impl Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> std::future::Ready<Result<CatalogAuthorizer>>
{
    let calls = AtomicUsize::new(0);
    move |_, _| {
        std::future::ready(if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(authorizer(true))
        } else {
            Err(CatalogError::RequestFailed {
                http_status: 503,
                message: "final permission evidence unavailable".into(),
            })
        })
    }
}

#[tokio::test]
async fn a_refusal_cannot_reveal_existence_when_final_evidence_fails() {
    let fixture = allocated_command().await;
    fixture
        .writer
        .create_schema("parent", "sales", None, without_key("alice"), permitted())
        .await
        .unwrap();
    fixture.catalog.counts.reset();
    let result = fixture
        .writer
        .create_schema(
            "parent",
            "sales",
            None,
            without_key("alice"),
            fail_after_admission(),
        )
        .await;
    assert!(matches!(
        result,
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn final_evidence_failure_does_not_undo_publication_or_block_the_next_create() {
    let fixture = allocated_command().await;
    fixture.catalog.counts.reset();
    let unknown = fixture
        .writer
        .create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            fail_after_admission(),
        )
        .await;
    assert!(matches!(
        unknown,
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert_eq!(fixture.catalog.counts.snapshot()[4], 1);
    let selected = fixture.writer.authority.capture_current().await.unwrap();
    let create = |name: &'static str| {
        fixture
            .writer
            .create_schema("parent", name, None, options("alice", name), permitted())
    };
    let next = create("inventory").await.unwrap();
    assert_eq!(next.revision.revision(), selected.token().revision() + 1);
    let recovered = create("sales").await.unwrap();
    assert_eq!(&recovered.revision, selected.token());
    assert_eq!(recovered.work.put_attempts, 0);
    assert_eq!(fixture.catalog.counts.snapshot()[4], 2);
    assert_commit_records(fixture.storage, &recovered, Some("sales")).await;
}

#[tokio::test]
async fn losing_the_cas_cannot_redirect_a_create_to_a_reused_parent_name() {
    let fixture = allocated_command().await;
    let first = AtomicUsize::new(0);
    let result = fixture
        .writer
        .create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            |_, _| {
                let replace = first.fetch_add(1, Ordering::SeqCst) == 0;
                let storage = fixture.storage.clone();
                async move {
                    if replace {
                        // Both parents would authorize Alice. Only the original
                        // parent was bound when this command first ran.
                        let name = key(&name_index_key(CATALOG_KIND, None, "parent"));
                        let (_, owned) = guard_row("alice", "active");
                        put_rows(
                            &storage,
                            [
                                (name, br#"{"version":1,"id":"replacement"}"#.to_vec()),
                                ("guard/1/replacement".into(), owned),
                            ],
                        )
                        .await;
                    }
                    Ok(authorizer(true))
                }
            },
        )
        .await;
    assert!(is_refused(&result));
    let mut txn = fixture.writer.authority.begin_points().await.unwrap();
    let receipt = receipt_of(&fixture.writer.authority, "alice", "sales");
    assert!(txn.get(&receipt).await.unwrap().is_none());
    for id in ["parent-id", "replacement"] {
        let cell = key(&name_index_key(SCHEMA_KIND, Some(id), "sales"));
        assert!(txn.get(&cell).await.unwrap().is_none());
    }
}
