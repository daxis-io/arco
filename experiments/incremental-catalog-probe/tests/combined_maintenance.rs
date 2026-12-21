//! Atomic archive+pack selection, including faults between its immutable uploads.
#![allow(clippy::unwrap_used, clippy::expect_used)]
mod support;
use arco_core::{ScopedStorage, WritePrecondition};
use arco_incremental_catalog_probe::{Authority, Error, Outcome};
use std::sync::Arc;
use support::Backend;

async fn fixture() -> (Arc<Backend>, ScopedStorage, Authority, Vec<Outcome>) {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    authority.initialize_fixture("catalog", 10).await.unwrap();
    let mut cuts = Vec::new();
    for i in 0..4 {
        let name = format!("packed_{i}");
        cuts.push(
            authority
                .create_schema("catalog", &name, &name)
                .await
                .unwrap(),
        );
        authority.pack().await.unwrap();
    }
    cuts.push(
        authority
            .create_schema("catalog", "pending", "pending")
            .await
            .unwrap(),
    );
    (backend, storage, authority, cuts)
}
async fn verify(storage: ScopedStorage, cuts: &[Outcome]) {
    let fresh = Authority::new(storage);
    for cut in cuts {
        assert_eq!(
            fresh
                .get_at(
                    &cut.token,
                    &format!("schema/name/catalog/{}", cut.schema.name)
                )
                .await
                .unwrap()
                .0
                .unwrap(),
            cut.schema.id.as_bytes()
        );
    }
}

#[tokio::test]
async fn combined_layout_uses_one_selection_and_keeps_all_tokens() {
    let (backend, storage, authority, cuts) = fixture().await;
    backend.counts.reset();
    assert!(matches!(
        authority.pack().await,
        Err(Error::Backpressure(_))
    ));
    assert_eq!(backend.counts.snapshot()[4], 0);
    backend.counts.reset();
    let work = authority.pack_with_checkpoint().await.unwrap();
    assert_eq!(work.head_reads, 1);
    assert_eq!(work.put_attempts, 3);
    assert_eq!(&backend.counts.snapshot()[..5], &[1, 0, 0, 0, 3]);
    let head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(head["format"], "arco-indexed-journal-probe-v4");
    assert_eq!(head["packs"].as_array().unwrap().len(), 4);
    assert!(head["recent"].as_array().unwrap().is_empty());
    assert!(head["inline"].as_object().unwrap().is_empty());
    assert_eq!(
        head["current"],
        serde_json::to_value(&cuts.last().unwrap().token).unwrap()
    );
    let noop = authority.pack_with_checkpoint().await.unwrap();
    assert_eq!(noop.put_attempts, 0);
    verify(storage, &cuts).await;
}

#[tokio::test]
async fn combined_cas_conflict_keeps_previous_layout_and_retries_fresh() {
    let (backend, storage, authority, mut cuts) = fixture().await;
    let before = storage
        .get_raw("experiments/indexed-journal-v3/head.json")
        .await
        .unwrap();
    let (reached, release) = backend.arm("/checkpoints/", false);
    let task = tokio::spawn({
        let authority = authority.clone();
        async move { authority.pack_with_checkpoint().await }
    });
    reached.await.unwrap();
    assert_eq!(
        storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
        before
    );
    verify(storage.clone(), &cuts).await;
    cuts.push(
        Authority::new(storage.clone())
            .create_schema("catalog", "winner", "winner")
            .await
            .unwrap(),
    );
    release.send(()).unwrap();
    assert!(matches!(task.await.unwrap(), Err(Error::Conflict)));
    verify(storage.clone(), &cuts).await;
    authority.pack_with_checkpoint().await.unwrap();
    verify(storage, &cuts).await;
}

#[tokio::test]
async fn combined_lost_uploads_retry_both_immutables_without_partial_selection() {
    for path in ["/checkpoints/", "/packs/"] {
        let (backend, storage, authority, cuts) = fixture().await;
        let before = storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap();
        let (reached, release) = backend.arm(path, true);
        let task = tokio::spawn({
            let authority = authority.clone();
            async move { authority.pack_with_checkpoint().await }
        });
        reached.await.unwrap();
        release.send(()).unwrap();
        assert!(matches!(task.await.unwrap(), Err(Error::Storage(_))));
        assert_eq!(
            storage
                .get_raw("experiments/indexed-journal-v3/head.json")
                .await
                .unwrap(),
            before
        );
        verify(storage.clone(), &cuts).await;
        let work = authority.pack_with_checkpoint().await.unwrap();
        assert_eq!(work.put_attempts, 3);
        assert!(work.range_reads >= if path == "/packs/" { 2 } else { 1 });
        verify(storage, &cuts).await;
    }
}

#[tokio::test]
async fn combined_lost_selection_requires_both_pack_and_archive_witnesses() {
    for advance_archive in [false, true] {
        let (backend, storage, authority, cuts) = fixture().await;
        let (reached, release) = backend.arm("/head.json", true);
        let task = tokio::spawn({
            let authority = authority.clone();
            async move { authority.pack_with_checkpoint().await }
        });
        reached.await.unwrap();
        verify(storage.clone(), &cuts).await;
        if advance_archive {
            Authority::new(storage.clone()).checkpoint().await.unwrap();
        }
        release.send(()).unwrap();
        let outcome = task.await.unwrap();
        if advance_archive {
            assert!(matches!(outcome, Err(Error::Ambiguous)));
        } else {
            let work = outcome.unwrap();
            assert_eq!(work.head_reads, 2);
            assert_eq!(work.put_attempts, 3);
        }
        verify(storage, &cuts).await;
    }
}

#[tokio::test]
async fn combined_invalid_data_candidate_is_rejected_before_either_upload() {
    let (backend, storage, authority, _) = fixture().await;
    let mut head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    head["inline"]["0".repeat(64)] = "AQ==".into();
    storage
        .put_raw(
            "experiments/indexed-journal-v3/head.json",
            serde_json::to_vec(&head).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    backend.counts.reset();
    assert!(matches!(
        authority.pack_with_checkpoint().await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn maintenance_successor_is_bound_to_the_selecting_authority_and_exact_version() {
    let (backend, storage, authority, cuts) = fixture().await;
    let (work, next) = authority.pack_with_checkpoint_successor().await.unwrap();
    assert_eq!(work.put_attempts, 3);
    backend.counts.reset();
    let mut txn = authority.begin_successor(next.unwrap()).unwrap();
    assert_eq!(txn.revision(), cuts.last().unwrap().token.revision() + 1);
    txn.put("after-maintenance", b"selected".to_vec())
        .await
        .unwrap();
    let (token, work) = txn.publish().await.unwrap();
    assert_eq!(work.head_reads, 0);
    assert_eq!(backend.counts.snapshot()[0], 0);
    assert_eq!(backend.counts.snapshot()[4], 1);
    assert_eq!(
        Authority::new(storage.clone())
            .get_at(&token, "after-maintenance")
            .await
            .unwrap()
            .0
            .unwrap(),
        b"selected"
    );
    let (_, next) = authority.pack_with_checkpoint_successor().await.unwrap();
    backend.counts.reset();
    assert!(
        Authority::new(storage)
            .begin_successor(next.unwrap())
            .is_err()
    );
    assert_eq!(backend.counts.snapshot(), [0; 7]);
}

#[tokio::test]
async fn maintenance_successor_cannot_publish_after_an_independent_write() {
    let (backend, storage, authority, mut cuts) = fixture().await;
    let (_, next) = authority.pack_with_checkpoint_successor().await.unwrap();
    cuts.push(
        Authority::new(storage.clone())
            .create_schema("catalog", "winner", "winner")
            .await
            .unwrap(),
    );
    backend.counts.reset();
    let mut stale = authority.begin_successor(next.unwrap()).unwrap();
    stale.put("loser", b"not selected".to_vec()).await.unwrap();
    assert!(matches!(
        stale.publish_successor().await,
        Err(Error::Conflict)
    ));
    assert_eq!(backend.counts.snapshot()[0], 0);
    assert_eq!(backend.counts.snapshot()[4], 1);
    let mut fresh = authority.begin_points().await.unwrap();
    assert!(fresh.get("loser").await.unwrap().is_none());
    verify(storage, &cuts).await;
}

#[tokio::test]
async fn maintenance_noop_and_missing_version_require_a_fresh_pin() {
    use std::sync::atomic::Ordering;
    let (backend, _, authority, _) = fixture().await;
    backend.omit_head_version.store(true, Ordering::SeqCst);
    let (work, next) = authority.pack_with_checkpoint_successor().await.unwrap();
    assert_eq!(work.put_attempts, 3);
    assert!(next.is_none());
    backend.omit_head_version.store(false, Ordering::SeqCst);
    let (work, next) = authority.pack_with_checkpoint_successor().await.unwrap();
    assert_eq!(work.head_reads, 1);
    assert_eq!(work.put_attempts, 0);
    assert!(next.is_none());
    assert_eq!(authority.begin_points().await.unwrap().work().head_reads, 1);
}

#[tokio::test]
async fn recovered_maintenance_never_returns_a_successor() {
    let (backend, storage, authority, cuts) = fixture().await;
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn({
        let authority = authority.clone();
        async move { authority.pack_with_checkpoint_successor().await }
    });
    reached.await.unwrap();
    release.send(()).unwrap();
    let (work, next) = task.await.unwrap().unwrap();
    assert_eq!(work.head_reads, 2);
    assert!(next.is_none());
    assert_eq!(authority.begin_points().await.unwrap().work().head_reads, 1);
    verify(storage, &cuts).await;
}
