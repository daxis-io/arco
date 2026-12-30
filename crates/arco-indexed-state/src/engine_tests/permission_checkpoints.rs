//! A permission checkpoint shares the selection and witness of the ledger position.

use super::*;

pub(super) fn checkpoint(sequence: u64, event: &str) -> PermissionCheckpoint {
    PermissionCheckpoint {
        position: position(sequence, event),
        digest: format!("{sequence:064x}"),
        bytes: 384,
    }
}

#[tokio::test]
async fn exact_backfill_fences_old_writers_and_survives_commits_packing_and_restore() {
    let (backend, _, authority) = open().await;
    let original = put(&authority, "kv/a", "old").await;
    let anchor = checkpoint(42, "grant");
    publish_position(&authority, anchor.position.clone())
        .await
        .unwrap();
    let mut stale = authority.begin_points().await.unwrap();
    stale.put("kv/b", vec![1]).await.unwrap();
    assert_eq!(stale.permission_checkpoint(), None);

    backend.counts.reset();
    let (result, work) = authority
        .begin_points()
        .await
        .unwrap()
        .publish_checkpointed_permissions(anchor.position.clone(), anchor.clone())
        .await;
    result.unwrap();
    assert_eq!(
        (work.head_reads, work.range_reads, work.put_attempts),
        (1, 0, 1)
    );
    assert_eq!(backend.counts.snapshot()[..5], [1, 0, 0, 0, 1]);
    let selected = authority.cold().begin_points().await.unwrap();
    assert_eq!(selected.allocation(), FIXTURE_ALLOCATION);
    assert_eq!(selected.base_token(), &original);
    assert!(!stale.same_base(&selected));
    assert!(matches!(stale.publish().await, Err(Error::Conflict)));

    backend.counts.reset();
    put(&authority, "kv/a", "new").await;
    assert_eq!(backend.counts.snapshot()[..5], [1, 0, 0, 0, 1]);
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    authority
        .begin_restore(&original)
        .await
        .unwrap()
        .publish()
        .await
        .unwrap();
    let txn = authority.cold().begin_points().await.unwrap();
    assert_eq!(txn.permissions(), Some(&anchor.position));
    assert_eq!(txn.permission_checkpoint(), Some(&anchor));
}

#[tokio::test]
async fn backfill_and_tail_must_agree_with_the_permission_pin_before_any_put() {
    let (backend, _, authority) = open().await;
    let anchor = checkpoint(42, "grant");
    let publish = async |position: Permissions, checkpoint: PermissionCheckpoint| {
        authority
            .begin_points()
            .await
            .unwrap()
            .publish_checkpointed_permissions(position, checkpoint)
            .await
            .0
    };
    publish_position(&authority, anchor.position.clone())
        .await
        .unwrap();
    backend.counts.reset();
    for candidate in [checkpoint(41, "earlier"), checkpoint(42, "other")] {
        assert!(matches!(
            publish(anchor.position.clone(), candidate).await,
            Err(Error::Invalid(_))
        ));
    }
    assert_eq!(backend.counts.snapshot()[4], 0);
    publish(anchor.position.clone(), anchor.clone())
        .await
        .unwrap();
    backend.counts.reset();
    let later = position(50, "revoke");
    for (named, candidate) in [
        (anchor.position.clone(), anchor.clone()),
        (later.clone(), checkpoint(41, "earlier")),
        (later.clone(), checkpoint(42, "other")),
        (
            later.clone(),
            PermissionCheckpoint {
                bytes: 385,
                ..anchor.clone()
            },
        ),
        (
            later.clone(),
            PermissionCheckpoint {
                digest: "f".repeat(64),
                ..anchor.clone()
            },
        ),
        (position(51, "overflow"), anchor.clone()),
    ] {
        assert!(matches!(
            publish(named, candidate).await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(matches!(
        publish_position(&authority, later.clone()).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(backend.counts.snapshot()[4], 0);
    publish(later.clone(), anchor.clone()).await.unwrap();
    assert!(matches!(
        publish(later.clone(), checkpoint(50, "revoke")).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        publish(position(51, "e"), checkpoint(50, "other")).await,
        Err(Error::Invalid(_))
    ));
    let next = checkpoint(51, "e");
    publish(next.position.clone(), next.clone()).await.unwrap();
    assert_eq!(
        authority
            .begin_points()
            .await
            .unwrap()
            .permission_checkpoint(),
        Some(&next)
    );
}

#[tokio::test]
async fn lost_backfill_reply_is_resolved_by_the_checkpoint_in_the_next_pin() {
    let (backend, _, authority) = open().await;
    let anchor = checkpoint(7, "grant");
    publish_position(&authority, anchor.position.clone())
        .await
        .unwrap();
    for lands in [false, true] {
        backend.lose(HEAD_NEEDLE, lands);
        let (result, work) = authority
            .begin_points()
            .await
            .unwrap()
            .publish_checkpointed_permissions(anchor.position.clone(), anchor.clone())
            .await;
        assert!(matches!(result, Err(Error::Ambiguous)));
        assert_eq!(work.put_attempts, 1);
        let txn = authority.begin_points().await.unwrap();
        assert_eq!(txn.permissions(), Some(&anchor.position));
        assert_eq!(txn.permission_checkpoint(), lands.then_some(&anchor));
    }
}

#[tokio::test]
async fn witnessed_checkpoints_cannot_be_dropped_or_replaced_even_if_the_prefix_advances() {
    let (backend, storage, authority) = open().await;
    let anchor = checkpoint(42, "grant");
    authority
        .begin_points()
        .await
        .unwrap()
        .publish_checkpointed_permissions(position(43, "revoke"), anchor.clone())
        .await
        .0
        .unwrap();
    let mut forged = authority.pin().await.unwrap().head;
    forged.begin_write(&new_id()).unwrap();
    for named in [position(43, "revoke"), position(44, "another")] {
        forged.metadata.permissions = Some(named);
        for candidate in [
            None,
            Some(checkpoint(41, "older")),
            Some(checkpoint(42, "other")),
            Some(PermissionCheckpoint {
                digest: "d".repeat(64),
                ..anchor.clone()
            }),
        ] {
            forged.metadata.permission_checkpoint = candidate;
            replace_head(&storage, forged.encode().unwrap().to_vec()).await;
            assert_head_refused(&backend, &authority, "checkpoint fork").await;
        }
    }
}

#[tokio::test]
async fn a_late_backfill_reply_fences_a_newer_pack_without_the_checkpoint() {
    let (backend, storage, authority) = open().await;
    let anchor = checkpoint(17, "grant");
    publish_position(&authority, anchor.position.clone())
        .await
        .unwrap();
    let legacy = head_bytes(&storage).await;
    let txn = authority.begin_points().await.unwrap();
    let (applied, reply) = backend.arm(HEAD_NEEDLE, false);
    let backfill =
        tokio::spawn(txn.publish_checkpointed_permissions(anchor.position.clone(), anchor));
    applied.await.unwrap();
    replace_head(&storage, legacy).await;
    let other = authority.cold();
    other.pack().await.unwrap();
    other.checkpoint().await.unwrap();
    authority.begin_points().await.unwrap();
    reply.send(()).unwrap();
    assert!(matches!(backfill.await.unwrap().0, Err(Error::Ambiguous)));
    assert_head_refused(&backend, &authority, "overtaken backfill").await;
}
