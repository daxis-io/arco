//! Behaviour of the engine against a counting backend that can lose replies.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::Ordering;

use arco_core::storage::{StorageBackend, WritePrecondition};

use super::test_support::Backend;
use super::*;
use crate::format::{Allocation, MAX_PACKS, MAX_VALUE};

const UUID: &str = "018f0000-0000-7000-8000-0000000000aa";
const HEAD_NEEDLE: &str = "/indexed/head";
const PACK_NEEDLE: &str = "/indexed/packs/";
const CHECKPOINT_NEEDLE: &str = "/indexed/checkpoints/";

async fn open() -> (Arc<Backend>, ScopedStorage, Authority) {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    authority.initialize_empty(UUID).await.unwrap();
    (backend, storage, authority)
}

async fn put(authority: &Authority, key: &str, value: &str) -> Token {
    let mut txn = authority.begin_points().await.unwrap();
    txn.put(key, value.into()).await.unwrap();
    txn.publish().await.unwrap().0
}

async fn read(authority: &Authority, token: &Token, key: &str) -> Option<Vec<u8>> {
    authority.cold().get_at(token, key).await.unwrap().0
}

/// Rewrites HEAD from outside, as a later version of the engine would.
async fn replace_head(storage: &ScopedStorage, bytes: Vec<u8>) {
    storage.delete(HEAD).await.unwrap();
    storage
        .put_raw(HEAD, bytes.into(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
}

/// A command with the most units, the longest keys and full values in both trees.
async fn largest_command(txn: &mut PointTxn, tag: &str) {
    for number in 0..16 {
        let prefix = if number % 2 == 0 { "kv/" } else { "zz/" };
        let key = format!(
            "{prefix}{number:02}{tag}{}",
            "k".repeat(640 - 5 - tag.len())
        );
        txn.put_with_expiry(&key, vec![255; MAX_VALUE], i64::MAX)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn first_head_has_two_empty_trees_and_is_never_overwritten() {
    let (backend, _, authority) = open().await;
    assert!(matches!(
        authority.initialize_empty(UUID).await,
        Err(Error::Conflict)
    ));
    let session = authority.pin().await.unwrap();
    let head = &session.head.metadata;
    assert_eq!((head.current.revision, head.write.sequence), (0, 1));
    assert_eq!(head.current.catalog, head.current.records);
    assert_eq!(head.allocation.id, UUID);
    assert_eq!(backend.counts.snapshot()[4], 2);
}

#[tokio::test]
async fn a_small_commit_is_one_get_and_one_put_and_old_reads_stay_exact() {
    let (backend, _, authority) = open().await;
    let first = put(&authority, "kv/a", "1").await;
    backend.counts.reset();
    let second = put(&authority, "kv/a", "2").await;
    let [bound, range, get, head, puts, ..] = backend.counts.snapshot();
    assert_eq!([bound, range, get, head, puts], [1, 0, 0, 0, 1]);
    assert_eq!(second.revision(), first.revision() + 1);
    assert!(second.committed_at_ms() >= first.committed_at_ms());

    authority.pack().await.unwrap();
    put(&authority, "kv/b", "3").await;
    authority.checkpoint().await.unwrap();
    assert_eq!(read(&authority, &first, "kv/a").await.unwrap(), b"1");
    assert_eq!(read(&authority, &second, "kv/a").await.unwrap(), b"2");
    assert_eq!(read(&authority, &second, "kv/b").await, None);
}

#[tokio::test]
async fn the_largest_command_fits_an_empty_tail_in_two_ordered_puts() {
    let (backend, _, authority) = open().await;
    // Deep, wide trees make every changed path as long as this fixture allows.
    let mut txn = authority.begin_points().await.unwrap();
    largest_command(&mut txn, "a").await;
    txn.publish().await.unwrap();
    for round in ["b", "c", "d", "e"] {
        let mut txn = authority.begin_points().await.unwrap();
        largest_command(&mut txn, round).await;
        txn.publish().await.unwrap();
    }
    authority.pack_with_checkpoint().await.unwrap();
    backend.counts.reset();
    let mut txn = authority.begin_points().await.unwrap();
    largest_command(&mut txn, "f").await;
    let (token, work) = txn.publish().await.unwrap();
    let puts = backend.counts.snapshot()[4];
    assert_eq!(work.put_attempts, puts);
    assert_eq!(work.put_bytes, backend.counts.snapshot()[6]);
    assert_eq!(
        puts, 2,
        "the pages do not fit in HEAD, so a pack goes first"
    );
    let head = authority.pin().await.unwrap().head;
    assert!(head.metadata.recent.is_empty());
    assert_eq!(head.metadata.packs.last().unwrap().last, token.revision());
    let key = format!("kv/00f{}", "k".repeat(634));
    assert_eq!(
        read(&authority, &token, &key).await.unwrap(),
        vec![255; MAX_VALUE]
    );
}

#[tokio::test]
async fn a_full_head_packs_within_the_commit_and_stops_when_no_place_is_left() {
    let (_, _, authority) = open().await;
    let mut made = Vec::new();
    let error = loop {
        let mut txn = authority.begin_points().await.unwrap();
        let revision = txn.revision();
        txn.put("kv/a", revision.to_string().into()).await.unwrap();
        match txn.publish().await {
            Ok((token, _)) => made.push(token),
            Err(error) => break error,
        }
        assert!(made.len() < 1_000);
    };
    assert!(matches!(error, Error::Backpressure(_)));
    let head = authority.pin().await.unwrap().head;
    assert_eq!(head.metadata.packs.len(), MAX_PACKS);
    assert_eq!(head.metadata.current.revision, made.len() as u64);
    // Maintenance always finds a way forward, and no revision is lost.
    authority.pack_with_checkpoint().await.unwrap();
    put(&authority, "kv/a", "after").await;
    for token in &made {
        let value = read(&authority, token, "kv/a").await.unwrap();
        assert_eq!(value, token.revision().to_string().into_bytes());
    }
}

#[tokio::test]
async fn a_lost_upload_reply_is_settled_by_reading_the_object_back() {
    // (reply lost, request landed, extra puts, extra reads)
    for (lands, puts, reads) in [(true, 2, 1), (false, 3, 1)] {
        let (backend, _, authority) = open().await;
        put(&authority, "kv/a", "1").await;
        backend.lose(PACK_NEEDLE, lands);
        backend.counts.reset();
        let work = authority.pack().await.unwrap();
        assert_eq!(backend.counts.snapshot()[4], puts);
        assert_eq!(work.put_attempts, puts);
        assert_eq!(work.range_reads, reads);
        assert_eq!(work.put_bytes, backend.counts.snapshot()[6]);
        assert_eq!(authority.pin().await.unwrap().head.metadata.packs.len(), 1);
    }
}

#[tokio::test]
async fn an_unverified_backend_costs_one_read_back_per_upload() {
    let (backend, _, authority) = open().await;
    put(&authority, "kv/a", "1").await;
    backend.unverified.store(true, Ordering::SeqCst);
    let work = authority.pack().await.unwrap();
    assert_eq!((work.put_attempts, work.range_reads), (2, 1));
}

#[tokio::test]
async fn an_upload_that_never_lands_publishes_nothing() {
    let (backend, _, authority) = open().await;
    let token = put(&authority, "kv/a", "1").await;
    backend.lose(PACK_NEEDLE, false);
    backend.lose(PACK_NEEDLE, false);
    assert!(matches!(authority.pack().await, Err(Error::Storage(_))));
    let head = authority.pin().await.unwrap().head;
    assert_eq!(head.metadata.current.revision, token.revision());
    assert!(head.metadata.packs.is_empty());
}

#[tokio::test]
async fn a_lost_head_reply_is_resolved_from_history_and_never_sent_again() {
    let (backend, _, authority) = open().await;
    for lands in [true, false] {
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("kv/a", vec![u8::from(lands)]).await.unwrap();
        let attempt = txn.attempt();
        backend.lose(HEAD_NEEDLE, lands);
        backend.counts.reset();
        assert!(matches!(txn.publish().await, Err(Error::Ambiguous)));
        assert_eq!(backend.counts.snapshot()[4], 1, "one conditional PUT");
        let (found, _) = authority.resolve(&attempt).await.unwrap();
        if lands {
            let Resolution::Published(token) = found else {
                panic!("the attempt landed")
            };
            assert_eq!(token.logical_id(), attempt.commit_id);
            for _ in 0..3 {
                put(&authority, "kv/b", "later").await;
            }
            authority.pack().await.unwrap();
            authority.checkpoint().await.unwrap();
            let (found, _) = authority.cold().resolve(&attempt).await.unwrap();
            assert_eq!(found, Resolution::Published(token));
        } else {
            // A delayed request could still match this HEAD version.
            assert_eq!(found, Resolution::Unclear);
            put(&authority, "kv/b", "competitor").await;
            let (found, _) = authority.resolve(&attempt).await.unwrap();
            assert_eq!(found, Resolution::NotPublished);
        }
    }
}

#[tokio::test]
async fn maintenance_also_settles_an_attempt_that_never_landed() {
    let (backend, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    let attempt = txn.attempt();
    backend.lose(HEAD_NEEDLE, false);
    assert!(matches!(txn.publish().await, Err(Error::Ambiguous)));
    authority.pack().await.unwrap();
    let (found, _) = authority.resolve(&attempt).await.unwrap();
    assert_eq!(found, Resolution::NotPublished);
}

#[tokio::test]
async fn a_lost_reply_of_the_pack_and_of_head_in_one_commit_is_recovered() {
    let (backend, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    largest_command(&mut txn, "a").await;
    for number in 0..7 {
        assert_eq!(txn.next_command().unwrap(), number + 1);
        largest_command(&mut txn, &format!("b{number}")).await;
    }
    let attempt = txn.attempt();
    backend.lose(PACK_NEEDLE, true);
    backend.lose(HEAD_NEEDLE, true);
    let (result, work) = txn.publish_tracked().await;
    assert!(matches!(result, Err(Error::Ambiguous)));
    assert_eq!((work.put_attempts, work.range_reads), (2, 1));
    assert!(matches!(
        authority.resolve(&attempt).await.unwrap().0,
        Resolution::Published(_)
    ));
}

#[tokio::test]
async fn two_writers_on_one_head_cannot_both_publish() {
    let (_, _, authority) = open().await;
    let mut first = authority.begin_points().await.unwrap();
    let mut second = authority.begin_points().await.unwrap();
    first.put("kv/a", vec![1]).await.unwrap();
    second.put("kv/b", vec![2]).await.unwrap();
    let token = second.publish().await.unwrap().0;
    assert!(matches!(first.publish().await, Err(Error::Conflict)));
    assert_eq!(read(&authority, &token, "kv/a").await, None);
}

#[tokio::test]
async fn two_commands_of_one_revision_replay_after_a_lost_reply_and_a_checkpoint() {
    let (backend, _, authority) = open().await;
    put(&authority, "kv/catalog/main", "main").await;
    let mut txn = authority.begin_points().await.unwrap();
    let one = authority
        .stage_create(&mut txn, "main", "one", "request-1")
        .await
        .unwrap();
    assert_eq!(txn.next_command().unwrap(), 1);
    let two = authority
        .stage_create(&mut txn, "main", "two", "request-2")
        .await
        .unwrap();
    let revision = txn.revision();
    let attempt = txn.attempt();
    backend.lose(HEAD_NEEDLE, true);
    assert!(matches!(txn.publish().await, Err(Error::Ambiguous)));
    let Resolution::Published(token) = authority.resolve(&attempt).await.unwrap().0 else {
        panic!("the revision landed")
    };
    for round in 0..3 {
        backend.counts.reset();
        for (name, request, schema) in [("one", "request-1", &one), ("two", "request-2", &two)] {
            let replay = authority
                .cold()
                .create_schema("main", name, request)
                .await
                .unwrap();
            assert!(replay.duplicate);
            assert_eq!(replay.schema, *schema);
            assert_eq!(replay.token, *token);
            assert_eq!(replay.token.revision(), revision);
        }
        assert_eq!(backend.counts.snapshot()[4], 0, "a replay writes nothing");
        match round {
            0 => {
                authority
                    .create_schema("main", "three", "request-3")
                    .await
                    .unwrap();
                authority.pack().await.unwrap();
            }
            _ => {
                authority.checkpoint().await.unwrap();
            }
        }
    }
    // Both commands have their own audit row under the same revision.
    let audit = authority
        .scan_at(&token, "audit/", "audit0", 128)
        .await
        .unwrap();
    let keys: Vec<_> = audit.entries.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(
        keys,
        [
            format!("audit/{revision:020}/00"),
            format!("audit/{revision:020}/01")
        ]
    );
}

#[tokio::test]
async fn an_excluded_command_leaves_nothing_behind() {
    let (_, _, authority) = open().await;
    put(&authority, "kv/catalog/main", "main").await;
    let build = async |with_excluded: bool| {
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("kv/a", vec![1]).await.unwrap();
        if with_excluded {
            txn.next_command().unwrap();
            txn.put("kv/b", vec![2]).await.unwrap();
            txn.put("receipt/b", vec![2]).await.unwrap();
            assert!(txn.assert_absent("kv/catalog/main").await.is_err());
            assert!(txn.put("kv/c", vec![3]).await.is_err(), "it has failed");
            txn.exclude_command();
            assert_eq!(txn.get("kv/b").await.unwrap(), None);
            txn.exclude_command();
        }
        txn
    };
    let plain = build(false).await;
    let excluded = build(true).await;
    assert_eq!(plain.trees, excluded.trees);
    let pages = |txn: &PointTxn| {
        authority
            .staged_pages(&txn.trees, &txn.session)
            .unwrap()
            .into_keys()
            .collect::<Vec<_>>()
    };
    assert_eq!(pages(&plain), pages(&excluded));
    let token = excluded.publish().await.unwrap().0;
    let head = authority.pin().await.unwrap().head.encode().unwrap();
    let text = String::from_utf8_lossy(&head).into_owned();
    assert!(!text.contains("kv/b") && !text.contains("receipt/b"));
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), [1]);
}

#[tokio::test]
async fn one_revision_writes_a_cell_in_at_most_one_command() {
    let (_, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    txn.next_command().unwrap();
    // A later command sees the earlier one but cannot replace its cell.
    assert_eq!(txn.get("kv/a").await.unwrap(), Some((vec![1], None)));
    assert!(matches!(
        txn.put("kv/a", vec![2]).await,
        Err(Error::NextRevision)
    ));
    txn.exclude_command();
    assert!(matches!(txn.remove("kv/a").await, Err(Error::NextRevision)));
    txn.exclude_command();
    txn.assert_absent("kv/b").await.unwrap();
    txn.put("kv/b", vec![3]).await.unwrap();
    let token = txn.publish().await.unwrap().0;
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), [1]);
    assert_eq!(read(&authority, &token, "kv/b").await.unwrap(), [3]);
}

#[tokio::test]
async fn command_limits_are_permanent_and_revision_limits_are_not() {
    let (_, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    assert!(matches!(
        txn.put("kv/a", vec![0; MAX_VALUE + 1]).await,
        Err(Error::Limit(_))
    ));
    txn.exclude_command();
    assert!(matches!(
        txn.put(&"k".repeat(641), vec![0]).await,
        Err(Error::Limit(_))
    ));
    txn.exclude_command();
    for number in 0..16 {
        txn.put(&format!("kv/{number}"), vec![0]).await.unwrap();
    }
    assert!(matches!(
        txn.put("kv/more", vec![0]).await,
        Err(Error::Limit(_))
    ));
    txn.exclude_command();
    for number in 0..32 {
        assert_eq!(txn.get(&format!("kv/{number}")).await.unwrap(), None);
    }
    assert!(matches!(txn.get("kv/more").await, Err(Error::Limit(_))));
    txn.exclude_command();
    let mut commands = 0;
    let last = loop {
        txn.put(&format!("kv/{commands:03}"), vec![0])
            .await
            .unwrap();
        commands += 1;
        match txn.next_command() {
            Ok(number) => assert_eq!(usize::from(number), commands),
            Err(error) => break error,
        }
    };
    assert!(matches!(last, Error::NextRevision));
    assert_eq!(commands, 64);
    // The commands so far are still good.
    let token = txn.publish().await.unwrap().0;
    assert!(read(&authority, &token, "kv/063").await.is_some());
}

#[tokio::test]
async fn removals_keep_the_tree_small_and_old_revisions_whole() {
    let (_, _, authority) = open().await;
    let mut tokens = Vec::new();
    for round in 0..20 {
        let mut txn = authority.begin_points().await.unwrap();
        for number in 0..16 {
            txn.put(&format!("kv/{:03}", round * 16 + number), vec![7])
                .await
                .unwrap();
        }
        tokens.push(txn.publish().await.unwrap().0);
        authority.pack_with_checkpoint().await.unwrap();
    }
    let full = tokens.last().unwrap().clone();
    assert_eq!(full.root.catalog.count, 320);
    assert_eq!(full.root.catalog.level, 2);
    // Removes every key in an order that empties pages all over the tree.
    for at in (0..320)
        .map(|at| at * 77 % 320)
        .collect::<Vec<_>>()
        .chunks(8)
    {
        let mut txn = authority.begin_points().await.unwrap();
        for at in at {
            assert!(txn.remove(&format!("kv/{at:03}")).await.unwrap());
        }
        txn.publish().await.unwrap();
        authority.pack_with_checkpoint().await.unwrap();
    }
    let empty = authority.capture_current().await.unwrap().token().clone();
    assert_eq!(empty.root.catalog.count, 0);
    assert_eq!(empty.root.catalog.level, 0);
    assert_eq!(read(&authority, &empty, "kv/000").await, None);
    let cold = authority.cold();
    let scan = cold.scan_at(&full, "kv/", "kv0", 128).await.unwrap();
    assert_eq!(scan.entries.len(), 128);
    assert!(!scan.complete);
    let rest = cold.scan_at(&full, "kv/300", "kv0", 128).await.unwrap();
    assert_eq!((rest.entries.len(), rest.complete), (20, true));
}

#[tokio::test]
async fn a_restore_brings_back_the_catalog_and_keeps_the_records() {
    let (_, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/table", b"old".to_vec()).await.unwrap();
    txn.put("guard/table", b"open".to_vec()).await.unwrap();
    let source = txn.publish().await.unwrap().0;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/table", b"new".to_vec()).await.unwrap();
    txn.put("guard/table", b"closed".to_vec()).await.unwrap();
    let before = txn.publish().await.unwrap().0;
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();

    let mut txn = authority.begin_restore(&source).await.unwrap();
    assert_eq!(txn.restore_generation(), 1);
    txn.put("receipt/restore", b"done".to_vec()).await.unwrap();
    let restored = txn.publish().await.unwrap().0;
    assert_eq!(restored.revision(), before.revision() + 1);
    assert_eq!(restored.root.catalog, source.root.catalog);
    assert_eq!(
        read(&authority, &restored, "kv/table").await.unwrap(),
        b"old"
    );
    assert_eq!(
        read(&authority, &restored, "guard/table").await.unwrap(),
        b"closed"
    );
    assert_eq!(read(&authority, &before, "kv/table").await.unwrap(), b"new");
    put(&authority, "kv/later", "1").await;
    let head = authority.pin().await.unwrap().head;
    assert_eq!(head.metadata.restore_generation, 1);
}

#[tokio::test]
async fn a_token_and_a_lost_receipt_survive_a_later_head_version() {
    let (backend, storage, authority) = open().await;
    let keys = TokenKeys::new(vec![vec![7; 32]]).unwrap();
    put(&authority, "kv/catalog/main", "main").await;
    backend.lose(HEAD_NEEDLE, true);
    let created = authority
        .create_schema("main", "one", "request-1")
        .await
        .unwrap();
    assert!(created.duplicate, "found through its receipt");
    let (client, _) = authority.issue_read_token(&keys, None).await.unwrap();
    // The later version moves every page out of HEAD and rewrites the object.
    let session = authority.pin().await.unwrap();
    let mut later = session.head.encode().unwrap().to_vec();
    later[8..12].copy_from_slice(&2_u32.to_be_bytes());
    let original = session.head.encode().unwrap().to_vec();
    replace_head(&storage, later).await;
    assert!(matches!(
        authority.open_read_token(&keys, &client).await,
        Err(Error::Unsupported(_))
    ));
    // Going back, or converting, finds both by revision and never by HEAD version.
    replace_head(&storage, original).await;
    authority.pack().await.unwrap();
    put(&authority, "kv/other", "x").await;
    authority.checkpoint().await.unwrap();
    let fresh = authority.cold();
    let (token, claims, _) = fresh.open_read_token(&keys, &client).await.unwrap();
    assert_eq!(token, created.token);
    assert_eq!(claims.revision(), created.token.revision());
    let replay = fresh
        .create_schema("main", "one", "request-1")
        .await
        .unwrap();
    assert!(replay.duplicate);
    assert_eq!(
        (replay.token, replay.schema),
        (created.token, created.schema)
    );
}

#[tokio::test]
async fn tokens_are_bound_to_scope_allocation_and_commit() {
    let (backend, _, authority) = open().await;
    let keys = TokenKeys::new(vec![vec![7; 32]]).unwrap();
    let first = put(&authority, "kv/a", "1").await;
    let (current, _) = authority.issue_read_token(&keys, None).await.unwrap();
    put(&authority, "kv/a", "2").await;
    let revision = Some(first.revision());
    let (older, _) = authority.issue_read_token(&keys, revision).await.unwrap();
    for client in [&current, &older] {
        let (token, claims, _) = authority.open_read_token(&keys, client).await.unwrap();
        assert_eq!(token, first);
        assert!(claims.expires_at_ms() > now_ms().unwrap());
    }
    assert!(authority.issue_read_token(&keys, Some(99)).await.is_err());
    let other = Authority::new(backend.storage("other"));
    other.initialize_empty(UUID).await.unwrap();
    assert!(other.open_read_token(&keys, &current).await.is_err());
    assert!(other.get_at(&first, "kv/a").await.is_err());
    let mut forged = first.clone();
    forged.root.commit_id = "0".repeat(64);
    assert!(authority.get_at(&forged, "kv/a").await.is_err());
}

#[tokio::test]
async fn unknown_versions_and_modes_stop_every_entry_point() {
    let (_, storage, authority) = open().await;
    let token = put(&authority, "kv/a", "1").await;
    let good = authority
        .pin()
        .await
        .unwrap()
        .head
        .encode()
        .unwrap()
        .to_vec();
    let mut version = good.clone();
    version[11] = 2;
    let text = b"direct_head";
    let at = good.windows(text.len()).position(|w| w == text).unwrap();
    let mut mode = good.clone();
    mode[at..at + text.len()].copy_from_slice(b"future_mode");
    for bytes in [version, mode] {
        replace_head(&storage, bytes.clone()).await;
        let unsupported = |error: Option<Error>| {
            assert!(matches!(error, Some(Error::Unsupported(_))), "{error:?}");
        };
        unsupported(authority.get_at(&token, "kv/a").await.err());
        unsupported(authority.begin_points().await.err());
        unsupported(authority.begin_restore(&token).await.err());
        unsupported(authority.pack().await.err());
        unsupported(authority.checkpoint().await.err());
        unsupported(authority.consolidate().await.err());
        unsupported(authority.capture_current().await.err());
        unsupported(authority.verify_current_root().await.err());
        let plan = authority.plan_retention().await;
        assert_eq!(plan.refusal, Some(Refusal::HeadUnreadable));
        assert_eq!(storage.get_raw(HEAD).await.unwrap(), bytes);
    }
}

#[tokio::test]
async fn reclamation_names_only_objects_that_no_attempt_can_select() {
    let (backend, storage, authority) = open().await;
    put(&authority, "kv/a", "1").await;
    authority.pack().await.unwrap();
    // A pack that lost its HEAD write.
    put(&authority, "kv/a", "2").await;
    backend.lose(HEAD_NEEDLE, false);
    assert!(matches!(authority.pack().await, Err(Error::Ambiguous)));
    let plan = authority.plan_retention().await;
    assert_eq!(plan.refusal, None);
    assert_eq!((plan.unselected.len(), plan.pending.len()), (0, 1));
    put(&authority, "kv/a", "3").await;
    let after = authority.plan_retention().await;
    assert_eq!(after.unselected, plan.pending);
    assert!(after.pending.is_empty());
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    let after = authority.plan_retention().await;
    assert_eq!(after.unselected, plan.pending);
    let record = format!("indexed/captures/{}", "a".repeat(64));
    storage
        .put_raw(&record, vec![1].into(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    assert_eq!(authority.plan_retention().await.refusal, None);
    // Unknown names and versions stop the report.
    let mut bytes = storage.get_raw(&plan.pending[0]).await.unwrap().to_vec();
    bytes[11] = 9;
    storage.delete(&plan.pending[0]).await.unwrap();
    for path in [plan.pending[0].as_str(), "indexed/other"] {
        storage
            .put_raw(path, bytes.clone().into(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        let plan = authority.plan_retention().await;
        assert_eq!(plan.refusal, Some(Refusal::UnknownObject));
        assert!(plan.unselected.is_empty());
        storage.delete(path).await.unwrap();
    }
}

#[tokio::test]
async fn many_checkpoints_keep_every_revision_with_bounded_cold_reads() {
    let (_, _, authority) = open().await;
    let mut tokens = Vec::new();
    for number in 0..150_u32 {
        tokens.push(put(&authority, "kv/a", &number.to_string()).await);
        authority.pack().await.unwrap();
        if number % 10 == 9 {
            authority.checkpoint().await.unwrap();
        }
    }
    let head = authority.pin().await.unwrap().head;
    let checkpoint = head.metadata.checkpoint.unwrap();
    assert_eq!((checkpoint.count, checkpoint.level), (150, 1));
    for (number, token) in tokens.iter().enumerate() {
        let (value, work) = authority.cold().get_at(token, "kv/a").await.unwrap();
        assert_eq!(value.unwrap(), number.to_string().into_bytes());
        // Checkpoint branch and leaf, pack index, one page.
        assert_eq!((work.head_reads, work.range_reads), (1, 4));
        assert!(work.bytes_read < 262_144);
    }
    let report = authority.plan_retention().await;
    assert_eq!(report.refusal, None);
    assert_eq!(
        report.unselected.len(),
        13,
        "replaced checkpoint objects: {report:?}"
    );
}

#[tokio::test]
async fn sixteen_places_need_a_checkpoint_and_one_write_can_do_both() {
    let (backend, _, authority) = open().await;
    let first = put(&authority, "kv/a", "first").await;
    for _ in 0..15 {
        authority.pack().await.unwrap();
        put(&authority, "kv/a", "next").await;
    }
    assert!(matches!(
        authority.pack().await,
        Err(Error::Backpressure(_))
    ));
    backend.counts.reset();
    let work = authority.pack_with_checkpoint().await.unwrap();
    // The checkpoint object, the pack and HEAD.
    assert_eq!((work.put_attempts, work.head_reads), (3, 1));
    assert_eq!(backend.counts.snapshot()[4], 3);
    let head = authority.pin().await.unwrap().head;
    assert_eq!(head.metadata.packs.len(), 1);
    assert_eq!(head.metadata.checkpoint.unwrap().count, 15);
    assert_eq!(read(&authority, &first, "kv/a").await.unwrap(), b"first");
    assert_eq!(authority.pack().await.unwrap().put_attempts, 0);
}

#[tokio::test]
async fn consolidation_joins_two_packs_and_changes_no_revision() {
    let (_, _, authority) = open().await;
    let mut tokens = Vec::new();
    for number in 0..4 {
        tokens.push(put(&authority, "kv/a", &number.to_string()).await);
        authority.pack().await.unwrap();
    }
    let work = authority.consolidate().await.unwrap();
    assert_eq!((work.range_reads, work.put_attempts), (2, 2));
    let head = authority.pin().await.unwrap().head;
    assert_eq!(head.metadata.packs.len(), 3);
    for (number, token) in tokens.iter().enumerate() {
        let value = read(&authority, token, "kv/a").await.unwrap();
        assert_eq!(value, number.to_string().into_bytes());
    }
    authority.consolidate().await.unwrap();
    authority.consolidate().await.unwrap();
    assert!(matches!(
        authority.consolidate().await,
        Err(Error::Backpressure(_))
    ));
}

#[tokio::test]
async fn lost_maintenance_replies_are_recovered_and_losers_conflict() {
    let (backend, _, authority) = open().await;
    let token = put(&authority, "kv/a", "1").await;
    for needle in [HEAD_NEEDLE, CHECKPOINT_NEEDLE] {
        put(&authority, "kv/b", "2").await;
        backend.lose(HEAD_NEEDLE, true);
        let (work, successor) = authority.pack_with_checkpoint_successor().await.unwrap();
        assert_eq!(work.head_reads, 2);
        assert!(successor.is_none(), "a recovered write gives none");
        backend.lose(needle, true);
        authority.checkpoint().await.unwrap();
        assert!(
            authority
                .pin()
                .await
                .unwrap()
                .head
                .metadata
                .packs
                .is_empty()
        );
    }
    put(&authority, "kv/b", "3").await;
    let (reached, release) = backend.arm(PACK_NEEDLE, false);
    let (packed, ()) = tokio::join!(authority.pack(), async {
        reached.await.unwrap();
        put(&authority, "kv/b", "4").await;
        release.send(()).unwrap();
    });
    assert!(matches!(packed, Err(Error::Conflict)));
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), b"1");
}

#[tokio::test]
async fn a_successor_saves_the_head_read_and_belongs_to_one_authority() {
    let (backend, storage, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    let (_, _, successor) = txn.publish_successor().await.unwrap();
    backend.counts.reset();
    let mut txn = authority.begin_successor(successor).unwrap();
    txn.put("kv/a", vec![2]).await.unwrap();
    let (_, work, successor) = txn.publish_successor().await.unwrap();
    assert_eq!(
        (work.head_reads, work.range_reads, work.put_attempts),
        (0, 0, 1)
    );
    assert_eq!(backend.counts.snapshot()[0], 0);
    let other = Authority::new(storage);
    assert!(other.begin_successor(successor).is_err());
}

#[tokio::test]
async fn equal_bytes_of_two_revisions_are_found_in_both_places() {
    let (_, _, authority) = open().await;
    // Removing the only cell creates the empty page again under a new revision.
    let empty = authority.capture_current().await.unwrap().token().clone();
    authority.pack().await.unwrap();
    put(&authority, "kv/a", "1").await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.remove("kv/a").await.unwrap();
    let again = txn.publish().await.unwrap().0;
    assert_eq!(again.root.catalog.digest, empty.root.catalog.digest);
    assert_ne!(again.root.catalog.revision, empty.root.catalog.revision);
    for _ in 0..2 {
        for token in [&empty, &again, &empty] {
            let (value, _) = authority.get_at(token, "kv/a").await.unwrap();
            assert_eq!(value, None);
        }
        authority.pack().await.unwrap();
        authority.checkpoint().await.unwrap();
    }
    let mut captured = authority.capture_at(&again).await.unwrap();
    captured.verify_selected_root().await.unwrap();
    let (paths, _) = captured.dependency_paths().await.unwrap();
    assert_eq!(
        paths.iter().filter(|path| path.contains("packs")).count(),
        2
    );
}

#[tokio::test]
async fn damaged_or_missing_objects_fail_without_a_write() {
    let (backend, storage, authority) = open().await;
    let token = authority_with_pack(&authority).await;
    let (_, paths) = authority.selected_pack_paths().await.unwrap();
    let good = storage.get_raw(&paths[0]).await.unwrap().to_vec();
    // The last mention of the key is in its page. Earlier ones are in the index.
    let row = good.windows(4).rposition(|w| w == b"\"zz\"").unwrap();
    for at in [0, 40, row + 1] {
        let mut bad = good.clone();
        bad[at] ^= 1;
        storage.delete(&paths[0]).await.unwrap();
        storage
            .put_raw(&paths[0], bad.into(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        backend.counts.reset();
        assert!(authority.cold().get_at(&token, "zz").await.is_err());
        let mut txn = authority.cold().begin_points().await.unwrap();
        assert!(txn.put("zz", vec![1]).await.is_err());
        assert!(txn.publish().await.is_err());
        assert_eq!(backend.counts.snapshot()[4], 0);
    }
    storage.delete(&paths[0]).await.unwrap();
    assert!(authority.cold().get_at(&token, "zz").await.is_err());
}

/// Leaves one record in one pack.
async fn authority_with_pack(authority: &Authority) -> Token {
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("zz", vec![9]).await.unwrap();
    let token = txn.publish().await.unwrap().0;
    authority.pack().await.unwrap();
    token
}

#[tokio::test]
async fn frozen_revisions_inventory_exactly_the_objects_they_need() {
    let (_, storage, _) = open().await;
    let rows = (0..2_000)
        .map(|at| (format!("kv/{at:05}"), vec![1; 100]))
        .collect();
    let token = authority_with_rows(&storage, rows).await;
    let authority = Authority::new(storage.clone());
    put(&authority, "kv/00001", "changed").await;
    authority.pack().await.unwrap();
    let captured = authority.capture_at(&token).await.unwrap();
    let mut inventory = captured.inventory();
    let mut steps = 0;
    while inventory.paths().is_none() {
        let work = inventory.advance(|| async { Ok(()) }).await.unwrap();
        assert!(work.range_reads <= 64);
        steps += 1;
        assert!(steps < 100);
    }
    let whole = captured.dependency_paths().await.unwrap().0;
    assert_eq!(inventory.paths().unwrap(), whole);
    let read = captured.get_many_cold(&["kv/00001"]).await.unwrap();
    assert_eq!(read.values, [Some(vec![1; 100])]);
    assert!(read.paths.iter().all(|path| whole.contains(path)));
}

async fn authority_with_rows(storage: &ScopedStorage, rows: BTreeMap<String, Vec<u8>>) -> Token {
    storage.delete(HEAD).await.unwrap();
    Authority::new(storage.clone())
        .initialize_rows_fixture(rows)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_large_fixture_is_an_ordinary_history_to_every_reader_and_writer() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage);
    let token = authority.initialize_fixture("main", 100_000).await.unwrap();
    assert_eq!(token.root.catalog.count, 200_001);
    assert_eq!(authority.plan_retention().await.refusal, None);
    let key = "kv/schema/name/main/existing_054321";
    backend.counts.reset();
    let (value, work) = authority.cold().get_at(&token, key).await.unwrap();
    assert_eq!(value.unwrap(), b"seed_054321");
    // At most one index and one page per level, and up to three checkpoint pages.
    assert!(work.range_reads <= 2 * 5 + 3, "{work:?}");
    let warm = authority
        .create_schema("main", "new", "request")
        .await
        .unwrap();
    assert_eq!(warm.work.put_attempts, 1);
    let again = authority
        .create_schema("main", "new2", "request2")
        .await
        .unwrap();
    assert_eq!((again.work.head_reads, again.work.put_attempts), (1, 1));
    assert!(matches!(
        authority.get_at(&token_before(&token), key).await,
        Err(Error::Expired)
    ));
}

fn token_before(token: &Token) -> Token {
    let mut before = token.clone();
    before.root.revision -= 1;
    before
}

/// Requests and bytes of a warm create, checked against the backend's own counts.
#[tokio::test]
async fn warm_create_work_is_reported_through_packs_and_checkpoints() {
    let backend = Arc::new(Backend::default());
    let authority = Authority::new(backend.storage("workspace"));
    authority.initialize_fixture("main", 1_000).await.unwrap();
    authority
        .create_schema("main", "warm", "warm")
        .await
        .unwrap();
    backend.counts.reset();
    let (mut creates, mut upkeep) = (Work::default(), Work::default());
    let mut packs = 0;
    for number in 0..160 {
        let name = format!("s{number:03}");
        let made = authority.create_schema("main", &name, &name).await.unwrap();
        creates.add(&made.work);
        let head = authority.pin().await.unwrap().head;
        backend.counts.bound.fetch_sub(1, Ordering::SeqCst);
        backend
            .counts
            .read_bytes
            .fetch_sub(head.encode().unwrap().len() as u64, Ordering::SeqCst);
        let half_full = head.encode().unwrap().len() > format::MAX_HEAD / 2;
        if head.metadata.recent.len() == 8 || half_full {
            upkeep.add(&authority.pack_with_checkpoint().await.unwrap());
            packs += 1;
        }
    }
    assert!(packs > 16);
    assert_eq!(creates.put_attempts, 160, "no create needed its own pack");
    assert_eq!(creates.head_reads, 160);
    let mut total = creates.clone();
    total.add(&upkeep);
    let [bound, range, get, head, puts, read, written] = backend.counts.snapshot();
    assert_eq!([get, head], [0, 0]);
    assert_eq!([bound, range], [total.head_reads, total.range_reads]);
    assert_eq!([puts, read], [total.put_attempts, total.bytes_read]);
    assert_eq!(written, total.put_bytes);
    let report = serde_json::json!({
        "creates": 160, "packs": packs, "create": creates, "maintenance": upkeep,
    });
    println!("{report}");
    if let Ok(path) = std::env::var("ARCO_WARM_CREATE_REPORT") {
        std::fs::write(path, report.to_string()).unwrap();
    }
}

#[tokio::test]
async fn an_unknown_allocation_or_scope_is_refused_before_any_write() {
    let backend = Arc::new(Backend::default());
    let authority = Authority::new(backend.storage("workspace"));
    assert!(authority.initialize_empty("not-a-uuid").await.is_err());
    assert_eq!(backend.counts.snapshot()[4], 0);
    let foreign = Head::genesis(
        "tenant=other/workspace=workspace",
        Allocation {
            id: UUID.into(),
            incarnation: 1,
        },
        &new_id(),
        RETENTION_MS,
        1,
    )
    .unwrap();
    backend
        .storage("workspace")
        .put_raw(
            HEAD,
            foreign.encode().unwrap(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(authority.pin().await.is_err());
    assert!(backend.inner.list("").await.unwrap().len() == 1);
}

#[tokio::test]
async fn a_batch_keeps_order_and_duplicates_and_checks_keys_before_reading() {
    let (backend, _, authority) = open().await;
    let token = put(&authority, "kv/a", "1").await;
    backend.counts.reset();
    let keys = ["kv/a", "absent", "kv/a"];
    let (values, work) = authority.get_many_at(&token, &keys).await.unwrap();
    assert_eq!(values, [Some(b"1".to_vec()), None, Some(b"1".to_vec())]);
    assert_eq!((work.head_reads, work.put_attempts), (1, 0));
    backend.counts.reset();
    let long = "k".repeat(641);
    for keys in [vec![], vec!["key"; 33], vec!["key", &long], vec!["sp ace"]] {
        assert!(authority.get_many_at(&token, &keys).await.is_err());
    }
    assert_eq!(backend.counts.snapshot(), [0; 7]);
}

#[tokio::test]
async fn a_backend_without_bound_versions_cannot_publish() {
    let (backend, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    backend.omit_head_version.store(true, Ordering::SeqCst);
    // The write may have landed, but nothing can be built on it.
    assert!(matches!(
        txn.publish_successor().await,
        Err(Error::Ambiguous)
    ));
    backend.unsupported_native.store(true, Ordering::SeqCst);
    assert!(authority.begin_points().await.is_err());
    assert_eq!(backend.counts.snapshot()[2..4], [0, 0], "no fallback read");
}
