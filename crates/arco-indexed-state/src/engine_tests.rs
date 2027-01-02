//! Behaviour of the engine against a counting backend that can lose replies.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::Ordering;

use arco_core::storage::{StorageBackend, WritePrecondition};

use super::test_support::Backend;
use super::*;
use crate::format::{MAX_PACKS, MAX_VALUE};

mod identity;
mod permission_checkpoints;

/// Another operation, and the same operation in a later incarnation.
const OTHER_ALLOCATIONS: [Allocation; 2] = [
    Allocation::new(
        uuid::Uuid::from_u128(0x018f0000_0000_7000_8000_0000000000aa),
        1,
    ),
    Allocation::new(FIXTURE_ALLOCATION.id, 2),
];
const HEAD_NEEDLE: &str = "/indexed/head";
const PACK_NEEDLE: &str = "/indexed/packs/";
const CHECKPOINT_NEEDLE: &str = "/indexed/checkpoints/";
/// Range reads, bytes read and bytes hashed of one create, up to 10,000 schemas and
/// with 100,000. Measured by `create_work_is_bounded_by_catalog_size_and_after_a_restart`.
const CREATE_LIMITS: [(u64, u64, u64); 2] = [(10, 325_000, 20_000), (15, 280_000, 24_000)];

async fn open() -> (Arc<Backend>, ScopedStorage, Authority) {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority =
        Authority::new(storage.clone(), FIXTURE_ALLOCATION).with_token_keys(keys(7, &[]));
    authority.initialize_empty().await.unwrap();
    (backend, storage, authority)
}

fn keys(current: u8, previous: &[u8]) -> Option<TokenKeys> {
    let previous = previous.iter().map(|key| vec![*key; 32]).collect();
    Some(TokenKeys::new(vec![current; 32], previous).unwrap())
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

mod tree_model;

#[tokio::test]
async fn first_head_has_two_empty_trees_and_is_never_overwritten() {
    let (backend, _, authority) = open().await;
    assert!(matches!(
        authority.initialize_empty().await,
        Err(Error::Conflict)
    ));
    let session = authority.pin().await.unwrap();
    let head = &session.head.metadata;
    assert_eq!((head.current.revision, head.write.sequence), (0, 1));
    assert_eq!(head.current.catalog, head.current.records);
    assert_eq!(head.allocation, FIXTURE_ALLOCATION);
    assert_eq!(backend.counts.snapshot()[4], 2);
}

#[tokio::test]
async fn filling_and_splitting_a_leaf_each_take_one_get_and_one_put() {
    let (backend, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    for i in 0..format::WIDTH - 1 {
        txn.put(&format!("kv/{i:02}"), vec![1]).await.unwrap();
    }
    txn.publish().await.unwrap();
    for (key, level) in [("kv/x", 0), ("kv/y", 1)] {
        backend.counts.reset();
        let token = put(&authority, key, "v").await;
        assert_eq!(token.root.catalog.level, level);
        assert_eq!(backend.counts.snapshot()[..5], [1, 0, 0, 0, 1]);
    }
}

#[tokio::test]
async fn joining_leaves_and_restoring_the_split_each_take_one_get_and_one_put() {
    let (backend, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    for i in 0..format::WIDTH {
        txn.put(&format!("kv/{i:02}"), vec![1]).await.unwrap();
    }
    txn.publish().await.unwrap();
    let split = put(&authority, "kv/x", "v").await;
    assert_eq!(split.root.catalog.level, 1);
    backend.counts.reset();
    let mut txn = authority.begin_points().await.unwrap();
    for i in 0..5 {
        assert!(txn.remove(&format!("kv/{i:02}")).await.unwrap());
    }
    let (joined, _) = txn.publish().await.unwrap();
    assert_eq!(joined.root.catalog.level, 0);
    assert_eq!(backend.counts.snapshot()[..5], [1, 0, 0, 0, 1]);
    backend.counts.reset();
    let txn = authority.begin_restore(&split).await.unwrap();
    let (restored, _) = txn.publish().await.unwrap();
    assert_eq!(restored.root.catalog, split.root.catalog);
    assert_eq!(backend.counts.snapshot()[..5], [1, 0, 0, 0, 1]);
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
    let (backend, _, authority) = open().await;
    let mut made = Vec::new();
    let error = loop {
        let mut txn = authority.begin_points().await.unwrap();
        let revision = txn.revision();
        txn.put("kv/a", revision.to_string().into()).await.unwrap();
        backend.counts.reset();
        match txn.publish().await {
            Ok((token, _)) => made.push(token),
            Err(error) => break error,
        }
        assert!(made.len() < 1_000);
    };
    assert!(matches!(error, Error::Backpressure(_)));
    assert_eq!(backend.counts.snapshot()[4], 0, "refused before any write");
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
async fn a_pin_before_the_attempt_cannot_settle_its_lost_reply() {
    for lands in [false, true] {
        let (backend, _, authority) = open().await;
        let mut earlier = authority.begin_points().await.unwrap();
        publish_position(&authority, position(1, "a"))
            .await
            .unwrap();
        let mut txn = authority.begin_points().await.unwrap();
        assert_eq!(txn.base_token(), earlier.base_token());
        txn.put("kv/a", vec![1]).await.unwrap();
        let attempt = txn.attempt();
        backend.lose(HEAD_NEEDLE, lands);
        assert!(matches!(txn.publish().await, Err(Error::Ambiguous)));
        backend.counts.reset();
        // This old pin has another version. It proves neither success nor
        // failure, even if the attempt's base is still current.
        assert_eq!(
            earlier.resolve(&attempt).await.unwrap(),
            Resolution::Unclear
        );
        backend.unsupported_native.store(true, Ordering::SeqCst);
        assert!(authority.resolve(&attempt).await.is_err());
        backend.unsupported_native.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            let (proof, work) = authority.resolve(&attempt).await.unwrap();
            assert_eq!((work.head_reads, work.put_attempts), (1, 0));
            if lands {
                let Resolution::Published(token) = proof else {
                    panic!("missing publication proof")
                };
                assert_eq!(token.logical_id(), attempt.commit_id);
            } else {
                assert_eq!(proof, Resolution::Unclear);
            }
        }
        assert_eq!(backend.counts.snapshot()[4], 0);
        publish_position(&authority, position(2, "b"))
            .await
            .unwrap();
        let proof = authority.resolve(&attempt).await.unwrap().0;
        if lands {
            assert!(matches!(proof, Resolution::Published(_)));
        } else {
            assert_eq!(proof, Resolution::NotPublished);
        }
        assert_eq!(backend.counts.snapshot()[4], 1);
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
            assert!(txn.session.pending.len() > txn.accepted.len());
            txn.exclude_command();
            assert_eq!(txn.session.pending, txn.accepted);
            assert_eq!(txn.get("kv/b").await.unwrap(), None);
            txn.exclude_command();
        }
        txn
    };
    let plain = build(false).await;
    let excluded = build(true).await;
    assert_eq!(plain.trees, excluded.trees);
    let pages = |txn: &PointTxn| txn.staged_pages().unwrap().into_keys().collect::<Vec<_>>();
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
    // Every change counts, also a repeated one to the same key.
    for _ in 0..16 {
        txn.put("kv/a", vec![0]).await.unwrap();
    }
    assert!(matches!(
        txn.put("kv/a", vec![0]).await,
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
    put(&authority, "kv/catalog/main", "main").await;
    backend.lose(HEAD_NEEDLE, true);
    let created = authority
        .create_schema("main", "one", "request-1")
        .await
        .unwrap();
    assert!(created.duplicate, "found through its receipt");
    let (client, _) = authority
        .issue_read_token(&ClockEvidence::assumed(), None)
        .await
        .unwrap();
    // The later version moves every page out of HEAD and rewrites the object.
    let session = authority.pin().await.unwrap();
    let mut later = session.head.encode().unwrap().to_vec();
    later[8..12].copy_from_slice(&2_u32.to_be_bytes());
    let original = session.head.encode().unwrap().to_vec();
    replace_head(&storage, later).await;
    assert!(matches!(
        authority.open_read_token(&client).await,
        Err(Error::Unsupported(_))
    ));
    // Going back, or converting, finds both by revision and never by HEAD version.
    replace_head(&storage, original).await;
    authority.pack().await.unwrap();
    put(&authority, "kv/other", "x").await;
    authority.checkpoint().await.unwrap();
    let fresh = authority.cold();
    let (token, claims, _) = fresh.open_read_token(&client).await.unwrap();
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
    let first = put(&authority, "kv/a", "1").await;
    let (current, _) = authority
        .issue_read_token(&ClockEvidence::assumed(), None)
        .await
        .unwrap();
    put(&authority, "kv/a", "2").await;
    let revision = Some(first.revision());
    let (older, _) = authority
        .issue_read_token(&ClockEvidence::assumed(), revision)
        .await
        .unwrap();
    for client in [&current, &older] {
        let (token, claims, _) = authority.open_read_token(client).await.unwrap();
        assert_eq!(token, first);
        assert!(claims.expires_at_ms() > now_ms().unwrap());
    }
    assert!(
        authority
            .issue_read_token(&ClockEvidence::assumed(), Some(99))
            .await
            .is_err()
    );
    let other =
        Authority::new(backend.storage("other"), FIXTURE_ALLOCATION).with_token_keys(keys(7, &[]));
    other.initialize_empty().await.unwrap();
    assert!(other.open_read_token(&current).await.is_err());
    assert!(other.get_at(&first, "kv/a").await.is_err());
    let mut forged = first.clone();
    forged.root.commit_id = "0".repeat(64);
    assert!(authority.get_at(&forged, "kv/a").await.is_err());
}

#[tokio::test]
async fn tokens_need_a_configured_key_and_survive_its_rotation() {
    let (backend, _, authority) = open().await;
    let clock = ClockEvidence::assumed();
    let (old, _) = authority.issue_read_token(&clock, None).await.unwrap();

    let rotated = authority.clone().with_token_keys(keys(8, &[7]));
    assert!(rotated.open_read_token(&old).await.is_ok());
    assert!(rotated.cold().open_read_token(&old).await.is_ok());
    let (new, _) = rotated.issue_read_token(&clock, None).await.unwrap();
    assert!(rotated.open_read_token(&new).await.is_ok());

    backend.counts.reset();
    let refused = |error: Option<Error>| {
        assert!(matches!(error, Some(Error::Invalid(_))), "{error:?}");
    };
    refused(authority.open_read_token(&new).await.err());
    let retired = authority.clone().with_token_keys(keys(8, &[]));
    refused(retired.open_read_token(&old).await.err());
    let unset = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
    for server in [authority.with_token_keys(None), unset] {
        refused(server.open_read_token(&old).await.err());
        refused(server.issue_read_token(&clock, None).await.err());
    }
    assert_eq!(backend.counts.snapshot(), [0; 7], "refused before storage");
}

#[tokio::test]
async fn a_rolling_key_rotation_refuses_no_live_token() {
    let (_, _, authority) = open().await;
    let clock = ClockEvidence::assumed();
    let server = |current, previous: &[u8]| {
        let server = authority.clone();
        server.with_token_keys(keys(current, previous))
    };
    // Two neighbours in this list run side by side during a rolling restart.
    let steps = [
        server(1, &[]),
        server(1, &[2]),
        server(2, &[1]),
        server(2, &[]),
    ];
    for (step, pair) in steps.windows(2).enumerate() {
        for issuer in pair {
            let (token, _) = issuer.issue_read_token(&clock, None).await.unwrap();
            for reader in pair {
                assert!(reader.open_read_token(&token).await.is_ok(), "{step}");
            }
        }
    }
    let (old, _) = steps[1].issue_read_token(&clock, None).await.unwrap();
    assert!(steps[3].open_read_token(&old).await.is_err());
}

#[tokio::test]
async fn an_attempt_is_never_settled_by_the_history_of_another_root() {
    let (backend, storage, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    let attempt = txn.attempt();
    txn.publish().await.unwrap();
    let scope = Authority::new(backend.storage("other"), FIXTURE_ALLOCATION);
    scope.initialize_empty().await.unwrap();
    let mut others = vec![scope];
    for other in OTHER_ALLOCATIONS {
        others.push(replace_root(&storage, other).await);
        let server = others.last().unwrap();
        // First the attempt is newer than this history. Then its revision has
        // another commit ID.
        for _ in 0..2 {
            let (found, _) = server.resolve(&attempt).await.unwrap();
            assert_eq!(found, Resolution::Unclear);
            let mut txn = server.begin_points().await.unwrap();
            let found = txn.resolve(&attempt).await.unwrap();
            assert_eq!(found, Resolution::Unclear);
            put(server, "kv/a", "other").await;
        }
    }
    let scope = &others[0];
    for _ in 0..2 {
        let (found, _) = scope.resolve(&attempt).await.unwrap();
        assert_eq!(found, Resolution::Unclear);
        put(scope, "kv/a", "other").await;
    }
}

/// Deletes the root and creates one of `other` in the same place.
async fn replace_root(storage: &ScopedStorage, other: Allocation) -> Authority {
    storage.delete(HEAD).await.unwrap();
    let foreign = Authority::new(storage.clone(), other).with_token_keys(keys(7, &[]));
    foreign.initialize_empty().await.unwrap();
    foreign
}

#[tokio::test]
async fn a_root_of_another_allocation_stops_every_warm_and_cold_entry_point() {
    for other in OTHER_ALLOCATIONS {
        let (backend, storage, authority) = open().await;
        let token = put(&authority, "kv/a", "1").await;
        authority.pack().await.unwrap();
        let clock = ClockEvidence::assumed();
        let (client, _) = authority.issue_read_token(&clock, None).await.unwrap();
        let frozen = authority.capture_current().await.unwrap();
        let mut staged = authority.begin_points().await.unwrap();
        staged.put("kv/a", b"staged".to_vec()).await.unwrap();
        assert!(authority.get_at(&token, "kv/a").await.is_ok(), "warm");

        let foreign = replace_root(&storage, other).await;
        put(&foreign, "kv/a", "foreign").await;
        let (foreign_client, _) = foreign.issue_read_token(&clock, None).await.unwrap();
        let foreign_frozen = foreign.capture_current().await.unwrap();
        let stored = storage.get_raw(HEAD).await.unwrap();
        let refused = |error: Option<Error>| {
            assert!(matches!(error, Some(Error::OtherAllocation)), "{error:?}");
        };
        for server in [authority.clone(), authority.cold()] {
            backend.counts.reset();
            refused(server.get_at(&token, "kv/a").await.err());
            refused(server.scan_at(&token, "kv/", "kv0", 1).await.err());
            refused(server.begin_points().await.err());
            refused(server.begin_restore(&token).await.err());
            refused(server.pack().await.err());
            refused(server.checkpoint().await.err());
            refused(server.consolidate().await.err());
            refused(server.capture_current().await.err());
            refused(server.capture_at(&token).await.err());
            refused(server.selected_pack_paths().await.err());
            refused(server.verify_current_root().await.err());
            refused(server.issue_read_token(&clock, None).await.err());
            refused(server.open_read_token(&client).await.err());
            let [bound, range, get, head, puts, ..] = backend.counts.snapshot();
            assert_eq!([bound, range, get, head, puts], [13, 0, 0, 0, 0]);
            // These need no storage request at all.
            refused(server.open_read_token(&foreign_client).await.err());
            refused(server.decode_capture(foreign_frozen.encoded()).err());
            refused(foreign.decode_capture(frozen.encoded()).err());
            assert_eq!(backend.counts.snapshot()[0], 13);
            let plan = server.plan_retention().await;
            assert_eq!(plan.refusal, Some(Refusal::HeadUnreadable));
        }
        assert!(matches!(staged.publish().await, Err(Error::Conflict)));
        assert_eq!(storage.get_raw(HEAD).await.unwrap(), stored);
    }
}

#[tokio::test]
async fn a_prepared_successor_cannot_publish_over_another_allocation() {
    for other in OTHER_ALLOCATIONS {
        let (_, storage, authority) = open().await;
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("kv/a", vec![1]).await.unwrap();
        let (_, _, successor) = txn.publish_successor().await.unwrap();
        replace_root(&storage, other).await;
        let stored = storage.get_raw(HEAD).await.unwrap();
        let mut txn = authority.begin_successor(successor.unwrap()).unwrap();
        txn.put("kv/a", vec![2]).await.unwrap();
        assert!(matches!(txn.publish().await, Err(Error::Conflict)));
        assert_eq!(storage.get_raw(HEAD).await.unwrap(), stored);
    }
}

#[tokio::test]
async fn a_lost_reply_is_not_settled_by_the_head_of_another_allocation() {
    for other in OTHER_ALLOCATIONS {
        let (backend, storage, authority) = open().await;
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("kv/a", vec![1]).await.unwrap();
        let attempt = txn.attempt();
        let (reached, release) = backend.arm(HEAD_NEEDLE, true);
        let (result, ()) = tokio::join!(txn.publish(), async {
            reached.await.unwrap();
            replace_root(&storage, other).await;
            release.send(()).unwrap();
        });
        assert!(matches!(result, Err(Error::Ambiguous)));
        // The foreign revision is lower, which would otherwise prove a failure.
        for server in [authority.clone(), authority.cold()] {
            let settled = server.resolve(&attempt).await;
            assert!(matches!(settled, Err(Error::OtherAllocation)));
        }

        let (backend, storage, authority) = open().await;
        let (reached, release) = backend.arm(HEAD_NEEDLE, true);
        let (result, ()) = tokio::join!(authority.pack(), async {
            reached.await.unwrap();
            replace_root(&storage, other).await;
            release.send(()).unwrap();
        });
        assert!(matches!(result, Err(Error::Ambiguous)));
    }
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
        // Checkpoint branch and leaf, and one small pack.
        assert_eq!((work.head_reads, work.range_reads), (1, 3));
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
    let mut txn = authority.begin_successor(successor.unwrap()).unwrap();
    txn.put("kv/a", vec![2]).await.unwrap();
    let (_, work, successor) = txn.publish_successor().await.unwrap();
    assert_eq!(
        (work.head_reads, work.range_reads, work.put_attempts),
        (0, 0, 1)
    );
    assert_eq!(backend.counts.snapshot()[0], 0);
    let other = Authority::new(storage, FIXTURE_ALLOCATION);
    assert!(other.begin_successor(successor.unwrap()).is_err());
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
    let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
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
    Authority::new(storage.clone(), FIXTURE_ALLOCATION)
        .initialize_rows_fixture(rows)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_large_fixture_is_an_ordinary_history_to_every_reader_and_writer() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage, FIXTURE_ALLOCATION);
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
    let authority = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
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
    let unborn = Allocation::new(FIXTURE_ALLOCATION.id, 0);
    let unborn = Authority::new(backend.storage("workspace"), unborn);
    assert!(unborn.initialize_empty().await.is_err());
    let authority = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
    assert_eq!(backend.counts.snapshot()[4], 0);
    let foreign = Head::genesis(
        "tenant=other/workspace=workspace",
        FIXTURE_ALLOCATION,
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
    for (start, end) in [("kv/a", "zz"), ("audit/", "kv/b")] {
        assert!(authority.scan_at(&token, start, end, 8).await.is_err());
    }
    assert_eq!(backend.counts.snapshot(), [0; 7]);
}

#[tokio::test]
async fn a_backend_without_bound_versions_cannot_publish() {
    let (backend, _, authority) = open().await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    backend.omit_head_version.store(true, Ordering::SeqCst);
    // The commit is published. Only the continuation is missing.
    let (token, _, successor) = txn.publish_successor().await.unwrap();
    assert!(successor.is_none());
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), [1]);
    backend.unsupported_native.store(true, Ordering::SeqCst);
    assert!(authority.begin_points().await.is_err());
    assert_eq!(backend.counts.snapshot()[2..4], [0, 0], "no fallback read");
}

/// Every object range that was read since the last call.
fn take_ranges(backend: &Backend) -> Vec<(String, u64)> {
    let ranges = std::mem::take(&mut *backend.ranges.lock().unwrap());
    ranges
        .into_iter()
        .map(|(path, range)| (path, range.start))
        .collect()
}

#[tokio::test]
async fn one_command_reads_no_range_twice_even_when_the_cache_overflows() {
    let (backend, storage, _) = open().await;
    let key = |at: usize| format!("kv/{at:05}{}", "k".repeat(632));
    let rows = (0..900).map(|at| (key(at), vec![7; MAX_VALUE])).collect();
    let token = authority_with_rows(&storage, rows).await;
    let authority = Authority::new(storage, FIXTURE_ALLOCATION);
    let mut txn = authority.begin_points().await.unwrap();
    take_ranges(&backend);
    for at in 0..8 {
        assert!(txn.get(&key(at * 100)).await.unwrap().is_some());
    }
    let mut ranges = take_ranges(&backend);
    assert!(ranges.len() > 8);
    // Other requests push these pages out of the shared cache.
    for start in 0..28 {
        let keys: Vec<_> = (0..32).map(|at| key(start + at * 28)).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        authority.get_many_at(&token, &keys).await.unwrap();
    }
    assert!(authority.cache_stats().unwrap().evicted_entries > 0);
    take_ranges(&backend);
    for at in 0..8 {
        txn.put(&key(at * 100), vec![1]).await.unwrap();
    }
    ranges.extend(take_ranges(&backend));
    let distinct: BTreeSet<_> = ranges.iter().collect();
    assert_eq!(distinct.len(), ranges.len());
    txn.publish().await.unwrap();
}

#[tokio::test]
async fn a_cold_batch_shares_its_reads_and_fails_whole_without_its_history() {
    let (backend, storage, authority) = open().await;
    put(&authority, "kv/a", "1").await;
    let token = put(&authority, "kv/b", "2").await;
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    put(&authority, "kv/a", "3").await;
    let keys = ["kv/a", "kv/b", "kv/a", "kv/c"];
    let (values, work) = authority.cold().get_many_at(&token, &keys).await.unwrap();
    let one = Some(b"1".to_vec());
    assert_eq!(values, [one.clone(), Some(b"2".to_vec()), one, None]);
    // The checkpoint page and one small pack serve all keys.
    assert_eq!((work.head_reads, work.range_reads), (1, 2));
    // A missing object is damage and not the answer "not found".
    for kind in ["indexed/packs", "indexed/checkpoints"] {
        let object = storage.list(kind).await.unwrap()[0].as_str().to_owned();
        let bytes = storage.get_raw(&object).await.unwrap();
        storage.delete(&object).await.unwrap();
        backend.counts.reset();
        let cold = authority.cold();
        let refused = cold.get_many_at(&token, &keys).await;
        assert!(matches!(refused, Err(Error::Invalid(_))), "{kind}");
        let refused = cold.scan_at(&token, "kv/", "kv0", 8).await;
        assert!(matches!(refused, Err(Error::Invalid(_))), "{kind}");
        assert_eq!(backend.counts.snapshot()[4], 0);
        storage
            .put_raw(&object, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn two_references_to_one_index_are_each_checked_in_one_session() {
    let (backend, storage, authority) = open().await;
    let token = authority_with_pack(&authority).await;
    let page = token.root.records.digest.clone();
    let pack = authority.pin().await.unwrap().head.metadata.packs[0].clone();
    let bytes = storage
        .get_raw(&format::pack_path(&pack.object))
        .await
        .unwrap();
    for need in [Need::Root, Need::Pages] {
        let cold = authority.cold();
        let mut session = cold.pin().await.unwrap();
        cold.pack_index(&pack, need, &mut session).await.unwrap();
        cold.packed_page(&pack, &page, &mut session).await.unwrap();
        let mut other = pack.clone();
        other.object = new_id();
        let mut later = pack.clone();
        later.last += 1;
        for wrong in [&other, &later] {
            assert!(cold.pack_index(wrong, need, &mut session).await.is_err());
            let read = cold.packed_page(wrong, &page, &mut session).await;
            assert!(matches!(read, Err(Error::Invalid(_))));
        }
        // An equal object under the other name is good, and it is read itself.
        let path = format::pack_path(&other.object);
        storage
            .put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        take_ranges(&backend);
        cold.pack_index(&other, need, &mut session).await.unwrap();
        cold.packed_page(&other, &page, &mut session).await.unwrap();
        let ranges = take_ranges(&backend);
        assert!(!ranges.is_empty());
        assert!(ranges.iter().all(|(read, _)| read.ends_with(&path)));
    }
}

#[tokio::test]
async fn a_lookup_of_a_root_reads_only_the_index_of_its_pack() {
    let (backend, _, authority) = open().await;
    let old = put(&authority, "kv/a", "1").await;
    put(&authority, "kv/a", "2").await;
    authority.pack().await.unwrap();
    let pack = authority.pin().await.unwrap().head.metadata.packs[0].clone();
    let time = old.committed_at_ms() + 1;
    take_ranges(&backend);
    let cold = authority.cold();
    cold.issue_at(time, Some(old.revision())).await.unwrap();
    let ranges = std::mem::take(&mut *backend.ranges.lock().unwrap());
    assert_eq!(ranges.len(), 1);
    assert_eq!((ranges[0].1.start, ranges[0].1.end), (0, pack.index_bytes));
}

#[tokio::test]
async fn a_warm_server_reads_a_checkpoint_page_once() {
    let (backend, _, authority) = open().await;
    let mut tokens = Vec::new();
    for value in ["1", "2"] {
        tokens.push(put(&authority, "kv/a", value).await);
        authority.pack().await.unwrap();
    }
    authority.checkpoint().await.unwrap();
    let server = authority.cold();
    let mut checkpoint_reads = Vec::new();
    for token in &tokens {
        take_ranges(&backend);
        assert!(server.get_at(token, "kv/a").await.unwrap().0.is_some());
        let ranges = take_ranges(&backend);
        assert!(ranges.iter().any(|(path, _)| path.contains(PACK_NEEDLE)));
        let pages = ranges.iter().filter(|(p, _)| p.contains(CHECKPOINT_NEEDLE));
        checkpoint_reads.push(pages.count());
    }
    assert_eq!(checkpoint_reads, [1, 0]);
}

#[tokio::test]
async fn a_cached_index_does_not_vouch_for_another_pack_reference() {
    let (_, storage, authority) = open().await;
    let token = authority_with_pack(&authority).await;
    assert!(authority.get_at(&token, "zz").await.is_ok());
    let mut head = authority.pin().await.unwrap().head;
    head.metadata.packs[0].bytes += 1;
    replace_head(&storage, head.encode().unwrap().to_vec()).await;
    authority.forget_head();
    assert!(authority.get_at(&token, "zz").await.is_err(), "warm");
    assert!(authority.cold().get_at(&token, "zz").await.is_err(), "cold");
}

#[tokio::test]
async fn damage_inside_head_or_a_checkpoint_stops_reads_and_writes() {
    let (backend, storage, authority) = open().await;
    let token = put(&authority, "kv/a", "1").await;
    let mut bytes = storage.get_raw(HEAD).await.unwrap().to_vec();
    // The last mention of the key is in its page. The metadata stays valid.
    let at = bytes.windows(4).rposition(|w| w == b"kv/a").unwrap();
    bytes[at + 3] ^= 1;
    let good = storage.get_raw(HEAD).await.unwrap().to_vec();
    replace_head(&storage, bytes).await;
    // A warm reader must catch the changed body even on a page cache hit.
    assert_head_refused(&backend, &authority, "same sequence, changed bytes").await;
    backend.counts.reset();
    let cold = authority.cold();
    assert!(cold.verify_current_root().await.is_err());
    assert!(cold.get_at(&token, "kv/a").await.is_err());
    let mut txn = cold.begin_points().await.unwrap();
    assert!(txn.put("kv/a", vec![2]).await.is_err());
    assert_eq!(backend.counts.snapshot()[4], 0);

    replace_head(&storage, good).await;
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    put(&authority, "kv/a", "2").await;
    authority.pack().await.unwrap();
    let path = storage.list("indexed/checkpoints").await.unwrap()[0].clone();
    let mut bytes = storage.get_raw(path.as_str()).await.unwrap().to_vec();
    let at = bytes.len() - 10;
    bytes[at] ^= 1;
    storage.delete(path.as_str()).await.unwrap();
    storage
        .put_raw(path.as_str(), bytes.into(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    backend.counts.reset();
    assert!(authority.cold().get_at(&token, "kv/a").await.is_err());
    assert!(authority.cold().checkpoint().await.is_err());
    let plan = authority.cold().plan_retention().await;
    assert!(plan.refusal.is_some() && plan.unselected.is_empty());
    storage.delete(path.as_str()).await.unwrap();
    assert!(authority.cold().get_at(&token, "kv/a").await.is_err());
    assert!(authority.cold().checkpoint().await.is_err());
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn a_consolidation_that_fails_keeps_the_selected_packs() {
    let (backend, storage, authority) = open().await;
    let mut tokens = Vec::new();
    for number in 0..3 {
        tokens.push(put(&authority, "kv/a", &number.to_string()).await);
        authority.pack().await.unwrap();
    }
    let packs = async || authority.selected_pack_paths().await.unwrap().1;
    let inputs = packs().await;
    // A competitor wins between the upload and the HEAD write.
    let (reached, release) = backend.arm(PACK_NEEDLE, false);
    let (lost, token) = tokio::join!(authority.consolidate(), async {
        reached.await.unwrap();
        let token = put(&authority, "kv/b", "winner").await;
        release.send(()).unwrap();
        token
    });
    assert!(matches!(lost, Err(Error::Conflict)));
    assert_eq!(packs().await, inputs);
    assert_eq!(read(&authority, &token, "kv/b").await.unwrap(), b"winner");
    // A HEAD write that never arrived changes nothing either.
    backend.lose(HEAD_NEEDLE, false);
    assert!(matches!(
        authority.consolidate().await,
        Err(Error::Ambiguous)
    ));
    assert_eq!(packs().await, inputs);
    // A damaged input stops it before any write.
    let good = storage.get_raw(&inputs[1]).await.unwrap();
    let mut bad = good.to_vec();
    let at = bad.len() - 10;
    bad[at] ^= 1;
    for (bytes, works) in [(bad.into(), false), (good, true)] {
        storage.delete(&inputs[1]).await.unwrap();
        storage
            .put_raw(&inputs[1], bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        // Lost replies of both writes are recovered.
        if works {
            backend.lose(PACK_NEEDLE, true);
            backend.lose(HEAD_NEEDLE, true);
        }
        backend.counts.reset();
        let result = authority.consolidate().await;
        assert_eq!(result.is_ok(), works);
        assert_eq!(backend.counts.snapshot()[4], if works { 2 } else { 0 });
    }
    let joined = packs().await;
    assert_eq!(joined.len(), 2);
    // Old revisions are read from the new pack, without the replaced ones.
    take_ranges(&backend);
    for (number, token) in tokens.iter().enumerate() {
        let value = read(&authority, token, "kv/a").await.unwrap();
        assert_eq!(value, number.to_string().into_bytes());
    }
    let used = take_ranges(&backend);
    assert!(used.iter().any(|(path, _)| path.ends_with(&joined[0])));
    for old in &inputs[..2] {
        assert!(used.iter().all(|(path, _)| !path.ends_with(old)));
    }
}

#[tokio::test]
async fn consolidation_stops_at_the_most_revisions_of_one_pack() {
    let (backend, _, authority) = open().await;
    for _ in 0..10 {
        for _ in 0..8 {
            put(&authority, "kv/a", "x").await;
        }
        authority.pack_with_checkpoint().await.unwrap();
    }
    let error = loop {
        backend.counts.reset();
        if let Err(error) = authority.consolidate().await {
            break error;
        }
    };
    assert!(matches!(error, Error::Backpressure(_)));
    assert_eq!(backend.counts.snapshot()[4], 0);
    let packs = authority.pin().await.unwrap().head.metadata.packs;
    assert!(packs.len() >= 2);
    assert!(packs.iter().all(|pack| pack.last - pack.first < 64));
    assert!(packs.windows(2).all(|p| p[1].last - p[0].first >= 64));
}

#[tokio::test]
async fn combined_maintenance_changes_both_places_or_none() {
    let (backend, _, authority) = open().await;
    let first = put(&authority, "kv/a", "first").await;
    for _ in 0..15 {
        authority.pack().await.unwrap();
        put(&authority, "kv/a", "next").await;
    }
    let (reached, release) = backend.arm(PACK_NEEDLE, false);
    let (lost, ()) = tokio::join!(authority.pack_with_checkpoint(), async {
        reached.await.unwrap();
        put(&authority, "kv/b", "winner").await;
        release.send(()).unwrap();
    });
    assert!(matches!(lost, Err(Error::Conflict)));
    let head = authority.pin().await.unwrap().head.metadata;
    assert_eq!((head.packs.len(), head.recent.len()), (15, 2));
    assert!(head.checkpoint.is_none());
    // Lost replies of both uploads cost one read-back each.
    backend.lose(CHECKPOINT_NEEDLE, true);
    backend.lose(PACK_NEEDLE, true);
    let reads = {
        let work = authority.pack_with_checkpoint().await.unwrap();
        assert_eq!(work.put_attempts, 3);
        work.range_reads
    };
    assert_eq!(reads, 2);
    let head = authority.pin().await.unwrap().head.metadata;
    assert_eq!((head.packs.len(), head.recent.len()), (1, 0));
    assert_eq!(head.checkpoint.unwrap().count, 15);
    assert_eq!(read(&authority, &first, "kv/a").await.unwrap(), b"first");
}

#[tokio::test]
async fn a_maintenance_successor_loses_to_an_independent_write() {
    let (backend, storage, authority) = open().await;
    put(&authority, "kv/a", "1").await;
    let (_, successor) = authority.pack_with_checkpoint_successor().await.unwrap();
    let mut txn = authority.begin_successor(successor.unwrap()).unwrap();
    txn.put("kv/a", vec![2]).await.unwrap();
    let token = put(&Authority::new(storage, FIXTURE_ALLOCATION), "kv/a", "3").await;
    assert!(matches!(txn.publish().await, Err(Error::Conflict)));
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), b"3");
    // Without a version in the reply there is nothing to continue from.
    backend.omit_head_version.store(true, Ordering::SeqCst);
    let (work, successor) = authority.pack_with_checkpoint_successor().await.unwrap();
    assert_eq!(work.put_attempts, 2);
    assert!(successor.is_none());
}

#[tokio::test]
async fn a_cancelled_writer_leaves_one_object_that_becomes_unselected() {
    let (backend, storage, authority) = open().await;
    let token = put(&authority, "kv/a", "1").await;
    let before = storage.get_raw(HEAD).await.unwrap();
    let (reached, _hold) = backend.arm(PACK_NEEDLE, false);
    tokio::select! {
        _ = authority.pack() => panic!("the upload is held"),
        reached = reached => reached.unwrap(),
    }
    assert_eq!(storage.get_raw(HEAD).await.unwrap(), before);
    let plan = authority.plan_retention().await;
    assert_eq!((plan.unselected.len(), plan.pending.len()), (0, 1));
    put(&authority, "kv/a", "2").await;
    assert_eq!(authority.plan_retention().await.unselected, plan.pending);
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), b"1");
}

#[tokio::test]
async fn a_report_never_names_the_object_of_a_running_attempt() {
    let (backend, storage, authority) = open().await;
    let empty = Authority::new(backend.storage("missing"), FIXTURE_ALLOCATION);
    let plan = empty.plan_retention().await;
    assert_eq!(plan.refusal, Some(Refusal::HeadUnreadable));
    put(&authority, "kv/a", "1").await;
    let (reached, release) = backend.arm(PACK_NEEDLE, false);
    let (packed, ()) = tokio::join!(authority.pack(), async {
        reached.await.unwrap();
        // The object exists and the HEAD write is still to come.
        let plan = authority.plan_retention().await;
        assert_eq!((plan.unselected.len(), plan.pending.len()), (0, 1));
        release.send(()).unwrap();
    });
    packed.unwrap();
    let plan = authority.plan_retention().await;
    assert!(plan.unselected.is_empty() && plan.pending.is_empty());

    let refused = async || {
        backend.counts.reset();
        let plan = authority.plan_retention().await;
        assert_eq!(plan.refusal, Some(Refusal::InventoryIncomplete));
        assert!(plan.unselected.is_empty() && plan.pending.is_empty());
        assert_eq!(backend.counts.snapshot()[4], 0);
    };
    backend.fail_list.store(true, Ordering::SeqCst);
    refused().await;
    backend.fail_list.store(false, Ordering::SeqCst);
    backend.stuck_list.store(true, Ordering::SeqCst);
    refused().await;
    backend.stuck_list.store(false, Ordering::SeqCst);
    // A selected checkpoint that cannot be read hides what it selects.
    authority.checkpoint().await.unwrap();
    let path = storage.list("indexed/checkpoints").await.unwrap()[0].clone();
    storage.delete(path.as_str()).await.unwrap();
    let plan = authority.cold().plan_retention().await;
    assert_eq!(plan.refusal, Some(Refusal::InventoryIncomplete));
}

#[tokio::test]
async fn a_frozen_revision_must_be_a_member_of_its_history() {
    let (backend, _, authority) = open().await;
    let original = authority.capture_current().await.unwrap().token().clone();
    put(&authority, "kv/a", "new").await;
    backend.counts.reset();
    let captured = authority.capture_at(&original).await.unwrap();
    assert_eq!(captured.work().head_reads, 1);
    assert_eq!(backend.counts.snapshot()[4], 0);
    let mut forged = original.clone();
    forged.root.commit_id = "0".repeat(64);
    assert!(authority.capture_at(&forged).await.is_err());
    let mut frozen = authority
        .decode_capture_at(captured.encoded(), Some(&forged))
        .unwrap();
    assert!(frozen.get_many(&["kv/a"]).await.is_err());
    assert!(frozen.dependency_paths().await.is_err());
}

#[tokio::test]
async fn a_failed_or_cancelled_inventory_step_makes_no_progress() {
    let (backend, storage, _) = open().await;
    let rows = (0..2_000)
        .map(|at| (format!("kv/{at:05}"), vec![1; 100]))
        .collect();
    authority_with_rows(&storage, rows).await;
    let authority = Authority::new(storage, FIXTURE_ALLOCATION);
    let captured = authority.capture_current().await.unwrap();
    let run = async |mut inventory: DependencyInventory| {
        let mut steps = 0;
        while inventory.paths().is_none() {
            inventory.advance(|| async { Ok(()) }).await.unwrap();
            steps += 1;
        }
        (steps, inventory.paths().unwrap())
    };
    let expected = run(captured.inventory()).await;
    assert!(expected.0 > 1);

    let mut inventory = captured.inventory();
    let refuse = || async { Err(invalid("owner deadline expired")) };
    assert!(inventory.advance(refuse).await.is_err());
    tokio::select! {
        biased;
        _ = inventory.advance(std::future::pending::<Result<()>>) => panic!("not admitted"),
        () = tokio::task::yield_now() => {}
    }
    let gate = backend.gate.lock().await;
    tokio::select! {
        biased;
        _ = inventory.advance(|| async { Ok(()) }) => panic!("storage is blocked"),
        () = tokio::task::yield_now() => {}
    }
    drop(gate);
    assert_eq!(run(inventory).await, expected);
}

/// Commits `count` packs of one revision each and checkpoints every eighth.
async fn packs_in_checkpoint(authority: &Authority, count: usize) {
    for number in 1..=count {
        put(authority, "kv/a", &number.to_string()).await;
        authority.pack().await.unwrap();
        if number % 8 == 0 && number < count {
            authority.checkpoint().await.unwrap();
        }
    }
}

#[tokio::test]
async fn an_unclear_first_head_is_never_reported_as_a_storage_error() {
    for lands in [true, false] {
        let backend = Arc::new(Backend::default());
        let authority = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
        backend.lose(HEAD_NEEDLE, lands);
        let first = authority.initialize_empty().await;
        assert!(matches!(first, Err(Error::Ambiguous)));
        let again = authority.initialize_empty().await;
        assert_eq!(matches!(again, Err(Error::Conflict)), lands);
        assert_eq!(again.is_ok(), !lands);
    }
}

#[tokio::test]
async fn a_maintenance_outcome_that_cannot_be_proved_is_ambiguous() {
    for readable in [true, false] {
        let (backend, storage, authority) = open().await;
        for value in ["1", "2"] {
            put(&authority, "kv/a", value).await;
            authority.pack().await.unwrap();
        }
        // The consolidation lands, and its pack moves before the reply is missed.
        let (reached, release) = backend.arm(HEAD_NEEDLE, true);
        let (result, ()) = tokio::join!(authority.consolidate(), async {
            reached.await.unwrap();
            Authority::new(storage.clone(), FIXTURE_ALLOCATION)
                .checkpoint()
                .await
                .unwrap();
            if !readable {
                let objects = storage.list("indexed/checkpoints").await.unwrap();
                storage.delete(objects[0].as_str()).await.unwrap();
            }
            release.send(()).unwrap();
        });
        match result {
            Ok(_) => assert!(readable),
            Err(error) => assert!(!readable && matches!(error, Error::Ambiguous), "{error}"),
        }
    }
}

#[tokio::test]
async fn a_lost_checkpoint_is_found_below_a_new_root() {
    // A full page keeps its place. One that was not full is written again.
    for (packs, found) in [(128, true), (120, false)] {
        let (backend, storage, authority) = open().await;
        packs_in_checkpoint(&authority, packs).await;
        let (reached, release) = backend.arm(HEAD_NEEDLE, true);
        let (result, ()) = tokio::join!(authority.checkpoint(), async {
            reached.await.unwrap();
            let other = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
            put(&other, "kv/a", "later").await;
            other.pack().await.unwrap();
            other.checkpoint().await.unwrap();
            release.send(()).unwrap();
        });
        assert_eq!(result.is_ok(), found, "{result:?}");
        assert!(found || matches!(result, Err(Error::Ambiguous)));
        let checkpoint = authority.pin().await.unwrap().head.metadata.checkpoint;
        let checkpoint = checkpoint.unwrap();
        assert_eq!(checkpoint.count, packs as u64 + 1);
        assert_eq!(checkpoint.level, u8::from(found));
    }
}

#[tokio::test]
async fn combined_maintenance_is_proved_after_an_independent_commit() {
    let (backend, storage, authority) = open().await;
    for _ in 0..15 {
        put(&authority, "kv/a", "x").await;
        authority.pack().await.unwrap();
    }
    put(&authority, "kv/a", "last").await;
    let (reached, release) = backend.arm(HEAD_NEEDLE, true);
    let (result, token) = tokio::join!(authority.pack_with_checkpoint_successor(), async {
        reached.await.unwrap();
        let token = put(
            &Authority::new(storage.clone(), FIXTURE_ALLOCATION),
            "kv/b",
            "other",
        )
        .await;
        release.send(()).unwrap();
        token
    });
    let (work, successor) = result.unwrap();
    assert_eq!(work.put_attempts, 3);
    assert!(successor.is_none());
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), b"last");
}

#[tokio::test]
async fn a_checkpoint_loses_to_an_independent_write() {
    let (backend, storage, authority) = open().await;
    let token = authority_with_pack(&authority).await;
    let (reached, release) = backend.arm(CHECKPOINT_NEEDLE, false);
    let (lost, ()) = tokio::join!(authority.checkpoint(), async {
        reached.await.unwrap();
        put(
            &Authority::new(storage.clone(), FIXTURE_ALLOCATION),
            "kv/a",
            "winner",
        )
        .await;
        release.send(()).unwrap();
    });
    assert!(matches!(lost, Err(Error::Conflict)));
    let head = authority.pin().await.unwrap().head.metadata;
    assert!(head.checkpoint.is_none() && head.packs.len() == 1);
    authority.checkpoint().await.unwrap();
    assert_eq!(read(&authority, &token, "zz").await.unwrap(), [9]);
}

#[tokio::test]
async fn maintenance_continuations_are_bound_and_absent_after_a_no_op() {
    let (backend, storage, authority) = open().await;
    let (_, successor) = authority.pack_with_checkpoint_successor().await.unwrap();
    let other = Authority::new(storage, FIXTURE_ALLOCATION);
    assert!(other.begin_successor(successor.unwrap()).is_err());
    backend.counts.reset();
    let (work, successor) = authority.pack_with_checkpoint_successor().await.unwrap();
    assert!(successor.is_none());
    assert_eq!((work.head_reads, work.put_attempts), (1, 0));
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn an_invalid_candidate_is_refused_before_any_upload() {
    let (backend, storage, authority) = open().await;
    for _ in 0..15 {
        put(&authority, "kv/a", "x").await;
        authority.pack().await.unwrap();
    }
    let token = put(&authority, "kv/a", "x").await;
    let mut head = authority.pin().await.unwrap().head;
    head.metadata.write.sequence = u64::MAX;
    head.metadata.restore_generation = u64::MAX;
    replace_head(&storage, head.encode().unwrap().to_vec()).await;
    backend.counts.reset();
    let refused = authority.pack_with_checkpoint().await;
    assert!(matches!(refused, Err(Error::Invalid(_))));
    assert!(authority.consolidate().await.is_err());
    let restore = authority.begin_restore(&token).await;
    assert!(matches!(restore, Err(Error::Invalid(_))));
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn a_damaged_inline_page_never_gets_into_a_pack() {
    let (backend, storage, authority) = open().await;
    put(&authority, "zz", "record").await;
    let mut bytes = storage.get_raw(HEAD).await.unwrap().to_vec();
    let at = bytes.windows(4).rposition(|w| w == b"\"zz\"").unwrap();
    bytes[at + 1] = b'y';
    replace_head(&storage, bytes).await;
    let cold = authority.cold();
    // These commands touch only the catalog tree and are too large for HEAD.
    let mut txn = cold.begin_points().await.unwrap();
    for command in 0..8 {
        for number in 0..16 {
            let key = format!("kv/{command}{number:02}{}", "k".repeat(634));
            txn.put(&key, vec![1; MAX_VALUE]).await.unwrap();
        }
        if command < 7 {
            txn.next_command().unwrap();
        }
    }
    backend.counts.reset();
    assert!(matches!(txn.publish().await, Err(Error::Invalid(_))));
    assert!(matches!(cold.pack().await, Err(Error::Invalid(_))));
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn wrong_bounds_of_a_root_page_are_not_taken_for_an_absent_key() {
    let (_, storage, authority) = open().await;
    put(&authority, "zz", "record").await;
    let mut head = authority.pin().await.unwrap().head;
    let mut wrong = head.metadata.current.clone();
    wrong.records.first = "zy".into();
    wrong.records.last = "zy".into();
    head.metadata.current = wrong.clone();
    *head.metadata.recent.last_mut().unwrap() = wrong;
    replace_head(&storage, head.encode().unwrap().to_vec()).await;
    let cold = authority.cold();
    let token = cold.token(head.metadata.current);
    assert!(cold.get_at(&token, "zz").await.is_err());
    assert!(cold.scan_at(&token, "zz", "zzz", 8).await.is_err());
    let mut txn = cold.begin_points().await.unwrap();
    assert!(txn.assert_absent("zz").await.is_err());
}

#[tokio::test]
async fn consolidation_passes_over_a_pair_with_too_many_pages() {
    let (_, storage, _) = open().await;
    let rows = (0..29_000)
        .map(|at| (format!("kv/{at:05}"), vec![1]))
        .collect();
    let token = authority_with_rows(&storage, rows).await;
    let authority = Authority::new(storage, FIXTURE_ALLOCATION);
    for value in ["1", "2"] {
        put(&authority, "zz", value).await;
        authority.pack().await.unwrap();
    }
    let before = authority.pin().await.unwrap().head.metadata.packs;
    let (first, second) = (&before[0], &before[1]);
    assert!(first.bytes + second.bytes < format::MAX_PACK as u64);
    let work = authority.cold().consolidate().await.unwrap();
    assert!(work.range_reads <= CHOICE_BUDGET.reads + INPUT_BUDGET.reads);
    let after = authority.pin().await.unwrap().head.metadata.packs;
    assert_eq!(after.len(), before.len() - 1);
    assert_eq!(after[..2], before[..2]);
    let value = read(&authority, &token, "kv/20000").await;
    assert_eq!(value.unwrap(), [1]);
}

#[tokio::test]
async fn consolidation_joins_packs_that_only_fit_because_they_share_pages() {
    let (_, storage, authority) = open().await;
    let scope = authority.scope();
    // Together 3.2 MB, in both packs.
    let shared: Pages = (0..100)
        .map(|at| Bytes::from(vec![at; 32_768]))
        .map(|page| (format::digest(scope, "page", &page), page))
        .collect();
    let mut tokens = Vec::new();
    for value in ["1", "2"] {
        tokens.push(put(&authority, "kv/a", value).await);
        authority.pack().await.unwrap();
    }
    let mut head = authority.pin().await.unwrap().head;
    for pack in &mut head.metadata.packs {
        let bytes = storage
            .get_raw(&format::pack_path(&pack.object))
            .await
            .unwrap();
        let (index, mut pages) = format::decode_pack(scope, pack, &bytes).unwrap();
        pages.extend(shared.clone());
        let covered = (pack.first, pack.last);
        let (larger, _, bytes) =
            format::encode_pack(scope, &new_id(), index.base, covered, index.roots, &pages)
                .unwrap();
        storage
            .put_raw(
                &format::pack_path(&larger.object),
                bytes,
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        *pack = larger;
    }
    let sum: u64 = head.metadata.packs.iter().map(|pack| pack.bytes).sum();
    assert!(sum > format::MAX_PACK as u64);
    replace_head(&storage, head.encode().unwrap().to_vec()).await;
    authority.forget_head();
    let work = authority.cold().consolidate().await.unwrap();
    assert_eq!(work.range_reads, 4, "two indexes and then two packs");
    let packs = authority.pin().await.unwrap().head.metadata.packs;
    assert_eq!(packs.len(), 1);
    assert!(packs[0].bytes < format::MAX_PACK as u64);
    for (token, value) in tokens.iter().zip(["1", "2"]) {
        let found = read(&authority, token, "kv/a").await.unwrap();
        assert_eq!(found, value.as_bytes());
    }
}

#[tokio::test]
async fn each_command_of_a_revision_has_its_own_read_budget() {
    let (_, storage, _) = open().await;
    let rows = (0..2_000)
        .map(|at| (format!("kv/{at:05}"), vec![1; 100]))
        .collect();
    authority_with_rows(&storage, rows).await;
    let mut txn = Authority::new(storage, FIXTURE_ALLOCATION)
        .begin_points()
        .await
        .unwrap();
    let left = |txn: &PointTxn| (txn.session.budget.reads, txn.session.budget.bytes);
    let full = (POINT_BUDGET.reads, POINT_BUDGET.bytes);
    txn.put("kv/00001", vec![2]).await.unwrap();
    assert!(left(&txn) < full);
    txn.next_command().unwrap();
    assert_eq!(left(&txn), full);
    txn.put("kv/01000", vec![2]).await.unwrap();
    txn.exclude_command();
    assert_eq!(left(&txn), full);
    let reads = txn.work().range_reads;
    assert!(reads > 0, "the work of both commands is still reported");
}

#[tokio::test]
async fn a_reader_admitted_before_maintenance_still_reads_its_revision() {
    let (_, _, authority) = open().await;
    put(&authority, "kv/a", "0").await;
    authority.pack().await.unwrap();
    let token = put(&authority, "kv/a", "1").await;
    authority.pack().await.unwrap();
    let mut reader = authority.cold().capture_current().await.unwrap();
    let mut writer = authority.cold().begin_points().await.unwrap();
    authority.consolidate().await.unwrap();
    put(&authority, "kv/a", "2").await;
    authority.checkpoint().await.unwrap();
    authority.pack().await.unwrap();
    assert_eq!(reader.token(), &token);
    let one = Some(b"1".to_vec());
    assert_eq!(reader.get_many(&["kv/a"]).await.unwrap(), [one]);
    assert_eq!(writer.get("kv/a").await.unwrap().unwrap().0, b"1");
    writer.put("kv/a", b"stale".to_vec()).await.unwrap();
    assert!(matches!(writer.publish().await, Err(Error::Conflict)));
}

#[tokio::test]
async fn a_read_token_ends_exactly_at_its_expiry() {
    let (_, _, authority) = open().await;
    let first = put(&authority, "kv/a", "1").await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![2]).await.unwrap();
    let time = first.committed_at_ms() + 1_000;
    txn.publish_tracked_at(time).await.0.unwrap();
    let end = time + i64::try_from(RETENTION_MS).unwrap();
    let older = Some(first.revision());
    let (client, _) = authority.issue_at(end - 1, older).await.unwrap();
    assert!(matches!(
        authority.issue_at(end, older).await,
        Err(Error::Expired)
    ));
    let open = async |now| authority.open_with(&client, move || Ok(now)).await;
    let (token, claims, _) = open(end - 1).await.unwrap();
    assert_eq!((token, claims.expires_at_ms()), (first, end));
    assert!(matches!(open(end).await, Err(Error::Expired)));
}

#[tokio::test]
async fn duplicates_and_the_longest_keys_of_a_batch_cost_nothing_extra() {
    let (backend, storage, _) = open().await;
    let key = |at: usize| format!("kv/{at:05}{}", "k".repeat(632));
    let rows = (0..600).map(|at| (key(at), vec![at as u8; 64])).collect();
    let token = authority_with_rows(&storage, rows).await;
    let authority = Authority::new(storage, FIXTURE_ALLOCATION);
    put(&authority, "kv/other", "later").await;
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    let keys: Vec<_> = (0..32).map(|at| key(at * 18)).collect();
    assert!(keys.iter().all(|key| key.len() == 640));
    let mut costs = Vec::new();
    // 16 different keys, then the same ones twice, then 32 different ones.
    for order in [
        (0..16).collect(),
        (0..32).map(|at| at % 16).collect(),
        (0..32).collect::<Vec<usize>>(),
    ] {
        let batch: Vec<_> = order.iter().map(|at| keys[*at].as_str()).collect();
        backend.counts.reset();
        let (values, work) = authority.cold().get_many_at(&token, &batch).await.unwrap();
        for (at, value) in order.iter().zip(values) {
            assert_eq!(value.unwrap(), vec![(at * 18) as u8; 64]);
        }
        let counts = backend.counts.snapshot();
        assert_eq!((counts[0], counts[4]), (1, 0), "one HEAD, no write");
        assert_eq!((counts[1], counts[5]), (work.range_reads, work.bytes_read));
        costs.push(counts);
    }
    assert_eq!(costs[0], costs[1]);
}

#[tokio::test]
async fn the_bytes_of_head_add_up_without_storage_or_cache_work() {
    let (backend, storage, authority) = open().await;
    for number in 0..3 {
        put(&authority, "kv/a", &number.to_string()).await;
        put(&authority, "receipt/a", &number.to_string()).await;
    }
    let head = storage.get_raw(HEAD).await.unwrap();
    let cache = serde_json::to_string(&authority.cache_stats().unwrap()).unwrap();
    backend.counts.reset();
    let pages = authority.inline_pages_fixture(&head).unwrap();
    let metadata = u32::from_be_bytes(head[12..16].try_into().unwrap()) as usize;
    let held: usize = pages.values().map(Bytes::len).sum();
    assert_eq!(16 + metadata + held, head.len());
    // The directory in the metadata lists each held page with its length.
    let fields: serde_json::Value = serde_json::from_slice(&head[16..16 + metadata]).unwrap();
    let directory: BTreeMap<String, usize> =
        serde_json::from_value(fields["pages"].clone()).unwrap();
    let lengths = pages
        .iter()
        .map(|(digest, page)| (digest.clone(), page.len()));
    assert_eq!(directory, lengths.collect());
    // The current revision is one leaf in each tree. The rest is older history.
    let root = Head::decode(authority.scope(), &head)
        .unwrap()
        .metadata
        .current;
    let current: u64 = root.trees().iter().map(|tree| tree.bytes).sum();
    assert!(
        root.trees()
            .iter()
            .all(|t| pages[&t.digest].len() as u64 == t.bytes)
    );
    assert!((current as usize) < held);
    assert_eq!(backend.counts.snapshot(), [0; 7]);
    let after = serde_json::to_string(&authority.cache_stats().unwrap()).unwrap();
    assert_eq!(after, cache);
    // A value is stored in base64, so 3 bytes of it take 4 bytes of a page.
    let mut sizes = Vec::new();
    for length in [300, 600] {
        put(&authority, "kv/a", &"v".repeat(length)).await;
        let head = authority.pin().await.unwrap().head;
        sizes.push(head.metadata.current.catalog.bytes);
    }
    assert_eq!(sizes[1] - sizes[0], 400);
}

/// Requests, bytes and hashing of one create by catalog size: with a warm cache, on
/// a new server, and on a new server after the recent revisions were packed.
#[tokio::test]
async fn create_work_is_bounded_by_catalog_size_and_after_a_restart() {
    let mut report = Vec::new();
    for schemas in [100, 1_000, 10_000, 100_000] {
        let backend = Arc::new(Backend::default());
        // A server that shares nothing with an earlier one except the bucket.
        let restart = || Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
        restart().initialize_fixture("main", schemas).await.unwrap();
        let cold = restart();
        let mut rows = Vec::new();
        for (server, name) in [(&cold, "first"), (&cold, "warm")] {
            rows.push((
                name,
                server.create_schema("main", name, name).await.unwrap().work,
            ));
        }
        cold.pack().await.unwrap();
        rows.push((
            "after-pack",
            cold.create_schema("main", "third", "third")
                .await
                .unwrap()
                .work,
        ));
        cold.pack().await.unwrap();
        drop(cold);
        let restarted = restart();
        rows.push((
            "restarted",
            restarted
                .create_schema("main", "fourth", "fourth")
                .await
                .unwrap()
                .work,
        ));
        for (name, work) in rows {
            report.push((schemas, name, work));
        }
    }
    if let Ok(path) = std::env::var("ARCO_CREATE_WORK_REPORT") {
        let rows: Vec<_> = report
            .iter()
            .map(|(schemas, name, work)| {
                serde_json::json!({"schemas": schemas, "create": name, "work": work})
            })
            .collect();
        std::fs::write(path, serde_json::to_string(&rows).unwrap()).unwrap();
    }
    for (schemas, name, work) in &report {
        let (reads, bytes, hashed) = CREATE_LIMITS[usize::from(*schemas == 100_000)];
        let cold = matches!(*name, "first" | "restarted");
        let reads = if cold { reads } else { 0 };
        assert_eq!((work.head_reads, work.put_attempts), (1, 1), "{name}");
        assert!(work.range_reads <= reads, "{schemas} {name}: {work:?}");
        assert!(work.bytes_read <= bytes, "{schemas} {name}: {work:?}");
        assert!(work.bytes_hashed <= hashed, "{schemas} {name}: {work:?}");
    }
}

#[tokio::test]
async fn one_operation_reads_a_limited_number_of_bytes_as_whole_packs() {
    const PACKS: usize = 24;
    let (backend, storage, _) = open().await;
    let key = |pack: usize, at: usize| format!("kv/{:05}", pack * 80 + at);
    let rows = (0..PACKS * 80).map(|at| (key(0, at), vec![1])).collect();
    authority_with_rows(&storage, rows).await;
    let authority = Authority::new(storage, FIXTURE_ALLOCATION);
    let mut token = None;
    for pack in 0..PACKS {
        let mut txn = authority.begin_points().await.unwrap();
        for command in 0..5 {
            for at in 0..16 {
                let key = key(pack, command * 16 + at);
                txn.put(&key, vec![2; MAX_VALUE]).await.unwrap();
            }
            if command < 4 {
                txn.next_command().unwrap();
            }
        }
        token = Some(txn.publish().await.unwrap().0);
        authority.pack_with_checkpoint().await.unwrap();
    }
    take_ranges(&backend);
    let keys: Vec<_> = (0..PACKS).map(|pack| key(pack, 40)).collect();
    let keys: Vec<_> = keys.iter().map(String::as_str).collect();
    let cold = authority.cold();
    let (values, _) = cold.get_many_at(&token.unwrap(), &keys).await.unwrap();
    assert!(
        values
            .iter()
            .flatten()
            .all(|value| value.len() == MAX_VALUE)
    );
    assert_eq!(values.iter().flatten().count(), PACKS);
    let ranges = std::mem::take(&mut *backend.ranges.lock().unwrap());
    let (mut whole, mut small) = (0, 0);
    for (path, range) in &ranges {
        let size = backend.inner.head(path).await.unwrap().unwrap().size;
        if path.contains(PACK_NEEDLE) && range.start == 0 {
            small += u64::from(size <= format::SMALL_PACK);
            whole += if range.end == size { size } else { 0 };
        }
    }
    assert!(
        small * 200_000 > format::MAX_WHOLE_BYTES,
        "{small} small packs"
    );
    assert!(whole <= format::MAX_WHOLE_BYTES);
    assert!(
        whole + format::SMALL_PACK > format::MAX_WHOLE_BYTES,
        "{whole}"
    );
}

fn position(sequence: u64, event_id: &str) -> Permissions {
    Permissions {
        sequence,
        event_id: event_id.into(),
    }
}

async fn publish_position(authority: &Authority, position: Permissions) -> Result<()> {
    let txn = authority.begin_points().await.unwrap();
    txn.publish_permissions(position).await.0
}

#[tokio::test]
async fn the_base_includes_permissions_and_maintenance_even_at_one_revision() {
    let (_, _, authority) = open().await;
    let mut staged = authority.begin_points().await.unwrap();
    staged.put("kv/a", vec![1]).await.unwrap();
    let pinned = authority.cold().begin_points().await.unwrap();
    assert!(staged.same_base(&pinned));
    let (current, work) = staged.base_is_current().await.unwrap();
    assert!(current);
    assert_eq!(
        (work.head_reads, work.range_reads, work.put_attempts),
        (1, 0, 0)
    );

    publish_position(&authority, position(1, "a"))
        .await
        .unwrap();
    let next = authority.begin_points().await.unwrap();
    assert_eq!(staged.base_token(), next.base_token());
    assert!(!staged.same_base(&next));
    assert!(!staged.base_is_current().await.unwrap().0);
    authority.pack().await.unwrap();
    let packed = authority.begin_points().await.unwrap();
    assert_eq!(next.base_token(), packed.base_token());
    assert_eq!(next.permissions(), packed.permissions());
    assert!(!next.same_base(&packed));
    assert!(!next.base_is_current().await.unwrap().0);
}

#[tokio::test]
async fn a_matching_revision_does_not_prove_the_binding_or_storage_version() {
    let (_, storage, authority) = open().await;
    let txn = authority.begin_points().await.unwrap();
    let bytes = head_bytes(&storage).await;
    let other = Arc::new(Backend::default()).storage("workspace");
    other
        .put_raw(HEAD, bytes.clone().into(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let copied = Authority::new(other, FIXTURE_ALLOCATION)
        .begin_points()
        .await
        .unwrap();
    assert_eq!(txn.session.version, copied.session.version);
    assert_eq!(txn.session.head, copied.session.head);
    assert!(!txn.same_base(&copied));
    replace_head(&storage, bytes).await;
    let replaced = authority.begin_points().await.unwrap();
    assert_eq!(txn.session.head, replaced.session.head);
    assert_ne!(txn.session.version, replaced.session.version);
    assert!(!txn.same_base(&replaced));
    assert!(!txn.base_is_current().await.unwrap().0);
}

#[tokio::test]
async fn a_witnessed_head_defers_only_packed_tree_reads() {
    let (backend, storage, authority) = open().await;
    let inline = authority
        .witnessed_head_with_root_location(MAX_HEAD)
        .await
        .unwrap();
    assert!(inline.root_inline);
    authority.pack().await.unwrap();
    put(&authority, "kv/a", "new").await;
    // The catalog is inline. The records root still belongs to the pack.
    backend.counts.reset();
    backend.fail_range.store(true, Ordering::SeqCst);
    let mixed = authority
        .witnessed_head_with_root_location(MAX_HEAD)
        .await
        .unwrap();
    assert!(!mixed.root_inline);
    assert_eq!(backend.counts.snapshot()[..2], [1, 0]);
    assert!(authority.verified_head_snapshot(MAX_HEAD).await.is_err());
    let mut bytes = mixed.bytes.to_vec();
    let at = bytes.windows(4).rposition(|w| w == b"kv/a").unwrap();
    bytes[at + 3] ^= 1;
    replace_head(&storage, bytes).await;
    backend.counts.reset();
    assert!(
        authority
            .cold()
            .witnessed_head_with_root_location(MAX_HEAD)
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[..2], [1, 0]);
    replace_head(&storage, inline.bytes.to_vec()).await;
    assert!(
        authority
            .witnessed_head_with_root_location(MAX_HEAD)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn an_inline_copy_cannot_replace_a_packed_root_with_the_same_digest() {
    let (backend, _, authority) = open().await;
    put(&authority, "kv/a", "one").await;
    authority.pack().await.unwrap();
    let mut remove = authority.begin_points().await.unwrap();
    remove.remove("kv/a").await.unwrap();
    let token = remove.publish().await.unwrap().0;
    let [catalog, records] = token.tree_digests();
    assert_eq!(catalog, records);
    backend.fail_range.store(true, Ordering::SeqCst);
    let checked = authority
        .witnessed_head_with_root_location(MAX_HEAD)
        .await
        .unwrap();
    assert!(!checked.root_inline);
    let mut txn = authority.begin_points().await.unwrap();
    assert!(txn.verify_pinned_roots().await.is_err());
    assert_eq!(txn.work().range_reads, 1);
    assert!(authority.verified_head_snapshot(MAX_HEAD).await.is_err());
}

#[tokio::test]
async fn pinned_root_checks_use_the_bound_reader_and_charge_each_physical_check() {
    let (backend, storage, authority) = open().await;
    put(&authority, "kv/a", "one").await;
    authority.pack().await.unwrap();
    let mirror = Arc::new(Backend::default());
    let reads = mirror.storage("workspace");
    let (_, packs) = authority.selected_pack_paths().await.unwrap();
    for path in packs {
        let bytes = storage.get_raw(&path).await.unwrap();
        reads
            .put_raw(&path, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    backend.fail_range.store(true, Ordering::SeqCst);
    backend.counts.reset();
    let mut txn = authority
        .begin_points_with_immutable_reads(ScopedAuthorityStore::new(reads.into()))
        .await
        .unwrap();
    txn.verify_pinned_roots().await.unwrap();
    assert_eq!(txn.get("kv/a").await.unwrap().unwrap().0, b"one");
    assert_eq!((txn.work().head_reads, txn.work().range_reads), (1, 1));
    assert_eq!(mirror.counts.snapshot()[..2], [0, 1]);
    let (same, work) = txn.base_is_current().await.unwrap();
    assert!(same);
    assert_eq!((work.head_reads, work.range_reads), (1, 1));
    assert_eq!(backend.counts.snapshot()[..2], [2, 0]);
    assert_eq!(mirror.counts.snapshot()[..2], [0, 2]);
    // A previous successful check or a hot page cannot cover a missing pack.
    mirror.fail_range.store(true, Ordering::SeqCst);
    assert!(txn.verify_pinned_roots().await.is_err());
    assert_eq!(txn.work().range_reads, 2);
    assert!(txn.base_is_current().await.is_err());
    assert_eq!(mirror.counts.snapshot()[..2], [0, 4]);
}

#[tokio::test]
async fn a_failed_root_check_is_not_a_base_match_or_a_conflict() {
    let (backend, _, authority) = open().await;
    put(&authority, "kv/a", "value").await;
    authority.pack().await.unwrap();
    let pinned = authority.cold().begin_points().await.unwrap();
    backend.fail_range.store(true, Ordering::SeqCst);
    assert!(pinned.base_is_current().await.is_err());
    backend.fail_range.store(false, Ordering::SeqCst);
    let (current, work) = pinned.base_is_current().await.unwrap();
    assert!(current);
    assert!(work.range_reads > 0);
}

#[tokio::test]
async fn a_position_changes_head_and_no_revision() {
    let (backend, _, authority) = open().await;
    assert!(
        authority
            .begin_points()
            .await
            .unwrap()
            .permissions()
            .is_none()
    );
    let token = put(&authority, "kv/a", "one").await;
    backend.counts.reset();
    let mut pending = authority.begin_points().await.unwrap();
    pending.put("kv/b", vec![1]).await.unwrap();
    publish_position(&authority, position(3, "c"))
        .await
        .unwrap();
    let [reads, .., writes, _, _] = backend.counts.snapshot();
    assert_eq!((reads, writes), (2, 1));
    // Every writer that pinned the HEAD before it must start again.
    assert!(matches!(pending.publish().await, Err(Error::Conflict)));

    let cold = authority.cold();
    let txn = cold.begin_points().await.unwrap();
    assert_eq!(txn.permissions(), Some(&position(3, "c")));
    assert_eq!(txn.base_token(), &token);
    assert_eq!(read(&authority, &token, "kv/a").await.unwrap(), b"one");
    // Commits, packing and a restore keep it.
    put(&authority, "kv/a", "two").await;
    authority.pack_with_checkpoint().await.unwrap();
    let restore = authority.begin_restore(&token).await.unwrap();
    restore.publish().await.unwrap();
    let txn = authority.begin_points().await.unwrap();
    assert_eq!(txn.permissions(), Some(&position(3, "c")));
}

#[tokio::test]
async fn a_position_only_advances_and_is_published_alone() {
    let (_, storage, authority) = open().await;
    publish_position(&authority, position(3, "c"))
        .await
        .unwrap();
    let head = storage.get_raw(HEAD).await.unwrap();
    for (sequence, event_id) in [(2, "b"), (3, "c"), (3, "other")] {
        let refused = publish_position(&authority, position(sequence, event_id)).await;
        assert!(matches!(refused, Err(Error::Invalid(_))));
    }
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/a", vec![1]).await.unwrap();
    let refused = txn.publish_permissions(position(4, "d")).await.0;
    assert!(matches!(refused, Err(Error::Invalid(_))));
    assert_eq!(storage.get_raw(HEAD).await.unwrap(), head);
}

#[tokio::test]
async fn a_lost_position_reply_is_unclear_and_head_settles_it() {
    let (backend, _, authority) = open().await;
    for (sequence, lands) in [(1, true), (2, false)] {
        backend.lose(HEAD_NEEDLE, lands);
        let lost = publish_position(&authority, position(sequence, "e")).await;
        assert!(matches!(lost, Err(Error::Ambiguous)));
        let txn = authority.begin_points().await.unwrap();
        assert_eq!(txn.permissions(), Some(&position(1, "e")));
    }
}

async fn head_bytes(storage: &ScopedStorage) -> Vec<u8> {
    storage.get_raw(HEAD).await.unwrap().to_vec()
}

/// Every way to open HEAD is refused, and nothing is written.
async fn assert_head_refused(backend: &Backend, authority: &Authority, label: &str) {
    let puts = backend.counts.snapshot()[4];
    for error in [
        authority.begin_points().await.err(),
        authority.capture_current().await.err(),
        authority.verify_current_root().await.err(),
        authority.pack().await.err(),
    ] {
        assert!(
            matches!(error, Some(Error::Invalid(_))),
            "{label}: {error:?}"
        );
    }
    assert_eq!(backend.counts.snapshot()[4], puts, "{label}");
}

#[tokio::test]
async fn an_older_head_is_refused_also_after_a_failed_or_cancelled_read() {
    for cancelled in [false, true] {
        let (backend, storage, authority) = open().await;
        let other = authority.cold();
        put(&other, "kv/a", "1").await;
        let old = head_bytes(&storage).await;
        put(&other, "kv/a", "2").await;
        let new = head_bytes(&storage).await;
        authority.begin_points().await.unwrap();
        if cancelled {
            let gate = backend.gate.lock().await;
            let read = authority.begin_points();
            let short = std::time::Duration::from_millis(20);
            assert!(tokio::time::timeout(short, read).await.is_err());
            drop(gate);
        } else {
            backend.unsupported_native.store(true, Ordering::SeqCst);
            assert!(authority.begin_points().await.is_err());
            backend.unsupported_native.store(false, Ordering::SeqCst);
        }
        replace_head(&storage, old).await;
        backend.counts.reset();
        assert!(authority.begin_points().await.is_err());
        // Read once more, because a slow reply looks the same.
        assert_eq!(backend.counts.snapshot()[..2], [2, 0]);
        assert_head_refused(&backend, &authority, "old").await;
        // A new server has seen nothing and cannot notice.
        assert!(authority.cold().begin_points().await.is_ok());
        replace_head(&storage, new).await;
        assert!(authority.begin_points().await.is_ok());
    }
}

/// Goes back to `base` and writes another history with `commits` revisions.
async fn fork(authority: &Authority, base: &[u8], commits: usize, packed: bool) {
    replace_head(
        authority.context.storage.as_legacy_scoped().unwrap(),
        base.to_vec(),
    )
    .await;
    let forger = authority.cold();
    for _ in 0..commits {
        put(&forger, "kv/a", "forged").await;
    }
    if packed {
        forger.pack().await.unwrap();
        put(&forger, "kv/a", "forged").await;
    }
}

#[tokio::test]
async fn a_fork_that_overtakes_the_seen_history_is_refused() {
    for packed in [false, true] {
        let (backend, storage, authority) = open().await;
        put(&authority, "kv/a", "1").await;
        let base = head_bytes(&storage).await;
        put(&authority, "kv/a", "2").await;
        let good = head_bytes(&storage).await;
        for commits in [1, 3] {
            fork(&authority, &base, commits, packed).await;
            assert_head_refused(&backend, &authority, "fork").await;
        }
        // Without the pack the fork was refused before it was recorded.
        replace_head(&storage, good).await;
        assert_eq!(authority.begin_points().await.is_ok(), !packed);
    }
}

#[tokio::test]
async fn a_fork_cannot_vouch_for_itself_after_a_cancelled_proof() {
    let (backend, storage, authority) = open().await;
    put(&authority, "kv/a", "1").await;
    let base = head_bytes(&storage).await;
    put(&authority, "kv/a", "2").await;
    let good = head_bytes(&storage).await;
    fork(&authority, &base, 3, true).await;
    let forged = head_bytes(&storage).await;

    let (reached, _release) = backend.arm("read:/indexed/packs/", false);
    let reader = authority.clone();
    let task = tokio::spawn(async move { reader.begin_points().await.map(|_| ()) });
    reached.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(authority.unproven_roots(), 1);

    assert_head_refused(&backend, &authority, "the same fork").await;
    // Also another HEAD that contains the fork, and the good one, which does not.
    put(&authority.cold(), "kv/a", "forged").await;
    assert_head_refused(&backend, &authority, "a longer fork").await;
    for head in [good, forged] {
        replace_head(&storage, head).await;
        assert_head_refused(&backend, &authority, "after the longer fork").await;
    }
}

/// All roots stay the same, so only the position shows that HEAD went back.
#[tokio::test]
async fn maintenance_on_an_old_head_cannot_undo_a_permission_change() {
    let (backend, storage, authority) = open().await;
    let other = authority.cold();
    put(&other, "kv/a", "1").await;
    publish_position(&other, position(1, "grant"))
        .await
        .unwrap();
    let old = head_bytes(&storage).await;
    publish_position(&other, position(2, "revoke"))
        .await
        .unwrap();
    authority.begin_points().await.unwrap();

    replace_head(&storage, old.clone()).await;
    let other = authority.cold();
    other.pack().await.unwrap();
    assert_head_refused(&backend, &authority, "the same sequence").await;
    other.checkpoint().await.unwrap();
    assert_head_refused(&backend, &authority, "a later sequence").await;
    publish_position(&other, position(2, "grant-again"))
        .await
        .unwrap();
    assert_head_refused(&backend, &authority, "another entry").await;

    let mut head = other.pin().await.unwrap().head;
    head.metadata.permissions = None;
    replace_head(&storage, head.encode().unwrap().to_vec()).await;
    assert_head_refused(&backend, &authority, "no position").await;
}

#[tokio::test]
async fn an_unchanged_or_inline_head_needs_no_extra_request() {
    let (backend, _, authority) = open().await;
    let other = authority.cold();
    put(&other, "kv/a", "1").await;
    let pin = async |label: &str, expected: [u64; 2]| {
        backend.counts.reset();
        let txn = authority.begin_points().await.unwrap();
        let [heads, ranges, ..] = backend.counts.snapshot();
        println!("{label}: {heads} HEAD reads, {ranges} range reads");
        assert_eq!([heads, ranges], expected, "{label}");
        assert_eq!(txn.work().range_reads, ranges, "{label}");
    };
    pin("first", [1, 0]).await;
    pin("unchanged", [1, 0]).await;
    put(&other, "kv/a", "2").await;
    put(&other, "kv/a", "3").await;
    pin("two commits in HEAD", [1, 0]).await;
    other.pack().await.unwrap();
    pin("packed", [1, 0]).await;
    put(&other, "kv/a", "4").await;
    pin("a commit after the pack", [1, 1]).await;
    pin("the same HEAD again", [1, 0]).await;
    put(&other, "kv/a", "5").await;
    pin("one more commit", [1, 0]).await;
    other.pack().await.unwrap();
    other.checkpoint().await.unwrap();
    put(&other, "kv/a", "6").await;
    pin("a commit after a checkpoint", [1, 2]).await;
}

/// Waits until `reads` HEAD reads have been made.
async fn wait_for_head_reads(backend: &Backend, reads: u64) {
    while backend.counts.snapshot()[0] < reads {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
}

#[tokio::test]
async fn parallel_pins_share_one_proof_and_never_reach_the_limit() {
    let (backend, _, authority) = open().await;
    let other = authority.cold();
    let pin = || {
        let reader = authority.clone();
        tokio::spawn(async move { reader.begin_points().await.map(|_| ()) })
    };
    // More rounds than the limit, each with a pack between the seen roots.
    for _ in 0..12 {
        put(&other, "kv/a", "1").await;
        authority.begin_points().await.unwrap();
        other.pack_with_checkpoint().await.unwrap();
        put(&other, "kv/a", "2").await;
        backend.counts.reset();
        let pins: Vec<_> = (0..64).map(|_| pin()).collect();
        for pin in pins {
            pin.await.unwrap().unwrap();
        }
        let [heads, ranges, ..] = backend.counts.snapshot();
        assert_eq!(heads, 64);
        assert!(ranges <= 2, "{ranges} reads for one proof");
        assert_eq!(authority.unproven_roots(), 0);
    }

    // A proof takes long while other servers commit more often than the limit.
    other.pack_with_checkpoint().await.unwrap();
    put(&other, "kv/a", "3").await;
    let (reached, release) = backend.arm("read:/indexed/packs/", false);
    let mut pins = vec![pin()];
    reached.await.unwrap();
    for _ in 0..12 {
        put(&other, "kv/a", "4").await;
        backend.counts.reset();
        pins.push(pin());
        wait_for_head_reads(&backend, 1).await;
    }
    println!("roots without a proof: {}", authority.unproven_roots());
    release.send(()).unwrap();
    for pin in pins {
        pin.await.unwrap().unwrap();
    }
    assert_eq!(authority.unproven_roots(), 0);
}

#[tokio::test]
async fn a_ninth_unproven_root_ends_the_use_of_the_root() {
    for (rounds, usable) in [(8, true), (9, false)] {
        let (backend, _, authority) = open().await;
        let other = authority.cold();
        put(&other, "kv/a", "1").await;
        authority.begin_points().await.unwrap();
        for _ in 0..rounds {
            other.pack().await.unwrap();
            put(&other, "kv/a", "2").await;
            backend.fail_range.store(true, Ordering::SeqCst);
            assert!(authority.begin_points().await.is_err());
            backend.fail_range.store(false, Ordering::SeqCst);
        }
        for _ in 0..2 {
            assert_eq!(authority.begin_points().await.is_ok(), usable, "{rounds}");
        }
        assert!(authority.cold().begin_points().await.is_ok());
    }
}

#[tokio::test]
async fn a_late_reply_of_an_own_write_counts_only_if_history_has_it() {
    for forked in [false, true] {
        let (backend, storage, authority) = open().await;
        put(&authority, "kv/a", "1").await;
        let base = head_bytes(&storage).await;
        let (reached, release) = backend.arm(HEAD_NEEDLE, false);
        let writer = authority.clone();
        let task = tokio::spawn(async move {
            let mut txn = writer.begin_points().await.unwrap();
            txn.put("kv/b", vec![2]).await.unwrap();
            txn.publish().await.map(|(token, _)| token)
        });
        reached.await.unwrap();
        if forked {
            fork(&authority, &base, 2, false).await;
        } else {
            put(&authority.cold(), "kv/a", "3").await;
        }
        // The newer HEAD continues what this process has seen until now.
        authority.begin_points().await.unwrap();
        backend.counts.reset();
        release.send(()).unwrap();
        let result = task.await.unwrap();
        if forked {
            assert!(matches!(result, Err(Error::Ambiguous)));
        } else {
            let token = result.unwrap();
            assert_eq!(backend.counts.snapshot()[..2], [1, 0], "one more pin");
            assert_eq!(read(&authority, &token, "kv/b").await.unwrap(), [2]);
        }
    }
}

#[tokio::test]
async fn a_late_revoke_reply_requires_the_newer_head_to_keep_the_position() {
    for rollback in [false, true] {
        let (backend, storage, authority) = open().await;
        publish_position(&authority, position(1, "grant"))
            .await
            .unwrap();
        let granted = head_bytes(&storage).await;
        let (applied, reply) = backend.arm(HEAD_NEEDLE, false);
        let writer = authority.clone();
        let revoke =
            tokio::spawn(async move { publish_position(&writer, position(2, "revoke")).await });
        applied.await.unwrap();

        // Both histories have the same catalog root. Maintenance takes the
        // sequence past the revoke before this process hears of its success.
        if rollback {
            replace_head(&storage, granted).await;
        }
        let other = authority.cold();
        other.pack().await.unwrap();
        other.checkpoint().await.unwrap();
        authority.begin_points().await.unwrap();
        reply.send(()).unwrap();
        let outcome = revoke.await.unwrap();
        if rollback {
            assert!(matches!(outcome, Err(Error::Ambiguous)));
            assert_head_refused(&backend, &authority, "lost revoke").await;
        } else {
            outcome.unwrap();
            let txn = authority.begin_points().await.unwrap();
            assert_eq!(txn.permissions(), Some(&position(2, "revoke")));
        }
    }
}

#[tokio::test]
async fn a_late_write_during_a_packed_proof_must_be_proved_before_the_pin_returns() {
    let (backend, storage, authority) = open().await;
    put(&authority, "kv/a", "base").await;
    let base = head_bytes(&storage).await;
    let (applied, reply) = backend.arm(HEAD_NEEDLE, false);
    let writer = authority.clone();
    let write = tokio::spawn(async move {
        let mut txn = writer.begin_points().await.unwrap();
        txn.put("kv/b", vec![2]).await.unwrap();
        txn.publish().await
    });
    applied.await.unwrap();
    fork(&authority, &base, 2, true).await;

    // The first pin only needs to prove the base. Pause this proof after the
    // range read and let the write reply add its own root to the witness.
    let (reading, resume) = backend.arm("read:/indexed/packs/", false);
    let reader = authority.clone();
    let pin = tokio::spawn(async move { reader.begin_points().await.map(|_| ()) });
    reading.await.unwrap();
    backend.counts.reset();
    reply.send(()).unwrap();
    wait_for_head_reads(&backend, 1).await;
    assert_eq!(authority.unproven_roots(), 2);
    resume.send(()).unwrap();

    assert!(matches!(pin.await.unwrap(), Err(Error::Invalid(_))));
    assert!(matches!(write.await.unwrap(), Err(Error::Ambiguous)));
    assert_head_refused(&backend, &authority, "packed fork").await;
}
