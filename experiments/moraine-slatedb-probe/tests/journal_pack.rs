//! Correctness gates for the bounded HEAD journal and immutable pack prototype.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "small deterministic contract tests"
)]

use bytes::Bytes;
use moraine_slatedb_probe::journal::{Change, CommitPlan, JournalAuthority};

fn put(key: &str, value: &str) -> Change {
    Change::Put {
        key: key.to_string(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }
}

fn delete(key: &str) -> Change {
    Change::Delete {
        key: key.to_string(),
    }
}

#[test]
fn exact_revisions_survive_pack_and_reopen() {
    let authority = JournalAuthority::new("root-a", 4).expect("authority");
    let first = authority
        .commit("r1", vec![put("orders", "table-1")])
        .expect("r1");
    let renamed = authority
        .commit(
            "r2",
            vec![delete("orders"), put("customer_orders", "table-1")],
        )
        .expect("r2");
    let third = authority
        .commit("r3", vec![put("returns", "table-2")])
        .expect("r3");
    let fourth = authority
        .commit("r4", vec![put("invoices", "table-3")])
        .expect("r4");

    let pack = authority.prepare_pack(2).expect("prepare pack");
    authority.publish_pack(pack).expect("publish pack");
    let pack = authority.prepare_pack(2).expect("prepare second pack");
    authority.publish_pack(pack).expect("publish second pack");

    let first_state = authority.read_at(&first.token).expect("read r1");
    assert_eq!(
        first_state.get("orders"),
        Some(&Bytes::from_static(b"table-1"))
    );
    assert!(!first_state.contains_key("customer_orders"));

    let renamed_state = authority.read_at(&renamed.token).expect("read r2");
    assert!(!renamed_state.contains_key("orders"));
    assert_eq!(
        renamed_state.get("customer_orders"),
        Some(&Bytes::from_static(b"table-1"))
    );
    assert!(!renamed_state.contains_key("returns"));

    let latest = authority.read_at(&fourth.token).expect("read latest");
    assert_eq!(latest.get("returns"), Some(&Bytes::from_static(b"table-2")));
    assert_eq!(
        latest.get("invoices"),
        Some(&Bytes::from_static(b"table-3"))
    );

    let view = authority.head().expect("head");
    assert_eq!(view.selected_pack_count, 2);
    assert_eq!(view.inline_tail_count, 0);

    let reopened = JournalAuthority::open(authority.store(), "root-a", 4).expect("new handle");
    assert_eq!(
        reopened.read_at(&renamed.token).expect("reopened r2"),
        renamed_state
    );
    assert_eq!(reopened.latest_token().expect("latest token"), fourth.token);
    assert_eq!(third.token.revision, 3);
}

#[test]
fn bounded_tail_backpressures_without_partial_commit() {
    let authority = JournalAuthority::new("root-b", 2).expect("authority");
    authority.commit("r1", vec![put("a", "1")]).expect("r1");
    authority.commit("r2", vec![put("b", "2")]).expect("r2");
    let before = authority.head().expect("head before");

    let error = authority
        .commit("r3", vec![put("c", "3")])
        .expect_err("backpressure");
    assert!(error.to_string().contains("inline tail"));
    assert_eq!(
        authority.head().expect("head after").latest_revision,
        before.latest_revision
    );
    assert_eq!(authority.head().expect("head after").inline_tail_count, 2);

    let pack = authority.prepare_pack(2).expect("prepare pack");
    authority.publish_pack(pack).expect("publish pack");
    authority
        .commit("r3", vec![put("c", "3")])
        .expect("r3 after pack");
    assert_eq!(authority.latest_token().expect("latest").revision, 3);
}

#[test]
fn lost_ack_replays_and_changed_payload_is_rejected() {
    let authority = JournalAuthority::new("root-c", 4).expect("authority");
    let plan = authority
        .prepare_commit("request-1", vec![put("orders", "table-1")])
        .expect("prepare");
    let first = match plan {
        CommitPlan::New(plan) => authority.publish_commit(plan).expect("publish"),
        CommitPlan::Replay(_) => panic!("first request unexpectedly replayed"),
    };

    let replay = authority
        .commit("request-1", vec![put("orders", "table-1")])
        .expect("replay");
    assert!(replay.duplicate);
    assert_eq!(replay.token, first.token);
    assert_eq!(authority.head().expect("head").latest_revision, 1);

    let error = authority
        .commit("request-1", vec![put("orders", "different")])
        .expect_err("changed replay");
    assert!(error.to_string().contains("changed its payload"));
}

#[test]
fn only_one_prepared_writer_can_publish_from_a_head() {
    let authority = JournalAuthority::new("root-race", 4).expect("authority");
    let first = authority
        .prepare_commit("request-1", vec![put("a", "1")])
        .expect("first prepare");
    let second = authority
        .prepare_commit("request-2", vec![put("b", "2")])
        .expect("second prepare");

    let first = match first {
        CommitPlan::New(plan) => authority.publish_commit(plan).expect("first publish"),
        CommitPlan::Replay(_) => panic!("first request unexpectedly replayed"),
    };
    let conflict = match second {
        CommitPlan::New(plan) => authority.publish_commit(plan).expect_err("second publish"),
        CommitPlan::Replay(_) => panic!("second request unexpectedly replayed"),
    };
    assert!(conflict.to_string().contains("HEAD changed"));
    assert_eq!(first.token.revision, 1);
    assert_eq!(authority.latest_token().expect("latest").revision, 1);
}

#[test]
fn stale_pack_is_unselected_and_selected_pack_integrity_is_checked() {
    let authority = JournalAuthority::new("root-d", 4).expect("authority");
    authority.commit("r1", vec![put("a", "1")]).expect("r1");
    authority.commit("r2", vec![put("b", "2")]).expect("r2");
    let stale = authority.prepare_pack(2).expect("prepare stale pack");
    authority.commit("r3", vec![put("c", "3")]).expect("r3");
    let conflict = authority.publish_pack(stale).expect_err("stale pack");
    assert!(conflict.to_string().contains("HEAD changed"));
    let orphan = authority
        .head()
        .expect("head")
        .orphan_pack_ids
        .pop()
        .expect("actual orphan id");
    assert_eq!(authority.head().expect("head").orphan_pack_count, 1);
    assert!(
        authority
            .read_at(&authority.latest_token().expect("latest"))
            .expect("read with orphan")
            .contains_key("c")
    );

    authority
        .delete_orphan_pack(&orphan)
        .expect("delete actual orphan");
    assert_eq!(authority.head().expect("head").orphan_pack_count, 0);
    let pack = authority.prepare_pack(2).expect("fresh pack");
    authority.publish_pack(pack).expect("publish fresh pack");
    authority
        .corrupt_selected_pack()
        .expect("corrupt selected pack");
    let error = authority
        .read_at(&authority.latest_token().expect("latest"))
        .expect_err("corrupt pack");
    assert!(error.to_string().contains("integrity"));
    let error = authority
        .commit("r4", vec![put("d", "4")])
        .expect_err("commit on corrupt pack");
    assert!(error.to_string().contains("integrity"));
}

#[test]
fn plans_cannot_cross_roots_and_corruption_invalidates_prepared_publication() {
    let left = JournalAuthority::new("root-left", 4).expect("left");
    let right = JournalAuthority::new("root-right", 4).expect("right");
    let plan = left
        .prepare_commit("left-1", vec![put("a", "1")])
        .expect("prepare left");
    let plan = match plan {
        CommitPlan::New(plan) => plan,
        CommitPlan::Replay(_) => panic!("first request unexpectedly replayed"),
    };
    let error = right
        .publish_commit(plan)
        .expect_err("cross-root publication");
    assert!(error.to_string().contains("another journal root"));
    assert_eq!(right.latest_token().expect("right token").revision, 0);

    let first = left
        .commit("left-1", vec![put("a", "1")])
        .expect("left commit");
    let cross_root_pack = left.prepare_pack(1).expect("prepare left pack");
    let error = right
        .publish_pack(cross_root_pack)
        .expect_err("cross-root pack publication");
    assert!(error.to_string().contains("another journal root"));
    assert_eq!(right.head().expect("right head").selected_pack_count, 0);
    let prepared = left
        .prepare_commit("left-2", vec![put("b", "2")])
        .expect("prepare successor");
    left.corrupt_selected_pack().expect_err("no pack yet");
    let pack = left.prepare_pack(1).expect("prepare pack");
    left.publish_pack(pack).expect("publish pack");
    let prepared = match prepared {
        CommitPlan::New(plan) => plan,
        CommitPlan::Replay(_) => panic!("successor unexpectedly replayed"),
    };
    left.corrupt_selected_pack().expect("corrupt predecessor");
    let error = left
        .publish_commit(prepared)
        .expect_err("publication over corrupt history");
    assert!(error.to_string().contains("integrity"));
    assert_eq!(
        left.latest_token().expect("left token").revision,
        first.token.revision
    );
}

#[test]
fn head_bytes_are_bounded_without_partial_commit() {
    let authority = JournalAuthority::new("root-bytes", 4).expect("authority");
    let before = authority.head().expect("head before");
    let error = authority
        .commit("oversized", vec![put("large", &"x".repeat(70 * 1024))])
        .expect_err("oversized head");
    assert!(error.to_string().contains("encoded HEAD"));
    let after = authority.head().expect("head after");
    assert_eq!(after, before);
}

#[test]
fn consolidation_restores_progress_after_pack_bound() {
    let authority = JournalAuthority::new("root-consolidate", 1).expect("authority");
    let mut tokens = Vec::new();
    for revision in 1..=10 {
        let request = format!("r{revision}");
        tokens.push(
            authority
                .commit(&request, vec![put(&format!("k{revision}"), "v")])
                .expect("commit")
                .token,
        );
        let view = authority.head().expect("head");
        if view.inline_tail_count == 1 {
            if view.selected_pack_count >= 4 {
                let plan = authority
                    .prepare_consolidation()
                    .expect("prepare consolidation");
                authority
                    .publish_consolidation(plan)
                    .expect("publish consolidation");
            }
            let plan = authority.prepare_pack(1).expect("prepare pack");
            authority.publish_pack(plan).expect("publish pack");
        }
    }
    assert_eq!(authority.latest_token().expect("latest").revision, 10);
    assert!(authority.head().expect("head").selected_pack_count <= 4);
    for token in [tokens[0].clone(), tokens[4].clone(), tokens[9].clone()] {
        assert!(
            authority
                .read_at(&token)
                .expect("exact read")
                .contains_key(&format!("k{}", token.revision))
        );
    }
}
