//! Correctness gates for the bounded HEAD journal and immutable pack prototype.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "small deterministic contract tests"
)]

use std::collections::BTreeMap;

use bytes::Bytes;
use moraine_slatedb_probe::ProbeError;
use moraine_slatedb_probe::journal::{Change, CommitPlan, JournalAuthority, JournalStore};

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

#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }
}

fn apply_model(model: &mut BTreeMap<String, Bytes>, change: &Change) {
    match change {
        Change::Put { key, value } => {
            model.insert(key.clone(), value.clone());
        }
        Change::Delete { key } => {
            model.remove(key);
        }
    }
}

fn maintain(authority: &JournalAuthority, rng: &mut Rng) {
    let view = authority.head().expect("head");
    if view.inline_tail_count == 0 {
        return;
    }
    if view.selected_pack_count >= 4 {
        let plan = authority
            .prepare_consolidation()
            .expect("prepare consolidation");
        authority
            .publish_consolidation(plan)
            .expect("publish consolidation");
    }
    let view = authority.head().expect("head after consolidation");
    let count = 1 + (rng.next() as usize % view.inline_tail_count);
    let plan = authority.prepare_pack(count).expect("prepare pack");
    authority.publish_pack(plan).expect("publish pack");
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
fn retained_tokens_survive_selected_pack_and_orphan_reclamation() {
    let authority = JournalAuthority::new("root-retention", 4).expect("authority");
    let first = authority.commit("r1", vec![put("a", "1")]).expect("r1");
    let second = authority.commit("r2", vec![put("b", "2")]).expect("r2");

    let selected = authority.prepare_pack(2).expect("prepare selected pack");
    authority
        .publish_pack(selected)
        .expect("publish selected pack");
    let selected_id = authority
        .head()
        .expect("head")
        .selected_pack_ids
        .into_iter()
        .next()
        .expect("selected pack id");

    let third = authority.commit("r3", vec![put("c", "3")]).expect("r3");
    let stale = authority.prepare_pack(1).expect("prepare stale pack");
    authority.commit("r4", vec![put("d", "4")]).expect("r4");
    authority
        .publish_pack(stale)
        .expect_err("stale pack must become an orphan");
    let orphan_id = authority
        .head()
        .expect("head")
        .orphan_pack_ids
        .into_iter()
        .next()
        .expect("orphan pack id");

    assert!(authority.delete_orphan_pack(&selected_id).is_err());
    assert_eq!(
        authority.read_at(&first.token).expect("retained r1")["a"],
        Bytes::from_static(b"1")
    );
    assert_eq!(
        authority.read_at(&second.token).expect("retained r2").len(),
        2
    );
    assert_eq!(
        authority.read_at(&third.token).expect("retained r3").len(),
        3
    );

    authority
        .delete_orphan_pack(&orphan_id)
        .expect("reclaim unselected orphan");
    assert_eq!(authority.head().expect("head").orphan_pack_count, 0);
    assert_eq!(
        authority.read_at(&first.token).expect("r1 after reclaim")["a"],
        Bytes::from_static(b"1")
    );
    assert_eq!(
        authority
            .read_at(&third.token)
            .expect("r3 after reclaim")
            .len(),
        3
    );
}

#[test]
fn gc_fence_blocks_writers_and_stale_publishers() {
    let authority = JournalAuthority::new("root-gc-fence", 4).expect("authority");
    authority.commit("r1", vec![put("a", "1")]).expect("r1");
    authority.commit("r2", vec![put("b", "2")]).expect("r2");

    let stale = authority.prepare_pack(2).expect("prepare stale pack");
    authority.commit("r3", vec![put("c", "3")]).expect("r3");
    authority
        .publish_pack(stale)
        .expect_err("stale pack must become an orphan");
    let orphan_id = authority
        .head()
        .expect("head")
        .orphan_pack_ids
        .into_iter()
        .next()
        .expect("orphan pack id");

    let pre_gc_pack = authority.prepare_pack(1).expect("prepare pre-GC pack");
    let gc_plan = authority.prepare_gc().expect("prepare GC");
    let lease = authority.arm_gc(gc_plan).expect("arm GC");
    assert!(authority.head().expect("fenced head").gc_fenced);
    let error = match authority.prepare_commit("r4", vec![put("d", "4")]) {
        Err(error) => error,
        Ok(_) => panic!("fenced writer must be blocked"),
    };
    assert!(error.to_string().contains("reclamation fence"));

    authority
        .delete_gc_candidate(&lease, &orphan_id)
        .expect("delete fenced orphan");
    authority.release_gc(lease).expect("release GC");
    assert!(!authority.head().expect("released head").gc_fenced);

    let error = authority
        .publish_pack(pre_gc_pack)
        .expect_err("pre-fence pack must not be re-uploaded after GC");
    assert!(error.to_string().contains("predates"));
    assert_eq!(authority.head().expect("head").orphan_pack_count, 0);
    authority.commit("r4", vec![put("d", "4")]).expect("r4");
}

#[test]
fn serialized_reopen_preserves_selected_state_and_lost_ack_replay() {
    let authority = JournalAuthority::new("root-serialized", 3).expect("authority");
    let first = authority.commit("r1", vec![put("a", "1")]).expect("r1");
    let second = authority.commit("r2", vec![put("b", "2")]).expect("r2");
    let stale = authority.prepare_pack(2).expect("prepare stale pack");
    let third = authority.commit("r3", vec![put("c", "3")]).expect("r3");
    authority
        .publish_pack(stale)
        .expect_err("stale pack must remain unselected");

    let selected = authority.prepare_pack(1).expect("prepare selected pack");
    authority
        .publish_pack(selected)
        .expect("publish selected pack");
    let pending = authority
        .prepare_commit("pending", vec![put("pending", "yes")])
        .expect("prepare pending");
    let before_pending = authority
        .store()
        .to_bytes()
        .expect("snapshot before pending");
    let reopened = JournalAuthority::open(
        JournalStore::from_bytes(&before_pending).expect("restore before pending"),
        "root-serialized",
        3,
    )
    .expect("reopen before pending");
    assert_eq!(reopened.latest_token().expect("latest").revision, 3);
    assert_eq!(reopened.head().expect("head").selected_pack_count, 1);
    assert_eq!(reopened.read_at(&first.token).expect("r1"), {
        BTreeMap::from([(String::from("a"), Bytes::from_static(b"1"))])
    });
    assert_eq!(reopened.read_at(&second.token).expect("r2").len(), 2);
    assert_eq!(reopened.head().expect("head").orphan_pack_count, 1);

    let acknowledged = authority
        .publish_commit(match pending {
            CommitPlan::New(plan) => *plan,
            CommitPlan::Replay(_) => panic!("pending request unexpectedly replayed"),
        })
        .expect("publish pending");
    let after_ack = authority.store().to_bytes().expect("snapshot after ack");
    let recovered = JournalAuthority::open(
        JournalStore::from_bytes(&after_ack).expect("restore after ack"),
        "root-serialized",
        3,
    )
    .expect("reopen after ack");
    let replay = recovered
        .commit("pending", vec![put("pending", "yes")])
        .expect("replay after lost acknowledgment");
    assert!(replay.duplicate);
    assert_eq!(replay.token, acknowledged.token);
    assert_eq!(recovered.read_at(&third.token).expect("r3").len(), 3);

    let second_pack = recovered.prepare_pack(1).expect("prepare second pack");
    recovered
        .publish_pack(second_pack)
        .expect("publish second pack");
    let consolidation = recovered
        .prepare_consolidation()
        .expect("prepare consolidated pack");
    recovered
        .publish_consolidation(consolidation)
        .expect("publish consolidated pack");
    let consolidated = JournalAuthority::open(
        JournalStore::from_bytes(&recovered.store().to_bytes().expect("consolidated snapshot"))
            .expect("restore consolidated snapshot"),
        "root-serialized",
        3,
    )
    .expect("reopen consolidated state");
    assert_eq!(consolidated.head().expect("head").selected_pack_count, 1);
    assert_eq!(
        consolidated.read_at(&first.token).expect("packed r1").len(),
        1
    );
    assert_eq!(
        consolidated
            .read_at(&second.token)
            .expect("packed r2")
            .len(),
        2
    );
    assert_eq!(
        consolidated.read_at(&third.token).expect("inline r3").len(),
        3
    );
    assert_eq!(
        consolidated
            .read_at(&acknowledged.token)
            .expect("inline acknowledged revision")
            .len(),
        4
    );
}

#[test]
fn serialized_restore_rejects_exhausted_version_and_invalid_bounds() {
    let authority = JournalAuthority::new("root-invalid-snapshot", 2).expect("authority");
    authority.commit("r1", vec![put("a", "1")]).expect("r1");
    let snapshot = authority.store().to_bytes().expect("snapshot");

    let mut exhausted: serde_json::Value = serde_json::from_slice(&snapshot).expect("json");
    exhausted["head_version"] = serde_json::json!(u64::MAX);
    let exhausted = serde_json::to_vec(&exhausted).expect("exhausted json");
    let error = JournalStore::from_bytes(&exhausted).expect_err("exhausted version");
    assert!(error.to_string().contains("storage version exhausted"));

    let mut invalid_tail: serde_json::Value = serde_json::from_slice(&snapshot).expect("json");
    invalid_tail["head"]["max_inline_entries"] = serde_json::json!(0);
    let invalid_tail = serde_json::to_vec(&invalid_tail).expect("invalid tail json");
    let error = JournalStore::from_bytes(&invalid_tail).expect_err("invalid tail bound");
    assert!(error.to_string().contains("inline tail"));

    let mut too_many_packs: serde_json::Value = serde_json::from_slice(&snapshot).expect("json");
    let pack = serde_json::json!({
        "first_revision": 1,
        "last_revision": 1,
        "object_id": "missing",
        "digest": vec![0; 32]
    });
    too_many_packs["head"]["packs"] = serde_json::Value::Array(vec![pack; 5]);
    let too_many_packs = serde_json::to_vec(&too_many_packs).expect("pack bound json");
    let error = JournalStore::from_bytes(&too_many_packs).expect_err("pack bound");
    assert!(error.to_string().contains("selected pack read path"));
}

#[test]
fn seeded_histories_match_reference_model_through_random_packing() {
    for seed in 1..=12 {
        let authority = JournalAuthority::new(format!("root-seed-{seed}"), 3).expect("authority");
        let mut rng = Rng(seed * 17 + 3);
        let mut model = BTreeMap::new();
        let mut revisions = Vec::new();

        for step in 0..40 {
            let key = format!("k{}", rng.next() % 7);
            let change = if rng.next().is_multiple_of(4) {
                Change::Delete { key }
            } else {
                Change::Put {
                    key,
                    value: Bytes::from(format!("{seed}-{step}-{}", rng.next() % 100)),
                }
            };
            let request = format!("seed-{seed}-step-{step}");

            let mut maintenance_attempts = 0;
            let result = loop {
                match authority.commit(&request, vec![change.clone()]) {
                    Ok(result) => break result,
                    Err(ProbeError::Backpressure(message)) if message.contains("inline tail") => {
                        maintenance_attempts += 1;
                        assert!(
                            maintenance_attempts <= 8,
                            "maintenance did not make progress"
                        );
                        maintain(&authority, &mut rng);
                        continue;
                    }
                    Err(error) => panic!("seed {seed}, step {step}: {error}"),
                }
            };
            assert!(!result.duplicate);
            apply_model(&mut model, &change);
            revisions.push((result.token, model.clone()));

            if rng.next().is_multiple_of(3) {
                maintain(&authority, &mut rng);
            }
            let (latest_token, latest_expected) = revisions.last().expect("latest revision");
            assert_eq!(
                authority.read_at(latest_token).expect("latest exact read"),
                *latest_expected
            );
            let first = &revisions[0];
            assert_eq!(
                authority.read_at(&first.0).expect("first exact read"),
                first.1
            );
            let probe = &revisions[rng.next() as usize % revisions.len()];
            assert_eq!(
                authority.read_at(&probe.0).expect("sample exact read"),
                probe.1
            );
        }
        for (token, expected) in &revisions {
            assert_eq!(
                authority.read_at(token).expect("final exact read"),
                *expected
            );
        }
    }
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
        CommitPlan::New(plan) => authority.publish_commit(*plan).expect("publish"),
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
        CommitPlan::New(plan) => authority.publish_commit(*plan).expect("first publish"),
        CommitPlan::Replay(_) => panic!("first request unexpectedly replayed"),
    };
    let conflict = match second {
        CommitPlan::New(plan) => authority.publish_commit(*plan).expect_err("second publish"),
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
        CommitPlan::New(plan) => *plan,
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
        CommitPlan::New(plan) => *plan,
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
