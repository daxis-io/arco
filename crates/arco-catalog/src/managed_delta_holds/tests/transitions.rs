use super::super::barrier::genesis;
use super::super::root::{OwnerKind, check_slots, slots};
use super::super::{MAX_BATCH_MEMBERS, MAX_INTEGER, RECEIPT_TAIL_MS};
use super::*;

const LATER: u64 = 2 * 3_600_000;

fn draft() -> Draft {
    Draft::new(&stored("03-renewed.json"), 120_000, 40, 41)
}

/// Applies a valid change, breaks the result, and checks only the transition.
#[track_caller]
fn refused(change: impl FnOnce(&mut Draft), break_it: impl FnOnce(&mut Draft), expected: &str) {
    let mut draft = draft();
    change(&mut draft);
    draft.arrange();
    draft.check().unwrap();
    break_it(&mut draft);
    draft.arrange();
    assert_refused(draft.check(), expected);
}

fn nothing(_: &mut Draft) {}

fn renew(draft: &mut Draft) {
    draft.renew(NAMED, "renew", LATER);
}

fn release(draft: &mut Draft) {
    draft.release(FLOW, "release");
}

fn abandon(draft: &mut Draft) {
    draft
        .abandon(NAMED, &label("body:named-acquire"), 0)
        .unwrap();
}

fn hold<'a>(draft: &'a mut Draft, id: &str) -> &'a mut StoredHold {
    draft
        .set
        .holds
        .iter_mut()
        .find(|hold| hold.hold_id == id)
        .unwrap()
}

fn receipt<'a>(draft: &'a mut Draft, name: &str) -> &'a mut Receipt {
    let id = label(&format!("request:{name}"));
    draft
        .set
        .receipts
        .iter_mut()
        .find(|receipt| receipt.request_id == id)
        .unwrap()
}

#[test]
fn publication_must_follow_its_predecessor() {
    let follow = "commit does not follow";
    refused(nothing, |d| d.set.previous = None, follow);
    refused(
        nothing,
        |d| d.set.previous.as_mut().unwrap().sha256 = label("other"),
        follow,
    );
    refused(
        nothing,
        |d| d.set.publication_kind = PublicationKind::Barrier,
        follow,
    );
    refused(
        nothing,
        |d| d.set.batch_id = d.predecessor.batch_id.clone(),
        follow,
    );
    let time = "publication time does not follow";
    refused(
        nothing,
        |d| d.set.time_floor_ms = d.predecessor.time_floor_ms - 1,
        time,
    );
    refused(nothing, |d| d.observed_ms = d.set.time_floor_ms - 1, time);
}

#[test]
fn members_are_exactly_the_new_receipts() {
    let differ = "batch members differ";
    refused(release, |d| d.members.clear(), differ);
    refused(nothing, |d| d.members.push(label("absent")), differ);
    refused(
        nothing,
        |d| {
            for number in 0..=MAX_BATCH_MEMBERS {
                d.abandon_key(&format!("lost-{number}"));
            }
        },
        differ,
    );
    refused(
        renew,
        |d| {
            let hold = hold(d, NAMED).clone();
            d.push(d.receipt("second", Outcome::Released, Some(&hold)));
        },
        "changes one hold twice",
    );
}

#[test]
fn members_need_a_key_that_is_valid_at_the_one_reading() {
    let key = "key is not valid";
    for change in [renew, release] {
        for expires in [0, 4000] {
            // Expired at or before `latest`.
            refused(
                change,
                |d| {
                    let now = d.set.time_floor_ms;
                    let generation = d.set.generation;
                    for receipt in &mut d.set.receipts {
                        if receipt.generation == generation {
                            receipt.expires_ms = now + expires;
                        }
                    }
                },
                key,
            );
        }
    }
    let lost = |d: &mut Draft| d.abandon_key("lost");
    // An abandoned key is written until its expiry is definite, and never from the future.
    refused(
        lost,
        |d| receipt(d, "lost").expires_ms = d.set.time_floor_ms,
        key,
    );
    refused(
        lost,
        |d| receipt(d, "lost").expires_ms = d.observed_ms + KEY_WINDOW_MS + 1,
        key,
    );
}

#[test]
fn live_holds_end_only_with_a_result_or_a_proven_deadline() {
    let removed = "removed without a result";
    refused(nothing, |d| drop(d.take(NAMED)), removed);
    let mut expired = draft();
    let floor = expired.set.time_floor_ms;
    let named = expired
        .predecessor
        .holds
        .iter_mut()
        .find(|hold| hold.hold_id == NAMED)
        .unwrap();
    named.deadline_ms = floor + 1;
    expired.set.previous = Some(expired.predecessor.as_previous().unwrap());
    expired.take(NAMED);
    assert_refused(expired.check(), removed);
    expired
        .predecessor
        .holds
        .iter_mut()
        .for_each(|hold| hold.deadline_ms = hold.deadline_ms.min(floor));
    expired.set.holds.clear();
    expired.set.previous = Some(expired.predecessor.as_previous().unwrap());
    expired.check().unwrap();
}

#[test]
fn a_kept_hold_changes_only_by_renewal() {
    let fields: [fn(&mut StoredHold); 6] = [
        |hold| hold.request_sha256 = label("other"),
        |hold| hold.request_id = label("other"),
        |hold| hold.principal_sha256 = label("other"),
        |hold| hold.descriptor_sha256 = label("other"),
        |hold| hold.owner = flow_owner(),
        |hold| hold.created_ms -= 1,
    ];
    for field in fields {
        refused(nothing, |d| field(hold(d, NAMED)), "without a renewal");
        refused(renew, |d| field(hold(d, NAMED)), "invalid renewal");
    }
    let invalid = "invalid renewal";
    refused(nothing, |d| hold(d, NAMED).deadline_ms += 1, "without a");
    refused(renew, |d| hold(d, NAMED).revision += 1, invalid);
    refused(renew, |d| hold(d, NAMED).changed_ms -= 1, invalid);
    // Shorter or equal deadlines, and a hold that may have ended.
    refused(
        renew,
        |d| {
            let old = d.predecessor.holds.iter().find(|old| old.hold_id == NAMED);
            let old = old.unwrap().deadline_ms;
            hold(d, NAMED).deadline_ms = old;
        },
        invalid,
    );
    let mut late = draft();
    renew(&mut late);
    let deadline = late
        .predecessor
        .holds
        .iter()
        .find(|hold| hold.hold_id == NAMED);
    late.observed_ms = deadline.unwrap().deadline_ms;
    for receipt in &mut late.set.receipts {
        receipt.expires_ms = late.observed_ms + 1;
    }
    late.arrange();
    assert_refused(late.check(), invalid);
}

#[test]
fn a_new_hold_needs_its_own_grant_and_a_fresh_id() {
    let acquire =
        |d: &mut Draft| d.acquire(&hold_id(9), named_owner(), "acquire", LATER, &small(9));
    let grant = "without its own grant";
    refused(
        nothing,
        |d| {
            let mut copy = hold(d, NAMED).clone();
            copy.hold_id = hold_id(9);
            d.set.holds.push(copy);
        },
        grant,
    );
    refused(acquire, |d| hold(d, &hold_id(9)).revision = 2, grant);
    refused(acquire, |d| hold(d, &hold_id(9)).created_ms -= 1, grant);
    // The ID of an ended hold is still named by a stored receipt.
    let ended = stored("10-abandoned-hold.json");
    let mut reused = Draft::new(&ended, 130_000, 42, 43);
    reused.acquire(NAMED, named_owner(), "acquire", LATER, &small(9));
    reused.arrange();
    assert_refused(reused.check(), grant);
}

#[test]
fn receipts_change_only_by_the_rule_or_an_abandon() {
    let changed = "stored receipt changed";
    // The renewal is from the predecessor's generation. Undo the rule on a late successor.
    let mut late = Draft::new(&stored("03-renewed.json"), 600_000, 40, 41);
    late.arrange();
    late.check().unwrap();
    receipt(&mut late, "named-renew-1").retain_until_ms = START + 659_000;
    assert_refused(late.check(), changed);
    refused(
        nothing,
        |d| receipt(d, "flow-acquire").request_sha256 = label("other"),
        changed,
    );
    refused(
        nothing,
        |d| {
            d.set
                .receipts
                .retain(|receipt| receipt.owner_kind != Some(OwnerKind::FlowReader));
        },
        "dropped before its time",
    );
    let fields: [fn(&mut Receipt); 5] = [
        |receipt| receipt.request_sha256 = label("other"),
        |receipt| receipt.revision = Some(1),
        |receipt| receipt.expires_ms -= 1,
        |receipt| receipt.retain_until_ms += 1,
        |receipt| receipt.deadline_ms = Some(START),
    ];
    for field in fields {
        refused(abandon, |d| field(receipt(d, "named-acquire")), changed);
    }
}

#[test]
fn a_late_abandon_keeps_the_digest_of_the_hold() {
    let late = || {
        let mut draft = Draft::new(&stored("08-late-commit.json"), 3_610_000, 12, 21);
        let submitted = label("body:named-acquire");
        draft.abandon(NAMED, &submitted, START + 609_000).unwrap();
        draft.arrange();
        draft
    };
    late().check().unwrap();
    let mut forged = late();
    receipt(&mut forged, "named-acquire").request_sha256 = label("other");
    assert_refused(forged.check(), "abandon request differs");
    let mut raised = late();
    receipt(&mut raised, "named-acquire").retain_until_ms += 1;
    assert_refused(raised.check(), "raised retention");
}

#[test]
fn new_receipts_describe_the_change_they_record() {
    let fit = "does not fit the change";
    refused(
        release,
        |d| receipt(d, "release").owner_kind = Some(OwnerKind::Named),
        fit,
    );
    refused(release, |d| receipt(d, "release").revision = Some(7), fit);
    refused(
        nothing,
        |d| {
            let hold = hold(d, NAMED).clone();
            d.take(NAMED);
            let receipt = d.receipt("extra", Outcome::Granted, Some(&hold));
            d.push(receipt);
        },
        "removed without a result",
    );
    refused(
        nothing,
        |d| {
            let mut unknown = hold(d, NAMED).clone();
            unknown.hold_id = hold_id(9);
            let receipt = d.receipt("extra", Outcome::Released, Some(&unknown));
            d.push(receipt);
        },
        fit,
    );
    refused(
        release,
        |d| receipt(d, "release").retain_until_ms += 1,
        "raised retention",
    );
}

#[test]
fn a_renewal_receipt_states_the_renewed_revision_and_deadline() {
    let fit = "does not fit the change";
    let old = stored("03-renewed.json");
    let old = old.holds.iter().find(|hold| hold.hold_id == NAMED).unwrap();
    let (revision, deadline) = (old.revision, old.deadline_ms);
    refused(
        renew,
        |d| {
            let receipt = receipt(d, "renew");
            receipt.revision = Some(revision);
            receipt.deadline_ms = Some(deadline);
        },
        fit,
    );
    refused(
        renew,
        |d| receipt(d, "renew").revision = Some(revision),
        fit,
    );
    refused(
        renew,
        |d| *receipt(d, "renew").deadline_ms.as_mut().unwrap() -= 1,
        fit,
    );

    // The same with the stored bytes of vector 12.
    let mut ceiling = stored("12-renewal-ceiling.json");
    let id = label("request:named-renew-2");
    let check = |set: &HoldSet| {
        let observed = set.time_floor_ms + 4000;
        check_transition(
            &stored("03-renewed.json"),
            set,
            std::slice::from_ref(&id),
            observed,
        )
    };
    check(&ceiling).unwrap();
    let newest = ceiling.receipts.iter_mut().find(|row| row.request_id == id);
    newest.unwrap().revision = Some(2);
    assert_refused(check(&ceiling), fit);
    assert_refused(
        HoldSet::decode(&canonical(&ceiling).unwrap(), &enrollment(), &storage()),
        "repeats a renewal revision",
    );
}

/// A late first successor extends the grant. It is then due at the floor of the commit that
/// abandons the live hold, and that commit must still carry its extended retention.
#[test]
fn a_due_grant_is_still_replaced_when_its_hold_is_abandoned() {
    let late = Draft::new(&stored("02-two-owners.json"), 1_000_000, 50, 51);
    let late = late.finish().unwrap();
    let request = label("request:named-acquire");
    let find = |set: &HoldSet| {
        let mut rows = set.receipts.iter();
        rows.find(|row| row.request_id == request).unwrap().clone()
    };
    let retained = find(&late).retain_until_ms;
    assert_eq!(retained, START + 1_304_000);

    let build = |after_ms| {
        let mut draft = Draft::new(&late, after_ms, 52, 53);
        let submitted = label("body:named-acquire");
        draft.abandon(NAMED, &submitted, START + 609_000).unwrap();
        draft
    };
    for after_ms in [1_303_999, 1_304_000, 1_304_001] {
        let ended = build(after_ms).finish().unwrap();
        let receipt = find(&ended);
        assert_eq!(receipt.result, Outcome::Abandoned);
        assert_eq!(receipt.retain_until_ms, retained);
        // The next publication makes it readable again for five minutes.
        let next = Draft::new(&ended, after_ms + 60_000, 54, 55);
        assert_eq!(
            find(&next.finish().unwrap()).retain_until_ms,
            START + after_ms + 64_000 + RECEIPT_TAIL_MS
        );
    }
    let mut lower = build(1_304_000);
    receipt(&mut lower, "named-acquire").retain_until_ms = START + 609_000;
    lower.arrange();
    assert_refused(lower.check(), "stored receipt changed");
}

#[test]
fn a_commit_drops_everything_that_is_due() {
    let due = "was not compacted";
    let ceiling = stored("12-renewal-ceiling.json");
    let mut draft = Draft::new(&ceiling, 700_000, 50, 51);
    draft.arrange();
    draft.check().unwrap();
    let id = label("request:named-renew-1");
    let old = ceiling.receipts.iter().find(|row| row.request_id == id);
    draft.set.receipts.push(old.unwrap().clone());
    draft.arrange();
    assert_refused(draft.check(), due);

    // The named hold ends at exactly this floor.
    let released = stored("04-released.json");
    let expired = || Draft::new(&released, 7_260_000, 50, 51);
    let hold = released.holds[0].clone();
    let mut kept = expired();
    kept.set.holds.push(hold.clone());
    assert_refused(kept.check(), due);
    // No member can act on a hold that compaction already removed.
    let mut ended = expired();
    ended.push(ended.receipt("release", Outcome::Released, Some(&hold)));
    ended.arrange();
    assert_refused(ended.check(), due);
    let mut abandoned = expired();
    abandoned.set.holds.push(hold.clone());
    abandoned
        .abandon(NAMED, &hold.request_sha256, abandoned.observed_ms)
        .unwrap();
    abandoned.arrange();
    assert_refused(abandoned.check(), due);
}

#[test]
fn a_commit_keeps_every_integer_portable() {
    let above = "above 2^53 - 1";
    let successor_of = |generation| {
        let mut predecessor = stored("03-renewed.json");
        predecessor.generation = generation;
        let mut draft = Draft::new(&predecessor, 120_000, 50, 51);
        draft.arrange();
        draft.check()
    };
    successor_of(MAX_INTEGER - 1).unwrap();
    assert_refused(successor_of(MAX_INTEGER), above);

    let last = MAX_INTEGER - RECEIPT_TAIL_MS;
    let mut draft = Draft::new(&stored("03-renewed.json"), last - 4000 - START, 50, 51);
    draft.arrange();
    assert_eq!(draft.observed_ms, last);
    draft.check().unwrap();
    draft.observed_ms += 1;
    assert_refused(draft.check(), above);

    let hold = &stored("08-late-commit.json").holds[0];
    let abandon = |expires_ms, generation| {
        abandon_hold(hold, None, &hold.request_sha256, expires_ms, generation)
    };
    abandon(MAX_INTEGER, MAX_INTEGER).unwrap();
    assert_refused(abandon(MAX_INTEGER + 1, MAX_INTEGER), above);
    assert_refused(abandon(MAX_INTEGER, MAX_INTEGER + 1), above);
}

/// A small deterministic generator keeps every run and failure reproducible.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % limit as u64).unwrap()
    }
}

/// Every live hold must still have room to end, and to renew up to the ceiling.
///
/// The first part counts on its own, with the numbers from the format. The second part asks
/// the production check about each hold.
fn assert_entitlements(draft: &Draft) {
    let set = &draft.set;
    let renewals_of = |hold: &StoredHold| {
        let stored = set.receipts.iter().filter(|receipt| {
            receipt.result == Outcome::Renewed && receipt.hold_id.as_ref() == Some(&hold.hold_id)
        });
        stored.count()
    };
    for (kind, pool) in [(OwnerKind::FlowReader, 496_usize), (OwnerKind::Named, 256)] {
        let stored = set.receipts.iter();
        let stored = stored.filter(|receipt| receipt.owner_kind == Some(kind));
        let mut free = pool.checked_sub(stored.count()).unwrap();
        // All holds use everything they may still use, one after the other.
        for hold in set.holds.iter().filter(|hold| hold.owner.kind() == kind) {
            let renewals = if kind == OwnerKind::Named {
                2 - renewals_of(hold)
            } else {
                0
            };
            let left = free.checked_sub(renewals + 1);
            free = left.unwrap_or_else(|| panic!("no room for {}", hold.hold_id));
        }
    }
    let spare = set.receipts.iter().filter(|row| row.owner_kind.is_none());
    assert!(spare.count() <= 16);

    let mut holds = set.holds.clone();
    let mut receipts = set.receipts.clone();
    for index in 0..holds.len() {
        let hold = holds[index].clone();
        if hold.owner.kind() == OwnerKind::Named && renewals_of(&hold) < 2 {
            receipts.push(draft.receipt("renew", Outcome::Renewed, Some(&hold)));
            check_slots(slots(&holds, &receipts)).unwrap();
            receipts.pop();
        }
        holds.swap_remove(index);
        receipts.push(draft.receipt("end", Outcome::Released, Some(&hold)));
        check_slots(slots(&holds, &receipts)).unwrap();
        receipts.pop();
        holds.push(hold);
        let last = holds.len() - 1;
        holds.swap(index, last);
    }
}

#[test]
fn random_batches_keep_the_slot_invariant_and_every_entitlement() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    let entries = (1..=6).map(small).collect::<Vec<_>>();
    let mut set = genesis(&enrollment());
    let mut after = 10_000;
    let mut names = 0_u32;
    let (mut refusals, mut renewals, mut fullest) = (0, 0, slots(&[], &[]));
    for step in 0..70_u128 {
        let publication = Ulid::from(1_000_000 + step * 2).to_string();
        let batch = Ulid::from(1_000_001 + step * 2).to_string();
        let mut draft = Draft::with_ids(&set, after, &publication, &batch);
        for _ in 0..MAX_BATCH_MEMBERS {
            names += 1;
            let name = format!("op-{names}");
            let saved = (draft.set.clone(), draft.members.clone());
            let changed = draft
                .set
                .receipts
                .iter()
                .filter(|receipt| receipt.generation == draft.set.generation)
                .filter_map(|receipt| receipt.hold_id.clone())
                .collect::<BTreeSet<_>>();
            let open = draft
                .set
                .holds
                .iter()
                .filter(|hold| !changed.contains(&hold.hold_id))
                .cloned()
                .collect::<Vec<_>>();
            let target = (!open.is_empty()).then(|| open[random.below(open.len())].clone());
            let entry = &entries[random.below(entries.len())];
            let id = hold_id(u128::from(names));
            match (random.below(10), target) {
                (0..=3, _) => draft.acquire(&id, flow_owner(), &name, 300_000, entry),
                (4 | 5, _) => draft.acquire(&id, named_owner(), &name, LATER, entry),
                (6, _) => draft.abandon_key(&name),
                (7 | 8, Some(hold)) if hold.owner.kind() == OwnerKind::Named => {
                    let stored = draft.set.receipts.iter().filter(|receipt| {
                        receipt.result == Outcome::Renewed
                            && receipt.hold_id.as_ref() == Some(&hold.hold_id)
                    });
                    if stored.count() == 2 || hold.deadline_ms == draft.set.time_floor_ms + LATER {
                        continue;
                    }
                    draft.renew(&hold.hold_id, &name, LATER);
                    renewals += 1;
                }
                (7, Some(hold)) => draft.release(&hold.hold_id, &name),
                (_, Some(hold)) => {
                    let key = START + after - 1000 + KEY_WINDOW_MS;
                    draft
                        .abandon(&hold.hold_id, &hold.request_sha256, key)
                        .unwrap();
                }
                (_, None) => continue,
            }
            let count = |kind| {
                let holds = draft.set.holds.iter();
                holds.filter(|hold| hold.owner.kind() == kind).count()
            };
            if check_slots(slots(&draft.set.holds, &draft.set.receipts)).is_err()
                || count(OwnerKind::FlowReader) > 192
                || count(OwnerKind::Named) > 64
            {
                (draft.set, draft.members) = saved;
                refusals += 1;
            }
        }
        assert_entitlements(&draft);
        let used = slots(&draft.set.holds, &draft.set.receipts);
        fullest.flow = fullest.flow.max(used.flow);
        fullest.named = fullest.named.max(used.named);
        fullest.spare = fullest.spare.max(used.spare);
        set = draft.finish().unwrap();
        after += 1000 + random.below(40_000) as u64;
    }
    // The schedule must really reach the limits it is meant to test.
    assert!(refusals > 100 && renewals > 20, "{refusals} {renewals}");
    assert!(
        fullest.flow >= 490 && fullest.named >= 250 && fullest.spare == 16,
        "{fullest:?}"
    );
}
