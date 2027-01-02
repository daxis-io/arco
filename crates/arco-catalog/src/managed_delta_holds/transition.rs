//! The rules between one settled hold set and the commit that follows it.

use std::collections::BTreeMap;

use super::barrier::apply_receipt_rule;
use super::root::{HoldSet, Outcome, PublicationKind, Receipt, StoredHold};
use super::{KEY_WINDOW_MS, MAX_BATCH_MEMBERS, portable, require};
use crate::error::{CatalogError, Result};

/// Builds the receipt of an acquisition that its requester abandoned while the hold existed.
///
/// `stored` is the hold's `granted` receipt from the predecessor, after the receipt rule and
/// before compaction. It is used even when it is due in this same publication. Without one,
/// the digest still comes from the hold. A request with another digest is a conflict.
pub fn abandon_hold(
    hold: &StoredHold,
    stored: Option<&Receipt>,
    submitted_sha256: &str,
    expires_ms: u64,
    generation: u64,
) -> Result<Receipt> {
    if submitted_sha256 != hold.request_sha256 {
        return Err(CatalogError::PreconditionFailed {
            message: "abandon request differs from the acquisition".into(),
        });
    }
    portable(Some(generation))?;
    portable(Some(expires_ms))?;
    Ok(Receipt {
        request_id: hold.request_id.clone(),
        request_sha256: hold.request_sha256.clone(),
        owner_kind: Some(hold.owner.kind()),
        result: Outcome::Abandoned,
        hold_id: Some(hold.hold_id.clone()),
        revision: Some(hold.revision),
        deadline_ms: None,
        descriptor_sha256: None,
        snapshot_id: None,
        expires_ms: stored.map_or(expires_ms, |receipt| receipt.expires_ms),
        generation,
        retain_until_ms: stored.map_or(expires_ms, |receipt| receipt.retain_until_ms),
    })
}

/// Checks a commit against its exact predecessor before it is armed.
///
/// Both sets must already be valid on their own. A barrier is rebuilt instead.
pub fn check_transition(
    predecessor: &HoldSet,
    successor: &HoldSet,
    request_ids: &[String],
    observed_ms: u64,
) -> Result<()> {
    require(
        successor.publication_kind == PublicationKind::Commit
            && successor.previous.as_ref() == Some(&predecessor.as_previous()?)
            && successor.generation == portable(predecessor.generation.checked_add(1))?
            && successor.batch_id != predecessor.batch_id,
        "commit does not follow its predecessor",
    )?;
    require(
        successor.time_floor_ms >= predecessor.time_floor_ms
            && successor.time_floor_ms <= observed_ms,
        "publication time does not follow its predecessor",
    )?;
    let transition = Transition {
        before: index(&predecessor.holds),
        after: index(&successor.holds),
        results: member_results(successor, request_ids, observed_ms)?,
        predecessor,
        successor,
        observed_ms,
    };
    transition.check_holds()?;
    transition.check_receipts()
}

fn index(holds: &[StoredHold]) -> BTreeMap<&str, &StoredHold> {
    holds
        .iter()
        .map(|hold| (hold.hold_id.as_str(), hold))
        .collect()
}

/// Matches the batch members with the receipts of the new generation, by hold.
fn member_results<'a>(
    successor: &'a HoldSet,
    request_ids: &[String],
    observed_ms: u64,
) -> Result<BTreeMap<&'a str, &'a Receipt>> {
    let members = successor
        .receipts
        .iter()
        .filter(|receipt| receipt.generation == successor.generation)
        .collect::<Vec<_>>();
    require(
        members.len() <= MAX_BATCH_MEMBERS
            && members
                .iter()
                .map(|receipt| &receipt.request_id)
                .eq(request_ids),
        "batch members differ from the new receipts",
    )?;
    let mut by_hold = BTreeMap::new();
    for receipt in members {
        // The key was issued no later than now, and a new effect needs a live key.
        let issued = receipt.expires_ms.saturating_sub(KEY_WINDOW_MS) <= observed_ms;
        let live = match (receipt.result, &receipt.hold_id) {
            (Outcome::Abandoned, Some(_)) => true,
            (Outcome::Abandoned, None) => successor.time_floor_ms < receipt.expires_ms,
            _ => observed_ms < receipt.expires_ms,
        };
        require(issued && live, "batch member key is not valid now")?;
        if let Some(hold) = &receipt.hold_id {
            require(
                by_hold.insert(hold.as_str(), receipt).is_none(),
                "a batch changes one hold twice",
            )?;
        }
    }
    Ok(by_hold)
}

struct Transition<'a> {
    predecessor: &'a HoldSet,
    successor: &'a HoldSet,
    before: BTreeMap<&'a str, &'a StoredHold>,
    after: BTreeMap<&'a str, &'a StoredHold>,
    results: BTreeMap<&'a str, &'a Receipt>,
    observed_ms: u64,
}

impl Transition<'_> {
    fn check_holds(&self) -> Result<()> {
        for (id, hold) in &self.before {
            let result = self.results.get(id).map(|receipt| receipt.result);
            if hold.deadline_ms <= self.successor.time_floor_ms {
                // Compaction comes before the members, so none of them can name this hold.
                require(
                    result.is_none() && !self.after.contains_key(id),
                    "an expired hold was not compacted",
                )?;
                continue;
            }
            match self.after.get(id) {
                Some(next) => self.check_kept(hold, next, result)?,
                None => require(
                    matches!(result, Some(Outcome::Released | Outcome::Abandoned)),
                    "a live hold was removed without a result",
                )?,
            }
        }
        for (id, hold) in &self.after {
            if !self.before.contains_key(id) {
                let known = self
                    .predecessor
                    .receipts
                    .iter()
                    .any(|receipt| receipt.hold_id.as_deref() == Some(*id));
                require(
                    !known
                        && self.results.get(id).map(|receipt| receipt.result)
                            == Some(Outcome::Granted)
                        && hold.revision == 1
                        && hold.created_ms == self.successor.time_floor_ms,
                    "a hold appeared without its own grant",
                )?;
            }
        }
        Ok(())
    }

    fn check_kept(
        &self,
        hold: &StoredHold,
        next: &StoredHold,
        result: Option<Outcome>,
    ) -> Result<()> {
        if result != Some(Outcome::Renewed) {
            return require(
                result.is_none() && hold == next,
                "a hold changed without a renewal",
            );
        }
        let renewed = StoredHold {
            revision: hold.revision.saturating_add(1),
            changed_ms: self.successor.time_floor_ms,
            deadline_ms: next.deadline_ms,
            ..hold.clone()
        };
        let old_deadline_ms = hold.deadline_ms;
        require(
            *next == renewed
                && next.deadline_ms > old_deadline_ms
                && self.observed_ms < old_deadline_ms,
            "invalid renewal of a live hold",
        )
    }

    fn check_receipts(&self) -> Result<()> {
        let mut carried = self.predecessor.receipts.clone();
        apply_receipt_rule(&mut carried, self.predecessor.generation, self.observed_ms)?;
        let mut next = self
            .successor
            .receipts
            .iter()
            .map(|receipt| (receipt.request_id.as_str(), receipt))
            .collect::<BTreeMap<_, _>>();
        for receipt in &carried {
            match next.remove(receipt.request_id.as_str()) {
                Some(kept) if kept == receipt => require(
                    receipt.retain_until_ms > self.successor.time_floor_ms,
                    "a due receipt was not compacted",
                )?,
                Some(changed) => self.check_replaced(receipt, changed)?,
                None => require(
                    receipt.retain_until_ms <= self.successor.time_floor_ms,
                    "a receipt was dropped before its time",
                )?,
            }
        }
        next.into_values()
            .try_for_each(|receipt| self.check_new(receipt))
    }

    /// Only an abandoned acquisition may replace its stored receipt.
    fn check_replaced(&self, stored: &Receipt, changed: &Receipt) -> Result<()> {
        let hold = stored
            .hold_id
            .as_deref()
            .and_then(|id| self.before.get(id))
            .filter(|_| stored.result == Outcome::Granted);
        let expected = hold
            .map(|hold| {
                abandon_hold(
                    hold,
                    Some(stored),
                    &hold.request_sha256,
                    stored.expires_ms,
                    self.successor.generation,
                )
            })
            .transpose()?;
        require(
            expected.as_ref() == Some(changed),
            "a stored receipt changed",
        )
    }

    fn check_new(&self, receipt: &Receipt) -> Result<()> {
        require(
            receipt.generation == self.successor.generation
                && receipt.retain_until_ms == receipt.expires_ms,
            "a new receipt has an old generation or a raised retention",
        )?;
        let id = receipt.hold_id.as_deref();
        let before = id.and_then(|id| self.before.get(id));
        let after = id.and_then(|id| self.after.get(id));
        let valid = match receipt.result {
            Outcome::Granted => before.is_none() && after.is_some(),
            Outcome::Renewed => {
                before.is_some()
                    && after.is_some_and(|hold| {
                        receipt.revision == Some(hold.revision)
                            && receipt.deadline_ms == Some(hold.deadline_ms)
                    })
            }
            Outcome::Released => {
                after.is_none()
                    && before.is_some_and(|hold| {
                        receipt.revision == Some(hold.revision)
                            && receipt.owner_kind == Some(hold.owner.kind())
                            && receipt.request_id != hold.request_id
                    })
            }
            Outcome::Abandoned => match (id, before) {
                (None, _) => !self
                    .before
                    .values()
                    .any(|hold| hold.request_id == receipt.request_id),
                (Some(_), Some(hold)) => {
                    after.is_none()
                        && abandon_hold(
                            hold,
                            None,
                            &receipt.request_sha256,
                            receipt.expires_ms,
                            receipt.generation,
                        )? == *receipt
                }
                (Some(_), None) => false,
            },
        };
        require(valid, "a new receipt does not fit the change")
    }
}
