//! What this process has seen of HEAD, so that storage which goes back in time,
//! or shows another history, is refused.
//!
//! Every read of HEAD is compared here before its next await, and every own write
//! is recorded. A HEAD is used only if it is not older than the newest one seen,
//! and if it contains the last proven root and every root seen since. The recent
//! roots in HEAD usually show that without a request.
use std::sync::{Mutex, MutexGuard};

use crate::format::{Head, HeadMetadata, Permissions, Root};
use crate::{Authority, Error, Need, Result, Session, Work, invalid};

/// Roots that were seen but are in no proven history yet. Healthy traffic needs
/// one or two. One more than this ends all use of the root in this process.
const MAX_UNPROVEN: usize = 8;

fn forked() -> Error {
    invalid("HEAD does not continue the history seen before")
}

#[derive(Default)]
pub struct Witness {
    seen: Mutex<Seen>,
    /// Proofs that need reads run one at a time, and those who wait share them.
    proof: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct Seen {
    // Keep the bounded inline pages, too. The directory alone cannot detect
    // different page bytes in two replies with the same sequence.
    latest: Option<Head>,
    observe_position: Option<PositionObserver>,
    proven: Option<Root>,
    unproven: Vec<Root>,
    lost: bool,
}

type PositionObserver = Box<dyn Fn(&Permissions) -> bool + Send + Sync>;

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Proven,
    /// A newer HEAD was seen. This reply may only have been slow.
    Old,
    /// History must show these roots first.
    Needs(Vec<Root>),
}

/// Whether `head` alone shows that its history has `root`, or that it has not.
fn shows(head: &HeadMetadata, root: &Root) -> Option<bool> {
    if root.revision >= head.current.revision {
        return Some(*root == head.current);
    }
    let first = head.recent.first()?;
    (first.revision <= root.revision).then(|| head.recent.contains(root))
}

/// A permission position never goes back, changes its entry or disappears.
fn keeps_permissions(old: Option<&Permissions>, new: Option<&Permissions>) -> bool {
    match (old, new) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(old), Some(new)) => new.sequence > old.sequence || new == old,
    }
}

impl Seen {
    fn require_root(&mut self, root: &Root) -> Result<()> {
        if self.proven.as_ref() != Some(root) && !self.unproven.contains(root) {
            if self.unproven.len() == MAX_UNPROVEN {
                self.lost = true;
                return Err(forked());
            }
            self.unproven.push(root.clone());
        }
        Ok(())
    }

    /// Compares a HEAD that was just read, and records it unless it is refused.
    fn observe(&mut self, snapshot: &Head) -> Result<Verdict> {
        let head = &snapshot.metadata;
        if self.lost {
            return Err(forked());
        }
        if let Some(previous) = &self.latest {
            let latest = &previous.metadata;
            if head.write.sequence < latest.write.sequence {
                return Ok(Verdict::Old);
            }
            let same_revision = head.current.revision == latest.current.revision;
            if (head.write.sequence == latest.write.sequence && snapshot != previous)
                || head.current.revision < latest.current.revision
                || (same_revision && head.current != latest.current)
                || !keeps_permissions(latest.permissions.as_ref(), head.permissions.as_ref())
            {
                return Err(forked());
            }
        }
        let mut needed = Vec::new();
        for root in self.proven.iter().chain(&self.unproven) {
            match shows(head, root) {
                Some(true) => {}
                Some(false) => return Err(forked()),
                None => needed.push(root.clone()),
            }
        }
        // A proof or root-page read can fail before the caller receives HEAD.
        // Register a changed position in observation order, before either read.
        if let Some(position) = &head.permissions
            && let Some(observe) = &self.observe_position
            && self
                .latest
                .as_ref()
                .and_then(|old| old.metadata.permissions.as_ref())
                != Some(position)
            && !observe(position)
        {
            self.lost = true;
            return Err(forked());
        }
        self.latest = Some(snapshot.clone());
        if needed.is_empty() {
            self.proven = Some(head.current.clone());
            self.unproven.clear();
            return Ok(Verdict::Proven);
        }
        // This HEAD stands for the roots that it shows. It must itself be in every
        // later history, also if its proof is never finished.
        self.unproven.retain(|root| needed.contains(root));
        self.require_root(&head.current)?;
        Ok(Verdict::Needs(needed))
    }

    /// Records that the history of `head` has the `needed` roots. Returns whether
    /// `head` is still the newest one.
    fn prove(&mut self, head: &HeadMetadata, needed: &[Root]) -> bool {
        // A late write reply can add an obligation while we read a pack,
        // even when the newest HEAD has not changed. Pin again in that case.
        if self.lost
            || !self.is_latest(head)
            || self
                .unproven
                .iter()
                .any(|root| *root != head.current && !needed.contains(root))
        {
            return false;
        }
        self.proven = Some(head.current.clone());
        self.unproven.clear();
        true
    }

    /// Records an own successful write. It followed a HEAD that was proven, so it
    /// is proven too, unless a newer HEAD was read before this reply arrived.
    fn wrote(&mut self, snapshot: &Head) -> Result<bool> {
        let head = &snapshot.metadata;
        if self.lost {
            return Err(forked());
        }
        let newer = self
            .latest
            .as_ref()
            .filter(|latest| latest.metadata.write.sequence >= head.write.sequence);
        let Some(newer) = newer else {
            if !self.unproven.is_empty() {
                // An older write reply arrived after we pinned the base.
                return Ok(self.observe(snapshot)? == Verdict::Proven);
            }
            self.latest = Some(snapshot.clone());
            self.proven = Some(head.current.clone());
            return Ok(true);
        };
        if newer == snapshot {
            return Ok(self.unproven.is_empty());
        }
        let newer = &newer.metadata;
        // A successful write is evidence even if another reply arrived first.
        // Contradictory histories cannot both be trusted on subsequent pins.
        if newer.write.sequence == head.write.sequence
            || !keeps_permissions(head.permissions.as_ref(), newer.permissions.as_ref())
        {
            self.lost = true;
            return Err(forked());
        }
        match shows(newer, &head.current) {
            Some(true) => {}
            Some(false) => {
                self.lost = true;
                return Err(forked());
            }
            None => self.require_root(&head.current)?,
        }
        Ok(false)
    }

    fn is_latest(&self, head: &HeadMetadata) -> bool {
        self.latest
            .as_ref()
            .is_some_and(|latest| latest.metadata.write.sequence == head.write.sequence)
    }
}

impl Witness {
    fn seen(&self) -> Result<MutexGuard<'_, Seen>> {
        self.seen.lock().map_err(|_| invalid("HEAD witness lock"))
    }

    fn observe(&self, head: &Head) -> Result<Verdict> {
        self.seen()?.observe(head)
    }
}

impl Authority {
    /// Connects a fresh physical HEAD verifier to its ledger witness. The
    /// callback records each new position synchronously under the witness lock.
    /// It must not perform I/O or reenter this authority. Returning false
    /// permanently refuses this binding because a position was lost.
    ///
    /// # Errors
    /// Refuses replacement or registration after the first observed HEAD.
    pub fn observe_permission_reads(
        &self,
        observe: impl Fn(&Permissions) -> bool + Send + Sync + 'static,
    ) -> Result<()> {
        let mut seen = self.context.witness.seen()?;
        if seen.latest.is_some() || seen.observe_position.is_some() {
            return Err(invalid("permission observer requires a new binding"));
        }
        seen.observe_position = Some(Box::new(observe));
        Ok(())
    }

    /// Compares the HEAD of `session` with everything seen before. `false` means
    /// that a newer one was seen meanwhile.
    pub(super) async fn witnessed(&self, session: &mut Session) -> Result<bool> {
        let witness = &self.context.witness;
        match witness.observe(&session.head)? {
            Verdict::Proven => return Ok(true),
            Verdict::Old => return Ok(false),
            Verdict::Needs(_) => {}
        }
        let _turn = witness.proof.lock().await;
        // Another caller may have proven it, or seen a newer one, in the meantime.
        let needed = match witness.observe(&session.head)? {
            Verdict::Proven => return Ok(true),
            Verdict::Old => return Ok(false),
            Verdict::Needs(needed) => needed,
        };
        // The proof has its own read limit.
        let mut reader = Session::new(
            session.head.clone(),
            session.version.clone(),
            Work::default(),
        );
        let proof = self.contains(&needed, &mut reader).await;
        session.work.add(&reader.work);
        proof?;
        Ok(witness.seen()?.prove(&session.head.metadata, &needed))
    }

    async fn contains(&self, roots: &[Root], reader: &mut Session) -> Result<()> {
        for root in roots {
            if self.root_at(root.revision, Need::Root, reader).await? != *root {
                return Err(forked());
            }
        }
        Ok(())
    }

    /// Records an own successful HEAD write. If a newer HEAD was read before this
    /// reply, the write counts only once the newest history shows it.
    pub(super) async fn wrote(&self, head: &Head, work: &mut Work) -> Result<()> {
        let recorded = self
            .context
            .witness
            .seen()
            .and_then(|mut seen| seen.wrote(head));
        match recorded {
            Ok(true) => Ok(()),
            Ok(false) => {
                let session = self.pin().await.map_err(|_| Error::Ambiguous)?;
                work.add(&session.work);
                Ok(())
            }
            Err(_) => Err(Error::Ambiguous),
        }
    }
}

#[cfg(test)]
impl Authority {
    /// Lets a test read a HEAD that it changed, with a warm cache.
    pub(super) fn forget_head(&self) {
        *self.context.witness.seen.lock().unwrap() = Seen::default();
    }

    /// The number of roots that wait for a proof.
    pub(super) fn unproven_roots(&self) -> usize {
        self.context.witness.seen.lock().unwrap().unproven.len()
    }
}
