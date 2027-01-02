//! Reads the selected hold set for collectors and for reports about protection.

use std::collections::BTreeSet;

use arco_core::{ScopedStorage, StorageBackend as _};

use super::barrier::genesis;
use super::enrollment::Enrollment;
use super::root::{HoldSet, StoredHold};
use super::time::{Attempt, ClockBounds, ClockReading, is_protected};
use super::{
    ENROLLMENT_PATH, HOLD_SET_PATH, MAX_ENROLLMENT_BYTES, MAX_HOLD_SET_BYTES, canonical, sha256_hex,
};
use crate::error::{CatalogError, Result};
use crate::retention_coordination::{
    HoldSetEpoch, HoldSetWitness, RETENTION_MUTATION_EPOCH_PATH, read_hold_set_epoch,
};
use crate::workspace_io_budget::WorkspaceIoBudget;

/// The settled hold set of an enrolled workspace.
pub struct LoadedHoldSet {
    pub(crate) witness: HoldSetWitness,
    pub(crate) set: HoldSet,
    /// Path, version and size of the enrollment and the root.
    pub(crate) records: [(String, String, u64); 2],
}

/// A state that no collector may pass. It is not a lost race, so callers must not defer on
/// it: the worker retries `PreconditionFailed` and `CasFailed` silently, but not this.
fn blocked<T>(state: &str) -> Result<T> {
    Err(CatalogError::InvariantViolation {
        message: format!("managed Delta hold protection is unavailable: {state}"),
    })
}

/// Returns `None` for a workspace that never enrolled, and otherwise the set that the epoch
/// names. Every other combination of the three records is an error.
///
/// A collector calls this under its own claim, so another operation may be in flight. Only an
/// armed hold publication can change the root, and that state is an error.
pub async fn load_hold_set(
    storage: &ScopedStorage,
    budget: &mut WorkspaceIoBudget,
) -> Result<Option<LoadedHoldSet>> {
    if storage.scope().workspace_id().is_none() {
        return Ok(None);
    }
    let epoch = read_hold_set_epoch(storage, budget).await?;
    let enrollment = budget
        .read_optional_exact_record(storage, ENROLLMENT_PATH, MAX_ENROLLMENT_BYTES)
        .await?;
    let has_witness = epoch.as_ref().is_some_and(|epoch| epoch.witness.is_some());
    if enrollment.is_none() && !has_witness {
        // The enrollment is written first and never removed, so its absence alone proves
        // that no hold existed at that moment. The epoch needs no second look.
        return if budget.head(storage, HOLD_SET_PATH).await?.is_none() {
            Ok(None)
        } else {
            blocked("a hold set exists without an enrollment")
        };
    }
    let root = budget
        .read_optional_exact_record(storage, HOLD_SET_PATH, MAX_HOLD_SET_BYTES)
        .await?;
    // An equal version means equal bytes, so the second look needs no body.
    let after = budget.head(storage, RETENTION_MUTATION_EPOCH_PATH).await?;
    if after.map(|meta| meta.version) != epoch.as_ref().map(|epoch| epoch.version.clone()) {
        return Err(CatalogError::CasFailed {
            message: "retention mutation epoch changed while the hold set was read".into(),
        });
    }
    let Some((enrollment_bytes, enrollment_version)) = enrollment else {
        return blocked("the enrollment is missing");
    };
    let enrollment = Enrollment::decode(&enrollment_bytes, storage)?;
    let root_bytes = root.as_ref().map(|(bytes, _)| bytes.as_ref());
    let witness = selected_witness(epoch, &enrollment, root_bytes)?;
    let Some((root_bytes, root_version)) = root else {
        return blocked("the selected hold set is missing");
    };
    let mismatch = "the hold set differs from the epoch witness";
    if sha256_hex(&root_bytes) != witness.root_sha256 {
        return blocked(mismatch);
    }
    // The decoded rows and the encoding that the decoder compares.
    budget.reserve_bytes(root_bytes.len().saturating_mul(2))?;
    let set = HoldSet::decode(&root_bytes, &enrollment, storage)?;
    if set.generation != witness.generation || set.publication_id != witness.publication_id {
        return blocked(mismatch);
    }
    Ok(Some(LoadedHoldSet {
        witness,
        set,
        records: [
            (
                ENROLLMENT_PATH.into(),
                enrollment_version,
                enrollment_bytes.len() as u64,
            ),
            (HOLD_SET_PATH.into(), root_version, root_bytes.len() as u64),
        ],
    }))
}

/// A claim adds one to the number that it finds. Without this correction, the claim of a
/// collector would hide a number that is still at the floor.
fn require_later_epoch(
    witness: &HoldSetWitness,
    number: u64,
    in_flight: bool,
    enrollment: &Enrollment,
) -> Result<()> {
    let settled = number.saturating_sub(u64::from(in_flight));
    if witness.allocation_id == enrollment.allocation_id && settled > enrollment.epoch_floor {
        Ok(())
    } else {
        blocked("the epoch witness belongs to another enrollment")
    }
}

/// Requires that an epoch with this witness is later than the enrollment. Every claim and
/// recovery checks this before it writes, because its write raises or settles the number and
/// would make an epoch at the floor look valid. It does not read the root.
///
/// The enrollment never changes, so one request without a second look is enough.
pub async fn require_witness_after_enrollment(
    storage: &ScopedStorage,
    witness: &HoldSetWitness,
    number: u64,
    in_flight: bool,
    budget: &mut WorkspaceIoBudget,
) -> Result<()> {
    let probe = MAX_ENROLLMENT_BYTES + 1;
    budget.reserve_bytes(probe)?;
    budget.charge_operations(1)?;
    let bytes = match storage.get_range(ENROLLMENT_PATH, 0..probe as u64).await {
        Ok(bytes) => bytes,
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            return blocked("the enrollment is missing");
        }
        Err(error) => return Err(error.into()),
    };
    let enrollment = Enrollment::decode(&bytes, storage)?;
    require_later_epoch(witness, number, in_flight, &enrollment)
}

/// Checks the epoch against a valid enrollment and returns the witness of a settled set.
fn selected_witness(
    epoch: Option<HoldSetEpoch>,
    enrollment: &Enrollment,
    root: Option<&[u8]>,
) -> Result<HoldSetWitness> {
    let Some(epoch) = epoch else {
        return blocked("the retention mutation epoch is missing");
    };
    let Some(witness) = epoch.witness else {
        let first = canonical(&genesis(enrollment))?;
        return if epoch.number < enrollment.epoch_floor || root.is_some_and(|root| root != first) {
            blocked("the retention mutation epoch was rewound")
        } else if epoch.in_flight {
            blocked("an older operation must finish before the enrollment can")
        } else {
            blocked("the enrollment is incomplete")
        };
    };
    require_later_epoch(&witness, epoch.number, epoch.in_flight, enrollment)?;
    if let Some(intent) = epoch.armed {
        let outcomes = [
            &witness.root_sha256,
            &intent.candidate.sha256,
            &intent.barrier.sha256,
        ];
        return if root.is_some_and(|root| outcomes.contains(&&sha256_hex(root))) {
            blocked("an unresolved hold publication needs hold recovery")
        } else {
            blocked("the hold set is neither outcome of the armed publication")
        };
    }
    Ok(witness)
}

impl LoadedHoldSet {
    /// The holds that protect their files now. Without a usable clock that is every row.
    pub(crate) fn live_holds(
        &self,
        clock: Option<ClockReading>,
    ) -> impl Iterator<Item = &StoredHold> {
        let clock = ClockBounds::new(clock, self.set.time_floor_ms);
        // `load_hold_set` refuses an armed publication, so no attempt is open here.
        self.set
            .holds
            .iter()
            .filter(move |hold| is_protected(hold.deadline_ms, Attempt::Settled, clock))
    }

    /// The exact log and data files of one hold.
    pub(crate) fn source_paths(
        &self,
        hold: &StoredHold,
        storage: &ScopedStorage,
    ) -> Result<Vec<String>> {
        let entry = self
            .set
            .descriptors
            .iter()
            .find(|entry| entry.sha256 == hold.descriptor_sha256);
        let Some(entry) = entry else {
            return blocked("a hold has no descriptor");
        };
        let reference = entry.descriptor.reference(storage, entry.sha256.clone())?;
        entry.descriptor.source_paths(&reference)
    }

    /// Every file of a live hold once, with the keys of both records.
    pub(crate) fn protected_paths(
        &self,
        clock: Option<ClockReading>,
        storage: &ScopedStorage,
    ) -> Result<BTreeSet<String>> {
        let mut paths = BTreeSet::from([ENROLLMENT_PATH.to_owned(), HOLD_SET_PATH.to_owned()]);
        let mut seen = BTreeSet::new();
        for hold in self.live_holds(clock) {
            if seen.insert(hold.descriptor_sha256.as_str()) {
                paths.extend(self.source_paths(hold, storage)?);
            }
        }
        Ok(paths)
    }
}
