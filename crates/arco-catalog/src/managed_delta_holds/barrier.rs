//! Hold sets that follow from stored records alone, without a clock.

use arco_core::ScopedStorage;

use super::enrollment::Enrollment;
use super::root::{Accounting, HoldSet, PublicationKind, RECORD_TYPE, Receipt};
use super::{
    ENCODER, MAX_ENROLLMENT_BYTES, POLICY_VERSION, RECEIPT_TAIL_MS, encode_canonical, require,
    sha256_hex,
};
use crate::error::Result;
use crate::retention_coordination::hold_intent::ArmedHoldPublicationIntent;

/// The values that a publication fixes before it arms.
pub struct PlannedPublication<'a> {
    pub(crate) publication_id: &'a str,
    pub(crate) batch_id: &'a str,
    pub(crate) time_floor_ms: u64,
    pub(crate) observed_ms: u64,
}

/// Generation 1 follows completely from the enrollment.
pub fn genesis(enrollment: &Enrollment) -> HoldSet {
    HoldSet {
        record_type: RECORD_TYPE.into(),
        version: 1,
        encoder: ENCODER.into(),
        policy_version: POLICY_VERSION,
        allocation_id: enrollment.allocation_id,
        tenant: enrollment.tenant.clone(),
        workspace: enrollment.workspace.clone(),
        generation: 1,
        publication_id: enrollment.genesis_publication_id.clone(),
        publication_kind: PublicationKind::Genesis,
        previous: None,
        batch_id: enrollment.genesis_publication_id.clone(),
        time_floor_ms: enrollment.created_ms,
        accounting: Accounting::default(),
        holds: Vec::new(),
        descriptors: Vec::new(),
        receipts: Vec::new(),
    }
}

/// Keeps results of the settled predecessor readable from the first successor's reading.
pub fn apply_receipt_rule(
    receipts: &mut [Receipt],
    predecessor_generation: u64,
    observed_ms: u64,
) -> Result<()> {
    let readable = observed_ms.checked_add(RECEIPT_TAIL_MS);
    require(readable.is_some(), "receipt retention overflows")?;
    for receipt in receipts {
        if receipt.generation == predecessor_generation {
            receipt.retain_until_ms = receipt
                .retain_until_ms
                .max(readable.unwrap_or(receipt.retain_until_ms));
        }
    }
    Ok(())
}

/// Builds the successor that changes no hold and defeats a delayed candidate.
pub fn barrier(
    predecessor: &HoldSet,
    publication: &PlannedPublication<'_>,
    storage: &ScopedStorage,
) -> Result<HoldSet> {
    let generation = predecessor.generation.checked_add(1);
    require(
        publication.time_floor_ms >= predecessor.time_floor_ms
            && publication.time_floor_ms <= publication.observed_ms,
        "publication time does not follow its predecessor",
    )?;
    require(generation.is_some(), "hold set generations are exhausted")?;
    let mut set = HoldSet {
        generation: generation.unwrap_or_default(),
        publication_id: publication.publication_id.into(),
        publication_kind: PublicationKind::Barrier,
        previous: Some(predecessor.as_previous()?),
        batch_id: publication.batch_id.into(),
        time_floor_ms: publication.time_floor_ms,
        ..predecessor.clone()
    };
    apply_receipt_rule(
        &mut set.receipts,
        predecessor.generation,
        publication.observed_ms,
    )?;
    set.accounting = set.measure(storage)?;
    Ok(set)
}

/// Rebuilds the exact barrier bytes that an armed intent promised.
///
/// `settled_sha256` is the digest in the epoch's witness and `batch_id` its operation ID.
pub fn rebuild_barrier(
    predecessor: &[u8],
    settled_sha256: &str,
    batch_id: &str,
    intent: &ArmedHoldPublicationIntent,
    enrollment: &Enrollment,
    storage: &ScopedStorage,
) -> Result<Vec<u8>> {
    intent.validate()?;
    let enrolled = sha256_hex(&encode_canonical(enrollment, MAX_ENROLLMENT_BYTES)?);
    require(
        intent.enrollment_sha256 == enrolled,
        "hold intent belongs to another enrollment",
    )?;
    require(
        sha256_hex(predecessor) == settled_sha256,
        "barrier predecessor is not the settled hold set",
    )?;
    let predecessor = HoldSet::decode(predecessor, enrollment, storage)?;
    let bytes = barrier(
        &predecessor,
        &PlannedPublication {
            publication_id: &intent.barrier.publication_id,
            batch_id,
            time_floor_ms: intent.time_floor_ms,
            observed_ms: intent.observed_ms,
        },
        storage,
    )?
    .encode(enrollment, storage)?;
    require(
        sha256_hex(&bytes) == intent.barrier.sha256
            && bytes.len() as u64 == intent.barrier.byte_size,
        "rebuilt barrier differs from the armed intent",
    )?;
    Ok(bytes)
}
