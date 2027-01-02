//! The armed intent of one hold set publication. Never a capability to publish.

use std::collections::BTreeSet;

use arco_core::managed_delta_snapshot::is_snapshot_digest;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::managed_delta_holds::{
    ENCODER, MAX_BATCH_MEMBERS, MAX_HOLD_SET_BYTES, is_ulid, portable, require,
};

/// The newest intent version that this build reads.
pub const VERSION: u32 = 1;
const INTENT_TYPE: &str = "arco.managed_delta_hold.publication-intent";
const MAX_ETAG_BYTES: usize = 1024;

/// One of the two hold sets that may follow the predecessor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlannedHoldSet {
    pub(crate) publication_id: String,
    pub(crate) sha256: String,
    pub(crate) byte_size: u64,
}

/// The epoch around it supplies the predecessor, next generation and batch ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmedHoldPublicationIntent {
    pub(crate) intent_type: String,
    pub(crate) version: u32,
    pub(crate) encoder: String,
    pub(crate) enrollment_sha256: String,
    pub(crate) predecessor_etag: String,
    pub(crate) candidate: PlannedHoldSet,
    pub(crate) barrier: PlannedHoldSet,
    pub(crate) time_floor_ms: u64,
    pub(crate) observed_ms: u64,
    pub(crate) request_ids: Vec<String>,
}

impl PlannedHoldSet {
    fn is_valid(&self) -> bool {
        is_ulid(&self.publication_id)
            && is_snapshot_digest(&self.sha256)
            && (1..=MAX_HOLD_SET_BYTES as u64).contains(&self.byte_size)
    }
}

impl ArmedHoldPublicationIntent {
    pub(crate) fn validate(&self) -> Result<()> {
        require(
            self.intent_type == INTENT_TYPE && self.version == VERSION && self.encoder == ENCODER,
            "unsupported hold publication intent envelope",
        )?;
        require(
            is_snapshot_digest(&self.enrollment_sha256)
                && (1..=MAX_ETAG_BYTES).contains(&self.predecessor_etag.len())
                && self
                    .predecessor_etag
                    .bytes()
                    .all(|byte| (b' '..=b'~').contains(&byte)),
            "invalid hold publication predecessor",
        )?;
        require(
            self.candidate.is_valid()
                && self.barrier.is_valid()
                && self.candidate.publication_id != self.barrier.publication_id
                && self.candidate.sha256 != self.barrier.sha256,
            "hold publication needs two distinct valid outcomes",
        )?;
        require(
            self.time_floor_ms <= self.observed_ms,
            "hold publication observed a time before its floor",
        )?;
        portable(Some(self.observed_ms))?;
        let sorted = self.request_ids.iter().collect::<BTreeSet<_>>();
        require(
            self.request_ids.len() <= MAX_BATCH_MEMBERS
                && self.request_ids.iter().all(|id| is_snapshot_digest(id))
                && sorted.into_iter().eq(&self.request_ids),
            "hold publication members are invalid, unsorted or too many",
        )
    }
}
