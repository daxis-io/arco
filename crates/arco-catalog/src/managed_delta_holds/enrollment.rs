//! The create-only record that distinguishes a lost hold set from one that never existed.

use arco_core::ScopedStorage;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(test)]
use super::encode_canonical;
use super::{ENROLLMENT_VERSION, MAX_ENROLLMENT_BYTES, decode_canonical, is_ulid, require};
use crate::error::Result;
use crate::managed_delta_snapshot::supports_local_reader_holds;

const RECORD_TYPE: &str = "arco.managed_delta_hold_enrollment";
const MAX_SCOPE_BYTES: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Authority {
    R2 { endpoint: String, bucket: String },
    Memory {},
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    pub(crate) record_type: String,
    pub(crate) version: u32,
    pub(crate) allocation_id: Uuid,
    pub(crate) authority: Authority,
    pub(crate) tenant: String,
    pub(crate) workspace: String,
    pub(crate) genesis_publication_id: String,
    pub(crate) epoch_floor: u64,
    pub(crate) created_ms: u64,
}

impl Enrollment {
    /// Decodes the exact bytes and binds them to the physical workspace they came from.
    pub(crate) fn decode(bytes: &[u8], storage: &ScopedStorage) -> Result<Self> {
        let record: Self = decode_canonical(bytes, MAX_ENROLLMENT_BYTES)?;
        record.validate(storage)?;
        Ok(record)
    }

    #[cfg(test)]
    pub(crate) fn encode(&self, storage: &ScopedStorage) -> Result<Vec<u8>> {
        self.validate(storage)?;
        encode_canonical(self, MAX_ENROLLMENT_BYTES)
    }

    fn validate(&self, storage: &ScopedStorage) -> Result<()> {
        require(
            self.record_type == RECORD_TYPE && self.version == ENROLLMENT_VERSION,
            "unsupported hold enrollment envelope",
        )?;
        require(
            !self.allocation_id.is_nil()
                && is_ulid(&self.genesis_publication_id)
                && self.epoch_floor >= 1,
            "invalid hold enrollment identity",
        )?;
        require(
            self.tenant.len() <= MAX_SCOPE_BYTES
                && self.workspace.len() <= MAX_SCOPE_BYTES
                && storage.tenant_id() == self.tenant
                && storage.scope().workspace_id() == Some(self.workspace.as_str()),
            "hold enrollment belongs to another workspace",
        )?;
        require(
            self.matches_authority(storage),
            "hold enrollment belongs to another storage authority",
        )
    }

    fn matches_authority(&self, storage: &ScopedStorage) -> bool {
        match &self.authority {
            Authority::R2 { endpoint, bucket } => {
                storage.backend().matches_r2_authority(endpoint, bucket)
            }
            Authority::Memory {} => supports_local_reader_holds(storage),
        }
    }
}
