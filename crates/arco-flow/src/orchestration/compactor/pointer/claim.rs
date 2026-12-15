//! Takeover of the physical workspace pointer while preserving its logical bytes.

use std::num::NonZeroU64;

use arco_core::lock::LockGuard;
use arco_core::{DistributedLock, ScopedStorage, StorageBackend, WritePrecondition, WriteResult};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;

use super::{DecodedPointer, LogicalPointer, PointerClaim, PointerEnvelope, ReadPointer};
use crate::error::{Error, Result};
use crate::paths::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};

pub(in crate::orchestration) struct ClaimedPointer<'a> {
    pub decoded: DecodedPointer,
    pub version: String,
    identity: PointerClaim,
    guard: &'a LockGuard<dyn StorageBackend>,
}

impl<'a> ClaimedPointer<'a> {
    pub(in crate::orchestration) async fn acquire(
        storage: &ScopedStorage,
        guard: &'a LockGuard<dyn StorageBackend>,
    ) -> Result<Self> {
        let lease_sequence = NonZeroU64::new(guard.fencing_token().sequence())
            .ok_or_else(|| refused("missing orchestration lease sequence"))?;
        let acquisition_id = guard
            .acquisition_id()
            .ok_or_else(|| refused("missing orchestration lease acquisition identity"))?;
        let identity = PointerClaim {
            lease_sequence,
            acquisition_id: acquisition_id.to_string(),
        };
        validate_lock(storage, guard).await?;
        let (decoded, version) = read(storage).await?;
        let expected = (lease_sequence, identity.acquisition_id.as_str());
        let resume = decoded.claim() == Some(expected);
        let selected_epoch = match &decoded.logical {
            LogicalPointer::Selected(pointer) => pointer.epoch,
            LogicalPointer::Pending => 0,
        };
        if lease_sequence.get() < selected_epoch
            || (!resume
                && (lease_sequence.get() == selected_epoch
                    || decoded
                        .claim()
                        .is_some_and(|(sequence, _)| sequence >= lease_sequence)))
        {
            return Err(refused(
                "orchestration lease did not advance the pointer claim",
            ));
        }

        let mut claimed = Self {
            decoded,
            version,
            identity,
            guard,
        };
        if !resume {
            let bytes = claimed.wrap(&claimed.decoded.logical_bytes)?;
            claimed.validate_lock(storage).await?;
            let response = storage
                .put_raw(
                    orchestration_manifest_pointer_path(),
                    bytes,
                    WritePrecondition::MatchesVersion(claimed.version.clone()),
                )
                .await;
            let returned_version = match &response {
                Ok(WriteResult::Success { version }) => Some(version.as_str()),
                Ok(WriteResult::PreconditionFailed { .. }) => {
                    return Err(refused("orchestration pointer changed before claim"));
                }
                Err(_) => None,
            };
            let (observed, observed_version) = match read(storage).await {
                Ok(observed) => observed,
                Err(error) => return Err(response.err().map_or(error, Error::from)),
            };
            if !claimed.owns(&observed) || observed.logical_bytes != claimed.decoded.logical_bytes {
                return Err(response.err().map_or_else(
                    || refused("orchestration pointer claim was not selected"),
                    Error::from,
                ));
            }
            if observed_version == claimed.version
                || returned_version.is_some_and(|version| version != observed_version)
            {
                return Err(refused(
                    "orchestration pointer claim produced an unusable CAS token",
                ));
            }
            claimed.version = observed_version;
            claimed.decoded = observed;
        }
        claimed.validate_lock(storage).await?;
        Ok(claimed)
    }

    pub(in crate::orchestration) async fn validate_lock(
        &self,
        storage: &ScopedStorage,
    ) -> Result<()> {
        validate_lock(storage, self.guard).await
    }

    pub(in crate::orchestration) fn wrap(&self, logical: &[u8]) -> Result<Bytes> {
        let envelope = PointerEnvelope {
            envelope_version: 1,
            logical_pointer_base64: STANDARD.encode(logical),
            claim: PointerClaim {
                lease_sequence: self.identity.lease_sequence,
                acquisition_id: self.identity.acquisition_id.clone(),
            },
        };
        serde_json::to_vec(&envelope)
            .map(Bytes::from)
            .map_err(|error| Error::serialization(error.to_string()))
    }

    fn owns(&self, decoded: &DecodedPointer) -> bool {
        decoded.claim()
            == Some((
                self.identity.lease_sequence,
                self.identity.acquisition_id.as_str(),
            ))
    }

    pub(in crate::orchestration) async fn verify(
        &self,
        storage: &ScopedStorage,
        version: &str,
    ) -> Result<DecodedPointer> {
        let (decoded, observed_version) = read(storage).await?;
        if observed_version != version
            || !self.owns(&decoded)
            || (version == self.version && decoded.logical_bytes != self.decoded.logical_bytes)
        {
            return Err(refused(
                "orchestration pointer no longer matches the pinned claim",
            ));
        }
        self.validate_lock(storage).await?;
        Ok(decoded)
    }
}

async fn read(storage: &ScopedStorage) -> Result<(DecodedPointer, String)> {
    let observation = super::read(storage, ReadPointer::Claim).await?;
    let version = observation
        .physical_version
        .ok_or_else(|| refused("orchestration pointer claim has no CAS token"))?;
    Ok((observation.decoded, version))
}

async fn validate_lock(
    storage: &ScopedStorage,
    guard: &LockGuard<dyn StorageBackend>,
) -> Result<()> {
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let sequence = guard.fencing_token().sequence();
    let acquisition_id = guard
        .acquisition_id()
        .ok_or_else(|| refused("missing orchestration lease acquisition identity"))?;
    if !lock
        .is_current_acquisition(sequence, acquisition_id)
        .await?
    {
        return Err(refused("orchestration lease acquisition is no longer live"));
    }
    Ok(())
}

fn refused(message: &str) -> Error {
    arco_core::Error::PreconditionFailed {
        message: message.into(),
    }
    .into()
}
