//! Takeover of the physical workspace pointer while preserving its logical bytes.

use std::num::NonZeroU64;
use std::time::Duration;

use arco_core::lock::LockGuard;
use arco_core::{
    DistributedLock, Error as CoreError, LockInfo, ScopedStorage, StorageBackend,
    WritePrecondition, WriteResult,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::DateTime;

use super::{
    DecodedPointer, LogicalPointer, PointerClaim, PointerEnvelope, PointerObservation, ReadPointer,
};
use crate::error::{Error, Result};
use crate::paths::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};

const LOCK_RECORD_LIMIT: usize = 64 * 1024;

pub(in crate::orchestration) async fn prepare_lock_floor(
    storage: &ScopedStorage,
) -> Result<Option<u64>> {
    prepare_lock_floor_checked(storage, async |_| Ok(())).await
}

pub(in crate::orchestration) async fn prepare_lock_floor_checked(
    storage: &ScopedStorage,
    check: impl AsyncFnOnce(&LogicalPointer) -> Result<()>,
) -> Result<Option<u64>> {
    prepare_lock_floor_at_least(storage, 0, check).await
}

pub(in crate::orchestration) async fn prepare_lock_floor_at_least(
    storage: &ScopedStorage,
    additional_floor: u64,
    check: impl AsyncFnOnce(&LogicalPointer) -> Result<()>,
) -> Result<Option<u64>> {
    let (pointer, _) = read(storage).await?;
    check(&pointer.logical).await?;
    let floor = lease_floor(&pointer).max(additional_floor);
    if floor == 0 {
        return Ok(None);
    }
    if floor == u64::MAX {
        return Err(refused("orchestration lock fencing sequence exhausted"));
    }

    let backend = storage.backend();
    let path = orchestration_compaction_lock_path();
    let condition = match backend.get_bounded_with_meta(path, LOCK_RECORD_LIMIT).await {
        Ok((bytes, meta)) => {
            if matches!(meta.version.trim(), "" | "*") || meta.size != bytes.len() as u64 {
                return Err(refused(
                    "unusable CAS token for orchestration lock recovery",
                ));
            }
            let info: LockInfo = serde_json::from_slice(&bytes)
                .map_err(|error| Error::serialization(error.to_string()))?;
            if info.sequence_number >= floor {
                return Ok(None);
            }
            if !info.is_expired() {
                return Err(refused(
                    "orchestration lock is live below the pointer claim floor",
                ));
            }
            WritePrecondition::MatchesVersion(meta.version)
        }
        Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => {
            WritePrecondition::DoesNotExist
        }
        Err(error) => return Err(error.into()),
    };
    // Core accepts the legacy record shape. An expired seed carries no acquisition identity.
    let mut seed = LockInfo::new("flow-pointer-claim-floor", Duration::ZERO, floor);
    seed.expires_at = DateTime::UNIX_EPOCH;
    let bytes =
        serde_json::to_vec(&seed).map_err(|error| Error::serialization(error.to_string()))?;
    match backend.put(path, Bytes::from(bytes), condition).await? {
        WriteResult::Success { .. } => Ok(Some(floor)),
        WriteResult::PreconditionFailed { .. } => {
            Err(refused("orchestration lock changed during floor recovery"))
        }
    }
}

fn lease_floor(pointer: &DecodedPointer) -> u64 {
    let epoch = match &pointer.logical {
        LogicalPointer::Selected(selected) => selected.epoch,
        LogicalPointer::Pending => 0,
    };
    let claim = pointer.claim().map_or(0, |(sequence, _)| sequence.get());
    epoch.max(claim)
}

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
        super::super::service::refuse_durable_push_journal(storage).await?;
        Self::acquire_checked(storage, guard, async |_| Ok(())).await
    }

    pub(in crate::orchestration) async fn acquire_checked(
        storage: &ScopedStorage,
        guard: &'a LockGuard<dyn StorageBackend>,
        check: impl AsyncFnOnce(&LogicalPointer) -> Result<()>,
    ) -> Result<Self> {
        validate_lock(storage, guard).await?;
        let (decoded, version) = read(storage).await?;
        Self::claim_observation(storage, guard, decoded, version, true, check).await
    }

    pub(in crate::orchestration) async fn acquire_for_recovery(
        storage: &ScopedStorage,
        guard: &'a LockGuard<dyn StorageBackend>,
        observation: PointerObservation,
    ) -> Result<Self> {
        let version = observation
            .physical_version
            .ok_or_else(|| refused("orchestration pointer claim has no CAS token"))?;
        Self::claim_observation(
            storage,
            guard,
            observation.decoded,
            version,
            false,
            async |_| Ok(()),
        )
        .await
    }

    async fn claim_observation(
        storage: &ScopedStorage,
        guard: &'a LockGuard<dyn StorageBackend>,
        decoded: DecodedPointer,
        version: String,
        reconcile_lost_reply: bool,
        check: impl AsyncFnOnce(&LogicalPointer) -> Result<()>,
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
        let expected = (lease_sequence, identity.acquisition_id.as_str());
        let resume = decoded.claim() == Some(expected);
        // The pointer can advance between repairing the lock floor and acquiring the lease.
        let floor = lease_floor(&decoded);
        if lease_sequence.get() < floor || (!resume && lease_sequence.get() == floor) {
            return Err(refused(
                "orchestration lease did not advance the pointer claim",
            ));
        }

        check(&decoded.logical).await?;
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
            let (returned_version, write_error) = match response {
                Ok(WriteResult::Success { version }) => (Some(version), None),
                Ok(WriteResult::PreconditionFailed { .. }) => {
                    return Err(refused("orchestration pointer changed before claim"));
                }
                Err(error) if reconcile_lost_reply => (None, Some(error)),
                Err(error) => return Err(error.into()),
            };
            let (observed, observed_version) = match read(storage).await {
                Ok(observed) => observed,
                Err(error) => return Err(write_error.map_or(error, Error::from)),
            };
            if !claimed.owns(&observed) || observed.logical_bytes != claimed.decoded.logical_bytes {
                return Err(write_error.map_or_else(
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

pub(in crate::orchestration) async fn validate_lock(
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
