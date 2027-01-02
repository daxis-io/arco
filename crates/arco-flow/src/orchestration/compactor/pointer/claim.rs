//! Takeover of the physical workspace pointer while preserving its logical bytes.

use std::num::NonZeroU64;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arco_core::lock::{ConfirmedRenewal, LockGuard};
use arco_core::{
    DistributedLock, Error as CoreError, LockInfo, ScopedStorage, StorageBackend,
    WritePrecondition, WriteResult,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::DateTime;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    DecodedPointer, LogicalPointer, PointerClaim, PointerEnvelope, PointerObservation, ReadPointer,
};
use crate::error::{Error, Result};
use crate::orchestration::compactor::protection::WorkspaceMode;
use crate::paths::{orchestration_compaction_lock_path, orchestration_manifest_pointer_path};

const LOCK_RECORD_LIMIT: usize = 64 * 1024;
/// Lock reads allowed per check when renewals keep overtaking them.
const LEASE_READS: usize = 3;

pub(in crate::orchestration) async fn prepare_lock_floor(
    storage: &ScopedStorage,
) -> Result<Option<u64>> {
    prepare_lock_floor_checked(storage, WorkspaceMode::UNPROTECTED, async |_| Ok(())).await
}

pub(in crate::orchestration) async fn prepare_lock_floor_checked(
    storage: &ScopedStorage,
    workspace: WorkspaceMode,
    check: impl AsyncFnOnce(&DecodedPointer) -> Result<()>,
) -> Result<Option<u64>> {
    prepare_lock_floor_at_least(storage, workspace, 0, check).await
}

pub(in crate::orchestration) async fn prepare_lock_floor_at_least(
    storage: &ScopedStorage,
    workspace: WorkspaceMode,
    additional_floor: u64,
    check: impl AsyncFnOnce(&DecodedPointer) -> Result<()>,
) -> Result<Option<u64>> {
    let (pointer, _) = read(storage, workspace).await?;
    check(&pointer).await?;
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

/// The lease period confirmed by the request's own renewals.
///
/// This is local evidence only. It is checked in addition to the stored lease record,
/// and an ended period never revives, even if a late renewal reaches storage. Every
/// reader that finds the period over ends it before releasing the mutex, so a clock that
/// steps back cannot undo what was observed, and a newer period is never ended by mistake.
#[derive(Debug)]
pub(in crate::orchestration) struct ConfirmedPeriod(Mutex<PeriodState>);

#[derive(Debug)]
struct PeriodState {
    confirmed: Option<ConfirmedRenewal>,
    /// Counts confirmed renewals, so a check can tell that one completed while it read.
    renewals: u64,
}

impl PeriodState {
    // The deadline holds if the wall clock steps back. The recorded expiry holds if the
    // monotonic clock stops while the host is suspended.
    fn remaining(&mut self) -> Duration {
        let remaining = self.confirmed.as_ref().map_or(Duration::ZERO, |confirmed| {
            confirmed
                .deadline
                .saturating_duration_since(Instant::now())
                .min(confirmed.info.remaining_ttl())
        });
        if remaining.is_zero() {
            self.confirmed = None;
        }
        remaining
    }

    fn check(&mut self) -> Result<()> {
        if self.remaining().is_zero() {
            return Err(refused(
                "orchestration lease has no live confirmed renewal period",
            ));
        }
        Ok(())
    }
}

impl ConfirmedPeriod {
    pub(in crate::orchestration) fn new(confirmed: ConfirmedRenewal) -> Self {
        Self(Mutex::new(PeriodState {
            confirmed: Some(confirmed),
            renewals: 0,
        }))
    }

    fn state(&self) -> MutexGuard<'_, PeriodState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(in crate::orchestration) fn check(&self) -> Result<()> {
        self.state().check()
    }

    pub(in crate::orchestration) fn renew(&self, confirmed: ConfirmedRenewal) -> Result<()> {
        let mut state = self.state();
        state.check()?;
        state.confirmed = Some(confirmed);
        state.renewals += 1;
        state.check()
    }

    pub(in crate::orchestration) fn end(&self) {
        self.state().confirmed = None;
    }

    pub(in crate::orchestration) fn remaining(&self) -> Duration {
        self.state().remaining()
    }

    fn renewals(&self) -> u64 {
        self.state().renewals
    }
}

/// The acquisition that authorizes a pointer claim, separate from the mutable guard.
#[derive(Clone, Copy)]
pub(in crate::orchestration) struct LeaseIdentity<'a> {
    sequence: u64,
    acquisition_id: Option<Uuid>,
    renewal: Option<&'a ConfirmedPeriod>,
}

impl<'a> LeaseIdentity<'a> {
    /// Binds every lease check to `period` as well, leaving the guard free to renew.
    pub(in crate::orchestration) fn renewing(
        guard: &LockGuard<dyn StorageBackend>,
        period: &'a ConfirmedPeriod,
    ) -> Self {
        Self {
            sequence: guard.fencing_token().sequence(),
            acquisition_id: guard.acquisition_id(),
            renewal: Some(period),
        }
    }

    pub(in crate::orchestration) const fn sequence(&self) -> u64 {
        self.sequence
    }
}

// A fixed lease stays borrowed for as long as its identity is in use.
impl<'a> From<&'a LockGuard<dyn StorageBackend>> for LeaseIdentity<'a> {
    fn from(guard: &'a LockGuard<dyn StorageBackend>) -> Self {
        Self {
            sequence: guard.fencing_token().sequence(),
            acquisition_id: guard.acquisition_id(),
            renewal: None,
        }
    }
}

pub(in crate::orchestration) struct ClaimedPointer<'a> {
    pub decoded: DecodedPointer,
    pub version: String,
    identity: PointerClaim,
    lease: LeaseIdentity<'a>,
    /// The mode under which the claim was taken. Each later read uses it too.
    workspace: WorkspaceMode,
}

impl<'a> ClaimedPointer<'a> {
    /// Claims without judging the selected manifest. Product code must judge it
    /// first, with [`Self::acquire_checked`].
    #[cfg(test)]
    pub(in crate::orchestration) async fn acquire(
        storage: &ScopedStorage,
        lease: impl Into<LeaseIdentity<'a>>,
    ) -> Result<Self> {
        super::super::service::refuse_durable_push_journal(storage).await?;
        let ordinary = WorkspaceMode::UNPROTECTED;
        Self::acquire_checked(storage, ordinary, lease, async |_| Ok(())).await
    }

    /// Claims the pointer after `check` has judged what it selects. Nothing is
    /// written if the check refuses it.
    pub(in crate::orchestration) async fn acquire_checked(
        storage: &ScopedStorage,
        workspace: WorkspaceMode,
        lease: impl Into<LeaseIdentity<'a>>,
        check: impl AsyncFnOnce(&DecodedPointer) -> Result<()>,
    ) -> Result<Self> {
        let lease = lease.into();
        validate_lock(storage, lease).await?;
        let observed = read(storage, workspace).await?;
        Self::claim_observation(storage, workspace, lease, observed, true, check).await
    }

    /// Claims a pointer that the caller has read with `workspace` and judged.
    pub(in crate::orchestration) async fn acquire_for_recovery(
        storage: &ScopedStorage,
        workspace: WorkspaceMode,
        lease: impl Into<LeaseIdentity<'a>>,
        observation: PointerObservation,
    ) -> Result<Self> {
        let version = observation
            .physical_version
            .ok_or_else(|| refused("orchestration pointer claim has no CAS token"))?;
        Self::claim_observation(
            storage,
            workspace,
            lease.into(),
            (observation.decoded, version),
            false,
            async |_| Ok(()),
        )
        .await
    }

    async fn claim_observation(
        storage: &ScopedStorage,
        workspace: WorkspaceMode,
        lease: LeaseIdentity<'a>,
        (decoded, version): (DecodedPointer, String),
        reconcile_lost_reply: bool,
        check: impl AsyncFnOnce(&DecodedPointer) -> Result<()>,
    ) -> Result<Self> {
        let lease_sequence = NonZeroU64::new(lease.sequence)
            .ok_or_else(|| refused("missing orchestration lease sequence"))?;
        let acquisition_id = lease
            .acquisition_id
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

        check(&decoded).await?;
        let mut claimed = Self {
            decoded,
            version,
            identity,
            lease,
            workspace,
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
            let (observed, observed_version) = match read(storage, workspace).await {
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
        validate_lock(storage, self.lease).await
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
        let (decoded, observed_version) = read(storage, self.workspace).await?;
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

async fn read(
    storage: &ScopedStorage,
    workspace: WorkspaceMode,
) -> Result<(DecodedPointer, String)> {
    let observation = super::read_as(storage, workspace, ReadPointer::Claim).await?;
    let version = observation
        .physical_version
        .ok_or_else(|| refused("orchestration pointer claim has no CAS token"))?;
    Ok((observation.decoded, version))
}

pub(in crate::orchestration) async fn validate_lock(
    storage: &ScopedStorage,
    lease: impl Into<LeaseIdentity<'_>>,
) -> Result<()> {
    let lease = lease.into();
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let acquisition_id = lease
        .acquisition_id
        .ok_or_else(|| refused("missing orchestration lease acquisition identity"))?;
    for _ in 0..LEASE_READS {
        let renewals = lease.renewal.map(ConfirmedPeriod::renewals);
        let Some(observed) = lock
            .observe_acquisition(lease.sequence, acquisition_id)
            .await?
        else {
            break;
        };
        if !observed.is_expired() {
            // Check the local period last. Callers start a pointer PUT with no await in between.
            return lease.renewal.map_or(Ok(()), ConfirmedPeriod::check);
        }
        // The clock that expired this record can also have ended the current period.
        lease.renewal.map_or(Ok(()), ConfirmedPeriod::check)?;
        // A slow read can return this acquisition's record from before a renewal that has
        // since been confirmed. Read again only then. The stored record still decides.
        if lease.renewal.map(ConfirmedPeriod::renewals) == renewals {
            break;
        }
    }
    Err(refused("orchestration lease acquisition is no longer live"))
}

fn refused(message: &str) -> Error {
    arco_core::Error::PreconditionFailed {
        message: message.into(),
    }
    .into()
}
