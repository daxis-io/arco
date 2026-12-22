//! Request-local lease renewal for a single claimed push publish.

use std::collections::BTreeSet;
use std::time::Duration;

use arco_core::lock::{DEFAULT_LOCK_TTL, LockGuard};
use arco_core::{Error as CoreError, StorageBackend};
use tokio::sync::Notify;

use super::push_recovery::release_failed_push;
use super::{
    ClaimedPushAcknowledgment, ClaimedPushPublishStatus, CompactionResult, Error, LeaseIdentity,
    MicroCompactor, Result,
};
use crate::orchestration::compactor::pointer::claim::ConfirmedPeriod;

impl MicroCompactor {
    /// Runs claimed push compaction while renewing its original lease.
    ///
    /// The lease and exclusive workspace requirements of
    /// [`Self::compact_events_claimed_requiring`] apply. The call renews once before any
    /// work, then at least every third of the default lock TTL, keeping the same sequence and
    /// acquisition ID. No pointer write starts after renewal is lost or after the last
    /// confirmed period ends. The renewal loop shares the request's task, so work that
    /// does not yield for longer than the remaining period loses the lease.
    ///
    /// Storage must have body-bound reads and version tokens it never reuses. Before
    /// the lease is returned or released, a renewal with an unknown outcome is adopted or
    /// made unable to land. Dropping the call does not retract requests already sent. It
    /// starts the same cleanup in the background, and the lease expires if that fails.
    ///
    /// This entry point does not retry or replace an uncertain publication.
    /// On success the caller owns release of the returned lease. On error the call
    /// awaits release of its own acquisition and leaves any successor in place.
    ///
    /// # Errors
    ///
    /// Returns ordinary claimed compaction errors, or the lease error if the first
    /// renewal fails. If compaction completed but the lease and its renewals cannot be
    /// settled afterwards, returns [`Error::ClaimedPushPublish`] with
    /// [`ClaimedPushPublishStatus::CommittedUnverified`]. For an empty request that
    /// only claimed the pointer, that error names the revision already selected.
    pub async fn compact_events_claimed_renewing_requiring(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        mut lease: LockGuard<dyn StorageBackend>,
    ) -> Result<ClaimedPushAcknowledgment> {
        match self
            .compact_while_renewing(event_paths, capabilities, &mut lease)
            .await
        {
            Ok(compaction) => Ok(ClaimedPushAcknowledgment {
                compaction,
                recovered_publish_epoch: None,
                lease,
            }),
            // Release also settles any renewal whose outcome is still unknown.
            Err(error) => Err(release_failed_push(lease, error).await),
        }
    }

    async fn compact_while_renewing(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        lease: &mut LockGuard<dyn StorageBackend>,
    ) -> Result<CompactionResult> {
        self.validate_claimed_push_mode()?;
        // The caller may have held the lease for a while. Start from a full period.
        let period = ConfirmedPeriod::new(lease.renew_confirmed(DEFAULT_LOCK_TTL).await?);
        let identity = LeaseIdentity::renewing(lease, &period);
        let stop = Notify::new();
        let work = async {
            let result =
                Box::pin(self.compact_claimed(event_paths, capabilities, identity, None)).await;
            stop.notify_one();
            result
        };
        let (result, ()) = tokio::join!(work, renew_until_stopped(lease, &period, &stop));
        let compaction = result?;

        // Joining the loop ends its request, not the PUT it sent. Leave none that could
        // land after this returns. The lease can also have been lost in the meantime.
        let confirmed = match period.check() {
            Ok(()) => settle(lease, &period).await,
            // Send no renewal for a lost lease. Release settles what is pending.
            Err(cause) => Err(cause),
        };
        match confirmed {
            Ok(()) => Ok(compaction),
            Err(source) => Err(Error::ClaimedPushPublish {
                manifest_id: compaction.manifest_id,
                manifest_revision: compaction.manifest_revision,
                status: ClaimedPushPublishStatus::CommittedUnverified {
                    pointer_version: compaction.pointer_version,
                },
                source: Box::new(source),
            }),
        }
    }
}

async fn settle(lease: &mut LockGuard<dyn StorageBackend>, period: &ConfirmedPeriod) -> Result<()> {
    match lease.settle_renewals(DEFAULT_LOCK_TTL).await? {
        Some(confirmed) => period.renew(confirmed),
        None => period.check(),
    }
}

/// Waits a third of a full period, or less when a failure or a late confirmation has
/// left a shorter one.
fn renewal_delay(period: &ConfirmedPeriod) -> Duration {
    (period.remaining() / 2).clamp(Duration::from_secs(1), DEFAULT_LOCK_TTL / 3)
}

/// Renews until told to stop, always settling a renewal it has started.
async fn renew_until_stopped(
    lease: &mut LockGuard<dyn StorageBackend>,
    period: &ConfirmedPeriod,
    stop: &Notify,
) {
    loop {
        tokio::select! {
            biased;
            () = stop.notified() => return,
            () = tokio::time::sleep(renewal_delay(period)) => {}
        }
        if period.check().is_err() {
            tracing::warn!("claimed push lease period ended before its next renewal");
            return;
        }
        let renewed = match lease.renew_confirmed(DEFAULT_LOCK_TTL).await {
            Ok(confirmed) => period.renew(confirmed),
            Err(
                cause @ (CoreError::PreconditionFailed { .. }
                | CoreError::NotFound(_)
                | CoreError::ResourceNotFound { .. }),
            ) => Err(cause.into()),
            Err(cause) => {
                tracing::warn!(%cause, "claimed push lease renewal is unconfirmed");
                period.check()
            }
        };
        if let Err(cause) = renewed {
            tracing::warn!(%cause, "claimed push lease renewal ended");
            period.end();
            return;
        }
    }
}
