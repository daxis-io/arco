//! The permission position of an indexed root.
//!
//! HEAD names the last entry of the settled permission ledger prefix. A request
//! uses exactly the prefix that its pinned HEAD names. An entry after it has no
//! effect, so whoever adds an entry must publish it with
//! [`IndexedCatalog::publish_permissions`] before reporting it as done.
use std::future::Future;

use arco_core::ControlPlaneScope;
use arco_indexed_state::{Error, Permissions, PointTxn};

use super::indexed_catalog::IndexedCatalog;
use super::indexed_commit::begin_points;
use super::indexed_records::engine_error;
use super::{
    CatalogError, Instant, RETRY_BUDGET, Result, conflict_backoff, conflict_budget_exhausted, sleep,
};
use crate::authz::enforce::{CatalogAuthorizer, CatalogCaller};
use crate::metastore::ledger::MetastoreLedgerWatermark;
use crate::metastore::ledger::permission_checkpoint::{MAX_PERMISSION_TAIL, PermissionPin};

fn unavailable(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("permissions are unavailable: {message}"),
    }
}

/// Loads the permissions that the pinned HEAD names. Any other result of `load`
/// is an error, also a later one.
pub(super) async fn pinned_permissions<Load, LoadFuture>(
    txn: &PointTxn,
    caller: &CatalogCaller,
    load: &Load,
) -> Result<CatalogAuthorizer>
where
    Load: Fn(ControlPlaneScope, PermissionPin) -> LoadFuture + Send + Sync,
    LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
{
    let pin = PermissionPin::from_txn(txn).ok_or_else(|| unavailable("HEAD names no position"))?;
    pin.validate_read()?;
    let position = pin.position().clone();
    let authorizer = load(caller.scope().clone(), pin).await?;
    let view = authorizer.view();
    if view.sequence() != Some(position.sequence) || view.watermark() != position.event_id {
        return Err(unavailable("another position was loaded than HEAD names"));
    }
    Ok(authorizer)
}

impl IndexedCatalog {
    /// Settles the permission ledger and publishes its last entry in HEAD.
    ///
    /// The ledger is always the one of the workspace in the same bucket, because
    /// requests load the entries from there.
    ///
    /// Returns the position of a HEAD that covers every entry which was in the
    /// ledger before this call. The first attempt fixes the last of them, and no
    /// later attempt succeeds without it. Call it after adding an entry, and again
    /// after a crash or a lost reply: it adds no entry and is safe to repeat.
    ///
    /// First publication and backfill of a long, uncheckpointed prefix can
    /// stream its entire history. Ordinary advances recheck the selected entry
    /// and its successors. Rollover starts from the last certified checkpoint.
    /// The checkpoint and position are selected by the same conditional write.
    ///
    /// Cold readers verify bootstrap evidence, the selected checkpoint and its
    /// anchor (or the first entry), and up to eight later entries. They rely on
    /// the certification for earlier events. Publication and subsequent reads
    /// do not guarantee detection of damage to every historical object.
    ///
    /// # Errors
    /// Refuses a ledger that cannot be settled or proven. If the outcome of the
    /// HEAD write stays unknown, the entries may or may not have an effect yet.
    pub async fn publish_permissions(&self) -> Result<MetastoreLedgerWatermark> {
        self.publish_permissions_with(&[]).await
    }

    /// As [`Self::publish_permissions`], and only succeeds if the published prefix
    /// has every entry of `required`. Without them, a ledger that was put back or
    /// replaced before the first attempt would be published, or confirmed, although
    /// it lacks an entry that the caller added.
    ///
    /// # Errors
    /// As [`Self::publish_permissions`]. Also refuses a ledger that ends before an
    /// entry of `required` or has another one in its place.
    pub async fn publish_permissions_with(
        &self,
        required: &[MetastoreLedgerWatermark],
    ) -> Result<MetastoreLedgerWatermark> {
        let ledger = &self.permission_ledger;
        if !ledger.is_for(&self.scope)? {
            return Err(unavailable("the ledger belongs to another metastore"));
        }
        let started = Instant::now();
        let mut attempts = 0_u32;
        let mut target: Option<MetastoreLedgerWatermark> = None;
        loop {
            attempts = attempts.saturating_add(1);
            // HEAD first: the ledger is then at least as far as the position in it.
            let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
            txn.verify_pinned_roots().await.map_err(engine_error)?;
            let prior = PermissionPin::from_txn(&txn);
            let named = prior.as_ref().map(PermissionPin::position);
            let settled = Box::pin(ledger.recover_slots())
                .await?
                .ok_or_else(|| unavailable("the ledger is empty"))?;
            for entry in required {
                if entry.sequence > settled.sequence {
                    return Err(unavailable("the ledger ends before a required entry"));
                }
                Box::pin(ledger.enforcing_successor(entry, entry)).await?;
            }
            // Retrying a lost reply must still cover the first settled entry.
            // Check the point directly, never materialize an arbitrary suffix.
            let target = target.get_or_insert_with(|| settled.clone());
            if target.sequence > settled.sequence
                || (target.sequence == settled.sequence && *target != settled)
            {
                return Err(unavailable(
                    "the ledger no longer covers the requested position",
                ));
            }
            if *target != settled && Some(&*target) != named {
                Box::pin(ledger.enforcing_successor(target, target)).await?;
            }
            let checkpoint = txn.permission_checkpoint();
            let anchor = checkpoint.map_or(1, |c| c.position.sequence);
            let covered = matches!(
                settled.sequence.checked_sub(anchor),
                Some(0..=MAX_PERMISSION_TAIL)
            );
            let next = if let Some(previous) = named.filter(|_| covered) {
                // Unchanged publication and ordinary tail advances require no
                // checkpoint I/O. Re-prove the previous slot even on a retry.
                Box::pin(ledger.enforcing_successor(previous, &settled)).await?;
                if previous == &settled {
                    return Ok(settled);
                }
                checkpoint.cloned()
            } else {
                // Includes explicit same-position upgrade of a long legacy HEAD.
                Box::pin(ledger.certify_permissions(txn.allocation(), prior.as_ref(), &settled))
                    .await?
            };
            let position = Permissions {
                sequence: settled.sequence,
                event_id: settled.event_id.clone(),
            };
            let (mut outcome, _) = match next {
                Some(proof) => txn.publish_checkpointed_permissions(position, proof).await,
                None => txn.publish_permissions(position).await,
            };
            if matches!(outcome, Err(Error::Backpressure(_))) {
                // Only packing makes room in a full HEAD. Then pin again.
                let packed = self.authority.pack_with_checkpoint().await;
                outcome = packed.and(Err(Error::Conflict));
            }
            match outcome {
                Ok(()) => return Ok(settled),
                // After a lost reply the next HEAD tells whether it landed.
                Err(Error::Conflict | Error::Ambiguous) if started.elapsed() < RETRY_BUDGET => {
                    sleep(conflict_backoff(attempts)).await;
                }
                Err(Error::Conflict) => {
                    return Err(conflict_budget_exhausted(
                        "indexed_permissions",
                        attempts,
                        started,
                        RETRY_BUDGET,
                        None,
                    ));
                }
                Err(Error::Ambiguous) => {
                    return Err(CatalogError::AmbiguousAuthorityOutcome {
                        message: "the permission position could not be proved published".into(),
                    });
                }
                Err(error) => return Err(engine_error(error)),
            }
        }
    }
}
