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
use super::indexed_records::engine_error;
use super::indexed_schema::begin_points;
use super::{
    CatalogError, Instant, RETRY_BUDGET, Result, conflict_backoff, conflict_budget_exhausted, sleep,
};
use crate::authz::enforce::{CatalogAuthorizer, CatalogCaller};
use crate::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};

fn unavailable(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("permissions are unavailable: {message}"),
    }
}

fn position_of(txn: &PointTxn) -> Option<MetastoreLedgerWatermark> {
    txn.permissions().map(|named| MetastoreLedgerWatermark {
        event_id: named.event_id.clone(),
        sequence: named.sequence,
    })
}

/// Loads the permissions that the pinned HEAD names. Any other result of `load`
/// is an error, also a later one.
pub(super) async fn pinned_permissions<Load, LoadFuture>(
    txn: &PointTxn,
    caller: &CatalogCaller,
    load: &Load,
) -> Result<CatalogAuthorizer>
where
    Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
    LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
{
    let position = position_of(txn).ok_or_else(|| unavailable("HEAD names no position"))?;
    let authorizer = load(caller.scope().clone(), position.clone()).await?;
    let view = authorizer.view();
    if view.sequence() != Some(position.sequence) || view.watermark() != position.event_id {
        return Err(unavailable("another position was loaded than HEAD names"));
    }
    Ok(authorizer)
}

impl IndexedCatalog {
    /// Settles the permission ledger and publishes its last entry in HEAD.
    ///
    /// Returns the position of a HEAD that covers every entry which was in the
    /// ledger before this call. Call it after adding an entry, and again after a
    /// crash or a lost reply: it adds no entry and is safe to repeat.
    ///
    /// The first position needs a finished bootstrap and the proof of the whole
    /// prefix. A later one needs only the proof that the position in HEAD is still
    /// in the ledger, and of the entries after it, because HEAD never names an
    /// unproven prefix. HEAD never moves back: a ledger that ends before the
    /// position in HEAD, or has another entry there, is refused.
    ///
    /// # Errors
    /// Refuses a ledger that cannot be settled or proven. If the outcome of the
    /// HEAD write stays unknown, the entries may or may not have an effect yet.
    pub async fn publish_permissions(
        &self,
        ledger: &MetastoreLedger,
    ) -> Result<MetastoreLedgerWatermark> {
        if !ledger.is_for(&self.scope)? {
            return Err(unavailable("the ledger belongs to another metastore"));
        }
        let started = Instant::now();
        let mut attempts = 0_u32;
        loop {
            attempts = attempts.saturating_add(1);
            // HEAD first: the ledger is then at least as far as the position in it.
            let txn = begin_points(&self.authority, None).await?;
            let named = position_of(&txn);
            let settled = Box::pin(ledger.recover_slots())
                .await?
                .ok_or_else(|| unavailable("the ledger is empty"))?;
            match &named {
                Some(named) if *named == settled => return Ok(settled),
                Some(named) => {
                    Box::pin(ledger.enforcing_successor(named, &settled)).await?;
                }
                None => {
                    Box::pin(ledger.enforcing_state(&settled)).await?;
                }
            }
            let position = Permissions {
                sequence: settled.sequence,
                event_id: settled.event_id.clone(),
            };
            let (mut outcome, _) = txn.publish_permissions(position).await;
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
