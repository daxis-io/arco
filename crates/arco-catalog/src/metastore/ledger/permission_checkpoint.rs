//! Exact, history-bounded proof for indexed permission reads.
//!
//! Only a checked HEAD supplies a pin. There is no latest-checkpoint key,
//! directory search or fallback to a longer replay on the serving path.

use bytes::Bytes;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{MetastoreLedger, MetastoreLedgerWatermark, MetastoreState, permission_state};
use crate::error::{CatalogError, Result};
use crate::metastore::events::MetastoreEvent;

/// Maximum number of new events to apply to a verified checkpoint or warm view.
pub const MAX_PERMISSION_TAIL: u64 = 8;

/// The position and immutable proof selected together in a single indexed HEAD.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionPin {
    position: MetastoreLedgerWatermark,
    allocation: Uuid,
    incarnation: u64,
    checkpoint: Option<Checkpoint>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Checkpoint {
    position: MetastoreLedgerWatermark,
    digest: String,
    bytes: u64,
}

fn unavailable(reason: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("indexed permission proof unavailable: {reason}"),
    }
}

impl PermissionPin {
    /// The exact ledger position for admission or disclosure.
    #[must_use]
    pub const fn position(&self) -> &MetastoreLedgerWatermark {
        &self.position
    }

    /// Whether two pins are for the same lifetime of a root.
    #[must_use]
    pub fn same_allocation(&self, other: &Self) -> bool {
        (self.allocation, self.incarnation) == (other.allocation, other.incarnation)
    }

    /// # Errors
    /// Refuses a long legacy prefix until the administrator certifies it.
    pub fn validate_read(&self) -> Result<()> {
        let first = self.checkpoint.as_ref().map_or(1, |c| c.position.sequence);
        if !matches!(
            self.position.sequence.checked_sub(first),
            Some(0..=MAX_PERMISSION_TAIL)
        ) {
            return Err(unavailable(
                "publish a checkpoint before serving this prefix",
            ));
        }
        Ok(())
    }
}

fn path(digest: &str) -> String {
    format!("ledger/permission-checkpoints/v1/{digest}.json")
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl MetastoreLedger {
    /// Select bounded single-response reads for indexed proof evidence.
    /// This does not grant permission to modify the ledger.
    #[must_use]
    pub const fn with_bounded_evidence(mut self) -> Self {
        self.bounded_evidence = true;
        self
    }

    pub(super) async fn evidence_bytes(
        &self,
        path: &str,
        limit: usize,
    ) -> arco_core::Result<Bytes> {
        if !self.bounded_evidence {
            return self.storage.get_raw(path).await;
        }
        let (bytes, meta) = self.storage.get_bounded_with_meta(path, limit).await?;
        if bytes.len() > limit || bytes.len() as u64 != meta.size {
            return Err(arco_core::Error::storage(
                "invalid permission evidence length",
            ));
        }
        Ok(bytes)
    }

    async fn checked_object(&self, checkpoint: &Checkpoint) -> Result<Bytes> {
        let size = usize::try_from(checkpoint.bytes)
            .ok()
            .filter(|n| (1..=permission_state::MAX_CHECKPOINT_BYTES).contains(n))
            .ok_or_else(|| unavailable("invalid checkpoint size"))?;
        let (bytes, meta) = self
            .storage
            .get_bounded_with_meta(&path(&checkpoint.digest), size)
            .await
            .map_err(|_| unavailable("checkpoint missing or unreadable"))?;
        if meta.size != checkpoint.bytes
            || bytes.len() != size
            || digest(&bytes) != checkpoint.digest
        {
            return Err(unavailable("checkpoint length or digest mismatch"));
        }
        Ok(bytes)
    }

    async fn restore<'a>(
        &self,
        pin: &'a PermissionPin,
    ) -> Result<Option<(&'a MetastoreLedgerWatermark, MetastoreState)>> {
        let Some(checkpoint) = &pin.checkpoint else {
            return Ok(None);
        };
        let bytes = self.checked_object(checkpoint).await?;
        let state = permission_state::decode(
            &self.exact_scope()?,
            pin.allocation,
            pin.incarnation,
            &checkpoint.position,
            &bytes,
        )?;
        Ok(Some((&checkpoint.position, state)))
    }

    /// Extend the verified projection at `known` without reloading its final
    /// bootstrap proof. The caller must supply that pin's proven state and
    /// separately settle its pending observations against the returned slots.
    /// Use [`Self::with_bounded_evidence`] for all indexed proofs.
    ///
    /// # Errors
    /// Refuses an invalid advance, changed evidence, a missing checkpoint
    /// needed to skip a gap or a projection outside the serving budget.
    pub async fn refresh_indexed_permissions(
        &self,
        known: &PermissionPin,
        state: &MetastoreState,
        pin: &PermissionPin,
        pending: &[MetastoreLedgerWatermark],
    ) -> Result<(MetastoreState, Vec<MetastoreEvent>)> {
        pin.validate_read()?;
        if !self.bounded_evidence
            || pending.len() > 8
            || !known.same_allocation(pin)
            || state.ledger_watermark.as_deref() != Some(&known.position.event_id)
            || pin.position.sequence <= known.position.sequence
        {
            return Err(unavailable("invalid permission advance"));
        }
        let at = known.position.sequence;
        let gap = pin.position.sequence - at;
        // Skip only when at least one entire slot proof is saved. The
        // checkpoint's own slot and outstanding observations need proof
        // either way. If they cover the interval, derive the checkpoint
        // locally. At most eight pending positions can add to the work.
        let skip = gap > MAX_PERMISSION_TAIL
            && pin.checkpoint.as_ref().is_some_and(|checkpoint| {
                let anchor = checkpoint.position.sequence;
                let required = pending
                    .iter()
                    .filter(|p| {
                        p.sequence > at
                            && p.sequence <= anchor
                            && p.sequence < pin.position.sequence
                    })
                    .count() as u64;
                anchor.saturating_sub(at + 1) > required
            });
        let (base, mut projected) = if skip {
            self.enforcing_successor(&known.position, &known.position)
                .await?;
            self.restore(pin)
                .await?
                .ok_or_else(|| unavailable("missing checkpoint"))?
        } else {
            (&known.position, state.clone())
        };
        let later = self.enforcing_successor(base, &pin.position).await?;
        for event in &later {
            projected.apply_event(event);
            if let Some(checkpoint) = &pin.checkpoint
                && checkpoint.position.sequence == event.sequence
            {
                permission_state::compact(&mut projected);
                let bytes = permission_state::encode(
                    &self.exact_scope()?,
                    pin.allocation,
                    pin.incarnation,
                    &checkpoint.position,
                    &projected,
                )?;
                if bytes.len() as u64 != checkpoint.bytes || digest(&bytes) != checkpoint.digest {
                    return Err(unavailable("checkpoint disagrees with verified ledger"));
                }
            }
        }
        permission_state::compact(&mut projected);
        permission_state::check_size(&projected)?;
        Ok((projected, later))
    }

    /// Reconstruct the exact enforcing projection without polling live ledger state.
    /// Requires [`Self::with_bounded_evidence`].
    ///
    /// # Errors
    /// Refuses an uncovered prefix, unreadable checkpoint, incomplete bootstrap,
    /// invalid ledger evidence or oversized projection.
    pub async fn indexed_permissions(&self, pin: &PermissionPin) -> Result<MetastoreState> {
        pin.validate_read()?;
        if !self.bounded_evidence {
            return Err(unavailable(
                "indexed permissions require bounded evidence reads",
            ));
        }
        let base = self.restore(pin).await?;
        self.fold_permissions(base, pin.position(), None, pin.allocation, false)
            .await
    }
}

#[cfg(feature = "experimental-indexed-capture")]
mod publication {
    use arco_core::storage::{WritePrecondition, WriteResult};
    use arco_indexed_state::{Allocation, PermissionCheckpoint, Permissions, PointTxn};

    use super::{
        Checkpoint, MAX_PERMISSION_TAIL, MetastoreLedger, MetastoreLedgerWatermark, PermissionPin,
        Result, digest, path, permission_state, unavailable,
    };

    fn watermark(named: &Permissions) -> MetastoreLedgerWatermark {
        MetastoreLedgerWatermark {
            sequence: named.sequence,
            event_id: named.event_id.clone(),
        }
    }

    impl PermissionPin {
        pub(crate) fn from_txn(txn: &PointTxn) -> Option<Self> {
            let allocation = txn.allocation();
            Some(Self {
                position: watermark(txn.permissions()?),
                allocation: allocation.operation_id(),
                incarnation: allocation.incarnation(),
                checkpoint: txn.permission_checkpoint().map(|c| Checkpoint {
                    position: watermark(&c.position),
                    digest: c.digest.clone(),
                    bytes: c.bytes,
                }),
            })
        }

        pub(crate) fn into_position(self) -> MetastoreLedgerWatermark {
            self.position
        }
    }

    impl MetastoreLedger {
        /// Administrative certification may stream a long uncheckpointed prefix.
        /// On rollover the old checkpoint is authoritative up to its anchor.
        pub(crate) async fn certify_permissions(
            &self,
            allocation: Allocation,
            prior: Option<&PermissionPin>,
            head: &MetastoreLedgerWatermark,
        ) -> Result<Option<PermissionCheckpoint>> {
            let base = match prior {
                Some(pin) => self.restore(pin).await?,
                None => None,
            };
            let state = self
                .fold_permissions(
                    base,
                    head,
                    prior.map(PermissionPin::position),
                    allocation.operation_id(),
                    true,
                )
                .await?;
            if head.sequence <= MAX_PERMISSION_TAIL + 1 {
                return Ok(None);
            }
            let bytes = permission_state::encode(
                &self.exact_scope()?,
                allocation.operation_id(),
                allocation.incarnation(),
                head,
                &state,
            )?;
            let checkpoint = Checkpoint {
                position: head.clone(),
                digest: digest(&bytes),
                bytes: bytes.len() as u64,
            };
            self.require_publication().await?;
            let written = self
                .storage
                .put_raw(
                    &path(&checkpoint.digest),
                    bytes.clone(),
                    WritePrecondition::DoesNotExist,
                )
                .await;
            // A lost ACK, collision or backend without body verification
            // supplies no proof until the immutable object matches exactly.
            if !(matches!(written, Ok(WriteResult::Success { .. }))
                && self.storage.backend().verifies_put_body())
                && self.checked_object(&checkpoint).await? != bytes
            {
                return Err(unavailable("checkpoint publication was not proven"));
            }
            Ok(Some(PermissionCheckpoint {
                position: Permissions {
                    sequence: head.sequence,
                    event_id: head.event_id.clone(),
                },
                digest: checkpoint.digest,
                bytes: checkpoint.bytes,
            }))
        }
    }
}
