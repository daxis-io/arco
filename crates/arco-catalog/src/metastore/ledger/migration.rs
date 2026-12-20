//! Read-only metastore inputs for ADR-045 migration planning.

use arco_core::Error;
use serde::Serialize;

use crate::manifest::compute_manifest_hash;

use super::head::MetastoreLedgerHeadStatus;
use super::{
    METASTORE_LEDGER_LATEST_WATERMARK, METASTORE_LEDGER_PENDING_WATERMARK, METASTORE_LEDGER_PREFIX,
    MetastoreLedger, MetastoreLedgerHead, event_path, sequence_path,
};
use crate::error::{CatalogError, Result};
use crate::metastore::events::MetastoreEvent;
use crate::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};

pub struct MigrationLedgerHistory {
    pub(crate) events: Vec<MetastoreEvent>,
    pub(crate) witnesses: Vec<MigrationEventWitness>,
    pub(crate) complete: bool,
}

#[derive(Serialize)]
pub struct MigrationEventWitness {
    pub(crate) sha256: String,
    pub(crate) last_modified_ms: Option<i64>,
    pub(crate) intent_sha256: Option<String>,
}

impl MetastoreLedger {
    pub(crate) async fn migration_head(&self) -> Result<MetastoreLedgerHead> {
        let mut head = self.inspect_head().await?;
        let sequence = head.watermark.as_ref().map_or(0, |head| head.sequence);
        // Inspect also probes the next intent in owned mode. Probe the next
        // reservation directly even in legacy mode, independent of LIST.
        let next = sequence
            .checked_add(1)
            .ok_or_else(|| CatalogError::PreconditionFailed {
                message: "authz migration ledger sequence exhausted".into(),
            })?;
        if head.status != MetastoreLedgerHeadStatus::Clean
            || self.storage.head_raw(&sequence_path(next)).await?.is_some()
        {
            return Err(CatalogError::PreconditionFailed {
                message: format!(
                    "authz migration requires a settled ledger head (status {:?}, slots {:?}, next sequence {next}); no settlement attempted",
                    head.status, head.slots
                ),
            });
        }
        if let Some(pending) = &mut head.pending {
            if let Some(latest) = &head.watermark
                && pending.sequence == latest.sequence
                && pending.event_id != latest.event_id
            {
                return Err(CatalogError::PreconditionFailed {
                    message: "authz migration pending marker disagrees with ledger head".into(),
                });
            }
            // Process-clock-derived age is not pre-state.
            pending.idle_seconds = None;
        }
        Ok(head)
    }

    pub(crate) async fn migration_history(
        &self,
        head: &MetastoreLedgerHead,
    ) -> Result<MigrationLedgerHistory> {
        let last = head.watermark.as_ref().map_or(0, |head| head.sequence);
        let mut ordered = std::collections::BTreeMap::new();
        let mut complete = true;
        for path in self.storage.list(METASTORE_LEDGER_PREFIX).await? {
            // LIST may expose an ETag but not the version ID that HEAD returns.
            let meta = self.storage.head_raw(path.as_str()).await?.ok_or_else(|| {
                CatalogError::CasFailed {
                    message: format!("authz migration metastore event disappeared: {path}"),
                }
            })?;
            let bytes = match self.storage.get_raw(path.as_str()).await {
                Ok(bytes) => bytes,
                Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => {
                    return Err(CatalogError::CasFailed {
                        message: "authz migration metastore event disappeared during read".into(),
                    });
                }
                Err(error) => return Err(error.into()),
            };
            let event: MetastoreEvent =
                serde_json::from_slice(&bytes).map_err(|error| CatalogError::Serialization {
                    message: format!("invalid metastore event at {path}: {error}"),
                })?;
            self.validate_event_scope(&event)?;
            if path.as_str() != event_path(&event.event_id)
                || event.sequence == 0
                || event.sequence > last
            {
                return Err(CatalogError::PreconditionFailed {
                    message: format!(
                        "authz migration event is outside the settled ledger cut: {path}"
                    ),
                });
            }
            let reservation = self.storage.get_raw(&sequence_path(event.sequence)).await;
            match reservation {
                Ok(owner) if owner.as_ref() == event.event_id.as_bytes() => {}
                Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => complete = false,
                Err(error) => return Err(error.into()),
                Ok(_) => {
                    return Err(CatalogError::PreconditionFailed {
                        message: format!(
                            "authz migration reservation disagrees with event at {path}"
                        ),
                    });
                }
            }
            let current = self.storage.head_raw(path.as_str()).await?;
            if !current.as_ref().is_some_and(|current| {
                !current.version.is_empty()
                    && current.version == meta.version
                    && current.size == bytes.len() as u64
                    && current.last_modified == meta.last_modified
            }) {
                return Err(CatalogError::CasFailed {
                    message: format!(
                        "authz migration metastore event changed while reading: {path}"
                    ),
                });
            }
            let intent_sha256 = if head.activation.is_some() {
                self.migration_intent_witness(&event, &bytes).await?
            } else {
                None
            };
            let witness = MigrationEventWitness {
                sha256: compute_manifest_hash(&bytes),
                last_modified_ms: meta.last_modified.map(|stamp| stamp.timestamp_millis()),
                intent_sha256,
            };
            if ordered.insert(event.sequence, (event, witness)).is_some() {
                return Err(CatalogError::PreconditionFailed {
                    message: "authz migration found competing metastore events at one sequence"
                        .into(),
                });
            }
        }
        complete &= u64::try_from(ordered.len()) == Ok(last)
            && head.watermark.as_ref().is_none_or(|head| {
                ordered
                    .get(&head.sequence)
                    .is_some_and(|(event, _)| event.event_id == head.event_id)
            });
        let (events, witnesses) = ordered.into_values().unzip();
        Ok(MigrationLedgerHistory {
            events,
            witnesses,
            complete,
        })
    }

    async fn migration_intent_witness(
        &self,
        event: &MetastoreEvent,
        event_bytes: &[u8],
    ) -> Result<Option<String>> {
        let path = metastore_slot_intent_path(event.sequence);
        let bytes = match self.storage.get_raw(&path).await {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let intent = MetastoreSlotIntentV1::decode(&bytes, self.storage.scope(), event.sequence)?;
        if intent.event_id != event.event_id || intent.event_json.as_bytes() != event_bytes {
            return Err(CatalogError::PreconditionFailed {
                message: format!(
                    "authz migration retained intent disagrees with event {}",
                    event.event_id
                ),
            });
        }
        Ok(Some(compute_manifest_hash(&bytes)))
    }
}

pub const MIGRATION_WATERMARK_PATHS: [&str; 2] = [
    METASTORE_LEDGER_LATEST_WATERMARK,
    METASTORE_LEDGER_PENDING_WATERMARK,
];
