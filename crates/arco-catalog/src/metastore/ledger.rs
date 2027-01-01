//! Native metastore ledger persistence.
//!
//! A legacy append reserves its sequence, raises the pending watermark,
//! publishes its event create-if-absent, then advances the latest watermark.
//! If it stops early, legacy settlement can occupy that reserved event key
//! with an [`AppendAborted`](super::events::MetastoreMutation::AppendAborted)
//! no-op. The writer and fence compete on the same create-if-absent key.
//! Settlement never deletes a reservation or rewinds a watermark once
//! pending may cover the slot.
//!
//! In a scope whose protocol-activation record is active ([`protocol`]),
//! every governance write follows the slot-ownership protocol of ADR-045
//! section 5.2 instead ([`slots`]): intent first, then the reservation;
//! recovery of slot `head + 1` before every governance write; adoption of
//! in-flight intents with their exact bytes; and filler repair only offline
//! ([`MetastoreLedger::repair_slots`]).

pub mod bootstrap;
#[allow(
    dead_code,
    reason = "internal migration checkpoint awaits an admission caller"
)]
mod checkpoint;
mod filler;
mod first_admin;
mod head;
pub(crate) mod migration;
pub mod permission_checkpoint;
pub mod permission_state;
pub mod protocol;
pub mod slots;

use std::sync::Arc;
use std::time::Duration;

use arco_core::{AuthorityRoot, ControlPlaneScope};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};

use arco_core::Error;
use arco_core::ScopedStorage;
use arco_core::storage::{WritePrecondition, WriteResult};

use crate::error::{CatalogError, Result};
use crate::metrics;

use super::events::MetastoreEvent;
use super::replay::{MetastoreState, replay_events};

pub use filler::{MetastoreLedgerSlotRepair, MetastoreLedgerSlotRepairOutcome};
pub use head::{
    MetastoreLedgerBlockReason, MetastoreLedgerHead, MetastoreLedgerHeadStatus,
    MetastoreLedgerPending, MetastoreLedgerRepair, MetastoreLedgerRepairAction,
    MetastoreLedgerRepairKind, MetastoreLedgerSlot, MetastoreLedgerSlotState,
};
use head::{OwnSlot, Protocol, Trigger, Walk};

const METASTORE_LEDGER_PREFIX: &str = "ledger/metastore/";
const METASTORE_LEDGER_SEQUENCE_PREFIX: &str = "ledger/metastore-sequences/";
const METASTORE_LEDGER_LATEST_WATERMARK: &str = "ledger/metastore-latest/watermark.json";
const METASTORE_LEDGER_PENDING_WATERMARK: &str = "ledger/metastore-latest/pending.json";

/// HEAD of an indexed root, relative to its metastore. This crate knows the
/// engine only in builds that serve such roots, but every build must refuse.
const INDEXED_HEAD: &str = "indexed/head";

const WATERMARK_PENDING: &str = "metastore latest watermark update is pending";

// Overlap event GET latency while bounding outstanding reads per replay.
const EVENT_READ_CONCURRENCY: usize = 16;

/// How long a slot that the pending watermark covers may lack its event
/// before settlement presumes the append abandoned.
///
/// Once the pending watermark covers a slot, only the writer's single-attempt
/// event write can still be in flight, and every authorized request in the
/// workspace denies closed until the slot settles, so this bound is short.
pub const PENDING_APPEND_ABANDON_AFTER: Duration = Duration::from_mins(1);

/// How long a reservation that the pending watermark does not cover may lack
/// its event before settlement presumes the append abandoned.
///
/// Such a reservation blocks only writers at its sequence. The bound matches
/// the idempotency marker stale timeout and covers the retried reads an
/// append makes before it raises the pending watermark.
pub const RESERVED_APPEND_ABANDON_AFTER: Duration = Duration::from_mins(5);

/// Widest span of slots that a reader, or a writer whose sequence is taken,
/// settles in one call while the latest watermark marker exists.
///
/// The bootstrap walk of a ledger without that marker, a writer settling up
/// to its own event and operator repair are not capped.
pub const MAX_AUTOMATIC_SETTLE_SLOTS: u64 = 1024;

/// Latest persisted metastore ledger watermark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetastoreLedgerWatermark {
    /// Latest metastore event ID that must be visible in a published projection.
    pub event_id: String,
    /// Latest metastore event sequence that must be visible in a published projection.
    pub sequence: u64,
}

#[derive(Debug, Clone)]
struct LatestWatermarkMarker {
    watermark: MetastoreLedgerWatermark,
    version: String,
    last_modified: Option<DateTime<Utc>>,
}

/// Idle time after which an absent event is presumed abandoned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AbandonBounds {
    /// For a slot the pending watermark covers.
    pending: Duration,
    /// For a reservation the pending watermark does not cover.
    reserved: Duration,
}

impl Default for AbandonBounds {
    fn default() -> Self {
        Self {
            pending: PENDING_APPEND_ABANDON_AFTER,
            reserved: RESERVED_APPEND_ABANDON_AFTER,
        }
    }
}

/// Append-only native metastore ledger.
#[derive(Clone)]
pub struct MetastoreLedger {
    storage: ScopedStorage,
    abandon: AbandonBounds,
    /// See [`MetastoreLedger::published_by_caller`].
    published_by_caller: bool,
    /// Indexed proof readers use one bounded response per ledger object.
    bounded_evidence: bool,
    expected_tenant_identity: Option<uuid::Uuid>,
}

impl MetastoreLedger {
    /// Bind this permission reader to the tenant setup named by its server.
    /// An unbound reader must refuse an identity-backed receipt.
    #[must_use]
    pub const fn expect_tenant_identity(mut self, setup: uuid::Uuid) -> Self {
        self.expected_tenant_identity = Some(setup);
        self
    }

    /// Creates a metastore ledger over scoped storage.
    ///
    /// # Errors
    ///
    /// Returns a validation error for authority roots other than workspace and metastore.
    ///
    /// Tenant identity cannot be constructed through the legacy [`ScopedStorage`] API.
    /// It can be constructed through [`arco_core::IdentityStorage`] and its future ledger
    /// requires a separate typed identity mutation envelope.
    pub fn new(storage: ScopedStorage) -> Result<Self> {
        if !matches!(
            storage.scope().root(),
            AuthorityRoot::Workspace { .. } | AuthorityRoot::Metastore { .. }
        ) {
            return Err(CatalogError::Validation {
                message: "metastore ledger requires a workspace or metastore authority root".into(),
            });
        }
        Ok(Self {
            storage,
            abandon: AbandonBounds::default(),
            published_by_caller: false,
            bounded_evidence: false,
            expected_tenant_identity: None,
        })
    }

    /// Presumes an absent event abandoned once its slot has been idle for
    /// `after`, overriding both [`PENDING_APPEND_ABANDON_AFTER`] and
    /// [`RESERVED_APPEND_ABANDON_AFTER`].
    ///
    /// A zero bound removes the idle wait. Legacy settlement may fence an
    /// absent event even while its writer is in flight. Active settlement
    /// can adopt exact intent bytes after the wait, and leaves a reservation
    /// without an intent or event for offline repair.
    #[must_use]
    pub fn with_abandon_after(mut self, after: Duration) -> Self {
        self.abandon = AbandonBounds {
            pending: after,
            reserved: after,
        };
        self
    }

    /// Allows entries in the ledger of an indexed metastore.
    ///
    /// Requests on an indexed root use only the prefix that its HEAD names, so
    /// an entry has no effect until HEAD covers it. This turns off the check that
    /// refuses changes there, and the caller takes over its duty:
    ///
    /// - `Ok` from an append, a settlement, a repair or a bootstrap on this handle
    ///   means that the entry is stored. It does not mean that it is in effect.
    /// - The entry is in effect once `IndexedCatalog::publish_permissions` returned a
    ///   position that covers it, which is one with the same or a later sequence.
    /// - Until then the caller must not report the change as done. A revoke that is
    ///   reported earlier may still let its principal in.
    /// - If the publication fails, the change may or may not be in effect. Publish
    ///   again; do not append a second entry.
    #[must_use]
    pub const fn published_by_caller(mut self) -> Self {
        self.published_by_caller = true;
        self
    }

    pub(super) const fn storage(&self) -> &ScopedStorage {
        &self.storage
    }

    /// Whether the entries of this ledger belong to the metastore of `scope`.
    ///
    /// # Errors
    /// Returns an error if the ledger's own scope is not valid.
    pub fn is_for(&self, scope: &ControlPlaneScope) -> Result<bool> {
        Ok(self.exact_scope()? == *scope)
    }

    /// The root of the metastore that this ledger belongs to.
    fn indexed_root(&self) -> Result<ScopedStorage> {
        Ok(ScopedStorage::new_metastore_scoped(
            Arc::clone(self.storage.backend()),
            &self.exact_scope()?,
        )?)
    }

    /// Whether HEAD of the indexed root covers slot `sequence`.
    ///
    /// Only a handle that is [`Self::published_by_caller`] asks HEAD. It was opened
    /// for an indexed root, so a missing HEAD is damage and an error, as is one that
    /// cannot be read or decoded. On any other handle [`Self::require_publication`]
    /// refuses each write once there is an indexed root.
    async fn covered_by_head(&self, sequence: u64) -> Result<bool> {
        if !self.published_by_caller {
            return Ok(false);
        }
        let position = self.published_position().await?;
        Ok(position.is_some_and(|position| position >= sequence))
    }

    #[cfg(feature = "experimental-indexed-capture")]
    async fn published_position(&self) -> Result<Option<u64>> {
        let unusable = |error: String| CatalogError::InvariantViolation {
            message: format!("HEAD of the indexed root is missing or unusable: {error}"),
        };
        let root = self.indexed_root()?;
        let (bytes, _) = root
            .get_bounded_with_meta(INDEXED_HEAD, arco_indexed_state::MAX_HEAD_BYTES)
            .await
            .map_err(|error| unusable(error.to_string()))?;
        let named = arco_indexed_state::head_permissions(&root.scope().prefix(), &bytes)
            .map_err(|error| unusable(error.to_string()))?;
        Ok(named.map(|position| position.sequence))
    }

    #[cfg(not(feature = "experimental-indexed-capture"))]
    #[allow(clippy::unused_async, reason = "same signature as with the feature")]
    async fn published_position(&self) -> Result<Option<u64>> {
        Err(CatalogError::InvariantViolation {
            message: "this build cannot read HEAD of an indexed root".into(),
        })
    }

    /// Refuses any change to the ledger of an indexed metastore, unless the
    /// caller publishes it. Such a change would be reported, and HEAD would not
    /// cover it.
    ///
    /// Every function that writes a reservation, an intent, an entry or a
    /// watermark calls this, so no path can settle or append without it. An
    /// operation that may succeed without a write calls it first as well: the
    /// entry it finds may be one that was never published.
    ///
    /// Each call asks again, because a ledger object may be older than the indexed
    /// root. This is not a lock: provisioning an indexed root needs the writers of
    /// this ledger to be stopped.
    pub(crate) async fn require_publication(&self) -> Result<()> {
        if self.published_by_caller {
            return Ok(());
        }
        let root = self.indexed_root()?;
        if root.head_raw(INDEXED_HEAD).await?.is_none() {
            return Ok(());
        }
        metrics::record_metastore_ledger_rejection("append", "indexed_metastore");
        Err(CatalogError::RequestFailed {
            http_status: 409,
            message: "this metastore has an indexed root, where a permission or governance \
                      change needs publication, which this operation does not do; nothing was \
                      changed. For bootstrap-metastore and metastore-ledger-repair, set \
                      ARCO_INDEXED_CATALOG as for the server and run the command again"
                .into(),
        })
    }

    /// Appends a metastore event at a deterministic event path.
    ///
    /// Duplicate event IDs are treated as idempotent delivery: an append whose
    /// byte-identical event already occupies its slot succeeds.
    ///
    /// In a scope whose protocol-activation record is active, the append
    /// follows the slot-ownership protocol ([`Self::append_owned`]).
    /// A legacy append tries to settle its slot when a storage error hides
    /// the outcome. It commits if its exact event landed, or tries to fence
    /// the slot with a no-op. If fencing succeeds, a retry appends a new
    /// event at the next sequence.
    ///
    /// # Errors
    ///
    /// Returns an error if the event is unscoped, serialization or storage
    /// fails, the same event ID already exists with different content, the
    /// replay sequence is already reserved for a different event, the append
    /// was aborted before its event landed, or an unsettled lower slot keeps
    /// the latest watermark from covering the event.
    pub async fn append_event(&self, event: &MetastoreEvent) -> Result<()> {
        self.validate_event_scope(event)?;
        // The production activation check (ADR-045 section 14.3): a scope
        // whose marker this binary cannot write refuses governance appends.
        crate::authz::formats::load_format_gate(
            &self.storage,
            crate::authz::formats::FormatAccess::Write,
        )
        .await?;
        if protocol::active_ledger_protocol(&self.storage)
            .await?
            .is_some()
        {
            return Box::pin(self.owned_append(event))
                .await
                .map_err(slots::OwnedFailure::into_error);
        }
        self.require_publication().await?;
        if matches!(
            event.mutation,
            super::events::MetastoreMutation::PrincipalIdentityBound { .. }
                | super::events::MetastoreMutation::TableSecurableChanged(_)
        ) {
            return Err(protocol::ledger_protocol_not_active());
        }
        let path = event_path(&event.event_id);
        let sequence_path = sequence_path(event.sequence);
        let candidate = Bytes::from(serde_json::to_vec_pretty(event).map_err(|err| {
            CatalogError::Serialization {
                message: format!("failed to serialize metastore event: {err}"),
            }
        })?);

        // The event key is read before the sequence is reserved, so an event
        // ID that already names another slot is rejected before this append
        // reserves anything: no reservation ever needs to be released.
        match self.read_own_event_key(&path).await {
            Ok(None) => {}
            Ok(Some(existing)) if existing == candidate => {
                self.reserve_sequence(event, &sequence_path).await?;
                return Box::pin(self.update_latest_watermark(event, Protocol::Legacy)).await;
            }
            Ok(Some(existing)) => {
                let rejection = head::occupied_slot_rejection(event, &existing);
                metrics::record_metastore_ledger_rejection("append", rejection.reason);
                return Err(rejection.error);
            }
            Err(error @ CatalogError::Storage { .. }) => {
                self.reserve_sequence(event, &sequence_path).await?;
                return Box::pin(self.decide_own_slot(event, &candidate, error)).await;
            }
            Err(error) => return Err(error),
        }

        self.reserve_sequence(event, &sequence_path).await?;

        match self.update_pending_watermark(event).await {
            Ok(()) => {}
            Err(error @ CatalogError::Storage { .. }) => {
                return Box::pin(self.decide_own_slot(event, &candidate, error)).await;
            }
            Err(error) => return Err(error),
        }
        match self
            .storage
            .put_raw(&path, candidate.clone(), WritePrecondition::DoesNotExist)
            .await
        {
            Ok(WriteResult::Success { .. }) => {}
            Ok(WriteResult::PreconditionFailed { .. }) => {
                let existing = self
                    .storage
                    .get_raw(&path)
                    .await
                    .map_err(CatalogError::from)?;
                if existing != candidate {
                    // The pending watermark may cover this slot now, so its
                    // reservation stays: the occupant decides the slot.
                    let rejection = head::occupied_slot_rejection(event, &existing);
                    metrics::record_metastore_ledger_rejection("append", rejection.reason);
                    return Err(rejection.error);
                }
            }
            Err(error) => {
                return Box::pin(self.decide_own_slot(
                    event,
                    &candidate,
                    CatalogError::from(error),
                ))
                .await;
            }
        }

        // Settlement futures are boxed so every caller's append future stays small.
        Box::pin(self.update_latest_watermark(event, Protocol::Legacy)).await
    }

    /// Reserves the event's sequence, or finds it already reserved for this
    /// event.
    async fn reserve_sequence(&self, event: &MetastoreEvent, sequence_path: &str) -> Result<()> {
        self.require_publication().await?;
        let owner = Bytes::copy_from_slice(event.event_id.as_bytes());
        match self
            .storage
            .put_raw(sequence_path, owner, WritePrecondition::DoesNotExist)
            .await
        {
            Ok(WriteResult::Success { .. }) => Ok(()),
            Ok(WriteResult::PreconditionFailed { .. }) => {
                let existing_event_id = self
                    .storage
                    .get_raw(sequence_path)
                    .await
                    .map_err(CatalogError::from)?;
                if existing_event_id.as_ref() == event.event_id.as_bytes() {
                    return Ok(());
                }
                Box::pin(self.settle_taken_sequence(event.sequence)).await;
                metrics::record_metastore_ledger_rejection("append", "sequence_reserved");
                Err(CatalogError::PreconditionFailed {
                    message: format!(
                        "metastore replay sequence {} is already reserved",
                        event.sequence
                    ),
                })
            }
            Err(error) => {
                // A lost response can hide a reservation that landed; it is
                // this append's own.
                match self.storage.get_raw(sequence_path).await {
                    Ok(existing) if existing.as_ref() == event.event_id.as_bytes() => Ok(()),
                    _ => {
                        metrics::record_metastore_ledger_rejection("append", "storage_error");
                        Err(CatalogError::from(error))
                    }
                }
            }
        }
    }

    /// Reads the object at this append's event key before the append reserves
    /// its sequence, reading once more after a storage error.
    ///
    /// Deciding the slot after an unreadable key raises the pending watermark
    /// over it, and from then on only the key's occupant can settle the slot.
    /// If the key already holds another slot's event, as it does for an event
    /// ID reused at a new sequence, no read could then settle the slot. The
    /// reread lets such an append be rejected before it reserves anything.
    async fn read_own_event_key(&self, path: &str) -> Result<Option<Bytes>> {
        match self.read_event_object(path).await {
            Err(CatalogError::Storage { .. }) => self.read_event_object(path).await,
            read => read,
        }
    }

    /// Reads the object at an event key, if any.
    async fn read_event_object(&self, path: &str) -> Result<Option<Bytes>> {
        if self
            .storage
            .head_raw(path)
            .await
            .map_err(CatalogError::from)?
            .is_none()
        {
            return Ok(None);
        }
        match self.storage.get_raw(path).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(CatalogError::from(error)),
        }
    }

    /// Decides this writer's own slot after a storage error hid the outcome of
    /// its writes, or hid its event key through a reread, then returns the
    /// result the append reports.
    async fn decide_own_slot(
        &self,
        event: &MetastoreEvent,
        candidate: &Bytes,
        error: CatalogError,
    ) -> Result<()> {
        match self.abort_own_append(event, candidate).await {
            Ok(OwnSlot::Landed) => {
                Box::pin(self.update_latest_watermark(event, Protocol::Legacy)).await
            }
            Ok(OwnSlot::Fenced) => {
                metrics::record_metastore_ledger_rejection("append", "append_aborted");
                Err(error)
            }
            Ok(OwnSlot::Rejected(rejection)) => {
                metrics::record_metastore_ledger_rejection("append", rejection.reason);
                Err(rejection.error)
            }
            Err(abort_error) => {
                tracing::warn!(
                    internal_error = %error,
                    abort_error = %abort_error,
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    event_id = %event.event_id,
                    sequence = event.sequence,
                    "metastore append failed and its slot is not settled yet"
                );
                metrics::record_metastore_ledger_rejection("append", "storage_error");
                Err(error)
            }
        }
    }

    /// Loads metastore events from the append-only ledger.
    ///
    /// # Errors
    ///
    /// Returns an error when listing, reading, or deserializing events fails.
    pub async fn load_events(&self) -> Result<Vec<MetastoreEvent>> {
        let mut paths = self
            .storage
            .list(METASTORE_LEDGER_PREFIX)
            .await
            .map_err(CatalogError::from)?
            .into_iter()
            .map(|path| path.to_string())
            .collect::<Vec<_>>();
        paths.sort();

        let mut events = Vec::with_capacity(paths.len());
        let mut reads = stream::iter(paths)
            .map(|path| async move {
                let bytes = self
                    .storage
                    .get_raw(&path)
                    .await
                    .map_err(CatalogError::from)?;
                serde_json::from_slice::<MetastoreEvent>(&bytes).map_err(|err| {
                    CatalogError::Serialization {
                        message: format!("failed to deserialize metastore event '{path}': {err}"),
                    }
                })
            })
            // Yield events and errors in the order of the sorted paths.
            .buffered(EVENT_READ_CONCURRENCY);
        while let Some(event) = reads.try_next().await? {
            events.push(event);
        }
        Ok(events)
    }

    /// Replays all persisted metastore events into typed state.
    ///
    /// # Errors
    ///
    /// Returns an error if event loading or replay fails.
    pub async fn replay(&self) -> Result<MetastoreState> {
        let events = self.load_events().await?;
        replay_events(events.iter())
    }

    /// Returns the replayed state and the next sequence for a governance mutation.
    ///
    /// # Errors
    /// Returns an error if the replay and watermark disagree or the sequence is exhausted.
    /// Refuses an indexed metastore before it settles anything.
    ///
    /// In a scope whose slot-ownership protocol is active, it first recovers
    /// slot `head + 1` ([`Self::recover_slots`]), whether or not a pending
    /// watermark covers it.
    pub async fn governance_mutation_view(&self) -> Result<(MetastoreState, u64)> {
        self.require_publication().await?;
        if protocol::active_ledger_protocol(&self.storage)
            .await?
            .is_some()
        {
            Box::pin(self.recover_slots()).await?;
        }
        let watermark = self.latest_watermark().await?;
        let metastore = self.replay().await?;
        if metastore.ledger_watermark.as_deref()
            != watermark.as_ref().map(|head| head.event_id.as_str())
        {
            return Err(CatalogError::CasFailed {
                message: "storage_governance_changed_retry".into(),
            });
        }
        // Mutations validated at the same cut contend on the same sequence reservation.
        let sequence = watermark
            .map_or(0, |head| head.sequence)
            .checked_add(1)
            .ok_or_else(|| CatalogError::CasFailed {
                message: "storage_governance_sequence_exhausted".into(),
            })?;
        Ok((metastore, sequence))
    }

    /// Returns the latest persisted metastore event that published projections
    /// must include, or `None` when the ledger is empty.
    ///
    /// While the pending watermark is not ahead of the latest watermark this
    /// reads only the two watermark markers and checks the latest event
    /// exists. Otherwise it settles the head first: a landed event is rolled
    /// forward at once. Once the idle bound elapses, legacy settlement fences an
    /// absent event. Active protocol settlement can only adopt matching intent
    /// bytes. A reservation without an intent or event needs offline repair.
    ///
    /// # Errors
    ///
    /// Returns an error if marker reads fail, an append is still in flight, a
    /// slot cannot be settled automatically, or the latest watermark
    /// conflicts with the settled ledger.
    pub async fn latest_watermark(&self) -> Result<Option<MetastoreLedgerWatermark>> {
        let pending = self
            .read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)
            .await?;
        let latest = self.read_latest_watermark_marker().await?;
        let pending_ahead = pending
            .as_ref()
            .filter(|pending| {
                latest
                    .as_ref()
                    .is_none_or(|marker| pending.watermark.sequence > marker.watermark.sequence)
            })
            .map(|pending| pending.watermark.sequence);
        match (pending_ahead, latest) {
            // The settlement future is boxed so the fast path stays small.
            (Some(target), latest) => {
                Box::pin(self.settle_for_reader(latest, pending, target)).await
            }
            (None, Some(marker)) => self.verified_latest_watermark(marker.watermark).await,
            (None, None) => self.latest_watermark_from_sequence_markers().await,
        }
    }

    /// Check a cached legacy permission view against the live ledger.
    ///
    /// Settled reads need only marker values and proof the event exists.
    /// A pending append goes through normal settlement, which obtains its
    /// own versions and timestamps before attempting any write.
    ///
    /// # Errors
    /// Fails closed on an unreadable marker, missing event, or a pending
    /// sequence that settlement cannot account for.
    pub async fn cached_permission_watermark(&self) -> Result<Option<MetastoreLedgerWatermark>> {
        let pending = self
            .read_watermark_value(METASTORE_LEDGER_PENDING_WATERMARK)
            .await?;
        let latest = self
            .read_watermark_value(METASTORE_LEDGER_LATEST_WATERMARK)
            .await?;
        if let Some(target) = pending
            && latest
                .as_ref()
                .is_none_or(|head| target.sequence > head.sequence)
        {
            let settled = Box::pin(self.latest_watermark()).await?;
            if settled
                .as_ref()
                .is_none_or(|head| head.sequence < target.sequence)
            {
                return Err(watermark_pending());
            }
            return Ok(settled);
        }
        match latest {
            Some(head) => self.verified_latest_watermark(head).await,
            None => self.latest_watermark_from_sequence_markers().await,
        }
    }

    async fn verified_latest_watermark(
        &self,
        watermark: MetastoreLedgerWatermark,
    ) -> Result<Option<MetastoreLedgerWatermark>> {
        if self
            .storage
            .head_raw(&event_path(&watermark.event_id))
            .await
            .map_err(CatalogError::from)?
            .is_some()
        {
            return Ok(Some(watermark));
        }
        // The event ID is internal ledger state; correlate it in logs
        // rather than returning it in an error that reaches clients.
        tracing::error!(
            event_id = %watermark.event_id,
            sequence = watermark.sequence,
            "latest metastore watermark points at a missing event"
        );
        Err(CatalogError::InvariantViolation {
            message: "metastore_latest_watermark_missing_event".to_string(),
        })
    }

    async fn settle_for_reader(
        &self,
        latest: Option<LatestWatermarkMarker>,
        pending: Option<LatestWatermarkMarker>,
        target: u64,
    ) -> Result<Option<MetastoreLedgerWatermark>> {
        let active = match protocol::active_ledger_protocol(&self.storage).await {
            Ok(active) => active.is_some(),
            Err(error) => {
                record_read_rejection(settle_failure_reason(&error));
                return Err(error);
            }
        };
        let walk = Walk {
            trigger: Trigger::Reader,
            own_sequence: None,
            capped: true,
            protocol: Protocol::reader(active),
        };
        match self.settle_head(latest, pending, target, walk).await {
            Ok(settlement) => match settlement.blocked {
                None => Ok(settlement.watermark),
                Some(blocked) => {
                    record_read_rejection(blocked.reason.as_str());
                    self.log_blocked("latest_watermark", &blocked);
                    Err(watermark_pending())
                }
            },
            Err(error) => {
                record_read_rejection(settle_failure_reason(&error));
                tracing::warn!(
                    internal_error = %error,
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    authority = %self.storage.scope().prefix(),
                    "metastore ledger head could not be settled"
                );
                Err(error)
            }
        }
    }

    async fn update_pending_watermark(&self, event: &MetastoreEvent) -> Result<()> {
        self.update_watermark_marker_allowing_stale_pending_replacement(
            METASTORE_LEDGER_PENDING_WATERMARK,
            MetastoreLedgerWatermark {
                event_id: event.event_id.clone(),
                sequence: event.sequence,
            },
        )
        .await
    }

    /// Moves the latest watermark over every settled slot up to this event,
    /// the pending watermark and, without a latest watermark marker, the
    /// highest landed reservation.
    async fn update_latest_watermark(
        &self,
        event: &MetastoreEvent,
        protocol: Protocol,
    ) -> Result<()> {
        let pending = self
            .read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)
            .await?;
        let latest = self.read_latest_watermark_marker().await?;
        let current_sequence = latest
            .as_ref()
            .map_or(0, |current| current.watermark.sequence);
        let mut upper_bound = event.sequence;
        if let Some(pending) = pending.as_ref() {
            upper_bound = upper_bound.max(pending.watermark.sequence);
        }
        if latest.is_none()
            && let Some(discovered) = self.latest_watermark_from_sequence_markers().await?
        {
            upper_bound = upper_bound.max(discovered.sequence);
        }
        if upper_bound <= current_sequence {
            return Ok(());
        }

        let walk = Walk {
            trigger: Trigger::Writer,
            own_sequence: Some(event.sequence),
            capped: false,
            protocol,
        };
        let settlement = self.settle_head(latest, pending, upper_bound, walk).await?;
        if settlement.covers(event.sequence) {
            return Ok(());
        }
        metrics::record_metastore_ledger_rejection("append", "watermark_pending");
        if let Some(blocked) = settlement.blocked.as_ref() {
            self.log_blocked("append", blocked);
        }
        Err(watermark_pending())
    }

    async fn update_watermark_marker(
        &self,
        path: &str,
        candidate: MetastoreLedgerWatermark,
    ) -> Result<()> {
        self.require_publication().await?;
        self.update_watermark_marker_inner(path, candidate, false)
            .await
    }

    async fn update_watermark_marker_allowing_stale_pending_replacement(
        &self,
        path: &str,
        candidate: MetastoreLedgerWatermark,
    ) -> Result<()> {
        self.require_publication().await?;
        self.update_watermark_marker_inner(path, candidate, true)
            .await
    }

    /// The write alone. The caller has passed [`Self::require_publication`], so an
    /// error from here is never that of the check.
    async fn update_watermark_marker_inner(
        &self,
        path: &str,
        candidate: MetastoreLedgerWatermark,
        allow_stale_pending_replacement: bool,
    ) -> Result<()> {
        let bytes = Bytes::from(serde_json::to_vec_pretty(&candidate).map_err(|err| {
            CatalogError::Serialization {
                message: format!("failed to serialize metastore watermark marker: {err}"),
            }
        })?);

        for _ in 0..8 {
            let current = self.read_watermark_marker(path).await?;
            if let Some(current) = current.as_ref() {
                if current.watermark.sequence > candidate.sequence
                    || (current.watermark.sequence == candidate.sequence
                        && current.watermark.event_id == candidate.event_id)
                {
                    return Ok(());
                }
                if current.watermark.sequence == candidate.sequence
                    && (!allow_stale_pending_replacement
                        || !self
                            .can_replace_stale_pending_watermark(&current.watermark, &candidate)
                            .await?)
                {
                    return Err(CatalogError::PreconditionFailed {
                        message: format!(
                            "metastore latest watermark sequence {} already points at '{}'",
                            candidate.sequence, current.watermark.event_id
                        ),
                    });
                }
            }

            let precondition = current.map_or(WritePrecondition::DoesNotExist, |current| {
                WritePrecondition::MatchesVersion(current.version)
            });
            match self
                .storage
                .put_raw(path, bytes.clone(), precondition)
                .await
                .map_err(CatalogError::from)?
            {
                WriteResult::Success { .. } => return Ok(()),
                WriteResult::PreconditionFailed { .. } => {}
            }
        }

        Err(CatalogError::CasFailed {
            message: format!("failed to update metastore watermark marker '{path}' after retries"),
        })
    }

    async fn can_replace_stale_pending_watermark(
        &self,
        current: &MetastoreLedgerWatermark,
        candidate: &MetastoreLedgerWatermark,
    ) -> Result<bool> {
        if current.sequence != candidate.sequence || current.event_id == candidate.event_id {
            return Ok(false);
        }
        if self
            .storage
            .head_raw(&event_path(&current.event_id))
            .await
            .map_err(CatalogError::from)?
            .is_some()
        {
            return Ok(false);
        }
        let event_id_bytes = match self
            .storage
            .get_raw(&sequence_path(candidate.sequence))
            .await
        {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => return Ok(false),
            Err(err) => return Err(CatalogError::from(err)),
        };
        Ok(event_id_bytes.as_ref() == candidate.event_id.as_bytes())
    }

    async fn read_latest_watermark_marker(&self) -> Result<Option<LatestWatermarkMarker>> {
        self.read_watermark_marker(METASTORE_LEDGER_LATEST_WATERMARK)
            .await
    }

    async fn read_watermark_marker(&self, path: &str) -> Result<Option<LatestWatermarkMarker>> {
        let Some(meta) = self
            .storage
            .head_raw(path)
            .await
            .map_err(CatalogError::from)?
        else {
            return Ok(None);
        };
        let Some(watermark) = self.read_watermark_value(path).await? else {
            return Ok(None);
        };
        Ok(Some(LatestWatermarkMarker {
            watermark,
            version: meta.version,
            last_modified: meta.last_modified,
        }))
    }

    async fn read_watermark_value(&self, path: &str) -> Result<Option<MetastoreLedgerWatermark>> {
        let bytes = match self.storage.get_raw(path).await {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(err) => return Err(CatalogError::from(err)),
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|err| CatalogError::Serialization {
                message: format!("failed to deserialize metastore watermark marker: {err}"),
            })
    }

    async fn latest_watermark_from_sequence_markers(
        &self,
    ) -> Result<Option<MetastoreLedgerWatermark>> {
        let mut sequences = self
            .storage
            .list(METASTORE_LEDGER_SEQUENCE_PREFIX)
            .await
            .map_err(CatalogError::from)?
            .into_iter()
            .filter_map(|path| reserved_sequence_from_path(path.as_str()))
            .collect::<Vec<_>>();
        sequences.sort_unstable_by(|left, right| right.cmp(left));

        for sequence in sequences {
            let event_id_bytes = self
                .storage
                .get_raw(&sequence_path(sequence))
                .await
                .map_err(CatalogError::from)?;
            let event_id = String::from_utf8(event_id_bytes.to_vec()).map_err(|err| {
                CatalogError::Serialization {
                    message: format!(
                        "failed to deserialize metastore sequence marker {sequence}: {err}"
                    ),
                }
            })?;
            if self
                .storage
                .head_raw(&event_path(&event_id))
                .await
                .map_err(CatalogError::from)?
                .is_some()
            {
                return Ok(Some(MetastoreLedgerWatermark { event_id, sequence }));
            }
        }

        Ok(None)
    }

    /// Returns the next sequence number after the current ledger contents.
    ///
    /// # Errors
    ///
    /// Returns an error if event loading or sequence reservation listing fails.
    pub async fn next_sequence(&self) -> Result<u64> {
        let events = self.load_events().await?;
        let event_max = events.iter().map(|event| event.sequence).max().unwrap_or(0);
        let reservation_max = self.max_reserved_sequence().await?.unwrap_or(0);
        Ok(event_max.max(reservation_max).saturating_add(1))
    }

    async fn max_reserved_sequence(&self) -> Result<Option<u64>> {
        let max = self
            .storage
            .list(METASTORE_LEDGER_SEQUENCE_PREFIX)
            .await
            .map_err(CatalogError::from)?
            .into_iter()
            .filter_map(|path| reserved_sequence_from_path(path.as_str()))
            .max();
        Ok(max)
    }

    fn validate_event_scope(&self, event: &MetastoreEvent) -> Result<()> {
        if !matches!(
            self.storage.scope().root(),
            AuthorityRoot::Workspace { .. } | AuthorityRoot::Metastore { .. }
        ) {
            return Err(CatalogError::Validation {
                message: "metastore ledger requires a workspace or metastore authority root".into(),
            });
        }
        let Some(scope) = event.scope.as_ref() else {
            return Err(CatalogError::Validation {
                message: format!(
                    "metastore event '{}' is missing durable scope",
                    event.event_id
                ),
            });
        };
        if !self.storage.scope().matches_durable_root(
            &scope.tenant_id,
            &scope.workspace_id,
            &scope.metastore_id,
        ) {
            return Err(CatalogError::Validation {
                message: format!(
                    "metastore event '{}' scope does not match storage authority '{}'",
                    event.event_id,
                    self.storage.scope().prefix()
                ),
            });
        }
        Ok(())
    }
}

fn watermark_pending() -> CatalogError {
    CatalogError::InvariantViolation {
        message: WATERMARK_PENDING.to_string(),
    }
}

/// Records a refused `latest_watermark` read.
///
/// Every reason must be one that [`metrics::register_metrics`] creates at
/// zero, or a replica's first refusal with it is invisible to the alert rules'
/// `increase()`. Debug builds, and so every test that reaches a refusal,
/// check that here.
fn record_read_rejection(reason: &'static str) {
    debug_assert!(
        metrics::METASTORE_LEDGER_READ_REJECTION_REASONS.contains(&reason),
        "latest_watermark refusal reason {reason} has no zero series; add it to \
         METASTORE_LEDGER_READ_REJECTION_REASONS"
    );
    metrics::record_metastore_ledger_rejection("latest_watermark", reason);
}

/// Rejection label for a read whose settlement of the head failed.
fn settle_failure_reason(error: &CatalogError) -> &'static str {
    match error {
        CatalogError::Storage { .. } => "storage_error",
        // A concurrent writer or settler changed a slot or a watermark marker
        // under this settlement; the next read settles again.
        CatalogError::CasFailed { .. } => "settle_race",
        // A marker that does not parse, or a latest watermark that conflicts
        // with the settled ledger.
        _ => "integrity_error",
    }
}

fn event_path(event_id: &str) -> String {
    format!("{METASTORE_LEDGER_PREFIX}{event_id}.json")
}

fn sequence_path(sequence: u64) -> String {
    format!("{METASTORE_LEDGER_SEQUENCE_PREFIX}{sequence:020}.event_id")
}

fn reserved_sequence_from_path(path: &str) -> Option<u64> {
    path.strip_prefix(METASTORE_LEDGER_SEQUENCE_PREFIX)?
        .strip_suffix(".event_id")?
        .parse::<u64>()
        .ok()
}

#[cfg(test)]
mod adr045_gate_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arco_core::ControlPlaneScope;
    use arco_core::storage::MemoryBackend;

    use super::*;
    use crate::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, minimums_above_this_writer,
        publish_format_marker,
    };
    use crate::metastore::events::{
        LifecycleState, MetastoreMutation, PrincipalKind, PrincipalRecord,
    };

    fn principal_event(scope: &ControlPlaneScope, sequence: u64) -> MetastoreEvent {
        MetastoreEvent::new_scoped(
            scope,
            format!("evt-{sequence}"),
            sequence,
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: "alice".into(),
                name: "alice".into(),
                principal_kind: PrincipalKind::User,
                owner: "admin".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
        )
    }

    /// ADR-045 P2 review (blocker 1): a scope whose marker requires a writer
    /// level above this binary's refuses its governance appends.
    #[tokio::test]
    async fn a_marker_above_this_writer_refuses_governance_appends() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics")
            .expect("storage");
        let scope = ControlPlaneScope::workspace_alias("acme", "analytics").expect("scope");
        let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
        ledger
            .append_event(&principal_event(&scope, 1))
            .await
            .expect("append before the marker");
        let mut marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .expect("marker");
        marker.minimum = minimums_above_this_writer();
        publish_format_marker(&storage, &marker)
            .await
            .expect("publish");
        let error = ledger
            .append_event(&principal_event(&scope, 2))
            .await
            .expect_err("refused");
        assert!(
            error
                .to_string()
                .contains("format_writer_capability_insufficient"),
            "{error}"
        );
        assert_eq!(ledger.load_events().await.expect("events").len(), 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Readers label a failed settlement by whether storage failed, a
    /// concurrent change raced it, or the ledger head is inconsistent.
    #[test]
    fn settle_failure_reasons_are_stable() {
        let cases = [
            (
                CatalogError::Storage {
                    message: "unavailable".into(),
                },
                "storage_error",
            ),
            (
                CatalogError::CasFailed {
                    message: "metastore event slot changed while settling".into(),
                },
                "settle_race",
            ),
            (
                CatalogError::InvariantViolation {
                    message: "metastore_latest_watermark_conflict".into(),
                },
                "integrity_error",
            ),
            (
                CatalogError::Serialization {
                    message: "failed to deserialize metastore watermark marker".into(),
                },
                "integrity_error",
            ),
            (
                CatalogError::PreconditionFailed {
                    message: "metastore latest watermark sequence 2 already points at 'x'".into(),
                },
                "integrity_error",
            ),
        ];
        for (error, reason) in cases {
            assert_eq!(settle_failure_reason(&error), reason, "{error:?}");
        }
    }

    /// Registration creates a zero series for every reason a read can be
    /// refused with, so the ledger alert rules see a replica's first refusal.
    #[test]
    fn every_read_refusal_reason_is_created_at_registration() {
        let created = metrics::METASTORE_LEDGER_READ_REJECTION_REASONS;
        let blocked = [
            MetastoreLedgerBlockReason::InFlight,
            MetastoreLedgerBlockReason::AgeUnknown,
            MetastoreLedgerBlockReason::SlotMismatch,
            MetastoreLedgerBlockReason::SettleSpanExceeded,
            MetastoreLedgerBlockReason::ReservationUnresolved,
        ];
        for reason in blocked {
            // Exhaustive, so adding a block reason breaks this match and sends
            // whoever adds it here; the match alone does not put the new
            // reason into `blocked`. `record_read_rejection` checks every
            // recorded reason against the list in debug builds.
            match reason {
                MetastoreLedgerBlockReason::InFlight
                | MetastoreLedgerBlockReason::AgeUnknown
                | MetastoreLedgerBlockReason::SlotMismatch
                | MetastoreLedgerBlockReason::SettleSpanExceeded
                | MetastoreLedgerBlockReason::ReservationUnresolved => {}
            }
            assert!(created.contains(&reason.as_str()), "{reason:?}");
        }
        let failures = [
            CatalogError::Storage {
                message: String::new(),
            },
            CatalogError::CasFailed {
                message: String::new(),
            },
            CatalogError::InvariantViolation {
                message: String::new(),
            },
        ];
        for error in &failures {
            assert!(created.contains(&settle_failure_reason(error)), "{error:?}");
        }
        assert_eq!(created.len(), blocked.len() + failures.len());
    }
}
