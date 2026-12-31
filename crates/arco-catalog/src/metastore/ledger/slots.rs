//! The slot-ownership protocol (ADR-045 section 5.2), in force in a scope
//! whose protocol-activation record is active.
//!
//! Slot `N` has exactly one owner token: its reservation, which names the
//! slot's event ID in today's byte format. An owned append writes, in order:
//!
//! 1. the slot's **intent**, create-if-absent: the exact event bytes and their
//!    digest. It is evidence of what the slot's event must be, not an owner
//!    token;
//! 2. the reservation, create-if-absent;
//! 3. the pending watermark;
//! 4. the event, create-if-absent at its event key;
//! 5. the latest watermark.
//!
//! No writer deletes a reservation, and no in-band path writes anything but
//! a slot's own intended bytes into it:
//!
//! - a writer that loses its intent or its reservation to another event gets
//!   a collision and re-plans from a fresh view;
//! - a writer that loses its event key leaves the slot to recovery;
//! - a write whose response was lost is retried with its exact bytes.
//!
//! **Recovery** inspects slot `head + 1` at the start of every governance
//! write ([`MetastoreLedger::governance_mutation_view`]) and in the offline
//! repair command, whether or not a pending watermark covers it, so it also
//! recovers a crash before the pending watermark was raised:
//!
//! | Slot `head + 1` holds | Action |
//! |---|---|
//! | an intent, no reservation | reserve for the intent's event ID, then append the intent's exact bytes |
//! | a reservation and its intent, no event | append the intent's exact bytes |
//! | a reservation and its event | advance the latest watermark |
//! | a reservation with neither | in-band: stop with [`LEDGER_RESERVATION_UNRESOLVED`]; offline: claim a filler intent and publish those bytes ([`MetastoreLedger::repair_slots`]) |
//! | a pending watermark, no reservation | a stale marker: the slot is free, and the next append replaces the marker |
//!
//! An in-flight owner that reaches its slot after an adoption finds its own
//! reservation and its own bytes at its event key, and proceeds: both
//! parties write identical bytes. Readers of the ledger head take the same
//! steps for the slots the pending watermark covers, but adopt only once a
//! slot has been idle past its abandonment bound. Only offline repair
//! can choose and claim a filler. Readers can complete its durable intent.

use arco_core::Error;
use arco_core::storage::{WritePrecondition, WriteResult};
use bytes::Bytes;
use chrono::Utc;

use crate::error::{CatalogError, Result};
use crate::metastore::events::{MetastoreEvent, MetastoreMutation};
use crate::metastore::replay::MetastoreState;
use crate::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};
use crate::metrics;

use super::filler::replay_neutral;
use super::head::{
    self, BlockedSlot, MetastoreLedgerBlockReason, MetastoreLedgerRepairAction,
    MetastoreLedgerRepairKind, Protocol, Reservation, SlotEvent, SlotStep, Trigger, Walk,
};
use super::protocol::{
    LedgerLegacyBoundary, LedgerProtocolActivationV1, active_ledger_protocol,
    ledger_protocol_not_active, require_ledger_protocol,
};
use super::{
    LatestWatermarkMarker, MAX_AUTOMATIC_SETTLE_SLOTS, METASTORE_LEDGER_LATEST_WATERMARK,
    METASTORE_LEDGER_PENDING_WATERMARK, MetastoreLedger, MetastoreLedgerWatermark, event_path,
    sequence_path, watermark_pending,
};

/// In-band refusal of a slot whose reservation has neither an intent nor an
/// event: only the offline repair command can resolve it.
pub const LEDGER_RESERVATION_UNRESOLVED: &str = "ledger_reservation_unresolved";

/// How many more times a write whose response was lost is retried with its
/// exact bytes.
const EXACT_RETRIES: usize = 3;

/// How many times [`MetastoreLedger::append_owned_plan`] re-plans its suffix
/// after a collision before it gives up.
const MAX_REPLANS: usize = 8;

/// Why an owned append did not publish its event.
#[derive(Debug)]
pub(super) enum OwnedFailure {
    /// Another event's intent or reservation owns the slot. The append wrote
    /// nothing that can publish; re-plan from a fresh view.
    Collision {
        /// The slot.
        sequence: u64,
    },
    /// The slot was decided by another object at this event's key, such as a
    /// filler. The event can never publish; re-plan from a fresh view.
    Lost {
        /// The slot.
        sequence: u64,
    },
    /// Any other failure. A reserved slot is left to recovery.
    Error(CatalogError),
}

impl From<CatalogError> for OwnedFailure {
    fn from(error: CatalogError) -> Self {
        Self::Error(error)
    }
}

impl OwnedFailure {
    pub(super) fn into_error(self) -> CatalogError {
        match self {
            Self::Collision { sequence } => {
                metrics::record_metastore_ledger_rejection("append", "sequence_reserved");
                CatalogError::PreconditionFailed {
                    message: format!("metastore replay sequence {sequence} is already reserved"),
                }
            }
            Self::Lost { sequence } => {
                metrics::record_metastore_ledger_rejection("append", "slot_lost");
                CatalogError::PreconditionFailed {
                    message: format!(
                        "metastore replay sequence {sequence} was resolved without this append"
                    ),
                }
            }
            Self::Error(error) => error,
        }
    }
}

/// What a create-if-absent write that retries lost responses found.
pub(super) enum ExactPut {
    /// This call created the object.
    Created,
    /// The key holds these bytes: this caller's own earlier write, or
    /// another party's.
    Occupied(Bytes),
}

/// Where a slot recovery ended.
pub(super) struct Recovery {
    /// The latest watermark after recovery.
    pub(super) watermark: Option<MetastoreLedgerWatermark>,
    /// The slot that stopped recovery.
    pub(super) blocked: Option<BlockedSlot>,
}

/// The in-band error for a recovery that stopped at `blocked`.
pub(super) fn blocked_error(blocked: &BlockedSlot) -> CatalogError {
    if blocked.reason == MetastoreLedgerBlockReason::ReservationUnresolved {
        ledger_reservation_unresolved()
    } else {
        watermark_pending()
    }
}

/// The in-band refusal of an unresolved slot.
#[must_use]
pub fn ledger_reservation_unresolved() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 503,
        message: LEDGER_RESERVATION_UNRESOLVED.to_string(),
    }
}

// A lost watermark response is reconciled by reading the marker and applying
// the same candidate under the current version, never by moving it backwards.
async fn retry_watermark<F: Future<Output = Result<()>>>(
    mut update: impl FnMut() -> F,
) -> Result<()> {
    match update().await {
        Err(CatalogError::Storage { .. }) => update().await,
        result => result,
    }
}

#[derive(Clone, Copy)]
pub(super) enum ExactSlotMode {
    Settle,
    RecoverStage,
    ProveStage,
}

fn exact_slot_conflict(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("exact metastore slot settlement: {message}"),
    }
}

impl MetastoreLedger {
    /// Finishes an already claimed event at its fixed sequence, or proves its
    /// exact historical publication. The settled prefix must be contiguous from
    /// slot 1 through latest. Only slots at or below a verified activation
    /// boundary may lack intents. Replay-neutral targets and mutations copied
    /// from predecessors are outside this operation's scope.
    ///
    /// The caller must participate in the scope's deployment drain and exclude
    /// activation retirement, replacement and format transitions for the entire
    /// call, including in-flight storage writes. The activation comparison is a
    /// read of the current deployment. Each write is conditional on its own key,
    /// and intents carry no evidence of the deployment that originally wrote them.
    #[allow(dead_code, reason = "internal settlement awaits a caller")]
    pub(crate) async fn settle_exact_owned_slot(
        &self,
        activation: &LedgerProtocolActivationV1,
        event: &MetastoreEvent,
        candidate: &Bytes,
    ) -> Result<MetastoreLedgerWatermark> {
        self.settle_exact_slot(activation, event, candidate, ExactSlotMode::Settle)
            .await
    }

    pub(super) async fn settle_exact_slot(
        &self,
        activation: &LedgerProtocolActivationV1,
        event: &MetastoreEvent,
        candidate: &Bytes,
        mode: ExactSlotMode,
    ) -> Result<MetastoreLedgerWatermark> {
        use crate::authz::formats::{FormatAccess, load_format_gate, require_new_format_writes};

        self.validate_event_scope(event)?;
        if event.sequence == 0 || matches!(event.mutation, MetastoreMutation::AppendAborted) {
            return Err(exact_slot_conflict("invalid target event"));
        }
        if !matches!(self.read_intent(event.sequence).await?, Ok(Some(intent))
            if intent.event_json.as_bytes() == candidate.as_ref() && intent.event()? == *event)
        {
            return Err(exact_slot_conflict("missing or mismatched intent"));
        }

        let path = event_path(&event.event_id);
        let owner = self.read_reservation(event.sequence).await?;
        let existing = self.read_event_object(&path).await?;
        if owner.as_ref().is_some_and(|owner| owner != &event.event_id)
            || existing.as_ref().is_some_and(|bytes| bytes != candidate)
        {
            return Err(exact_slot_conflict(
                "conflicting reservation or event bytes",
            ));
        }
        let latest = self.read_latest_watermark_marker().await?;
        let head = latest.as_ref().map(|marker| &marker.watermark);
        let published = head.map_or(0, |mark| mark.sequence);
        if (published >= event.sequence && existing.is_none())
            || (existing.is_some() && owner.is_none())
        {
            return Err(exact_slot_conflict("missing settled effect or reservation"));
        }
        if published < event.sequence - 1 {
            return Err(exact_slot_conflict("predecessor is unsettled"));
        }
        if require_ledger_protocol(&self.storage).await? != *activation {
            return Err(exact_slot_conflict("ledger protocol activation changed"));
        }
        if matches!(mode, ExactSlotMode::ProveStage) && published < event.sequence {
            return Err(exact_slot_conflict("target watermark is not settled"));
        }
        self.prove_exact_slot_prefix(head, event, activation.legacy_boundary.as_ref(), mode)
            .await?;

        load_format_gate(&self.storage, FormatAccess::Write).await?;
        let target = MetastoreLedgerWatermark {
            event_id: event.event_id.clone(),
            sequence: event.sequence,
        };
        if published < event.sequence {
            if matches!(
                event.mutation,
                MetastoreMutation::PrincipalIdentityBound { .. }
                    | MetastoreMutation::TableSecurableChanged(_)
            ) {
                require_new_format_writes(&self.storage).await?;
            }
            let pending = self
                .read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)
                .await?;
            if pending.as_ref().is_some_and(|marker| {
                marker.watermark.sequence >= event.sequence && marker.watermark != target
            }) {
                return Err(exact_slot_conflict("conflicting pending watermark"));
            }
        }
        // Recheck after the full prefix scan and write preconditions. The
        // deployment drain still has to exclude transitions across keys.
        if require_ledger_protocol(&self.storage).await? != *activation {
            return Err(exact_slot_conflict("ledger protocol activation changed"));
        }
        if published >= event.sequence {
            return Ok(target);
        }
        if owner.is_none() {
            self.reserve_owned_slot(event)
                .await
                .map_err(OwnedFailure::into_error)?;
        }
        if existing.is_none() {
            retry_watermark(|| {
                self.update_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK, target.clone())
            })
            .await?;
            self.publish_owned_event(event, &path, candidate)
                .await
                .map_err(OwnedFailure::into_error)?;
        }
        retry_watermark(|| {
            self.update_watermark_marker(METASTORE_LEDGER_LATEST_WATERMARK, target.clone())
        })
        .await?;
        Ok(target)
    }

    /// Read the persisted cut by slot. The generic walker permits gaps, so a
    /// latest watermark alone cannot certify a contiguous prefix.
    async fn prove_exact_slot_prefix(
        &self,
        head: Option<&MetastoreLedgerWatermark>,
        target: &MetastoreEvent,
        boundary: Option<&LedgerLegacyBoundary>,
        mode: ExactSlotMode,
    ) -> Result<()> {
        let legacy_end = boundary.map_or(0, LedgerLegacyBoundary::sequence);
        if legacy_end > head.map_or(0, |mark| mark.sequence) {
            return Err(exact_slot_conflict(
                "legacy boundary is beyond the settled head",
            ));
        }
        if target.sequence <= legacy_end {
            return Err(exact_slot_conflict(
                "target is not above the legacy boundary",
            ));
        }
        let mut before = MetastoreState::empty();
        let mut copies_predecessor = false;
        if let Some(head) = head {
            if head.sequence == 0 {
                return Err(exact_slot_conflict("invalid latest watermark"));
            }
            for slot in 1..=head.sequence {
                let owner = self
                    .read_reservation(slot)
                    .await?
                    .ok_or_else(|| exact_slot_conflict("gap in settled prefix"))?;
                let bytes = self.storage.get_raw(&event_path(&owner)).await?;
                let event: MetastoreEvent = serde_json::from_slice(&bytes)
                    .map_err(|_| exact_slot_conflict("invalid event in settled prefix"))?;
                self.validate_event_scope(&event)?;
                if event.sequence != slot
                    || event.event_id != owner
                    || (slot == head.sequence && owner != head.event_id)
                {
                    return Err(exact_slot_conflict("inconsistent settled prefix"));
                }
                if let Some(LedgerLegacyBoundary::Settled { sequence, event_id }) = boundary
                    && slot == *sequence
                    && owner != *event_id
                {
                    return Err(exact_slot_conflict(
                        "legacy boundary event identity mismatch",
                    ));
                }
                match self.read_intent(slot).await? {
                    Ok(Some(intent)) if intent.event_json.as_bytes() == bytes.as_ref() => {}
                    Ok(None) if slot <= legacy_end => {}
                    Ok(None) => {
                        return Err(exact_slot_conflict(
                            "missing owned intent in settled prefix",
                        ));
                    }
                    _ => return Err(exact_slot_conflict("inconsistent intent in settled prefix")),
                }
                if slot < target.sequence {
                    copies_predecessor |= event.mutation == target.mutation;
                    before.apply_event(&event);
                }
            }
        }
        if !matches!(mode, ExactSlotMode::Settle)
            && let MetastoreMutation::GrantUpserted(grant) = &target.mutation
            && before.grants.contains_key(&grant.grant_id)
        {
            return Err(exact_slot_conflict(
                "stage would overwrite an existing grant",
            ));
        }
        let mut after = before.clone();
        after.apply_event(target);
        if replay_neutral(&before, &after) {
            return Err(exact_slot_conflict("replay-neutral target is unsupported"));
        }
        // Compatible repair can skip unreserved predecessors, but its filler
        // must copy an existing predecessor mutation even if replay later changes.
        if copies_predecessor {
            return Err(exact_slot_conflict(
                "target cannot be distinguished from a filler",
            ));
        }
        Ok(())
    }

    /// Exposes exact-slot settlement to the integration fault harness.
    ///
    /// # Errors
    ///
    /// Returns an error if the claim or publication cannot be proven, or storage fails.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn settle_exact_owned_slot_for_test(
        &self,
        activation: &LedgerProtocolActivationV1,
        event: &MetastoreEvent,
        candidate: &Bytes,
    ) -> Result<MetastoreLedgerWatermark> {
        self.settle_exact_owned_slot(activation, event, candidate)
            .await
    }

    /// Appends `event` through the slot-ownership protocol.
    ///
    /// This is the entry point of the writers that exist only under the
    /// protocol (bootstrap, the grant and principal services, migration).
    /// [`Self::append_event`] takes the same path in a scope whose protocol
    /// is active.
    ///
    /// # Errors
    ///
    /// Returns [`super::protocol::LEDGER_PROTOCOL_NOT_ACTIVE`] in a scope
    /// without an active protocol-activation record, a precondition error
    /// when another event owns the slot or the slot was resolved without
    /// this event, and the errors of [`Self::append_event`].
    pub async fn append_owned(&self, event: &MetastoreEvent) -> Result<()> {
        self.validate_event_scope(event)?;
        crate::authz::formats::load_format_gate(
            &self.storage,
            crate::authz::formats::FormatAccess::Write,
        )
        .await?;
        if active_ledger_protocol(&self.storage).await?.is_none() {
            metrics::record_metastore_ledger_rejection("append", "protocol_not_active");
            return Err(ledger_protocol_not_active());
        }
        self.owned_append(event)
            .await
            .map_err(OwnedFailure::into_error)
    }

    /// Appends a planned run of events through the slot-ownership protocol,
    /// in order. After a sequence collision only the suffix that is not yet
    /// published is re-planned: `replan` gets the state and next sequence of
    /// a fresh view and the events still to publish, and returns their
    /// replacement. Events already published keep their sequence and bytes.
    ///
    /// Returns every published event, in order.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::append_owned`] other than a collision,
    /// the error `replan` returns, and a CAS failure after repeated
    /// collisions.
    pub async fn append_owned_plan<F>(
        &self,
        plan: Vec<MetastoreEvent>,
        mut replan: F,
    ) -> Result<Vec<MetastoreEvent>>
    where
        F: FnMut(&MetastoreState, u64, &[MetastoreEvent]) -> Result<Vec<MetastoreEvent>>,
    {
        crate::authz::formats::load_format_gate(
            &self.storage,
            crate::authz::formats::FormatAccess::Write,
        )
        .await?;
        if active_ledger_protocol(&self.storage).await?.is_none() {
            metrics::record_metastore_ledger_rejection("append", "protocol_not_active");
            return Err(ledger_protocol_not_active());
        }
        let mut published = Vec::with_capacity(plan.len());
        let mut remaining = plan.into_iter();
        let mut replans = 0;
        while let Some(event) = remaining.next() {
            self.validate_event_scope(&event)?;
            match self.owned_append(&event).await {
                Ok(()) => published.push(event),
                Err(OwnedFailure::Collision { .. } | OwnedFailure::Lost { .. })
                    if replans < MAX_REPLANS =>
                {
                    replans += 1;
                    let (state, next) = self.governance_mutation_view().await?;
                    let mut suffix = Vec::with_capacity(remaining.len() + 1);
                    suffix.push(event);
                    suffix.extend(remaining);
                    remaining = replan(&state, next, &suffix)?.into_iter();
                }
                Err(failure) => return Err(failure.into_error()),
            }
        }
        Ok(published)
    }

    /// Recovers slot `head + 1`, and every slot the pending watermark covers,
    /// through the slot-ownership protocol, repeating until slot `head + 1`
    /// is free. Governance writes run this before they read their view.
    ///
    /// # Errors
    ///
    /// Returns [`super::protocol::LEDGER_PROTOCOL_NOT_ACTIVE`] in a scope
    /// without an active protocol-activation record,
    /// [`LEDGER_RESERVATION_UNRESOLVED`] at a slot whose reservation has
    /// neither an intent nor an event, and a storage or integrity error.
    pub async fn recover_slots(&self) -> Result<Option<MetastoreLedgerWatermark>> {
        self.require_publication().await?;
        if active_ledger_protocol(&self.storage).await?.is_none() {
            return Err(ledger_protocol_not_active());
        }
        let mut actions = Vec::new();
        let recovery = self
            .recover_owned_head(Trigger::Writer, &mut actions)
            .await?;
        match recovery.blocked {
            None => Ok(recovery.watermark),
            Some(blocked) => {
                self.log_blocked("recover", &blocked);
                metrics::record_metastore_ledger_rejection("recover", blocked.reason.as_str());
                Err(blocked_error(&blocked))
            }
        }
    }

    /// The owned append, after the scope, format and activation checks.
    pub(super) async fn owned_append(
        &self,
        event: &MetastoreEvent,
    ) -> std::result::Result<(), OwnedFailure> {
        // A workspace root matches events of any metastore. Enforcing replay
        // refuses a ledger that holds another metastore's event, so do not
        // let one in here.
        if event
            .scope
            .as_ref()
            .is_none_or(|scope| scope.metastore_id != self.metastore_id())
        {
            return Err(OwnedFailure::Error(CatalogError::Validation {
                message: format!(
                    "metastore event '{}' belongs to another metastore than this ledger",
                    event.event_id
                ),
            }));
        }
        self.require_publication().await?;
        if matches!(
            event.mutation,
            MetastoreMutation::AppendAborted
                | MetastoreMutation::PrincipalIdentityBound { .. }
                | MetastoreMutation::TableSecurableChanged(_)
        ) {
            crate::authz::formats::require_new_format_writes(&self.storage).await?;
        }
        let head = Box::pin(self.recover_slots()).await?;
        let path = event_path(&event.event_id);
        let candidate = Bytes::from(serde_json::to_vec_pretty(event).map_err(|err| {
            CatalogError::Serialization {
                message: format!("failed to serialize metastore event: {err}"),
            }
        })?);
        // The event key must not hold another object, so this append never
        // reserves a slot whose event could not land.
        match self.read_own_event_key(&path).await? {
            Some(existing) if existing == candidate => {
                if head
                    .as_ref()
                    .is_none_or(|head| head.sequence < event.sequence)
                    || self.read_reservation(event.sequence).await?.as_deref()
                        != Some(event.event_id.as_str())
                {
                    return Err(OwnedFailure::Error(watermark_pending()));
                }
                return Ok(());
            }
            Some(existing) => {
                let rejection = head::occupied_slot_rejection(event, &existing);
                metrics::record_metastore_ledger_rejection("append", rejection.reason);
                return Err(OwnedFailure::Error(rejection.error));
            }
            None => {}
        }

        if head
            .as_ref()
            .map_or(0, |watermark| watermark.sequence)
            .checked_add(1)
            != Some(event.sequence)
        {
            return Err(OwnedFailure::Collision {
                sequence: event.sequence,
            });
        }
        let event_json =
            String::from_utf8(candidate.to_vec()).map_err(|err| CatalogError::Serialization {
                message: format!("metastore event bytes are not UTF-8: {err}"),
            })?;
        let intent = MetastoreSlotIntentV1::new(self.storage.scope(), event, event_json)?;
        if !self.write_intent(&intent).await? {
            return Err(OwnedFailure::Collision {
                sequence: event.sequence,
            });
        }
        self.reserve_owned_slot(event).await?;
        retry_watermark(|| self.update_pending_watermark(event)).await?;
        self.publish_owned_event(event, &path, &candidate).await?;
        retry_watermark(|| self.update_latest_watermark(event, Protocol::OWNED_WRITER)).await?;
        Ok(())
    }

    /// Claims the exact bytes at the slot's create-only intent key. Appends
    /// and offline repair share this key. Returns `false` for an occupant
    /// that does not attest to the same event and bytes.
    pub(super) async fn write_intent(&self, intent: &MetastoreSlotIntentV1) -> Result<bool> {
        let path = metastore_slot_intent_path(intent.sequence);
        let bytes = Bytes::from(serde_json::to_vec_pretty(intent).map_err(|err| {
            CatalogError::Serialization {
                message: format!("failed to serialize ledger-slot intent: {err}"),
            }
        })?);
        match self.put_exact(&path, &bytes).await? {
            ExactPut::Created => Ok(true),
            ExactPut::Occupied(existing) => Ok(MetastoreSlotIntentV1::decode(
                &existing,
                self.storage.scope(),
                intent.sequence,
            )
            .is_ok_and(|stored| {
                stored.event_id == intent.event_id && stored.event_json == intent.event_json
            })),
        }
    }

    /// Takes the slot's reservation. A reservation that already names this
    /// event is this writer's own, or recovery's adoption of its intent.
    async fn reserve_owned_slot(
        &self,
        event: &MetastoreEvent,
    ) -> std::result::Result<(), OwnedFailure> {
        let owner = Bytes::copy_from_slice(event.event_id.as_bytes());
        match self
            .put_exact(&sequence_path(event.sequence), &owner)
            .await?
        {
            ExactPut::Created => Ok(()),
            ExactPut::Occupied(existing) if existing == owner => Ok(()),
            ExactPut::Occupied(_) => Err(OwnedFailure::Collision {
                sequence: event.sequence,
            }),
        }
    }

    /// Writes the event. Identical bytes already at its key are this
    /// writer's own, or recovery's adoption of its intent. Anything else
    /// decided the slot without this event, which the writer leaves to
    /// recovery: it never fences or deletes.
    async fn publish_owned_event(
        &self,
        event: &MetastoreEvent,
        path: &str,
        candidate: &Bytes,
    ) -> std::result::Result<(), OwnedFailure> {
        match self.put_exact(path, candidate).await {
            Ok(ExactPut::Created) => Ok(()),
            Ok(ExactPut::Occupied(existing)) if existing == *candidate => Ok(()),
            Ok(ExactPut::Occupied(_)) => {
                tracing::warn!(
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    event_id = %event.event_id,
                    sequence = event.sequence,
                    "metastore append found its slot resolved without its event"
                );
                Err(OwnedFailure::Lost {
                    sequence: event.sequence,
                })
            }
            Err(error) => {
                tracing::warn!(
                    internal_error = %error,
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    event_id = %event.event_id,
                    sequence = event.sequence,
                    "metastore append could not confirm its event; recovery adopts its intent"
                );
                metrics::record_metastore_ledger_rejection("append", "storage_error");
                Err(OwnedFailure::Error(error))
            }
        }
    }

    /// Writes `bytes` create-if-absent at `path`. A storage error may hide a
    /// write that landed, so the key is read back and the exact bytes are
    /// written again while it stays empty.
    pub(super) async fn put_exact(&self, path: &str, bytes: &Bytes) -> Result<ExactPut> {
        self.require_publication().await?;
        let mut last_error = None;
        for _ in 0..=EXACT_RETRIES {
            match self
                .storage
                .put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)
                .await
            {
                Ok(WriteResult::Success { .. }) => return Ok(ExactPut::Created),
                Ok(WriteResult::PreconditionFailed { .. }) => {}
                Err(error) => last_error = Some(error),
            }
            match self.storage.get_raw(path).await {
                Ok(existing) => return Ok(ExactPut::Occupied(existing)),
                Err(Error::NotFound(_)) if last_error.is_none() => {
                    return Err(CatalogError::CasFailed {
                        message: "metastore ledger object vanished while it was written".into(),
                    });
                }
                Err(Error::NotFound(_)) => {}
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.map_or_else(
            || CatalogError::Storage {
                message: format!("ledger write to '{path}' did not complete"),
            },
            CatalogError::from,
        ))
    }

    /// Reads and validates slot `sequence`'s intent. `Err` carries a blocked
    /// slot for an intent that does not decode for this scope and slot.
    pub(super) async fn read_intent(
        &self,
        sequence: u64,
    ) -> Result<std::result::Result<Option<MetastoreSlotIntentV1>, BlockedSlot>> {
        let bytes = match self
            .evidence_bytes(
                &metastore_slot_intent_path(sequence),
                2 * super::permission_state::MAX_CHECKPOINT_BYTES,
            )
            .await
        {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => return Ok(Ok(None)),
            Err(error) => return Err(CatalogError::from(error)),
        };
        let decoded = MetastoreSlotIntentV1::decode(&bytes, self.storage.scope(), sequence)
            .and_then(|intent| {
                let event = intent.event()?;
                self.validate_event_scope(&event)?;
                Ok((intent, event.mutation))
            });
        match decoded {
            Ok((intent, mutation)) => {
                if matches!(
                    mutation,
                    MetastoreMutation::AppendAborted | MetastoreMutation::TableSecurableChanged(_)
                ) {
                    crate::authz::formats::require_new_format_writes(&self.storage).await?;
                }
                Ok(Ok(Some(intent)))
            }
            Err(error) => {
                tracing::error!(
                    internal_error = %error,
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    sequence,
                    "metastore ledger-slot intent is invalid"
                );
                Ok(Err(BlockedSlot {
                    sequence,
                    reason: MetastoreLedgerBlockReason::SlotMismatch,
                    idle_seconds: None,
                }))
            }
        }
    }

    /// Recovers slot `head + 1` and every slot the pending watermark covers,
    /// adopting at once, until slot `head + 1` is free or a slot stops it.
    pub(super) async fn recover_owned_head(
        &self,
        trigger: Trigger,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<Recovery> {
        let walk = Walk {
            trigger,
            own_sequence: None,
            capped: false,
            protocol: Protocol::Owned { adopt_now: true },
        };
        for _ in 0..=MAX_AUTOMATIC_SETTLE_SLOTS {
            let pending = self
                .read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)
                .await?;
            let latest = self.read_latest_watermark_marker().await?;
            let start = latest
                .as_ref()
                .map_or(0, |marker| marker.watermark.sequence);
            let mut target = start.saturating_add(1);
            if let Some(pending) = pending.as_ref() {
                target = target.max(pending.watermark.sequence);
            }
            if latest.is_none()
                && let Some(discovered) = self.latest_watermark_from_sequence_markers().await?
            {
                target = target.max(discovered.sequence.saturating_add(1));
            }
            let settlement = self.settle_head(latest, pending, target, walk).await?;
            actions.extend(settlement.actions);
            if settlement.blocked.is_some() {
                return Ok(Recovery {
                    watermark: settlement.watermark,
                    blocked: settlement.blocked,
                });
            }
            let reached = settlement
                .watermark
                .as_ref()
                .map_or(0, |watermark| watermark.sequence);
            if reached <= start {
                return Ok(Recovery {
                    watermark: settlement.watermark,
                    blocked: None,
                });
            }
        }
        Err(CatalogError::CasFailed {
            message: "metastore ledger slot recovery did not converge".into(),
        })
    }

    /// Settles one slot under the slot-ownership protocol.
    pub(super) async fn settle_owned_slot(
        &self,
        sequence: u64,
        pending: Option<&LatestWatermarkMarker>,
        walk: Walk,
        adopt_now: bool,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<SlotStep> {
        let pending_here = pending.filter(|pending| pending.watermark.sequence == sequence);
        let reservation = self.read_reservation(sequence).await?;
        let intent = if reservation.is_some() || adopt_now {
            match self.read_intent(sequence).await? {
                Ok(found) => found,
                Err(blocked) => return Ok(SlotStep::Blocked(blocked)),
            }
        } else {
            None
        };
        let owner = if let Some(owner) = reservation {
            owner
        } else if let Some(found) = &intent {
            match self.restore_reservation(sequence, &found.event_id).await? {
                Reservation::Restored => {
                    self.record_action(
                        walk.trigger,
                        MetastoreLedgerRepairKind::ReservationRestored,
                        sequence,
                        &found.event_id,
                        actions,
                    );
                    found.event_id.clone()
                }
                Reservation::Held(owner) => owner,
            }
        } else if let Some(pending_here) = pending_here {
            return self
                .settle_owned_stale_pending(sequence, pending_here, walk, actions)
                .await;
        } else {
            return Ok(SlotStep::Gap);
        };

        let state = self
            .owned_slot_state(&owner, sequence, intent.as_ref())
            .await?;
        match state {
            SlotEvent::Committed => {
                if walk.own_sequence != Some(sequence) {
                    self.record_action(
                        walk.trigger,
                        MetastoreLedgerRepairKind::RolledForward,
                        sequence,
                        &owner,
                        actions,
                    );
                }
                Ok(SlotStep::Settled(owner))
            }
            SlotEvent::Aborted => {
                // A repair must account for every slot it settles. Its publisher
                // checks them against the ledger.
                if walk.trigger == Trigger::Operator {
                    self.record_action(
                        walk.trigger,
                        MetastoreLedgerRepairKind::RolledForward,
                        sequence,
                        &owner,
                        actions,
                    );
                }
                Ok(SlotStep::Settled(owner))
            }
            SlotEvent::Mismatch => Ok(SlotStep::Blocked(BlockedSlot {
                sequence,
                reason: MetastoreLedgerBlockReason::SlotMismatch,
                idle_seconds: None,
            })),
            SlotEvent::Absent => {
                let Some(intent) = intent else {
                    return Ok(SlotStep::Blocked(BlockedSlot {
                        sequence,
                        reason: MetastoreLedgerBlockReason::ReservationUnresolved,
                        idle_seconds: None,
                    }));
                };
                if !adopt_now {
                    let covered =
                        pending_here.filter(|pending| pending.watermark.event_id == owner);
                    if let Some(blocked) = self
                        .absent_slot_block(sequence, false, covered, Utc::now())
                        .await?
                    {
                        return Ok(SlotStep::Blocked(blocked));
                    }
                }
                self.adopt_intent(sequence, &owner, &intent, walk, actions)
                    .await
            }
        }
    }

    /// Inspect with the same intent and event validation as owned settlement, without writing.
    pub(super) async fn inspect_owned_slot(
        &self,
        sequence: u64,
        pending: Option<&LatestWatermarkMarker>,
    ) -> Result<Option<super::MetastoreLedgerSlot>> {
        use super::MetastoreLedgerSlotState as State;

        let reserved = self.read_reservation(sequence).await?;
        let intent = self.read_intent(sequence).await?;
        let pending_id = pending
            .filter(|marker| marker.watermark.sequence == sequence)
            .map(|marker| marker.watermark.event_id.as_str());
        let owner = reserved
            .as_deref()
            .or_else(|| {
                intent
                    .as_ref()
                    .ok()?
                    .as_ref()
                    .map(|found| found.event_id.as_str())
            })
            .or(pending_id);
        let state = match intent.as_ref() {
            Err(_) => State::Mismatch,
            Ok(found) => {
                let Some(owner) = owner else { return Ok(None) };
                match self
                    .owned_slot_state(owner, sequence, found.as_ref())
                    .await?
                {
                    SlotEvent::Mismatch => State::Mismatch,
                    SlotEvent::Committed => State::Committed,
                    SlotEvent::Aborted => State::Aborted,
                    SlotEvent::Absent => match (reserved.is_some(), found.is_some()) {
                        (true, true) => State::Adoptable,
                        (true, false) => State::Unresolved,
                        (false, true) => State::IntentOnly,
                        (false, false) => return Ok(None),
                    },
                }
            }
        };
        Ok(Some(super::MetastoreLedgerSlot {
            sequence,
            event_id: owner.unwrap_or_default().to_owned(),
            state,
            idle_seconds: None,
        }))
    }

    async fn owned_slot_state(
        &self,
        owner: &str,
        sequence: u64,
        intent: Option<&MetastoreSlotIntentV1>,
    ) -> Result<SlotEvent> {
        if intent.is_some_and(|found| found.event_id != owner) {
            return Ok(SlotEvent::Mismatch);
        }
        let bytes = match self.storage.get_raw(&event_path(owner)).await {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => return Ok(SlotEvent::Absent),
            Err(error) => return Err(error.into()),
        };
        // The event may have landed after the first intent read. Observe its
        // claim before treating the event as a legacy commit without an intent.
        let recent = if intent.is_none() {
            match self.read_intent(sequence).await? {
                Ok(found) => found,
                Err(_) => return Ok(SlotEvent::Mismatch),
            }
        } else {
            None
        };
        if intent.or(recent.as_ref()).is_some_and(|found| {
            found.event_id != owner || found.event_json.as_bytes() != bytes.as_ref()
        }) {
            return Ok(SlotEvent::Mismatch);
        }
        let Ok(event) = serde_json::from_slice::<MetastoreEvent>(&bytes) else {
            return Ok(SlotEvent::Mismatch);
        };
        if event.event_id != owner
            || event.sequence != sequence
            || self.validate_event_scope(&event).is_err()
        {
            return Ok(SlotEvent::Mismatch);
        }
        Ok(
            if matches!(event.mutation, MetastoreMutation::AppendAborted) {
                SlotEvent::Aborted
            } else {
                SlotEvent::Committed
            },
        )
    }

    /// A pending watermark names this slot but no reservation holds it. A
    /// landed event keeps its slot: its reservation is restored and the
    /// event rolled forward. Otherwise the marker is stale and the slot is
    /// free; the next append to it replaces the marker.
    async fn settle_owned_stale_pending(
        &self,
        sequence: u64,
        pending: &LatestWatermarkMarker,
        walk: Walk,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<SlotStep> {
        let event_id = &pending.watermark.event_id;
        match self.owned_slot_state(event_id, sequence, None).await? {
            SlotEvent::Absent => {
                tracing::info!(
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    sequence,
                    "metastore pending watermark is stale; its slot is free"
                );
                Ok(SlotStep::Gap)
            }
            SlotEvent::Mismatch => Ok(SlotStep::Blocked(BlockedSlot {
                sequence,
                reason: MetastoreLedgerBlockReason::SlotMismatch,
                idle_seconds: None,
            })),
            SlotEvent::Committed | SlotEvent::Aborted => {
                let owner = match self.restore_reservation(sequence, event_id).await? {
                    Reservation::Restored => {
                        self.record_action(
                            walk.trigger,
                            MetastoreLedgerRepairKind::ReservationRestored,
                            sequence,
                            event_id,
                            actions,
                        );
                        event_id.clone()
                    }
                    Reservation::Held(owner) => owner,
                };
                if owner != *event_id {
                    return Err(CatalogError::CasFailed {
                        message: "metastore sequence reservation changed while settling".into(),
                    });
                }
                self.record_action(
                    walk.trigger,
                    MetastoreLedgerRepairKind::RolledForward,
                    sequence,
                    event_id,
                    actions,
                );
                Ok(SlotStep::Settled(owner))
            }
        }
    }

    /// Appends the intent's exact bytes at the reserved event key, after the
    /// pending watermark covers the slot. An in-flight owner writes the same
    /// bytes, so whichever write lands, the slot holds them.
    async fn adopt_intent(
        &self,
        sequence: u64,
        owner: &str,
        intent: &MetastoreSlotIntentV1,
        walk: Walk,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<SlotStep> {
        self.update_watermark_marker_allowing_stale_pending_replacement(
            METASTORE_LEDGER_PENDING_WATERMARK,
            MetastoreLedgerWatermark {
                event_id: owner.to_string(),
                sequence,
            },
        )
        .await?;
        let bytes = Bytes::from(intent.event_json.clone().into_bytes());
        let occupant = match self.put_exact(&event_path(owner), &bytes).await? {
            ExactPut::Created => {
                self.record_action(
                    walk.trigger,
                    MetastoreLedgerRepairKind::Adopted,
                    sequence,
                    owner,
                    actions,
                );
                return Ok(SlotStep::Settled(owner.to_string()));
            }
            ExactPut::Occupied(occupant) => occupant,
        };
        if occupant == bytes {
            self.record_action(
                walk.trigger,
                MetastoreLedgerRepairKind::RolledForward,
                sequence,
                owner,
                actions,
            );
            Ok(SlotStep::Settled(owner.to_string()))
        } else {
            Ok(SlotStep::Blocked(BlockedSlot {
                sequence,
                reason: MetastoreLedgerBlockReason::SlotMismatch,
                idle_seconds: None,
            }))
        }
    }
}
