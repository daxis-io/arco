//! Settlement of the metastore ledger head.
//!
//! Reserved slots above the latest watermark settle in sequence order:
//! - A slot whose event landed is rolled forward.
//! - A slot whose event is still absent once the slot has been idle past its
//!   abandonment bound is fenced: the pending watermark is raised to cover it,
//!   then an `AppendAborted` no-op is written create-if-absent at the
//!   reserving append's own event key.
//! - The pending watermark's slot whose reservation was deleted by an older
//!   binary has the reservation restored first.
//! - A slot whose event key holds an event for another slot, or bytes that do
//!   not parse, blocks settlement until an operator escalates it.
//!
//! The latest watermark then moves forward over the settled prefix by
//! compare-and-swap. A gap with no reservation below the target is skipped.
//!
//! In a scope whose slot-ownership protocol is active (ADR-045 section 5.2),
//! settlement never fences: an absent event whose slot holds the matching
//! intent is adopted with the intent's exact bytes, and a reservation with
//! neither an intent nor an event stops settlement until the offline repair
//! command resolves it ([`super::slots`]).

use std::collections::BTreeSet;
use std::time::Duration;

use arco_core::{AuthorityRoot, Error};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

use arco_core::storage::{WritePrecondition, WriteResult};

use crate::error::{CatalogError, Result};
use crate::metastore::events::{MetastoreEvent, MetastoreEventScope, MetastoreMutation};
use crate::metrics;

use super::protocol::{LedgerProtocolActivationV1, load_ledger_protocol};
use super::{
    LatestWatermarkMarker, MAX_AUTOMATIC_SETTLE_SLOTS, METASTORE_LEDGER_LATEST_WATERMARK,
    METASTORE_LEDGER_PENDING_WATERMARK, METASTORE_LEDGER_SEQUENCE_PREFIX, MetastoreLedger,
    MetastoreLedgerWatermark, event_path, reserved_sequence_from_path, sequence_path,
};

const APPEND_ABORTED: &str = "metastore append was aborted before its event landed";

/// What started a settlement, for metrics and logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Trigger {
    /// `latest_watermark`, which every authorization and publication reads.
    Reader,
    /// An append settling up to its own slot, or the slot that took its
    /// sequence.
    Writer,
    /// Explicit operator repair.
    Operator,
}

impl Trigger {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Reader => "reader",
            Self::Writer => "writer",
            Self::Operator => "operator",
        }
    }
}

/// Which ledger protocol a settlement follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Protocol {
    /// Today's protocol, in a scope without an active protocol-activation
    /// record: an abandoned append is fenced with an `AppendAborted` no-op.
    Legacy,
    /// The slot-ownership protocol: an absent event is adopted from its
    /// intent, and a reservation without one stops settlement.
    Owned {
        /// Whether to adopt at once (governance writers and the repair
        /// command) or only past the abandonment bounds (readers).
        adopt_now: bool,
    },
}

impl Protocol {
    /// An owned writer, which adopts at once.
    pub(super) const OWNED_WRITER: Self = Self::Owned { adopt_now: true };

    /// The protocol a reader of the head follows in a scope with or without
    /// an active activation record.
    pub(super) const fn reader(active: bool) -> Self {
        if active {
            Self::Owned { adopt_now: false }
        } else {
            Self::Legacy
        }
    }
}

/// How one settlement walks the head.
#[derive(Debug, Clone, Copy)]
pub(super) struct Walk {
    pub(super) trigger: Trigger,
    /// The writer's own slot, which settlement does not count as rolled
    /// forward.
    pub(super) own_sequence: Option<u64>,
    /// Whether [`MAX_AUTOMATIC_SETTLE_SLOTS`] applies while the latest
    /// watermark marker exists.
    pub(super) capped: bool,
    /// The protocol the scope follows.
    pub(super) protocol: Protocol,
}

/// Why settlement stopped below its target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetastoreLedgerBlockReason {
    /// The slot's event is absent and the slot has been idle for less than
    /// its bound.
    InFlight,
    /// The slot's event is absent and storage reports no modification time,
    /// so how long it has been idle is unknown.
    AgeUnknown,
    /// The slot's event key holds an event for another slot, or bytes that
    /// do not parse.
    SlotMismatch,
    /// More slots lie above the latest watermark than automatic settlement
    /// walks in one call.
    SettleSpanExceeded,
    /// Slot-ownership protocol: the slot's reservation has neither a
    /// matching intent nor an event. Only the offline repair command
    /// resolves it.
    ReservationUnresolved,
}

impl MetastoreLedgerBlockReason {
    /// Stable label used in metrics and logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InFlight => "in_flight",
            Self::AgeUnknown => "age_unknown",
            Self::SlotMismatch => "slot_mismatch",
            Self::SettleSpanExceeded => "settle_span_exceeded",
            Self::ReservationUnresolved => "reservation_unresolved",
        }
    }
}

/// Kind of settlement step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetastoreLedgerRepairKind {
    /// A slot whose event had landed was taken into the latest watermark. Under
    /// the slot-ownership protocol, operator repair reports a landed no-op too.
    RolledForward,
    /// An abandoned slot was fenced with an `AppendAborted` no-op.
    Aborted,
    /// The pending watermark's missing sequence reservation was restored,
    /// or, under the slot-ownership protocol, an intent's slot was reserved
    /// for its event ID.
    ReservationRestored,
    /// Slot-ownership protocol: an absent event was appended from its slot's
    /// intent, byte for byte.
    Adopted,
    /// Slot-ownership protocol: the offline repair command occupied an
    /// unresolved slot's event key with a filler.
    Filled,
}

impl MetastoreLedgerRepairKind {
    /// Stable label used in metrics and logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RolledForward => "rolled_forward",
            Self::Aborted => "aborted",
            Self::ReservationRestored => "reservation_restored",
            Self::Adopted => "adopted",
            Self::Filled => "filled",
        }
    }
}

/// One settlement step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetastoreLedgerRepairAction {
    /// What the step did.
    pub action: MetastoreLedgerRepairKind,
    /// Sequence of the slot.
    pub sequence: u64,
    /// Event ID that reserved the slot.
    pub event_id: String,
}

/// Overall state of the metastore ledger head, from settled to worst.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetastoreLedgerHeadStatus {
    /// No reserved slot lies above the latest watermark.
    Clean,
    /// Every reserved slot above the latest watermark is decided, and the
    /// next settlement moves the watermark over them.
    CatchingUp,
    /// An append inside its abandonment bound holds the head.
    InFlight,
    /// An append idle past its abandonment bound holds the head, and the
    /// next settlement that reaches it fences it.
    Abandoned,
    /// A slot that automatic settlement cannot decide holds the head.
    Blocked,
}

/// State of one reserved slot above the latest watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetastoreLedgerSlotState {
    /// The slot's event landed.
    Committed,
    /// The slot holds an `AppendAborted` no-op.
    Aborted,
    /// The slot's event is absent and the slot is inside its bound.
    InFlight,
    /// The slot's event is absent and the slot is idle past its bound.
    Abandoned,
    /// The slot's event is absent and storage reports no modification time.
    AgeUnknown,
    /// The slot's event key holds an event for another slot, or bytes that do
    /// not parse.
    Mismatch,
    /// The pending watermark names the slot but its reservation is missing.
    ReservationMissing,
    /// Slot-ownership protocol: the event is absent and the slot holds the
    /// matching intent, which the next governance write adopts.
    Adoptable,
    /// Slot-ownership protocol: slot `head + 1` holds an intent but no
    /// reservation, which the next governance write adopts.
    IntentOnly,
    /// Slot-ownership protocol: the reservation has neither a matching
    /// intent nor an event. Only the offline repair command resolves it.
    Unresolved,
}

/// One reserved slot above the latest watermark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetastoreLedgerSlot {
    /// Slot sequence.
    pub sequence: u64,
    /// Event ID that reserved the slot, or that the pending watermark names
    /// when the reservation is missing.
    pub event_id: String,
    /// Slot state.
    pub state: MetastoreLedgerSlotState,
    /// Seconds since the slot's reservation or covering pending watermark
    /// last changed, for a slot whose event is absent.
    pub idle_seconds: Option<i64>,
}

/// The pending watermark marker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetastoreLedgerPending {
    /// Event ID the pending watermark names.
    pub event_id: String,
    /// Sequence the pending watermark names.
    pub sequence: u64,
    /// Seconds since the pending watermark last changed.
    pub idle_seconds: Option<i64>,
}

/// Read-only view of the metastore ledger head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetastoreLedgerHead {
    /// Overall state.
    pub status: MetastoreLedgerHeadStatus,
    /// The scope's protocol-activation record, active or retired. The
    /// slot-ownership protocol is in force only while it is active.
    pub activation: Option<LedgerProtocolActivationV1>,
    /// Latest watermark marker.
    pub watermark: Option<MetastoreLedgerWatermark>,
    /// Pending watermark marker.
    pub pending: Option<MetastoreLedgerPending>,
    /// Abandonment bound for a slot the pending watermark covers, in seconds.
    pub pending_abandon_after_seconds: u64,
    /// Abandonment bound for a reservation the pending watermark does not
    /// cover, in seconds.
    pub reserved_abandon_after_seconds: u64,
    /// Reserved slots above the latest watermark, in sequence order.
    pub slots: Vec<MetastoreLedgerSlot>,
}

/// Result of an operator repair of the metastore ledger head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetastoreLedgerRepair {
    /// Head before the repair.
    pub before: MetastoreLedgerHead,
    /// Steps the repair took.
    pub actions: Vec<MetastoreLedgerRepairAction>,
    /// Head after the repair.
    pub after: MetastoreLedgerHead,
}

/// Where one settlement ended.
pub(super) struct Settlement {
    /// The latest watermark after settlement: the persisted marker, or, for a
    /// reader whose marker write failed, the settled prefix it computed.
    pub(super) watermark: Option<MetastoreLedgerWatermark>,
    /// The slot that stopped settlement below its target.
    pub(super) blocked: Option<BlockedSlot>,
    /// Steps this settlement took.
    pub(super) actions: Vec<MetastoreLedgerRepairAction>,
}

impl Settlement {
    pub(super) fn covers(&self, sequence: u64) -> bool {
        self.watermark
            .as_ref()
            .is_some_and(|watermark| watermark.sequence >= sequence)
    }
}

/// The slot that stopped a settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BlockedSlot {
    pub(super) sequence: u64,
    pub(super) reason: MetastoreLedgerBlockReason,
    pub(super) idle_seconds: Option<i64>,
}

/// How an append that lost track of its own writes ended up in its slot.
pub(super) enum OwnSlot {
    /// The append's own byte-identical event occupies the slot.
    Landed,
    /// The append fenced its own slot with a no-op.
    Fenced,
    /// Another object occupies the slot.
    Rejected(SlotRejection),
}

/// Why an append cannot take a slot that another object occupies.
pub(super) struct SlotRejection {
    /// Rejection metric label.
    pub(super) reason: &'static str,
    /// Error the append returns.
    pub(super) error: CatalogError,
}

/// What occupies a reserved slot's event key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotEvent {
    Absent,
    Committed,
    Aborted,
    Mismatch,
}

enum Fence {
    Fenced,
    Occupied(Bytes),
}

pub(super) enum Reservation {
    Held(String),
    Restored,
}

pub(super) enum SlotStep {
    Gap,
    Settled(String),
    Blocked(BlockedSlot),
}

/// How long an absent slot has been idle, measured against its bound.
enum AbsentAge {
    InFlight,
    Abandoned,
    Unknown,
}

/// Classifies the object at a slot's event key by its parsed event ID,
/// sequence and mutation.
pub(super) fn classify_slot_object(bytes: &[u8], event_id: &str, sequence: u64) -> SlotEvent {
    match serde_json::from_slice::<MetastoreEvent>(bytes) {
        Ok(event) if event.event_id == event_id && event.sequence == sequence => {
            if matches!(event.mutation, MetastoreMutation::AppendAborted) {
                SlotEvent::Aborted
            } else {
                SlotEvent::Committed
            }
        }
        _ => SlotEvent::Mismatch,
    }
}

/// Rejects an append whose slot holds a different object. Only a
/// byte-identical object is the append's own commit; callers check that
/// first.
pub(super) fn occupied_slot_rejection(event: &MetastoreEvent, existing: &[u8]) -> SlotRejection {
    match classify_slot_object(existing, &event.event_id, event.sequence) {
        SlotEvent::Aborted => {
            // The event ID is internal ledger state; correlate it in logs
            // rather than returning it in an error that reaches clients.
            tracing::info!(
                event_id = %event.event_id,
                sequence = event.sequence,
                "metastore append found its slot aborted before its event landed"
            );
            SlotRejection {
                reason: "append_aborted",
                error: CatalogError::PreconditionFailed {
                    message: APPEND_ABORTED.to_string(),
                },
            }
        }
        SlotEvent::Absent | SlotEvent::Committed | SlotEvent::Mismatch => SlotRejection {
            reason: "event_conflict",
            error: CatalogError::PreconditionFailed {
                message: format!(
                    "metastore event '{}' already exists with different content",
                    event.event_id
                ),
            },
        },
    }
}

fn absent_age(bound: Duration, idle: Option<TimeDelta>) -> AbsentAge {
    if bound.is_zero() {
        return AbsentAge::Abandoned;
    }
    match idle {
        None => AbsentAge::Unknown,
        Some(idle) if idle < TimeDelta::from_std(bound).unwrap_or(TimeDelta::MAX) => {
            AbsentAge::InFlight
        }
        Some(_) => AbsentAge::Abandoned,
    }
}

fn idle_since(now: DateTime<Utc>, last_modified: Option<DateTime<Utc>>) -> Option<TimeDelta> {
    last_modified.map(|last_modified| now.signed_duration_since(last_modified))
}

fn head_status(slots: &[MetastoreLedgerSlot]) -> MetastoreLedgerHeadStatus {
    slots
        .iter()
        .map(|slot| match slot.state {
            MetastoreLedgerSlotState::Committed
            | MetastoreLedgerSlotState::Aborted
            | MetastoreLedgerSlotState::IntentOnly => MetastoreLedgerHeadStatus::CatchingUp,
            MetastoreLedgerSlotState::InFlight | MetastoreLedgerSlotState::Adoptable => {
                MetastoreLedgerHeadStatus::InFlight
            }
            MetastoreLedgerSlotState::Abandoned | MetastoreLedgerSlotState::ReservationMissing => {
                MetastoreLedgerHeadStatus::Abandoned
            }
            MetastoreLedgerSlotState::AgeUnknown
            | MetastoreLedgerSlotState::Mismatch
            | MetastoreLedgerSlotState::Unresolved => MetastoreLedgerHeadStatus::Blocked,
        })
        .max()
        .unwrap_or(MetastoreLedgerHeadStatus::Clean)
}

impl MetastoreLedger {
    /// Reports every reserved slot above the latest watermark and how
    /// settlement treats it. In an active scope it also inspects the next intent
    /// and validates landed bytes against a matching intent. Reads only.
    ///
    /// # Errors
    ///
    /// Returns an error if a marker or event read fails.
    pub async fn inspect_head(&self) -> Result<MetastoreLedgerHead> {
        let activation = load_ledger_protocol(&self.storage).await?;
        let owned = activation
            .as_ref()
            .is_some_and(LedgerProtocolActivationV1::is_active);
        let pending = self
            .read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)
            .await?;
        let latest = self.read_latest_watermark_marker().await?;
        let start = latest
            .as_ref()
            .map_or(0, |marker| marker.watermark.sequence);
        let now = Utc::now();
        let mut sequences = self
            .storage
            .list(METASTORE_LEDGER_SEQUENCE_PREFIX)
            .await
            .map_err(CatalogError::from)?
            .into_iter()
            .filter_map(|path| reserved_sequence_from_path(path.as_str()))
            .filter(|sequence| *sequence > start)
            .collect::<BTreeSet<_>>();
        if let Some(pending) = pending
            .as_ref()
            .filter(|pending| pending.watermark.sequence > start)
        {
            sequences.insert(pending.watermark.sequence);
        }
        if owned {
            sequences.insert(start.saturating_add(1));
        }
        let mut slots = Vec::with_capacity(sequences.len());
        for sequence in sequences {
            if owned {
                if let Some(slot) = self.inspect_owned_slot(sequence, pending.as_ref()).await? {
                    slots.push(slot);
                }
            } else {
                slots.push(self.inspect_slot(sequence, pending.as_ref(), now).await?);
            }
        }
        Ok(MetastoreLedgerHead {
            status: head_status(&slots),
            activation,
            watermark: latest.map(|marker| marker.watermark),
            pending: pending.map(|pending| MetastoreLedgerPending {
                idle_seconds: idle_since(now, pending.last_modified).map(|idle| idle.num_seconds()),
                event_id: pending.watermark.event_id,
                sequence: pending.watermark.sequence,
            }),
            pending_abandon_after_seconds: self.abandon.pending.as_secs(),
            reserved_abandon_after_seconds: self.abandon.reserved.as_secs(),
            slots,
        })
    }

    /// Settles every reserved slot above the latest watermark that this
    /// ledger's abandonment bounds allow, with no span cap, and reports the
    /// head before and after.
    ///
    /// With the default bounds this takes only the steps the next read or
    /// write would take. A ledger built with
    /// [`MetastoreLedger::with_abandon_after`] can fence a legacy append sooner.
    /// In an active scope this method can adopt intended bytes, but an
    /// unresolved reservation needs the audited offline [`Self::repair_slots`].
    ///
    /// # Errors
    ///
    /// Returns an error if a read or write fails or the latest watermark
    /// conflicts with the settled ledger.
    pub async fn repair_head(&self) -> Result<MetastoreLedgerRepair> {
        self.require_publication().await?;
        let before = self.inspect_head().await?;
        let start = before
            .watermark
            .as_ref()
            .map_or(0, |watermark| watermark.sequence);
        let target = before.slots.last().map_or(start, |slot| slot.sequence);
        let owned = before
            .activation
            .as_ref()
            .is_some_and(LedgerProtocolActivationV1::is_active);
        let actions = if target > start {
            let walk = Walk {
                trigger: Trigger::Operator,
                own_sequence: None,
                capped: false,
                protocol: if owned {
                    Protocol::OWNED_WRITER
                } else {
                    Protocol::Legacy
                },
            };
            let settlement = self.settle(target, walk).await?;
            if let Some(blocked) = settlement.blocked.as_ref() {
                self.log_blocked("repair", blocked);
            }
            settlement.actions
        } else {
            Vec::new()
        };
        let after = self.inspect_head().await?;
        Ok(MetastoreLedgerRepair {
            before,
            actions,
            after,
        })
    }

    /// Settles the head up to `target` from freshly read markers.
    pub(super) async fn settle(&self, target: u64, walk: Walk) -> Result<Settlement> {
        let pending = self
            .read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)
            .await?;
        let latest = self.read_latest_watermark_marker().await?;
        self.settle_head(latest, pending, target, walk).await
    }

    /// Settles the head up to `target` from markers the caller just read.
    pub(super) async fn settle_head(
        &self,
        latest: Option<LatestWatermarkMarker>,
        pending: Option<LatestWatermarkMarker>,
        target: u64,
        walk: Walk,
    ) -> Result<Settlement> {
        let start = latest
            .as_ref()
            .map_or(0, |marker| marker.watermark.sequence);
        if matches!(walk.protocol, Protocol::Owned { .. }) {
            crate::authz::formats::load_format_gate(
                &self.storage,
                crate::authz::formats::FormatAccess::Write,
            )
            .await?;
        }
        let capped = walk.capped && latest.is_some();
        let mut settled = latest.map(|marker| marker.watermark);
        let mut actions = Vec::new();
        let blocked = if capped && target.saturating_sub(start) > MAX_AUTOMATIC_SETTLE_SLOTS {
            Some(BlockedSlot {
                sequence: start.saturating_add(1),
                reason: MetastoreLedgerBlockReason::SettleSpanExceeded,
                idle_seconds: None,
            })
        } else {
            self.walk_slots(
                start,
                target,
                pending.as_ref(),
                walk,
                &mut settled,
                &mut actions,
            )
            .await?
        };
        let watermark = match settled {
            Some(prefix) if prefix.sequence > start => {
                Some(self.persist_settled_watermark(prefix, walk.trigger).await?)
            }
            settled => settled,
        };
        Ok(Settlement {
            watermark,
            blocked,
            actions,
        })
    }

    /// Settles slots `start + 1..=target` in order, moving `settled` to each
    /// decided slot, and returns the slot that stopped the walk.
    async fn walk_slots(
        &self,
        start: u64,
        target: u64,
        pending: Option<&LatestWatermarkMarker>,
        walk: Walk,
        settled: &mut Option<MetastoreLedgerWatermark>,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<Option<BlockedSlot>> {
        for sequence in start.saturating_add(1)..=target {
            match self.settle_slot(sequence, pending, walk, actions).await? {
                SlotStep::Gap => {}
                SlotStep::Settled(event_id) => {
                    *settled = Some(MetastoreLedgerWatermark { event_id, sequence });
                }
                SlotStep::Blocked(slot) => return Ok(Some(slot)),
            }
        }
        Ok(None)
    }

    async fn settle_slot(
        &self,
        sequence: u64,
        pending: Option<&LatestWatermarkMarker>,
        walk: Walk,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<SlotStep> {
        if let Protocol::Owned { adopt_now } = walk.protocol {
            return Box::pin(self.settle_owned_slot(sequence, pending, walk, adopt_now, actions))
                .await;
        }
        let pending_here = pending.filter(|pending| pending.watermark.sequence == sequence);
        let reservation = self.read_reservation(sequence).await?;
        let (owner, restored) = if let Some(owner) = reservation {
            (owner, false)
        } else {
            let Some(pending_here) = pending_here else {
                return Ok(SlotStep::Gap);
            };
            let event_id = &pending_here.watermark.event_id;
            match self.restore_reservation(sequence, event_id).await? {
                Reservation::Held(owner) => (owner, false),
                Reservation::Restored => {
                    self.record_action(
                        walk.trigger,
                        MetastoreLedgerRepairKind::ReservationRestored,
                        sequence,
                        event_id,
                        actions,
                    );
                    (event_id.clone(), true)
                }
            }
        };
        match self.read_slot_event(&owner, sequence).await? {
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
            SlotEvent::Aborted => Ok(SlotStep::Settled(owner)),
            SlotEvent::Mismatch => Ok(SlotStep::Blocked(BlockedSlot {
                sequence,
                reason: MetastoreLedgerBlockReason::SlotMismatch,
                idle_seconds: None,
            })),
            SlotEvent::Absent => {
                let covered = pending_here.filter(|pending| pending.watermark.event_id == owner);
                self.settle_absent_slot(sequence, owner, restored, covered, walk, actions)
                    .await
            }
        }
    }

    async fn settle_absent_slot(
        &self,
        sequence: u64,
        owner: String,
        restored: bool,
        covered: Option<&LatestWatermarkMarker>,
        walk: Walk,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<SlotStep> {
        if let Some(blocked) = self
            .absent_slot_block(sequence, restored, covered, Utc::now())
            .await?
        {
            return Ok(SlotStep::Blocked(blocked));
        }
        // Cover the slot with the pending watermark before writing into it,
        // so a crash from here on leaves a head that readers settle.
        self.update_watermark_marker_allowing_stale_pending_replacement(
            METASTORE_LEDGER_PENDING_WATERMARK,
            MetastoreLedgerWatermark {
                event_id: owner.clone(),
                sequence,
            },
        )
        .await?;
        match self.fence_slot(&owner, sequence).await? {
            Fence::Fenced => {
                self.record_action(
                    walk.trigger,
                    MetastoreLedgerRepairKind::Aborted,
                    sequence,
                    &owner,
                    actions,
                );
                Ok(SlotStep::Settled(owner))
            }
            Fence::Occupied(bytes) => match classify_slot_object(&bytes, &owner, sequence) {
                SlotEvent::Committed => {
                    self.record_action(
                        walk.trigger,
                        MetastoreLedgerRepairKind::RolledForward,
                        sequence,
                        &owner,
                        actions,
                    );
                    Ok(SlotStep::Settled(owner))
                }
                SlotEvent::Aborted => Ok(SlotStep::Settled(owner)),
                SlotEvent::Absent | SlotEvent::Mismatch => Ok(SlotStep::Blocked(BlockedSlot {
                    sequence,
                    reason: MetastoreLedgerBlockReason::SlotMismatch,
                    idle_seconds: None,
                })),
            },
        }
    }

    /// The block on a slot whose event is absent, while it is inside its
    /// abandonment bound or its age is unknown; `None` once it is abandoned.
    pub(super) async fn absent_slot_block(
        &self,
        sequence: u64,
        restored: bool,
        covered: Option<&LatestWatermarkMarker>,
        now: DateTime<Utc>,
    ) -> Result<Option<BlockedSlot>> {
        let bound = if covered.is_some() {
            self.abandon.pending
        } else {
            self.abandon.reserved
        };
        let idle = if bound.is_zero() {
            None
        } else {
            self.slot_idle(sequence, restored, covered, now).await?
        };
        let reason = match absent_age(bound, idle) {
            AbsentAge::Abandoned => return Ok(None),
            AbsentAge::InFlight => MetastoreLedgerBlockReason::InFlight,
            AbsentAge::Unknown => MetastoreLedgerBlockReason::AgeUnknown,
        };
        Ok(Some(BlockedSlot {
            sequence,
            reason,
            idle_seconds: idle.map(|idle| idle.num_seconds()),
        }))
    }

    /// Fences this writer's own slot after a storage error hid the outcome of
    /// its writes. Only a byte-identical occupant is the writer's own commit.
    pub(super) async fn abort_own_append(
        &self,
        event: &MetastoreEvent,
        candidate: &Bytes,
    ) -> Result<OwnSlot> {
        self.update_pending_watermark(event).await?;
        match self.fence_slot(&event.event_id, event.sequence).await? {
            Fence::Fenced => {
                metrics::record_metastore_ledger_repair(
                    MetastoreLedgerRepairKind::Aborted.as_str(),
                    Trigger::Writer.as_str(),
                );
                tracing::warn!(
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    event_id = %event.event_id,
                    sequence = event.sequence,
                    "metastore append failed before its event landed; its slot is aborted"
                );
                let walk = Walk {
                    trigger: Trigger::Writer,
                    own_sequence: None,
                    capped: false,
                    protocol: Protocol::Legacy,
                };
                if let Err(error) = self.settle(event.sequence, walk).await {
                    tracing::warn!(
                        internal_error = %error,
                        sequence = event.sequence,
                        "metastore ledger could not settle past an aborted append"
                    );
                }
                Ok(OwnSlot::Fenced)
            }
            Fence::Occupied(existing) if existing == *candidate => Ok(OwnSlot::Landed),
            Fence::Occupied(existing) => {
                Ok(OwnSlot::Rejected(occupied_slot_rejection(event, &existing)))
            }
        }
    }

    /// Best-effort settlement of the slot that took a writer's sequence, so
    /// an abandoned reservation stops rejecting writers once it is past its
    /// bound.
    pub(super) async fn settle_taken_sequence(&self, sequence: u64) {
        let walk = Walk {
            trigger: Trigger::Writer,
            own_sequence: None,
            capped: true,
            protocol: Protocol::Legacy,
        };
        match self.settle(sequence, walk).await {
            Ok(settlement) => {
                if let Some(blocked) = settlement.blocked.as_ref() {
                    self.log_blocked("append", blocked);
                }
            }
            Err(error) => tracing::warn!(
                internal_error = %error,
                tenant = self.storage.tenant_id(),
                workspace = self.storage.workspace_id(),
                sequence,
                "metastore ledger could not settle a taken sequence"
            ),
        }
    }

    pub(super) fn log_blocked(&self, operation: &'static str, blocked: &BlockedSlot) {
        let reason = blocked.reason.as_str();
        if blocked.reason == MetastoreLedgerBlockReason::InFlight {
            tracing::debug!(
                operation,
                reason,
                tenant = self.storage.tenant_id(),
                workspace = self.storage.workspace_id(),
                authority = %self.storage.scope().prefix(),
                sequence = blocked.sequence,
                idle_seconds = blocked.idle_seconds,
                "metastore ledger head is waiting for an in-flight append"
            );
        } else {
            tracing::warn!(
                operation,
                reason,
                tenant = self.storage.tenant_id(),
                workspace = self.storage.workspace_id(),
                authority = %self.storage.scope().prefix(),
                sequence = blocked.sequence,
                idle_seconds = blocked.idle_seconds,
                "metastore ledger head is blocked"
            );
        }
    }

    /// Persists a settled prefix as the latest watermark.
    ///
    /// Writers and operators fail on any write error. A reader serves its
    /// settled prefix when storage refuses the write: every slot up to it
    /// holds its one object and keeps its reservation, so any later walk
    /// computes the same prefix. A reader that loses the compare-and-swap
    /// serves the marker it lost to only when that marker covers the prefix,
    /// and otherwise fails closed. The check for an indexed root comes first and
    /// apart from the write, because no caller may ignore its failure.
    async fn persist_settled_watermark(
        &self,
        settled: MetastoreLedgerWatermark,
        trigger: Trigger,
    ) -> Result<MetastoreLedgerWatermark> {
        self.require_publication().await?;
        let error = match self
            .update_watermark_marker_inner(
                METASTORE_LEDGER_LATEST_WATERMARK,
                settled.clone(),
                false,
            )
            .await
        {
            Ok(()) => return Ok(settled),
            Err(error) if trigger != Trigger::Reader => return Err(error),
            Err(error) => error,
        };
        match error {
            CatalogError::Storage { message } => {
                tracing::warn!(
                    internal_error = %message,
                    tenant = self.storage.tenant_id(),
                    workspace = self.storage.workspace_id(),
                    sequence = settled.sequence,
                    "metastore reader could not persist the settled watermark"
                );
                Ok(settled)
            }
            CatalogError::PreconditionFailed { .. } | CatalogError::CasFailed { .. } => {
                let current = self.read_latest_watermark_marker().await?;
                match current {
                    Some(current)
                        if current.watermark.sequence > settled.sequence
                            || current.watermark == settled =>
                    {
                        Ok(current.watermark)
                    }
                    current => {
                        tracing::error!(
                            settled_event_id = %settled.event_id,
                            settled_sequence = settled.sequence,
                            current_event_id = current
                                .as_ref()
                                .map(|current| current.watermark.event_id.as_str()),
                            current_sequence = current
                                .as_ref()
                                .map(|current| current.watermark.sequence),
                            "metastore latest watermark conflicts with the settled ledger"
                        );
                        Err(CatalogError::InvariantViolation {
                            message: "metastore_latest_watermark_conflict".to_string(),
                        })
                    }
                }
            }
            error => Err(error),
        }
    }

    pub(super) fn record_action(
        &self,
        trigger: Trigger,
        action: MetastoreLedgerRepairKind,
        sequence: u64,
        event_id: &str,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) {
        metrics::record_metastore_ledger_repair(action.as_str(), trigger.as_str());
        if action == MetastoreLedgerRepairKind::RolledForward {
            tracing::debug!(
                trigger = trigger.as_str(),
                tenant = self.storage.tenant_id(),
                workspace = self.storage.workspace_id(),
                event_id,
                sequence,
                "metastore ledger rolled a landed event into the latest watermark"
            );
        } else {
            tracing::warn!(
                trigger = trigger.as_str(),
                action = action.as_str(),
                tenant = self.storage.tenant_id(),
                workspace = self.storage.workspace_id(),
                event_id,
                sequence,
                "metastore ledger settled an abandoned append"
            );
        }
        actions.push(MetastoreLedgerRepairAction {
            action,
            sequence,
            event_id: event_id.to_string(),
        });
    }

    async fn inspect_slot(
        &self,
        sequence: u64,
        pending: Option<&LatestWatermarkMarker>,
        now: DateTime<Utc>,
    ) -> Result<MetastoreLedgerSlot> {
        let pending_here = pending.filter(|pending| pending.watermark.sequence == sequence);
        let Some(owner) = self.read_reservation(sequence).await? else {
            return Ok(MetastoreLedgerSlot {
                sequence,
                event_id: pending_here
                    .map(|pending| pending.watermark.event_id.clone())
                    .unwrap_or_default(),
                state: MetastoreLedgerSlotState::ReservationMissing,
                idle_seconds: pending_here
                    .and_then(|pending| idle_since(now, pending.last_modified))
                    .map(|idle| idle.num_seconds()),
            });
        };
        let mut idle_seconds = None;
        let state = match self.read_slot_event(&owner, sequence).await? {
            SlotEvent::Committed => MetastoreLedgerSlotState::Committed,
            SlotEvent::Aborted => MetastoreLedgerSlotState::Aborted,
            SlotEvent::Mismatch => MetastoreLedgerSlotState::Mismatch,
            SlotEvent::Absent => {
                let covered = pending_here.filter(|pending| pending.watermark.event_id == owner);
                let bound = if covered.is_some() {
                    self.abandon.pending
                } else {
                    self.abandon.reserved
                };
                let idle = self.slot_idle(sequence, false, covered, now).await?;
                idle_seconds = idle.map(|idle| idle.num_seconds());
                match absent_age(bound, idle) {
                    AbsentAge::InFlight => MetastoreLedgerSlotState::InFlight,
                    AbsentAge::Abandoned => MetastoreLedgerSlotState::Abandoned,
                    AbsentAge::Unknown => MetastoreLedgerSlotState::AgeUnknown,
                }
            }
        };
        Ok(MetastoreLedgerSlot {
            sequence,
            event_id: owner,
            state,
            idle_seconds,
        })
    }

    /// Time since the slot's reservation or covering pending watermark last
    /// changed. A reservation this settlement restored carries no age of its
    /// own.
    pub(super) async fn slot_idle(
        &self,
        sequence: u64,
        restored: bool,
        covered: Option<&LatestWatermarkMarker>,
        now: DateTime<Utc>,
    ) -> Result<Option<TimeDelta>> {
        let reserved_at = if restored {
            None
        } else {
            self.storage
                .head_raw(&sequence_path(sequence))
                .await
                .map_err(CatalogError::from)?
                .and_then(|meta| meta.last_modified)
        };
        let pending_at = covered.and_then(|pending| pending.last_modified);
        Ok(idle_since(now, reserved_at.max(pending_at)))
    }

    pub(super) async fn read_reservation(&self, sequence: u64) -> Result<Option<String>> {
        let bytes = match self.evidence_bytes(&sequence_path(sequence), 128).await {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(error) => return Err(CatalogError::from(error)),
        };
        String::from_utf8(bytes.to_vec())
            .map(Some)
            .map_err(|err| CatalogError::Serialization {
                message: format!(
                    "failed to deserialize metastore sequence marker {sequence}: {err}"
                ),
            })
    }

    pub(super) async fn restore_reservation(
        &self,
        sequence: u64,
        event_id: &str,
    ) -> Result<Reservation> {
        self.require_publication().await?;
        match self
            .storage
            .put_raw(
                &sequence_path(sequence),
                Bytes::copy_from_slice(event_id.as_bytes()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .map_err(CatalogError::from)?
        {
            WriteResult::Success { .. } => Ok(Reservation::Restored),
            WriteResult::PreconditionFailed { .. } => self
                .read_reservation(sequence)
                .await?
                .map(Reservation::Held)
                .ok_or_else(|| CatalogError::CasFailed {
                    message: "metastore sequence reservation changed while settling".to_string(),
                }),
        }
    }

    pub(super) async fn read_slot_event(&self, owner: &str, sequence: u64) -> Result<SlotEvent> {
        match self.storage.get_raw(&event_path(owner)).await {
            Ok(bytes) => Ok(classify_slot_object(&bytes, owner, sequence)),
            Err(Error::NotFound(_)) => Ok(SlotEvent::Absent),
            Err(error) => Err(CatalogError::from(error)),
        }
    }

    /// Writes an `AppendAborted` no-op create-if-absent at the event key of
    /// the append that reserved the slot, or returns the key's occupant.
    async fn fence_slot(&self, event_id: &str, sequence: u64) -> Result<Fence> {
        self.require_publication().await?;
        // A reader or failed writer may have selected legacy settlement before the drain.
        if super::protocol::active_ledger_protocol(&self.storage)
            .await?
            .is_some()
        {
            return Err(CatalogError::CasFailed {
                message: "ledger protocol changed during legacy settlement".into(),
            });
        }
        let abort =
            serde_json::to_vec_pretty(&self.abort_event(event_id, sequence)).map_err(|err| {
                CatalogError::Serialization {
                    message: format!("failed to serialize metastore abort event: {err}"),
                }
            })?;
        let path = event_path(event_id);
        match self
            .storage
            .put_raw(&path, Bytes::from(abort), WritePrecondition::DoesNotExist)
            .await
            .map_err(CatalogError::from)?
        {
            WriteResult::Success { .. } => Ok(Fence::Fenced),
            WriteResult::PreconditionFailed { .. } => match self.storage.get_raw(&path).await {
                Ok(bytes) => Ok(Fence::Occupied(bytes)),
                Err(Error::NotFound(_)) => Err(CatalogError::CasFailed {
                    message: "metastore event slot changed while settling".to_string(),
                }),
                Err(error) => Err(CatalogError::from(error)),
            },
        }
    }

    /// The no-op that occupies an abandoned slot, scoped to the storage root
    /// so it passes the ledger's durable scope check for either root kind.
    pub(super) fn abort_event(&self, event_id: &str, sequence: u64) -> MetastoreEvent {
        let (workspace_id, metastore_id) = match self.storage.scope().root() {
            AuthorityRoot::Workspace { workspace_id } => {
                (workspace_id.clone(), workspace_id.clone())
            }
            AuthorityRoot::Metastore { metastore_id } => (
                self.storage.workspace_id().to_string(),
                metastore_id.clone(),
            ),
            _ => (
                self.storage.workspace_id().to_string(),
                self.storage.workspace_id().to_string(),
            ),
        };
        MetastoreEvent {
            scope: Some(MetastoreEventScope {
                tenant_id: self.storage.tenant_id().to_string(),
                workspace_id,
                metastore_id,
            }),
            event_id: event_id.to_string(),
            sequence,
            mutation: MetastoreMutation::AppendAborted,
        }
    }
}
