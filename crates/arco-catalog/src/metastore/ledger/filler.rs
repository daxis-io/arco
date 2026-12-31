//! Offline filler repair under the slot-ownership protocol (ADR-045
//! section 5.2).
//!
//! A slot whose reservation has neither a matching intent nor an event stops
//! every in-band path with
//! [`LEDGER_RESERVATION_UNRESOLVED`](super::slots::LEDGER_RESERVATION_UNRESOLVED).
//! Only offline repair in an active scope can claim a filler for the slot.
//! After the audit attempt, repair competes for the
//! same create-only intent key as an owned append. The winning intent fixes
//! the bytes that either actor or settlement may publish create-if-absent
//! under the existing reservation's event ID.
//!
//! **Filler encoding.**
//!
//! - **Before the format-capability marker** a filler must be
//!   backward-readable and replay-neutral for old readers. It copies the JSON
//!   of an earlier event in the same ledger, verbatim apart from its event ID
//!   and sequence, whose record replayed state still holds exactly as that
//!   event wrote it. An old binary already decodes that event, and replaying
//!   the copy changes no governance record or name index; like every event,
//!   it only moves the ledger bookkeeping (the replay watermark and the event
//!   scope index). Events that record storage credentials are used only when
//!   no other record qualifies. Newer events are preferred.
//! - **When no such event exists**, for example at the first slot of an
//!   empty ledger, no compatible filler can be built: the slot is
//!   **orphaned** and the scope stays fail-closed until the offline
//!   recovery-only transition of ADR-045 section 5.5.
//! - **After the marker** the filler is the dedicated `append_aborted` no-op,
//!   written only with a [`NewFormatPermit`](crate::authz::formats::NewFormatPermit)
//!   for the scope.

use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DurableAuditSink,
};
use bytes::Bytes;
use serde::Serialize;

use crate::authz::formats::{FormatAccess, load_format_gate, new_format_permit};
use crate::error::{CatalogError, Result};
use crate::metastore::events::{MetastoreEvent, MetastoreMutation};
use crate::metastore::replay::{MetastoreState, replay_events};
use crate::metastore::slot_intent::MetastoreSlotIntentV1;

use super::head::{
    MetastoreLedgerBlockReason, MetastoreLedgerHead, MetastoreLedgerRepairAction,
    MetastoreLedgerRepairKind, Trigger,
};
use super::protocol::require_ledger_protocol;
use super::slots::{ExactPut, ledger_reservation_unresolved};
use super::{
    MAX_AUTOMATIC_SETTLE_SLOTS, METASTORE_LEDGER_PENDING_WATERMARK, MetastoreLedger,
    MetastoreLedgerWatermark, event_path,
};

/// How an offline slot repair ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MetastoreLedgerSlotRepairOutcome {
    /// Slot `head + 1` is free: every slot up to the head is decided.
    Resolved,
    /// An unresolved slot that no compatible filler can repair. The scope
    /// stays fail-closed; the only way forward is the offline recovery-only
    /// transition owned by P3b bootstrap. P3a reports the orphan and stops.
    Orphaned {
        /// The slot.
        sequence: u64,
        /// The event ID its reservation names.
        event_id: String,
    },
    /// Recovery stopped at a slot for a reason a filler does not address.
    Blocked {
        /// The slot.
        sequence: u64,
        /// Why recovery stopped.
        reason: MetastoreLedgerBlockReason,
    },
}

/// Result of an offline slot repair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetastoreLedgerSlotRepair {
    /// Head before the repair.
    pub before: MetastoreLedgerHead,
    /// Steps the repair took.
    pub actions: Vec<MetastoreLedgerRepairAction>,
    /// How it ended.
    pub outcome: MetastoreLedgerSlotRepairOutcome,
    /// Head after the repair.
    pub after: MetastoreLedgerHead,
}

/// What filling one unresolved slot did.
enum Fill {
    /// The filler occupies the slot.
    Filled,
    /// The slot changed under the repair; recovery decides it again.
    Changed,
    /// No compatible filler exists for the slot.
    Orphaned(String),
}

impl MetastoreLedger {
    /// Repairs the ledger head offline under the slot-ownership protocol:
    /// recovers slot `head + 1` as every governance write does, and occupies
    /// each unresolved slot with a filler, until slot `head + 1` is free or
    /// a slot cannot be repaired.
    ///
    /// The offline `metastore-ledger-repair` command supplies a self-declared
    /// operator label. Scoped storage credentials authorize the operation.
    /// A durable class A attempt in this scope must succeed before any repair
    /// write. A filler prevents a paused writer from publishing different bytes.
    ///
    /// # Errors
    ///
    /// Returns [`super::protocol::LEDGER_PROTOCOL_NOT_ACTIVE`] in a scope
    /// without an active protocol-activation record, the format gate's
    /// refusal, and a storage or integrity error. A slot that HEAD of an
    /// indexed root covers is never filled: that is an integrity error.
    pub async fn repair_slots(&self, operator: &str) -> Result<MetastoreLedgerSlotRepair> {
        if operator.trim().is_empty() {
            return Err(CatalogError::Validation {
                message: "an operator identity is required".into(),
            });
        }
        self.require_publication().await?;
        if matches!(
            crate::authz::formats::load_format_marker(&self.storage).await?,
            Some(marker) if matches!(marker.mode, crate::authz::formats::MarkerMode::Recovery { .. })
        ) && self.orphan_recovery_pending().await?
        {
            return Err(ledger_reservation_unresolved());
        }
        let before = self.inspect_head().await?;
        let attempt = DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(self.storage.scope()),
                request_id: ulid::Ulid::new().to_string(),
                principal: operator.into(),
                securable: "metastore".into(),
                privilege: "MANAGE".into(),
                reason: "offline_ledger_repair".into(),
                allow_via: None,
                watermark: before
                    .watermark
                    .as_ref()
                    .map_or_else(|| "empty".into(), |w| w.event_id.clone()),
                identity_cut: None,
                operation: "metastore-ledger-repair".into(),
            },
        );
        let sink = DurableAuditSink::new(self.storage.backend().clone());
        sink.submit(DecisionAuditClass::A, &attempt).await?;
        let report = self.repair_after_attempt(before).await;
        let outcome = match &report {
            Ok(report) if report.outcome == MetastoreLedgerSlotRepairOutcome::Resolved => {
                Some(DecisionAuditOutcome::Committed)
            }
            Ok(_) => Some(DecisionAuditOutcome::Conflict),
            Err(CatalogError::RequestFailed { message, .. })
                if message == super::protocol::LEDGER_PROTOCOL_NOT_ACTIVE =>
            {
                Some(DecisionAuditOutcome::Failed)
            }
            // A storage error may hide a partial repair. Leave the attempt unknown.
            Err(_) => None,
        };
        if let Some(outcome) = outcome
            && let Err(error) = sink.record_outcome(&attempt, outcome).await
        {
            use std::io::Write as _;
            let _ = writeln!(
                std::io::stderr().lock(),
                "repair audit outcome for {}: {error}",
                attempt.id()
            );
        }
        report
    }

    async fn repair_after_attempt(
        &self,
        before: MetastoreLedgerHead,
    ) -> Result<MetastoreLedgerSlotRepair> {
        require_ledger_protocol(&self.storage).await?;
        let mut actions = Vec::new();
        let mut outcome = None;
        for _ in 0..=MAX_AUTOMATIC_SETTLE_SLOTS {
            let recovery = self
                .recover_owned_head(Trigger::Operator, &mut actions)
                .await?;
            let Some(blocked) = recovery.blocked else {
                outcome = Some(MetastoreLedgerSlotRepairOutcome::Resolved);
                break;
            };
            if blocked.reason != MetastoreLedgerBlockReason::ReservationUnresolved {
                self.log_blocked("repair", &blocked);
                outcome = Some(MetastoreLedgerSlotRepairOutcome::Blocked {
                    sequence: blocked.sequence,
                    reason: blocked.reason,
                });
                break;
            }
            match self.fill_slot(blocked.sequence, &mut actions).await? {
                Fill::Filled | Fill::Changed => {}
                Fill::Orphaned(event_id) => {
                    tracing::error!(
                        tenant = self.storage.tenant_id(),
                        workspace = self.storage.workspace_id(),
                        authority = %self.storage.scope().prefix(),
                        sequence = blocked.sequence,
                        "metastore ledger slot is orphaned: no compatible filler exists"
                    );
                    outcome = Some(MetastoreLedgerSlotRepairOutcome::Orphaned {
                        sequence: blocked.sequence,
                        event_id,
                    });
                    break;
                }
            }
        }
        let outcome = outcome.ok_or_else(|| CatalogError::CasFailed {
            message: "metastore ledger slot repair did not converge".into(),
        })?;
        let after = self.inspect_head().await?;
        Ok(MetastoreLedgerSlotRepair {
            before,
            actions,
            outcome,
            after,
        })
    }

    /// Occupies unresolved slot `sequence` with a filler under its reserved
    /// event ID, after the pending watermark covers it. Refuses a slot that HEAD
    /// of an indexed root covers.
    ///
    /// This is not a lock. A publisher that proved the lost entry earlier can move
    /// HEAD over the slot meanwhile, so HEAD is read again after the filler. That
    /// detects the overlap and does not undo it: the operator must keep every
    /// writer and publisher of the metastore stopped.
    async fn fill_slot(
        &self,
        sequence: u64,
        actions: &mut Vec<MetastoreLedgerRepairAction>,
    ) -> Result<Fill> {
        let Some(owner) = self.read_reservation(sequence).await? else {
            return Ok(Fill::Changed);
        };
        if self.covered_by_head(sequence).await? {
            return Err(CatalogError::InvariantViolation {
                message: format!(
                    "ledger slot {sequence} (event {owner}) lost its intent and its event, but \
                     HEAD covers it; nothing was written to the slot. Stop and restore the \
                     original objects"
                ),
            });
        }
        let gate = load_format_gate(&self.storage, FormatAccess::Write).await?;
        let intent = if let Some(permit) = new_format_permit(&gate, self.storage.scope()) {
            permit.require_covers(self.storage.scope())?;
            let filler = self.abort_event(&owner, sequence);
            let json = serde_json::to_string_pretty(&filler).map_err(|err| {
                CatalogError::Serialization {
                    message: format!("failed to serialize metastore filler: {err}"),
                }
            })?;
            Some(MetastoreSlotIntentV1::new(
                self.storage.scope(),
                &filler,
                json,
            )?)
        } else {
            self.compatible_filler(&owner, sequence).await?
        };
        let path = event_path(&owner);
        if self.read_own_event_key(&path).await?.is_some() {
            return Ok(Fill::Changed);
        }
        let Some(intent) = intent else {
            return if matches!(self.read_intent(sequence).await?, Ok(None)) {
                Ok(Fill::Orphaned(owner))
            } else {
                Ok(Fill::Changed)
            };
        };
        // A competing owned writer must claim these same bytes or lose.
        if !self.write_intent(&intent).await? {
            return Ok(Fill::Changed);
        }
        self.update_watermark_marker_allowing_stale_pending_replacement(
            METASTORE_LEDGER_PENDING_WATERMARK,
            MetastoreLedgerWatermark {
                event_id: owner.clone(),
                sequence,
            },
        )
        .await?;
        let filler = Bytes::from(intent.event_json);
        let written = self.put_exact(&path, &filler).await;
        // A lost reply hides that this write landed: the slot then holds its bytes.
        let landed = match &written {
            Ok(ExactPut::Created) => true,
            Ok(ExactPut::Occupied(occupant)) => *occupant == filler,
            Err(_) => false,
        };
        let overtaken = match self.covered_by_head(sequence).await {
            Ok(false) => None,
            Ok(true) => Some("HEAD now covers it".to_owned()),
            Err(error) => Some(format!("HEAD could not be checked again: {error}")),
        };
        if let Some(reason) = overtaken {
            let certainty = if landed { "was" } else { "may have been" };
            return Err(CatalogError::InvariantViolation {
                message: format!(
                    "a filler {certainty} written to ledger slot {sequence} (event {owner}), and \
                     {reason}. It may stand in for a published entry. Stop, do not repair \
                     again, and restore the original intent and event of the slot"
                ),
            });
        }
        written?;
        if !landed {
            // Re-read the occupant against the intent before settling it.
            return Ok(Fill::Changed);
        }
        self.record_action(
            Trigger::Operator,
            MetastoreLedgerRepairKind::Filled,
            sequence,
            &owner,
            actions,
        );
        Ok(Fill::Filled)
    }

    /// The pre-marker filler for slot `sequence` reserved by `owner`, or
    /// `None` when no earlier event re-asserts a record that replayed state
    /// still holds exactly.
    pub(super) async fn compatible_filler(
        &self,
        owner: &str,
        sequence: u64,
    ) -> Result<Option<MetastoreSlotIntentV1>> {
        let mut predecessors = Vec::new();
        // An omitted LIST entry could hide a later revoke or rename.
        for slot in 1..sequence {
            if let Some(id) = self.read_reservation(slot).await? {
                let raw = self.storage.get_raw(&event_path(&id)).await?;
                let event: MetastoreEvent =
                    serde_json::from_slice(&raw).map_err(|err| CatalogError::Serialization {
                        message: format!("invalid predecessor at slot {slot}: {err}"),
                    })?;
                if event.sequence != slot
                    || event.event_id != id
                    || self.validate_event_scope(&event).is_err()
                {
                    return Err(CatalogError::InvariantViolation {
                        message: format!("mismatched predecessor at slot {slot}"),
                    });
                }
                if !matches!(
                    self.read_intent(slot).await?,
                    Ok(found) if found.as_ref().is_none_or(|intent| intent.event_json.as_bytes() == raw.as_ref())
                ) {
                    return Err(CatalogError::InvariantViolation {
                        message: format!("predecessor at slot {slot} does not match its intent"),
                    });
                }
                predecessors.push((event, raw));
            }
        }
        let state = replay_events(predecessors.iter().map(|(event, _)| event))?;
        let mut sources = predecessors.iter().rev().collect::<Vec<_>>();
        // A stable sort keeps newest first, and puts storage credential
        // records last.
        sources.sort_by_key(|(event, _)| {
            matches!(
                event.mutation,
                MetastoreMutation::StorageCredentialUpserted(_)
            )
        });
        for (source, bytes) in sources {
            if !reasserts_a_record(&source.mutation) {
                continue;
            }
            if let Some(filler) = self.reassertion(&state, source, bytes, owner, sequence)? {
                return Ok(Some(filler));
            }
        }
        Ok(None)
    }

    /// `source`'s JSON re-addressed to slot `sequence` and event ID `owner`,
    /// if it decodes back to `source`'s scope and mutation and replays as no
    /// change to `state`.
    fn reassertion(
        &self,
        state: &MetastoreState,
        source: &MetastoreEvent,
        bytes: &Bytes,
        owner: &str,
        sequence: u64,
    ) -> Result<Option<MetastoreSlotIntentV1>> {
        let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
            return Ok(None);
        };
        let Some(object) = value.as_object_mut() else {
            return Ok(None);
        };
        object.insert("event_id".into(), owner.into());
        object.insert("sequence".into(), sequence.into());
        let filler_bytes =
            serde_json::to_string_pretty(&value).map_err(|err| CatalogError::Serialization {
                message: format!("failed to serialize metastore filler: {err}"),
            })?;
        let Ok(filler) = serde_json::from_str::<MetastoreEvent>(&filler_bytes) else {
            return Ok(None);
        };
        if filler.event_id != owner
            || filler.sequence != sequence
            || filler.scope != source.scope
            || filler.mutation != source.mutation
            || self.validate_event_scope(&filler).is_err()
        {
            return Ok(None);
        }
        let mut replayed = state.clone();
        replayed.apply_event(&filler);
        if !replay_neutral(state, &replayed) {
            return Ok(None);
        }
        MetastoreSlotIntentV1::new(self.storage.scope(), &filler, filler_bytes).map(Some)
    }
}

/// Whether `mutation` re-asserts a governance record, so a copy of it can
/// fill a slot before the marker.
fn reasserts_a_record(mutation: &MetastoreMutation) -> bool {
    !matches!(
        mutation,
        MetastoreMutation::AppendAborted | MetastoreMutation::PrincipalIdentityBound { .. }
    ) && !is_test_noop(mutation)
}

#[cfg(feature = "test-utils")]
const fn is_test_noop(mutation: &MetastoreMutation) -> bool {
    matches!(mutation, MetastoreMutation::GrantAdmissionAborted { .. })
}

#[cfg(not(feature = "test-utils"))]
const fn is_test_noop(_mutation: &MetastoreMutation) -> bool {
    false
}

/// Whether replaying a filler left every governance record and name index
/// as it was. Only the ledger bookkeeping that every event moves (the replay
/// watermark and the event scope index) may differ.
pub(super) fn replay_neutral(before: &MetastoreState, after: &MetastoreState) -> bool {
    let mut records = after.clone();
    records
        .ledger_watermark
        .clone_from(&before.ledger_watermark);
    records.event_scopes.clone_from(&before.event_scopes);
    &records == before
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::metastore::events::{LifecycleState, PrincipalKind, PrincipalRecord};

    fn principal(id: &str, name: &str, at: i64) -> MetastoreEvent {
        MetastoreEvent::new(
            format!("evt-{id}-{at}"),
            u64::try_from(at).expect("sequence"),
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: id.into(),
                name: name.into(),
                principal_kind: PrincipalKind::User,
                owner: "admin".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: at,
                properties: BTreeMap::new(),
            }),
        )
    }

    /// Re-asserting a record is neutral only while replayed state still
    /// holds it exactly, including the name index.
    #[test]
    fn replay_neutrality_compares_every_record_and_index() {
        let first = principal("p1", "alice", 1);
        let renamed = principal("p2", "alice", 2);
        let state = replay_events([&first, &renamed]).expect("replay");

        let mut obsolete = first;
        obsolete.event_id = "filler".into();
        obsolete.sequence = 3;
        let mut replayed = state.clone();
        replayed.apply_event(&obsolete);
        assert!(
            !replay_neutral(&state, &replayed),
            "p1 no longer owns the name, so re-asserting it is not neutral"
        );

        let mut current = renamed;
        current.event_id = "filler".into();
        current.sequence = 3;
        let mut replayed = state.clone();
        replayed.apply_event(&current);
        assert!(replay_neutral(&state, &replayed));
        assert_ne!(replayed.ledger_watermark, state.ledger_watermark);
    }

    #[test]
    fn no_op_variants_never_fill_a_pre_marker_slot() {
        assert!(!reasserts_a_record(&MetastoreMutation::AppendAborted));
        assert!(reasserts_a_record(&principal("p", "n", 1).mutation));
    }
}
