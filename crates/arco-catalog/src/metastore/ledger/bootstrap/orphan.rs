//! Forward-only exception for a slot that has no backward-readable filler.

use super::super::head::Protocol;
use super::super::{MetastoreLedgerSlotState, slots::ledger_reservation_unresolved};
use arco_core::BoundScope;
use arco_core::audit::{DecisionAuditRecord, DecisionAuditScope};
use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use super::super::protocol::{LedgerProtocolActivationV1, require_ledger_protocol};
use super::super::{MetastoreLedger, MetastoreLedgerWatermark, event_path};
use super::{
    BOOTSTRAP_RECEIPT_PATH, Batch, BatchReceipt, BootstrapRun, BootstrapSpec, ExactPut, Mode,
    Phase, Receipt, Stored, decode, encode, event_json, refusal, valid_label,
};
use crate::authz::formats::MarkerMode;
use crate::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation, RELEASE_1_MARKER_MINIMUMS,
    load_format_marker,
};
use crate::authz::privileges::Privilege;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{MetastoreEvent, MetastoreMutation};
use crate::metastore::publish::load_published_storage_governance;
use crate::metastore::slot_intent::MetastoreSlotIntentV1;

/// One create-once recovery receipt for the exact scope.
pub const ORPHAN_RECOVERY_RECEIPT_PATH: &str = "admin/metastore-bootstrap/orphan-recovery.json";
pub(super) const REASON: &str = "orphaned_slot_recovery";
const MAX_DRAIN_AGE_MS: i64 = 60 * 60 * 1_000;

/// Exact deployment-owned evidence key. The bootstrap role has read access only.
pub const BOOTSTRAP_SCOPE_EVIDENCE_PATH: &str = "admin/metastore-bootstrap-scope.json";

/// Independently managed current scope controls. The deployment authority owns
/// this record and must keep the declared fences in force while it is current.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapScopeEvidence {
    /// Evidence format version.
    pub version: u32,
    /// Identity of this deployment control state.
    pub evidence_id: String,
    /// Exact authority scope controlled by this state.
    pub scope: BoundScope,
    /// Current deployment ID.
    pub deployment_id: String,
    /// Current protocol activation ID.
    pub activation_id: String,
    /// Configured issuer and principal claim.
    pub binding: crate::authz::decision::IdentityBinding,
    /// Whether the scope is fenced from serving.
    pub scope_closed: bool,
    /// Whether privileged APIs and other offline writers are fenced.
    pub privileged_apis_closed: bool,
    /// Independent deployment operator or control-plane identity.
    pub attested_by: String,
    /// Fresh attestation that every writer has drained, required for orphan recovery.
    pub drain_statement: Option<String>,
    /// Time of that drain, in epoch milliseconds.
    pub drained_at_ms: Option<i64>,
}

/// Per-operation forward-only approval, scoped to the independently managed evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrphanRecovery {
    /// Current deployment ID.
    pub deployment_id: String,
    /// Current protocol activation ID.
    pub activation_id: String,
    /// Current scope evidence ID, not a caller assertion of closure.
    pub evidence_id: String,
    /// Explicit approval never to roll back below release 1.
    #[serde(default)]
    pub accept_forward_only: bool,
}

/// Verified recovery exit. The command leaves the scope closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrphanRecoveryReport {
    /// Durable recovery receipt ID.
    pub receipt_id: String,
    /// Sequence of the recovered slot.
    pub recovered_sequence: u64,
    /// Verified terminal ledger watermark.
    pub watermark: MetastoreLedgerWatermark,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Step {
    Marker,
    Filler,
    Bootstrap,
    Binding,
}

impl Step {
    const ALL: [Self; 4] = [Self::Marker, Self::Filler, Self::Bootstrap, Self::Binding];

    fn operation(self) -> &'static str {
        match self {
            Self::Marker => "recovery-marker",
            Self::Filler => "recovery-filler",
            Self::Bootstrap => "recovery-bootstrap",
            Self::Binding => "recovery-binding",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryReceipt {
    version: u32,
    id: String,
    scope: BoundScope,
    activation: LedgerProtocolActivationV1,
    approval: OrphanRecovery,
    evidence: BootstrapScopeEvidence,
    spec: BootstrapSpec,
    operator: String,
    transition_attempt: String,
    attempts: [Option<String>; 4],
    checkpoint: usize,
    committed: bool,
    previous: Option<MetastoreLedgerWatermark>,
    floor: Option<MetastoreLedgerWatermark>,
    marker: FormatCapabilityMarkerV1,
    filler: String,
    bootstrap_id: Option<String>,
    binding: Batch,
}

impl BatchReceipt for RecoveryReceipt {
    fn batch(&self) -> &Batch {
        &self.binding
    }
    fn batch_mut(&mut self) -> &mut Batch {
        &mut self.binding
    }
}

impl MetastoreLedger {
    pub(in super::super) async fn orphan_recovery_pending(&self) -> Result<bool> {
        let receipt = self
            .read_record::<RecoveryReceipt>(ORPHAN_RECOVERY_RECEIPT_PATH)
            .await?;
        if let Some(receipt) = receipt {
            if receipt.record.version != 1 || !receipt.record.scope.is(self.storage.scope()) {
                return Err(refusal("orphan_recovery_receipt_mismatch"));
            }
            return Ok(!receipt.record.committed);
        }
        Ok(
            matches!(load_format_marker(&self.storage).await?, Some(marker) if matches!(marker.mode, MarkerMode::Recovery { .. })),
        )
    }

    pub(in super::super) async fn read_bootstrap_scope_evidence(
        &self,
    ) -> Result<Option<BootstrapScopeEvidence>> {
        let Some(stored) = self
            .read_record::<BootstrapScopeEvidence>(BOOTSTRAP_SCOPE_EVIDENCE_PATH)
            .await?
        else {
            return Ok(None);
        };
        let evidence = stored.record;
        if evidence.version != 1
            || !evidence.scope.is(self.storage.scope())
            || !valid_label(&evidence.evidence_id)
            || !valid_label(&evidence.attested_by)
        {
            return Err(refusal("bootstrap_scope_evidence_invalid"));
        }
        Ok(Some(evidence))
    }

    pub(in super::super) async fn require_bootstrap_scope_evidence(
        &self,
        activation: &LedgerProtocolActivationV1,
        spec: &BootstrapSpec,
    ) -> Result<BootstrapScopeEvidence> {
        let evidence = self
            .read_bootstrap_scope_evidence()
            .await?
            .ok_or_else(|| refusal("bootstrap_scope_evidence_required"))?;
        if evidence.activation_id != activation.activation_id
            || evidence.deployment_id != activation.deployment_id
            || spec.binding.as_ref() != Some(&evidence.binding)
        {
            return Err(refusal("bootstrap_scope_evidence_mismatch"));
        }
        Ok(evidence)
    }

    /// Runs the forward-only orphan exception, or resumes the exact previously approved run.
    ///
    /// # Errors
    /// Refuses missing or stale fences, unhealthy audit, changed inputs or effects, any ordinary
    /// repairable slot, or a scope that fails the recovery exit checks.
    pub async fn recover_orphaned_metastore(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        approval: &OrphanRecovery,
    ) -> Result<OrphanRecoveryReport> {
        self.require_publication().await?;
        let path = ORPHAN_RECOVERY_RECEIPT_PATH;
        // The orphan predicate is initiation-only. A restarted run may already have filled it.
        let existing = self.read_record::<RecoveryReceipt>(path).await?;
        let activation = require_ledger_protocol(&self.storage).await?;
        let evidence = self
            .validate_orphan_approval(approval, &activation, spec)
            .await?;
        self.check_orphan_controls(spec, operator).await?;
        let mut stored = if let Some(stored) = existing {
            self.check_recovery_receipt(
                &stored.record,
                &activation,
                approval,
                &evidence,
                spec,
                operator,
            )?;
            stored
        } else {
            self.prepare_orphan(spec, operator, approval, &activation, evidence)
                .await?
        };
        let transition = self
            .resume_audit(
                &stored.record.transition_attempt,
                &stored.record.id,
                operator,
                REASON,
                "recover-orphaned-slot",
            )
            .await?;
        let transition_audited = self.audit_was_completed(&transition).await?;
        if (transition_audited && stored.record.checkpoint != Step::ALL.len())
            || (stored.record.committed && !transition_audited)
        {
            return Err(CatalogError::AuditUnavailable);
        }
        let filler: MetastoreEvent = decode(stored.record.filler.as_bytes())?;
        self.validate_event_scope(&filler)?;
        self.validate_recovery_marker(&stored.record, &filler)?;
        let mode = Mode::Orphan {
            recovery: stored.record.id.clone(),
        };
        let run = BootstrapRun {
            activation: &activation,
            spec,
            operator,
            mode: &mode,
            bind: false,
            #[cfg(feature = "experimental-indexed-capture")]
            indexed: None,
        };

        self.resume_recovery_steps(&mut stored, &run, &filler)
            .await?;
        let watermark = self
            .verify_recovery_exit(&stored.record, &run, &filler)
            .await?;
        if !stored.record.committed {
            if !transition_audited {
                self.complete_audit(&transition).await?;
            }
            stored.record.committed = true;
            self.save_record(path, &mut stored).await?;
        }
        Ok(OrphanRecoveryReport {
            receipt_id: stored.record.id,
            recovered_sequence: filler.sequence,
            watermark,
        })
    }

    async fn resume_recovery_steps(
        &self,
        stored: &mut Stored<RecoveryReceipt>,
        run: &BootstrapRun<'_>,
        filler: &MetastoreEvent,
    ) -> Result<()> {
        for (index, step) in Step::ALL.into_iter().enumerate() {
            self.require_same_activation(run.activation).await?;
            self.require_same_recovery_evidence(&stored.record, run)
                .await?;
            self.require_recovery_floor(stored.record.floor.as_ref())
                .await?;
            let checkpointed = stored.record.checkpoint > index;
            let attempt = self
                .recovery_step_attempt(stored, index, step, checkpointed)
                .await?;
            if self.audit_was_completed(&attempt).await? {
                self.verify_audited_recovery_step(
                    step,
                    &mut stored.record,
                    run,
                    filler,
                    checkpointed,
                )
                .await?;
                if checkpointed {
                    continue;
                }
            } else {
                if checkpointed {
                    return Err(CatalogError::AuditUnavailable);
                }
                self.require_same_recovery_evidence(&stored.record, run)
                    .await?;
                self.apply_recovery_step(step, stored, run, filler).await?;
                self.complete_audit(&attempt).await?;
            }
            stored.record.floor = self
                .require_recovery_floor(stored.record.floor.as_ref())
                .await?;
            stored.record.checkpoint = index + 1;
            self.save_record(ORPHAN_RECOVERY_RECEIPT_PATH, stored)
                .await?;
        }
        Ok(())
    }

    async fn verify_audited_recovery_step(
        &self,
        step: Step,
        receipt: &mut RecoveryReceipt,
        run: &BootstrapRun<'_>,
        filler: &MetastoreEvent,
        checkpointed: bool,
    ) -> Result<()> {
        match step {
            Step::Marker => self.verify_recovery_marker(&receipt.marker).await,
            Step::Filler => self.verify_filler(filler, &receipt.filler).await,
            Step::Bootstrap => {
                if !checkpointed && receipt.bootstrap_id.is_none() {
                    // The outcome can land before the receipt checkpoints this fixed ID.
                    receipt.bootstrap_id = Some(receipt.id.clone());
                }
                self.verify_recovery_bootstrap(receipt, run).await?;
                if !checkpointed {
                    load_published_storage_governance(&self.storage).await?;
                }
                Ok(())
            }
            Step::Binding => {
                self.verify_batch(receipt.batch(), true).await?;
                if !checkpointed {
                    self.verify_bound_admins(run.spec).await?;
                    load_published_storage_governance(&self.storage).await?;
                }
                Ok(())
            }
        }
    }

    fn check_recovery_receipt(
        &self,
        receipt: &RecoveryReceipt,
        activation: &LedgerProtocolActivationV1,
        approval: &OrphanRecovery,
        evidence: &BootstrapScopeEvidence,
        spec: &BootstrapSpec,
        operator: &str,
    ) -> Result<()> {
        if receipt.version != 1
            || !receipt.scope.is(self.storage.scope())
            || receipt.activation != *activation
            || &receipt.approval != approval
            || receipt.evidence != *evidence
            || &receipt.spec != spec
            || receipt.operator != operator
            || receipt.checkpoint > Step::ALL.len()
            || (receipt.committed && receipt.checkpoint != Step::ALL.len())
        {
            return Err(refusal("orphan_recovery_receipt_mismatch"));
        }
        Ok(())
    }

    async fn recovery_step_attempt(
        &self,
        stored: &mut Stored<RecoveryReceipt>,
        index: usize,
        step: Step,
        checkpointed: bool,
    ) -> Result<DecisionAuditRecord> {
        let current = stored
            .record
            .attempts
            .get_mut(index)
            .ok_or_else(|| refusal("invalid recovery step"))?;
        let operator = &stored.record.operator;
        if let Some(id) = current.as_deref() {
            return self
                .resume_audit(id, &stored.record.id, operator, REASON, step.operation())
                .await;
        }
        if checkpointed {
            return Err(CatalogError::AuditUnavailable);
        }
        let attempt = self
            .start_audit(
                &stored.record.id,
                operator,
                REASON,
                step.operation(),
                stored
                    .record
                    .floor
                    .as_ref()
                    .map(|head| head.event_id.as_str()),
            )
            .await?;
        *current = Some(attempt.id().into());
        self.save_record(ORPHAN_RECOVERY_RECEIPT_PATH, stored)
            .await?;
        Ok(attempt)
    }

    async fn apply_recovery_step(
        &self,
        step: Step,
        stored: &mut Stored<RecoveryReceipt>,
        run: &BootstrapRun<'_>,
        filler: &MetastoreEvent,
    ) -> Result<()> {
        let path = ORPHAN_RECOVERY_RECEIPT_PATH;
        let spec = run.spec;
        match step {
            Step::Marker => {
                self.validate_orphan_slot(&stored.record, filler, false)
                    .await?;
                self.publish_recovery_marker(&stored.record.marker).await?;
            }
            Step::Filler => self.commit_filler(&stored.record, filler).await?,
            Step::Bootstrap => {
                let bootstrap = self.read_record(BOOTSTRAP_RECEIPT_PATH).await?;
                if bootstrap.is_none() {
                    self.require_recovery_head(filler).await?;
                }
                let report = self
                    .run_bootstrap(BOOTSTRAP_RECEIPT_PATH, bootstrap, *run)
                    .await?;
                stored.record.bootstrap_id = Some(report.receipt_id);
                self.verify_recovery_bootstrap(&stored.record, run).await?;
            }
            Step::Binding => {
                if stored.record.binding.events.is_empty() {
                    let bootstrap = self.verify_recovery_bootstrap(&stored.record, run).await?;
                    self.require_recovery_head(&last_event(&bootstrap.batch)?)
                        .await?;
                    let binding = spec
                        .binding
                        .as_ref()
                        .ok_or_else(|| refusal("orphan_identity_configuration_required"))?;
                    let mutations = spec
                        .admins()
                        .map(|id| MetastoreMutation::PrincipalIdentityBound {
                            principal_id: id.into(),
                            binding: binding.clone(),
                        })
                        .collect();
                    let (_, next) = self.bootstrap_view(false).await?;
                    stored.record.binding = self.plan_batch(next, mutations)?;
                    self.save_record(path, stored).await?;
                }
                self.resume_batch(path, stored, run).await?;
                self.publish_bootstrap_projection().await?;
                self.verify_bound_admins(spec).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn require_orphan_batch_authority(
        &self,
        run: &BootstrapRun<'_>,
        path: &str,
    ) -> Result<()> {
        let Mode::Orphan { recovery } = run.mode else {
            return Ok(());
        };
        let stored = self
            .read_record::<RecoveryReceipt>(ORPHAN_RECOVERY_RECEIPT_PATH)
            .await?
            .ok_or_else(|| refusal("orphan_recovery_receipt_missing"))?;
        let receipt = &stored.record;
        let expected = if path == BOOTSTRAP_RECEIPT_PATH { 2 } else { 3 };
        if receipt.id != *recovery
            || receipt.checkpoint != expected
            || receipt.activation != *run.activation
            || receipt.spec != *run.spec
        {
            return Err(refusal("orphan_recovery_receipt_mismatch"));
        }
        self.require_same_recovery_evidence(receipt, run).await
    }

    async fn require_same_recovery_evidence(
        &self,
        receipt: &RecoveryReceipt,
        run: &BootstrapRun<'_>,
    ) -> Result<()> {
        let current = self
            .validate_orphan_approval(&receipt.approval, run.activation, run.spec)
            .await?;
        if current != receipt.evidence {
            return Err(refusal("orphan_recovery_scope_evidence_changed"));
        }
        Ok(())
    }

    async fn validate_orphan_approval(
        &self,
        approval: &OrphanRecovery,
        activation: &LedgerProtocolActivationV1,
        spec: &BootstrapSpec,
    ) -> Result<BootstrapScopeEvidence> {
        if !approval.accept_forward_only {
            return Err(refusal("forward_only_acceptance_required"));
        }
        let evidence = self
            .require_bootstrap_scope_evidence(activation, spec)
            .await?;
        if !evidence.scope_closed || !evidence.privileged_apis_closed {
            return Err(refusal(
                "scope_not_ready: a closed scope and closed privileged APIs are required",
            ));
        }
        let now = Utc::now().timestamp_millis();
        let activation_time = activation.activated_at_ms;
        if approval.deployment_id != activation.deployment_id
            || approval.activation_id != activation.activation_id
            || approval.evidence_id != evidence.evidence_id
            || !evidence.drained_at_ms.is_some_and(|at| {
                at >= activation_time
                    && now
                        .checked_sub(at)
                        .is_some_and(|ms| (0..=MAX_DRAIN_AGE_MS).contains(&ms))
            })
            || !evidence.drain_statement.as_deref().is_some_and(valid_label)
        {
            return Err(refusal("fresh_orphan_drain_required"));
        }
        Ok(evidence)
    }

    async fn check_orphan_controls(&self, spec: &BootstrapSpec, operator: &str) -> Result<()> {
        spec.validate()?;
        if !valid_label(operator) || spec.binding.is_none() {
            return Err(refusal("orphan_identity_configuration_required"));
        }
        let identity = self.bootstrap_identity(spec).await?;
        let (state, _) = self.bootstrap_view(false).await?;
        identity.admit(&state, spec)?;
        self.audit_sink()
            .probe(&DecisionAuditScope::new(self.storage.scope()))
            .await
            .map_err(|_| CatalogError::AuditUnavailable)?;
        Ok(())
    }

    async fn prepare_orphan(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        approval: &OrphanRecovery,
        activation: &LedgerProtocolActivationV1,
        evidence: BootstrapScopeEvidence,
    ) -> Result<Stored<RecoveryReceipt>> {
        if load_format_marker(&self.storage).await?.is_some()
            || self
                .storage
                .head_raw(BOOTSTRAP_RECEIPT_PATH)
                .await?
                .is_some()
        {
            return Err(refusal(
                "orphan_recovery_requires_unmarked_scope_without_bootstrap",
            ));
        }
        let head = self.inspect_head().await?;
        let previous = head.watermark;
        let expected = previous
            .as_ref()
            .map_or(0, |mark| mark.sequence)
            .checked_add(1);
        let [slot] = head.slots.as_slice() else {
            return Err(ledger_reservation_unresolved());
        };
        if slot.state != MetastoreLedgerSlotState::Unresolved || Some(slot.sequence) != expected {
            return Err(refusal("orphan_recovery_requires_unresolved_reserved_slot"));
        }
        let filler = self.abort_event(&slot.event_id, slot.sequence);
        let mut marker = FormatCapabilityMarkerV1::new(
            self.storage.scope(),
            MarkerAttestation {
                attested_by: evidence.attested_by.clone(),
                drain_attestation: evidence
                    .drain_statement
                    .clone()
                    .ok_or_else(|| refusal("fresh_orphan_drain_required"))?,
                attested_at_ms: evidence
                    .drained_at_ms
                    .ok_or_else(|| refusal("fresh_orphan_drain_required"))?,
            },
        )?;
        marker.mode = MarkerMode::Recovery {
            reason: REASON.into(),
            sequence: slot.sequence,
            event_id: slot.event_id.clone(),
        };
        let id = Ulid::new().to_string();
        let mut receipt = RecoveryReceipt {
            version: 1,
            id,
            scope: BoundScope::from_authority_scope(self.storage.scope())?,
            activation: activation.clone(),
            approval: approval.clone(),
            evidence,
            spec: spec.clone(),
            operator: operator.into(),
            transition_attempt: String::new(),
            attempts: [None, None, None, None],
            checkpoint: 0,
            committed: false,
            floor: previous.clone(),
            previous,
            marker,
            filler: event_json(&filler)?,
            bootstrap_id: None,
            binding: Batch::default(),
        };
        self.validate_orphan_slot(&receipt, &filler, true).await?;
        receipt.transition_attempt = self
            .start_audit(
                &receipt.id,
                operator,
                REASON,
                "recover-orphaned-slot",
                receipt.floor.as_ref().map(|head| head.event_id.as_str()),
            )
            .await?
            .id()
            .into();
        self.create_record(ORPHAN_RECOVERY_RECEIPT_PATH, &receipt)
            .await
    }

    fn validate_recovery_marker(
        &self,
        receipt: &RecoveryReceipt,
        filler: &MetastoreEvent,
    ) -> Result<()> {
        let marker = &receipt.marker;
        if !marker.scope.is(self.storage.scope())
            || marker.minimum != RELEASE_1_MARKER_MINIMUMS
            || marker.mode
                != (MarkerMode::Recovery {
                    reason: REASON.into(),
                    sequence: filler.sequence,
                    event_id: filler.event_id.clone(),
                })
            || marker.attestation.attested_by != receipt.evidence.attested_by
            || Some(&marker.attestation.drain_attestation)
                != receipt.evidence.drain_statement.as_ref()
            || Some(marker.attestation.attested_at_ms) != receipt.evidence.drained_at_ms
            || filler != &self.abort_event(&filler.event_id, filler.sequence)
            || event_json(filler)? != receipt.filler
            || receipt
                .previous
                .as_ref()
                .map_or(0, |head| head.sequence)
                .checked_add(1)
                != Some(filler.sequence)
        {
            return Err(refusal("orphan_recovery_expected_effect_mismatch"));
        }
        Ok(())
    }

    async fn validate_orphan_slot(
        &self,
        receipt: &RecoveryReceipt,
        filler: &MetastoreEvent,
        initiation: bool,
    ) -> Result<()> {
        let head = self.inspect_head().await?;
        if head.watermark != receipt.previous
            || !matches!(head.slots.as_slice(), [slot] if slot.sequence == filler.sequence
                && slot.event_id == filler.event_id && slot.state == MetastoreLedgerSlotState::Unresolved)
            || self.read_reservation(filler.sequence).await?.as_deref()
                != Some(filler.event_id.as_str())
            || self
                .read_event_object(&event_path(&filler.event_id))
                .await?
                .is_some()
            || !matches!(self.read_intent(filler.sequence).await?, Ok(None))
        {
            return Err(refusal("orphan_recovery_slot_changed"));
        }
        if initiation
            && self
                .compatible_filler(&filler.event_id, filler.sequence)
                .await?
                .is_some()
        {
            return Err(refusal("orphan_recovery_compatible_filler_exists"));
        }
        Ok(())
    }

    async fn publish_recovery_marker(&self, marker: &FormatCapabilityMarkerV1) -> Result<()> {
        let bytes = encode(marker)?;
        FormatCapabilityMarkerV1::decode(&bytes)?;
        match self.put_exact(FORMAT_MARKER_PATH, &bytes).await? {
            ExactPut::Created => Ok(()),
            ExactPut::Occupied(existing) if existing == bytes => Ok(()),
            ExactPut::Occupied(_) => Err(refusal("orphan_recovery_marker_mismatch")),
        }
    }

    async fn verify_recovery_marker(&self, marker: &FormatCapabilityMarkerV1) -> Result<()> {
        if self.storage.get_raw(FORMAT_MARKER_PATH).await? != encode(marker)? {
            return Err(refusal("orphan_recovery_marker_mismatch"));
        }
        Ok(())
    }

    async fn commit_filler(
        &self,
        receipt: &RecoveryReceipt,
        filler: &MetastoreEvent,
    ) -> Result<()> {
        self.verify_recovery_marker(&receipt.marker).await?;
        if self.read_reservation(filler.sequence).await?.as_deref()
            != Some(filler.event_id.as_str())
        {
            return Err(refusal("orphan_recovery_reservation_mismatch"));
        }
        let head = self
            .require_recovery_floor(receipt.previous.as_ref())
            .await?;
        let path = event_path(&filler.event_id);
        if let Some(bytes) = self.read_event_object(&path).await? {
            if bytes.as_ref() != receipt.filler.as_bytes() {
                return Err(refusal("orphan_recovery_filler_mismatch"));
            }
        } else {
            if head != receipt.previous {
                return Err(refusal("orphan_recovery_filler_missing"));
            }
            let intent =
                MetastoreSlotIntentV1::new(self.storage.scope(), filler, receipt.filler.clone())?;
            if !self.write_intent(&intent).await? {
                return Err(refusal("orphan_recovery_filler_intent_mismatch"));
            }
            self.update_pending_watermark(filler).await?;
            let bytes = Bytes::copy_from_slice(receipt.filler.as_bytes());
            match self.put_exact(&path, &bytes).await? {
                ExactPut::Created => {}
                ExactPut::Occupied(existing) if existing == bytes => {}
                ExactPut::Occupied(_) => return Err(refusal("orphan_recovery_filler_mismatch")),
            }
        }
        if !matches!(self.read_intent(filler.sequence).await?, Ok(Some(intent)) if intent.event_json == receipt.filler)
        {
            return Err(refusal("orphan_recovery_filler_intent_mismatch"));
        }
        self.update_latest_watermark(filler, Protocol::OWNED_WRITER)
            .await?;
        self.verify_filler(filler, &receipt.filler).await
    }

    async fn verify_filler(&self, filler: &MetastoreEvent, json: &str) -> Result<()> {
        if !self.exact_event(filler, json).await? {
            return Err(refusal("orphan_recovery_filler_missing"));
        }
        self.require_recovery_floor(Some(&watermark(filler)))
            .await?;
        Ok(())
    }

    async fn require_recovery_floor(
        &self,
        floor: Option<&MetastoreLedgerWatermark>,
    ) -> Result<Option<MetastoreLedgerWatermark>> {
        let head = self
            .read_latest_watermark_marker()
            .await?
            .map(|marker| marker.watermark);
        if let Some(floor) = floor
            && head.as_ref().is_none_or(|head| {
                head.sequence < floor.sequence
                    || (head.sequence == floor.sequence && head.event_id != floor.event_id)
            })
        {
            return Err(refusal("orphan_recovery_watermark_regressed"));
        }
        Ok(head)
    }

    async fn require_recovery_head(&self, event: &MetastoreEvent) -> Result<()> {
        let head = self.inspect_head().await?;
        if head.watermark.as_ref() != Some(&watermark(event))
            || !head.slots.is_empty()
            || head.pending.as_ref().is_some_and(|pending| {
                pending.sequence > event.sequence
                    || (pending.sequence == event.sequence && pending.event_id != event.event_id)
            })
        {
            return Err(refusal("orphan_recovery_unexpected_ledger_effect"));
        }
        Ok(())
    }

    async fn verify_recovery_bootstrap(
        &self,
        receipt: &RecoveryReceipt,
        run: &BootstrapRun<'_>,
    ) -> Result<Receipt> {
        let bootstrap = self
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await?
            .ok_or_else(|| refusal("orphan_recovery_bootstrap_missing"))?
            .record;
        self.check_receipt(&bootstrap, run.activation, run.mode, run.spec, run.operator)?;
        if receipt.bootstrap_id.as_ref() != Some(&bootstrap.id)
            || bootstrap.id != receipt.id
            || bootstrap.phase != Phase::Committed
        {
            return Err(refusal("orphan_recovery_bootstrap_mismatch"));
        }
        let filler: MetastoreEvent = decode(receipt.filler.as_bytes())?;
        verify_contiguous(&bootstrap.batch, filler.sequence)?;
        self.verify_bootstrap(&bootstrap, run).await?;
        Ok(bootstrap)
    }

    async fn verify_bound_admins(&self, spec: &BootstrapSpec) -> Result<()> {
        let (state, _) = self.bootstrap_view(false).await?;
        let identity = self.bootstrap_identity(spec).await?;
        if spec.binding.is_none()
            || !spec.admins().all(|id| {
                identity.active(&state, id)
                    && self.has_admin_grant(&state, id, Privilege::Manage)
                    && state.principal_bindings.get(id) == spec.binding.as_ref()
            })
        {
            return Err(refusal("orphan_recovery_admin_binding_invalid"));
        }
        Ok(())
    }

    async fn verify_recovery_exit(
        &self,
        receipt: &RecoveryReceipt,
        run: &BootstrapRun<'_>,
        filler: &MetastoreEvent,
    ) -> Result<MetastoreLedgerWatermark> {
        self.require_same_activation(run.activation).await?;
        self.require_same_recovery_evidence(receipt, run).await?;
        self.verify_recovery_marker(&receipt.marker).await?;
        self.verify_filler(filler, &receipt.filler).await?;
        let bootstrap = self.verify_recovery_bootstrap(receipt, run).await?;
        self.verify_batch(&receipt.binding, true).await?;
        verify_contiguous(&receipt.binding, last_event(&bootstrap.batch)?.sequence)?;
        let last = last_event(&receipt.binding)?;
        self.require_recovery_head(&last).await?;
        self.verify_bound_admins(run.spec).await?;
        load_published_storage_governance(&self.storage).await?;
        Ok(watermark(&last))
    }
}

fn last_event(batch: &Batch) -> Result<MetastoreEvent> {
    decode(
        batch
            .events
            .last()
            .ok_or_else(|| refusal("missing recovery batch"))?
            .as_bytes(),
    )
}

fn verify_contiguous(batch: &Batch, mut before: u64) -> Result<()> {
    for event in &batch.events {
        let event: MetastoreEvent = decode(event.as_bytes())?;
        if before.checked_add(1) != Some(event.sequence) {
            return Err(refusal("orphan_recovery_unexpected_ledger_effect"));
        }
        before = event.sequence;
    }
    Ok(())
}

fn watermark(event: &MetastoreEvent) -> MetastoreLedgerWatermark {
    MetastoreLedgerWatermark {
        event_id: event.event_id.clone(),
        sequence: event.sequence,
    }
}
