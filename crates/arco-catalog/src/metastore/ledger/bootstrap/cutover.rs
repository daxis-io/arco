//! Read-only ledger and receipt evidence for ordinary pre-marker eligibility.

use arco_core::AuthorityRoot;

use super::{
    BOOTSTRAP_RECEIPT_PATH, MetastoreLedger, Mode, ORPHAN_RECOVERY_RECEIPT_PATH, Phase, Receipt,
    Stored, refusal, successor_path, valid_label,
};
use crate::authz::decision::IdentityBinding;
use crate::authz::formats::load_format_marker;
use crate::error::Result;
use crate::metastore::ledger::{
    METASTORE_LEDGER_LATEST_WATERMARK, METASTORE_LEDGER_PENDING_WATERMARK,
    MetastoreLedgerHeadStatus, MetastoreLedgerWatermark,
    protocol::{LEDGER_PROTOCOL_ACTIVATION_PATH, LedgerLegacyBoundary, LedgerProtocolActivationV1},
};

/// Local evidence from a read-only check, with opaque versions for re-observation.
#[derive(PartialEq, Eq)]
pub struct CutoverLedgerEvidence {
    /// ID of the exact committed ordinary bootstrap receipt.
    pub receipt_id: String,
    /// Latest verified ledger watermark.
    pub watermark: MetastoreLedgerWatermark,
    versions: [Option<String>; 3],
    receipt_version: String,
}

impl MetastoreLedger {
    /// Verifies the ordinary workspace bootstrap and settled owned head.
    ///
    /// The caller must independently trust the expected activation for this deployment.
    /// Re-observe this evidence after the sink probe. It confers no write authority.
    ///
    /// # Errors
    /// Refuses unsupported or post-marker scopes, unsettled slots, changed state,
    /// or bootstrap evidence that fails exact validation.
    pub async fn observe_cutover_ledger(
        &self,
        expected: &LedgerProtocolActivationV1,
        identity: &IdentityBinding,
    ) -> Result<CutoverLedgerEvidence> {
        if !matches!(self.storage.scope().root(), AuthorityRoot::Workspace { .. })
            || !expected.scope.is(self.storage.scope())
        {
            return Err(refusal("cutover_scope_unsupported"));
        }
        if !valid_label(&identity.issuer) || !valid_label(&identity.principal_claim) {
            return Err(refusal("cutover_identity_invalid"));
        }
        let versions = self.cutover_versions().await?;
        let [activation_version, watermark_version, pending_version] = &versions;
        self.require_ordinary_pre_marker_scope().await?;
        let head = self.inspect_head().await?;
        if activation_version.is_none()
            || !expected.is_active()
            || head.activation.as_ref() != Some(expected)
        {
            return Err(refusal("cutover_activation_unproven"));
        }
        let watermark = head
            .watermark
            .ok_or_else(|| refusal("cutover_head_unsettled"))?;
        let next = watermark
            .sequence
            .checked_add(1)
            .ok_or_else(|| refusal("cutover_head_unsettled"))?;
        if watermark_version.is_none()
            || head.pending.is_some() != pending_version.is_some()
            || head.status != MetastoreLedgerHeadStatus::Clean
            || watermark.sequence == 0
            || watermark.event_id.is_empty()
        {
            return Err(refusal("cutover_head_unsettled"));
        }
        if let Some(pending) = head.pending
            && (pending.sequence == 0
                || pending.event_id.is_empty()
                || pending.sequence > watermark.sequence
                || (pending.sequence == watermark.sequence
                    && pending.event_id != watermark.event_id)
                || self.read_reservation(pending.sequence).await?.as_deref()
                    != Some(pending.event_id.as_str()))
        {
            return Err(refusal("cutover_head_unsettled"));
        }
        if let Some(LedgerLegacyBoundary::Settled { sequence, event_id }) =
            &expected.legacy_boundary
            && (*sequence > watermark.sequence
                || self.read_reservation(*sequence).await?.as_deref() != Some(event_id.as_str()))
        {
            return Err(refusal("cutover_legacy_boundary_mismatch"));
        }
        let stored = self.committed_cutover_bootstrap(expected, identity).await?;
        let successor = successor_path(&stored.record.id)?;
        if !matches!(self.read_intent(next).await?, Ok(None))
            || self.read_reservation(next).await?.is_some()
        {
            return Err(refusal("cutover_next_slot_occupied"));
        }
        if self.cutover_versions().await? != versions
            || self.cutover_version(BOOTSTRAP_RECEIPT_PATH).await?.as_ref() != Some(&stored.version)
            || self.storage.head_raw(&successor).await?.is_some()
        {
            return Err(refusal("cutover_evidence_changed"));
        }
        self.require_ordinary_pre_marker_scope().await?;
        Ok(CutoverLedgerEvidence {
            receipt_id: stored.record.id,
            watermark,
            versions,
            receipt_version: stored.version,
        })
    }

    async fn committed_cutover_bootstrap(
        &self,
        expected: &LedgerProtocolActivationV1,
        identity: &IdentityBinding,
    ) -> Result<Stored<Receipt>> {
        let stored = self
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await?
            .ok_or_else(|| refusal("cutover_bootstrap_receipt_missing"))?;
        let receipt = &stored.record;
        receipt.spec.validate()?;
        self.check_receipt(
            receipt,
            expected,
            &Mode::Initial,
            &receipt.spec,
            &receipt.operator,
        )?;
        if receipt.phase != Phase::Committed || receipt.bound || !valid_label(&receipt.operator) {
            return Err(refusal("cutover_bootstrap_receipt_incomplete"));
        }
        // The receipt records the intended identity. The marker and binding step
        // still govern when the principal becomes bound.
        match receipt.spec.binding.as_ref() {
            None => return Err(refusal("cutover_bootstrap_identity_missing")),
            Some(binding) if binding != identity => {
                return Err(refusal("cutover_bootstrap_identity_mismatch"));
            }
            Some(_) => {}
        }
        let attempt = self.bootstrap_attempt(receipt).await?;
        if !self.audit_was_completed(&attempt).await? {
            return Err(refusal("cutover_bootstrap_audit_incomplete"));
        }
        self.verify_bootstrap(receipt, false).await?;

        Ok(stored)
    }

    async fn require_ordinary_pre_marker_scope(&self) -> Result<()> {
        if load_format_marker(&self.storage).await?.is_some()
            || self
                .storage
                .head_raw(ORPHAN_RECOVERY_RECEIPT_PATH)
                .await?
                .is_some()
            || self
                .read_bootstrap_scope_evidence()
                .await?
                .is_some_and(|evidence| evidence.privileged_apis_closed)
        {
            return Err(refusal("cutover_requires_ordinary_pre_marker_scope"));
        }
        Ok(())
    }

    async fn cutover_versions(&self) -> Result<[Option<String>; 3]> {
        Ok([
            self.cutover_version(LEDGER_PROTOCOL_ACTIVATION_PATH)
                .await?,
            self.cutover_version(METASTORE_LEDGER_LATEST_WATERMARK)
                .await?,
            self.cutover_version(METASTORE_LEDGER_PENDING_WATERMARK)
                .await?,
        ])
    }

    async fn cutover_version(&self, path: &str) -> Result<Option<String>> {
        match self.storage.head_raw(path).await? {
            Some(meta) if !meta.version.is_empty() => Ok(Some(meta.version)),
            Some(_) => Err(refusal("cutover_object_version_unknown")),
            None => Ok(None),
        }
    }
}
