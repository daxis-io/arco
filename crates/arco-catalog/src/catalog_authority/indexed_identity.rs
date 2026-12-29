//! The tenant HEAD and the metastore HEAD are separate CAS domains. Each
//! admission and disclosure observes identity after its own catalog pin.
//! A moving identity cut needs a second catalog observation to prove overlap.
use super::indexed_commit::{begin_points, pin};
use super::{CatalogError, IndexedCatalog, Result};
use crate::authz::compiler::ViewId;
use crate::authz::decision::{AdmissionArm, IdentityBinding, admit_principal};
use crate::authz::enforce::{CatalogAuthorizer, CatalogCaller, DecisionMode};
use crate::authz::privileges::Privilege;
use crate::authz::securable::SecurableRef;
use crate::identity::reader::{IdentityCut, IdentityReader, VerifiedSubject};
use crate::metastore::events::PrincipalKind;
use crate::metastore::ledger::permission_checkpoint::PermissionPin;
use crate::storage_allocation::{AllocatedTenantIdentity, IndexedReads};
use arco_core::ControlPlaneScope;
use arco_indexed_state::{Authority, PointTxn};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

mod admission;
mod fence;
pub(super) use admission::Admission;

fn closed() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 503,
        message: "scope_not_ready".into(),
    }
}

/// One reader and one successful readiness proof per server binding. The
/// proof never substitutes for a fresh caller check or a physical HEAD pin.
pub struct TenantGate {
    root: AllocatedTenantIdentity,
    reader: IdentityReader,
    scope: ControlPlaneScope,
    configuration: IdentityBinding,
    allocation: Uuid,
    ready: Mutex<Option<(u64, ViewId)>>,
    read_checks: admission::Batch,
    command_checks: admission::Batch,
}

impl IndexedCatalog {
    /// Open serving against a committed indexed bootstrap. The verified
    /// credential value is a subject, never itself a trusted principal ID.
    ///
    /// # Errors
    /// Rejects another allocation, a damaged setup or a metastore without
    /// a live administrator on the current identity and permission cuts.
    pub async fn with_tenant_identity<F>(
        mut self,
        root: AllocatedTenantIdentity,
        configuration: IdentityBinding,
        load: impl Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync,
    ) -> Result<Self>
    where
        F: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        if self.immutable_reads.tenant.is_some()
            || !self.immutable_reads.paired(&root)
            || self.scope.tenant_id() != root.tenant_id()
        {
            return Err(closed());
        }
        let reader = IdentityReader::for_serving(&root)
            .await
            .map_err(|_| closed())?;
        let mut gate = None;
        for _ in 0..3 {
            let before = reader.known_revision();
            let txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
            let allocation = txn.allocation().operation_id();
            let selected = PermissionPin::from_txn(&txn).ok_or_else(closed)?;
            selected.validate_read()?;
            let position = selected.position().clone();
            let policy = load(self.scope.clone(), selected).await?;
            if policy.view().sequence() != Some(position.sequence)
                || policy.view().watermark() != position.event_id
            {
                return Err(closed());
            }
            let cut = reader
                .read(reader.ticket(), &[])
                .await
                .map_err(|_| closed())?;
            if cut.revision() != before
                && !txn.same_base(&pin(&self.authority, Some(&self.immutable_reads)).await?)
            {
                continue;
            }
            self.permission_ledger
                .verify_indexed_identity(&root, &cut, allocation, &configuration)
                .await?;
            let candidate = TenantGate {
                root,
                reader,
                scope: self.scope.clone(),
                configuration,
                allocation,
                ready: Mutex::default(),
                read_checks: admission::Batch::default(),
                command_checks: admission::Batch::default(),
            };
            candidate.require_ready(&cut, &policy).await?;
            gate = Some(Arc::new(candidate));
            break;
        }
        self.immutable_reads.tenant = Some(gate.ok_or_else(closed)?);
        Ok(self)
    }
}

impl TenantGate {
    pub(super) fn known(&self) -> u64 {
        self.reader.known_revision()
    }

    pub async fn binding(&self) -> arco_core::Result<()> {
        self.root.check_binding().await
    }

    async fn require_ready(&self, cut: &IdentityCut, policy: &CatalogAuthorizer) -> Result<()> {
        let view = policy.view();
        if view.scope() != &self.scope
            || policy.mode() != DecisionMode::Enforce
            || !view.typed().fresh()
        {
            return Err(closed());
        }
        let index = view.typed();
        let proof = (cut.revision(), index.view_id());
        if *self.ready.lock().map_err(|_| closed())? == Some(proof) {
            return Ok(());
        }
        if !cut
            .registered(self.scope.metastore_id(), self.allocation)
            .await
            .map_err(|_| closed())?
        {
            return Err(closed());
        }
        let metastore = SecurableRef::metastore(self.scope.metastore_id());
        let mut candidates = std::collections::BTreeMap::new();
        for grant in index
            .grants()
            .filter(|g| g.securable == metastore && g.privilege == Privilege::Manage)
        {
            let id = &grant.principal_id;
            if admit_principal(index, id, AdmissionArm::New, Some(&self.configuration)).is_ok()
                && let Some(p) = index.principal(id)
                && matches!(
                    p.kind,
                    PrincipalKind::User | PrincipalKind::ServicePrincipal
                )
            {
                candidates.insert(id.clone(), p.kind);
            }
        }
        if !cut
            .ready_administrator(
                &candidates,
                &self.configuration.issuer,
                &self.configuration.principal_claim,
            )
            .await
            .map_err(|_| closed())?
        {
            return Err(closed());
        }
        *self.ready.lock().map_err(|_| closed())? = Some(proof);
        Ok(())
    }

    // Both this ticket and the permission load start after the catalog
    // pin. They can run together. Neither alone can authorize a caller.
    pub(super) async fn resolve(&self, subjects: &[&str]) -> Result<IdentityCut> {
        let ticket = self.reader.ticket();
        let credentials = subjects
            .iter()
            .map(|value| VerifiedSubject {
                issuer: &self.configuration.issuer,
                claim: &self.configuration.principal_claim,
                subject: value,
            })
            .collect::<Vec<_>>();
        self.reader
            .read(ticket, &credentials)
            .await
            .map_err(|_| closed())
    }

    // None means that the catalog changed during an identity advance. Restart
    // at the caller's existing retry boundary. Never reuse an earlier ticket.
    pub(super) async fn confirm(
        &self,
        before: u64,
        txn: &PointTxn,
        authority: &Authority,
        reads: &IndexedReads,
        policy: &CatalogAuthorizer,
        cut: IdentityCut,
    ) -> Result<Option<IdentityCut>> {
        if cut.revision() != before && !txn.same_base(&pin(authority, Some(reads)).await?) {
            return Ok(None);
        }
        self.require_ready(&cut, policy).await?;
        cut.ensure_current().map_err(|_| closed())?;
        Ok(Some(cut))
    }

    pub(super) fn principal<'a>(
        &self,
        cut: &'a IdentityCut,
        index: usize,
        caller: &CatalogCaller,
        policy: &CatalogAuthorizer,
    ) -> Option<&'a str> {
        let principal = cut.principal(index)?;
        let local = policy.view().typed().principal(&principal.id)?;
        (caller.scope() == &self.scope
            && caller.identity() == Some(&self.configuration)
            && local.kind == principal.kind
            && admit_principal(
                policy.view().typed(),
                &principal.id,
                AdmissionArm::New,
                Some(&self.configuration),
            )
            .is_ok())
        .then_some(principal.id.as_str())
    }
}
