//! Offline tenant registration and receipt binding for indexed metastores.
//!
//! A registration may survive a failed bootstrap. It is safe to repeat for
//! that same allocation. The receipt must never adopt a different allocation.

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_core::storage::StorageBackend;
use arco_core::{AuthorityRoot, IdentityStorage, RootStorage};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::super::{
    METASTORE_LEDGER_LATEST_WATERMARK, METASTORE_LEDGER_PENDING_WATERMARK, METASTORE_LEDGER_PREFIX,
    METASTORE_LEDGER_SEQUENCE_PREFIX,
};
use super::{
    BOOTSTRAP_RECEIPT_PATH, BootstrapReport, BootstrapRun, BootstrapSpec, IdentityBinding,
    MetastoreLedger, MetastoreState, Mode, Phase, PrincipalKind, Receipt, Result, refusal,
};
use crate::identity::commands::{IdentityCommand, IdentityRequest, execute};
use crate::identity::reader::{IdentityCut, IdentityReader};
use crate::metastore::slot_intent::METASTORE_SLOT_INTENT_PREFIX;
use crate::storage_allocation::{
    ALLOCATION_RECORD, AllocatedTenantIdentity, CatalogStorageProvisioner, IDENTITY_CLAIM,
    TenantIdentityProvisioner,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Registration {
    pub(super) setup_key: Uuid,
    setup_digest: String,
    pub(super) metastore_operation: Uuid,
    // The bootstrap observed the registration by this identity revision.
    revision: u64,
}

impl Registration {
    fn check(&self, root: &AllocatedTenantIdentity, operation_id: Uuid) -> Result<()> {
        if self.setup_key != root.operation_id()
            || self.setup_digest != root.setup_digest()
            || self.metastore_operation != operation_id
            || self.revision <= 1
        {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        Ok(())
    }

    async fn verify(&self, metastore: &str, cut: &IdentityCut) -> Result<()> {
        if cut.revision() < self.revision
            || !cut
                .registered(metastore, self.metastore_operation)
                .await
                .map_err(|_| refusal("identity_authority_required"))?
        {
            return Err(refusal("bootstrap_registration_required"));
        }
        Ok(())
    }
}

pub(super) struct Preparation {
    pub(super) registration: Registration,
    reader: IdentityReader,
    kinds: BTreeMap<String, PrincipalKind>,
}

impl Preparation {
    pub(super) fn kind(&self, id: &str) -> Result<PrincipalKind> {
        self.kinds
            .get(id)
            .copied()
            .ok_or_else(|| refusal("bootstrap_principal_ineligible"))
    }

    pub(super) fn check_kinds(&self, state: &MetastoreState) -> Result<()> {
        for (id, kind) in &self.kinds {
            if state.principals.get(id).map(|row| row.principal_kind) != Some(*kind) {
                return Err(refusal("bootstrap_principal_mismatch"));
            }
        }
        Ok(())
    }

    // Never carry the first identity observation through a slow bootstrap.
    pub(super) async fn recheck(&self, metastore: &str, spec: &BootstrapSpec) -> Result<()> {
        let cut = fresh_cut(&self.reader).await?;
        self.registration.verify(metastore, &cut).await?;
        if self.kinds != eligible_kinds(spec, &cut).await? {
            return Err(refusal("bootstrap_principal_mismatch"));
        }
        Ok(())
    }
}

async fn fresh_cut(reader: &IdentityReader) -> Result<IdentityCut> {
    reader
        .read(reader.ticket(), &[])
        .await
        .map_err(|_| refusal("identity_authority_required"))
}

fn indexed_event_count(spec: &BootstrapSpec) -> usize {
    // One event per principal, one binding plus the grants per admin,
    // then one event per starter grant. Bound bootstraps start an empty ledger.
    spec.principals().count()
        + (1 + super::ADMIN_PRIVILEGES.len()) * spec.admins().count()
        + spec.starter_grants.len()
}

fn checked_binding(spec: &BootstrapSpec) -> Result<&IdentityBinding> {
    if indexed_event_count(spec) > super::MAX_BOOTSTRAP_EVENTS {
        return Err(refusal("bootstrap_batch_exceeds_indexed_limit"));
    }
    spec.binding
        .as_ref()
        .ok_or_else(|| refusal("missing identity configuration"))
}

async fn eligible_kinds(
    spec: &BootstrapSpec,
    cut: &IdentityCut,
) -> Result<BTreeMap<String, PrincipalKind>> {
    let binding = checked_binding(spec)?;
    let mut kinds = BTreeMap::new();
    for id in spec.principals() {
        let kind = cut
            .bound_kind(id, &binding.issuer, &binding.principal_claim)
            .await
            .map_err(|_| refusal("identity_authority_required"))?
            .ok_or_else(|| refusal("bootstrap_principal_inactive"))?;
        if !super::eligible_kind(kind)
            || (kind == PrincipalKind::Workload && spec.admins().any(|admin| admin == id))
        {
            return Err(refusal("bootstrap_principal_ineligible"));
        }
        kinds.insert(id.to_owned(), kind);
    }
    Ok(kinds)
}

pub(super) struct Pairing<'a> {
    registry: Arc<dyn StorageBackend>,
    bucket: &'a str,
}

impl MetastoreLedger {
    // Called only before the first tenant registration, under the same
    // deployment fence as bootstrap. An absent watermark alone does not
    // exclude an existing event, reservation or unapplied slot intent.
    pub(crate) async fn require_fresh_registration(&self) -> Result<()> {
        let (receipt, recovery, latest, pending) = tokio::try_join!(
            self.storage.head_raw(BOOTSTRAP_RECEIPT_PATH),
            self.storage.head_raw(super::ORPHAN_RECOVERY_RECEIPT_PATH),
            self.storage.head_raw(METASTORE_LEDGER_LATEST_WATERMARK),
            self.storage.head_raw(METASTORE_LEDGER_PENDING_WATERMARK),
        )?;
        if receipt.is_some() || recovery.is_some() || latest.is_some() || pending.is_some() {
            return Err(refusal("bound_bootstrap_requires_empty_ledger"));
        }
        let (events, reservations, intents) = tokio::try_join!(
            self.storage
                .list_page_meta(METASTORE_LEDGER_PREFIX, None, 1),
            self.storage
                .list_page_meta(METASTORE_LEDGER_SEQUENCE_PREFIX, None, 1),
            self.storage
                .list_page_meta(METASTORE_SLOT_INTENT_PREFIX, None, 1),
        )?;
        if [events, reservations, intents]
            .iter()
            .any(|page| !page.objects.is_empty() || page.next_start_after.is_some())
        {
            return Err(refusal("bound_bootstrap_requires_empty_ledger"));
        }
        Ok(())
    }

    /// Bootstrap an indexed pilot without tenant identity. A new receipt
    /// needs proof that this metastore has no existing tenant registration.
    ///
    /// # Errors
    /// Refuses a registered metastore even after a crash before receipt
    /// creation. Existing receipts still fix the original bootstrap mode.
    pub async fn bootstrap_unregistered_metastore(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        recover: bool,
        registry: Arc<dyn StorageBackend>,
        bucket: &str,
    ) -> Result<BootstrapReport> {
        if !self.published_by_caller
            || !matches!(self.storage.scope().root(), AuthorityRoot::Workspace { .. })
        {
            return Err(refusal("indexed_workspace_bootstrap_required"));
        }
        self.bootstrap_legacy(spec, operator, recover, Some(Pairing { registry, bucket }))
            .await
    }

    // The tenant registration can precede the first receipt PUT. Check
    // once under the offline provisioning fence, never on serving reads.
    pub(super) async fn require_unregistered(&self, pairing: Option<Pairing<'_>>) -> Result<()> {
        let tenant = self.storage.tenant_id();
        let data = self.storage.backend();
        let identity = RootStorage::from(IdentityStorage::new(Arc::clone(data), tenant)?);
        let claimed = identity.head_raw(IDENTITY_CLAIM).await?.is_some();
        let Some(Pairing { registry, bucket }) = pairing else {
            return if claimed {
                Err(refusal("bootstrap_identity_registry_required"))
            } else {
                Ok(())
            };
        };
        if !claimed {
            let owner = RootStorage::from(IdentityStorage::new(registry, tenant)?);
            if owner.head_raw(ALLOCATION_RECORD).await?.is_some() {
                return Err(refusal("identity_authority_required"));
            }
            return Ok(());
        }
        let root =
            TenantIdentityProvisioner::open_ready(registry, Arc::clone(data), tenant, bucket)
                .await?;
        let reader = IdentityReader::open(&root)
            .await
            .map_err(|_| refusal("identity_authority_required"))?;
        if fresh_cut(&reader)
            .await?
            .registration(self.metastore_id())
            .await
            .map_err(|_| refusal("identity_authority_required"))?
            .is_some()
        {
            return Err(refusal("registered_metastore_requires_tenant_identity"));
        }
        Ok(())
    }

    /// Bootstraps a fresh indexed metastore against its tenant's ready identity root.
    /// Requires a workspace ledger with caller-owned permission publication.
    /// The caller must publish the resulting position before reporting success.
    ///
    /// # Errors
    /// Refuses unbound or conflicting receipts, another allocation, inactive
    /// principals, incomplete registration, or an unconfirmed audit or write.
    pub async fn bootstrap_indexed_metastore(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        recover: bool,
        registry: Arc<dyn StorageBackend>,
        bucket: &str,
        operation_id: Uuid,
    ) -> Result<BootstrapReport> {
        if !self.published_by_caller
            || !matches!(self.storage.scope().root(), AuthorityRoot::Workspace { .. })
            || spec.identity_cut.is_some()
        {
            return Err(refusal("indexed_workspace_bootstrap_required"));
        }
        let (activation, stored, bind) = self.begin_bootstrap(spec, operator, recover).await?;
        if !bind {
            return Err(refusal("bound_bootstrap_required"));
        }
        let binding = checked_binding(spec)?;
        let data = self.storage.backend();
        let tenant = self.storage.tenant_id();
        let root = TenantIdentityProvisioner::open_ready(
            Arc::clone(&registry),
            Arc::clone(data),
            tenant,
            bucket,
        )
        .await?;
        let reader = IdentityReader::open(&root)
            .await
            .map_err(|_| refusal("identity_authority_required"))?;
        let cut = fresh_cut(&reader).await?;
        let kinds = eligible_kinds(spec, &cut).await?;
        let existing = if let Some(stored) = &stored {
            self.check_receipt(&stored.record, &activation, &Mode::Initial, spec, operator)?;
            let registration = stored
                .record
                .indexed_identity
                .clone()
                .ok_or_else(|| refusal("bootstrap_registration_required"))?;
            registration.verify(self.metastore_id(), &cut).await?;
            Some(registration)
        } else if cut
            .registered(self.metastore_id(), operation_id)
            .await
            .map_err(|_| refusal("identity_authority_required"))?
        {
            // A previous attempt may have registered successfully but never
            // reached the receipt PUT. Reuse the exact row without a new commit.
            Some(Registration {
                setup_key: root.operation_id(),
                setup_digest: root.setup_digest().to_owned(),
                metastore_operation: operation_id,
                revision: cut.revision(),
            })
        } else {
            None
        };
        let registration = if let Some(existing) = existing {
            // New registrations perform this same check inside their tenant
            // command. A resumed bootstrap still needs an allocation proof.
            CatalogStorageProvisioner::new_indexed_metastore(
                Arc::clone(&registry),
                Arc::clone(data),
                &self.exact_scope()?,
                bucket,
                operation_id,
            )?
            .open()
            .await?;
            existing
        } else {
            let request = IdentityRequest {
                tenant: tenant.to_owned(),
                operator: operator.to_owned(),
                issuer: binding.issuer.clone(),
                claim: binding.principal_claim.clone(),
                key: Uuid::now_v7(),
                command: IdentityCommand::RegisterMetastore {
                    id: self.metastore_id().to_owned(),
                    operation_id,
                },
            };
            let outcome = Box::pin(execute(registry, Arc::clone(data), bucket, &request)).await?;
            Registration {
                setup_key: outcome.setup_key,
                setup_digest: root.setup_digest().to_owned(),
                metastore_operation: operation_id,
                revision: outcome.revision,
            }
        };
        registration.check(&root, operation_id)?;
        let indexed = Preparation {
            registration,
            reader,
            kinds,
        };
        Box::pin(self.run_bootstrap(
            BOOTSTRAP_RECEIPT_PATH,
            stored,
            BootstrapRun {
                activation: &activation,
                spec,
                operator,
                mode: &Mode::Initial,
                bind,
                indexed: Some(&indexed),
            },
        ))
        .await
    }

    /// Verify the permanent allocation pairing when opening a serving scope.
    /// The caller separately checks live administration on each fresh cut.
    ///
    /// # Errors
    /// Requires a committed bound receipt, a matching setup UUID and
    /// digest, and registration of this exact metastore allocation.
    pub async fn verify_indexed_identity(
        &self,
        root: &AllocatedTenantIdentity,
        cut: &IdentityCut,
        operation_id: Uuid,
        binding: &IdentityBinding,
    ) -> Result<()> {
        self.verified_identity_receipt(root, cut, operation_id, binding, &[Phase::Committed])
            .await?;
        Ok(())
    }

    /// Verify the allocation for an identity fence, including a closed
    /// metastore whose bootstrap has a durable registration and receipt.
    ///
    /// This is never serving authority. Recovery rechecks a fresh identity
    /// cut before changing the receipt to committed.
    ///
    /// # Errors
    /// Refuses a missing or unbound receipt, another allocation or protocol
    /// activation, or an identity cut that cannot prove the registration.
    pub async fn verify_fence_identity(
        &self,
        root: &AllocatedTenantIdentity,
        cut: &IdentityCut,
        operation_id: Uuid,
        binding: &IdentityBinding,
    ) -> Result<()> {
        let receipt = self
            .verified_identity_receipt(
                root,
                cut,
                operation_id,
                binding,
                &[Phase::Prepared, Phase::EventsCommitted, Phase::Committed],
            )
            .await?;
        // Only the registration is needed for a fence. Recovery separately
        // proves each applied event before it can ever open this scope.
        receipt.spec.validate()?;
        let count = indexed_event_count(&receipt.spec);
        if count > super::MAX_BOOTSTRAP_EVENTS
            || receipt.batch.events.len() != count
            || receipt.batch.applied > count
            || (receipt.phase != Phase::Prepared && receipt.batch.applied != count)
        {
            return Err(refusal("bootstrap_batch_checkpoint_invalid"));
        }
        let activation = super::require_ledger_protocol(&self.storage).await?;
        if receipt.activation_id != activation.activation_id
            || receipt.deployment_id != activation.deployment_id
        {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        Ok(())
    }

    async fn verified_identity_receipt(
        &self,
        root: &AllocatedTenantIdentity,
        cut: &IdentityCut,
        operation_id: Uuid,
        binding: &IdentityBinding,
        allowed_phases: &[Phase],
    ) -> Result<Receipt> {
        if !matches!(self.storage.scope().root(), AuthorityRoot::Workspace { .. })
            || root.tenant_id() != self.storage.tenant_id()
            || !cut.matches_root(root)
        {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        let receipt = self
            .clone()
            .with_bounded_evidence()
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await?
            .ok_or_else(|| refusal("bootstrap_required"))?
            .record;
        if !receipt.valid_version()
            || !allowed_phases.contains(&receipt.phase)
            || !receipt.scope.is(self.storage.scope())
            || receipt.spec.binding.as_ref() != Some(binding)
        {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        let registration = receipt
            .indexed_identity
            .as_ref()
            .ok_or_else(|| refusal("bootstrap_registration_required"))?;
        registration.check(root, operation_id)?;
        registration.verify(self.metastore_id(), cut).await?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests;
