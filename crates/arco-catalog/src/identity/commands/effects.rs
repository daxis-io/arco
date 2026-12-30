//! Effects and final administrator invariant on the same transaction base.

use arco_core::{ControlPlaneScope, ScopedStorage};

use super::disable::Deployment;
use super::{
    Authority, IdentityCommand, IdentityRequest, PointTxn, PrincipalKind, Result,
    identity_engine_error, refuse,
};
use crate::identity::records::{
    ADMINISTRATORS, Administrators, Change, ChangeKind, ChangeState, Metastore, Principal, Subject,
    change_key, metastore_key, principal_key, subject_digest, subject_key,
};
use crate::metastore::events::LifecycleState;
use crate::metastore::ledger::MetastoreLedger;
use crate::storage_allocation::CatalogStorageProvisioner;

async fn read(txn: &mut PointTxn, key: &str) -> Result<Option<Vec<u8>>> {
    match txn
        .get_with_expiry(key)
        .await
        .map_err(identity_engine_error)?
    {
        Some((bytes, _, None)) => Ok(Some(bytes)),
        None => Ok(None),
        Some(_) => Err(refuse("identity record cannot expire")),
    }
}

async fn required(txn: &mut PointTxn, key: &str) -> Result<Vec<u8>> {
    read(txn, key)
        .await?
        .ok_or_else(|| refuse("missing identity record"))
}

async fn reserve(txn: &mut PointTxn, key: &str, bytes: Vec<u8>) -> Result<()> {
    txn.assert_absent(key)
        .await
        .map_err(identity_engine_error)?;
    txn.put(key, bytes).await.map_err(identity_engine_error)
}

/// Validate both sides before changing a principal or counting it as an
/// administrator. An ID remains reserved across every lifecycle transition.
async fn bound(
    authority: &Authority,
    txn: &mut PointTxn,
    id: &str,
) -> Result<(Principal, Subject)> {
    let principal = Principal::decode(&required(txn, &principal_key(id)).await?)?;
    let subject = Subject::decode(&required(txn, &subject_key(&principal.subject)).await?)?;
    if principal.id != id
        || subject.principal != id
        || principal.subject
            != subject_digest(authority, &subject.issuer, &subject.claim, &subject.subject)?
    {
        return Err(refuse("principal does not own the sign-in reservation"));
    }
    Ok((principal, subject))
}

impl Deployment<'_> {
    // A registration is permanent. A typo here could leave every subsequent
    // disable waiting forever for an allocation that cannot prove its identity.
    async fn check_registration(&self, tenant: &str, row: &Metastore, new: bool) -> Result<()> {
        let scope = ControlPlaneScope::workspace_alias(tenant, &row.id)?;
        CatalogStorageProvisioner::new_indexed_metastore(
            self.registry.clone(),
            self.data.clone(),
            &scope,
            self.bucket,
            row.operation_id,
        )?
        .open()
        .await?;
        if new {
            let workspace = ScopedStorage::new(self.data.clone(), tenant, &row.id)?;
            MetastoreLedger::new(workspace)?
                .require_fresh_registration()
                .await?;
        }
        Ok(())
    }
}

impl IdentityRequest {
    async fn onboard(
        &self,
        authority: &Authority,
        txn: &mut PointTxn,
        id: &str,
        kind: PrincipalKind,
        value: &str,
    ) -> Result<()> {
        let digest = subject_digest(authority, &self.issuer, &self.claim, value)?;
        let principal = Principal {
            id: id.into(),
            kind,
            status: LifecycleState::Active,
            subject: digest.clone(),
        };
        let subject = Subject {
            issuer: self.issuer.clone(),
            claim: self.claim.clone(),
            subject: value.into(),
            principal: id.into(),
        };
        reserve(txn, &principal_key(id), principal.encode()?).await?;
        reserve(txn, &subject_key(&digest), subject.encode()?).await
    }

    async fn check_administrators(
        &self,
        authority: &Authority,
        txn: &mut PointTxn,
        admins: &Administrators,
    ) -> Result<()> {
        let mut configured = false;
        for id in &admins.principals {
            let (principal, binding) = bound(authority, txn, id).await?;
            if !matches!(
                principal.kind,
                PrincipalKind::User | PrincipalKind::ServicePrincipal
            ) || principal.status != LifecycleState::Active
            {
                return Err(refuse("invalid tenant administrator"));
            }
            let matches = binding.issuer == self.issuer && binding.claim == self.claim;
            if !matches
                && matches!(&self.command, IdentityCommand::AdministratorAdd { id: new } if id == new)
            {
                return Err(refuse(
                    "administrator uses a different sign-in configuration",
                ));
            }
            configured |= matches;
        }
        if !configured {
            return Err(refuse(
                "the tenant must retain an active, bound administrator",
            ));
        }
        Ok(())
    }

    pub(super) async fn apply(
        &self,
        authority: &Authority,
        txn: &mut PointTxn,
        deployment: &Deployment<'_>,
    ) -> Result<()> {
        let before = if self.command.is_setup() {
            txn.assert_absent(ADMINISTRATORS)
                .await
                .map_err(identity_engine_error)?;
            Administrators {
                principals: Vec::new(),
            }
        } else {
            Administrators::decode(&required(txn, ADMINISTRATORS).await?)?
        };
        let mut admins = before.clone();
        match &self.command {
            IdentityCommand::Setup { id, kind, subject }
            | IdentityCommand::Onboard { id, kind, subject } => {
                self.onboard(authority, txn, id, *kind, subject).await?;
                if self.command.is_setup() {
                    admins.principals.push(id.clone());
                }
            }
            IdentityCommand::Disable { id } | IdentityCommand::Enable { id } => {
                let (mut principal, _) = bound(authority, txn, id).await?;
                if principal.status == LifecycleState::Disabled {
                    super::disable::require_completed(txn, id).await?;
                }
                if self.command.pending() {
                    principal.status = LifecycleState::Disabled;
                    admins.principals.retain(|admin| admin != id);
                    let change = Change {
                        change: ChangeKind::Disable,
                        principal: id.clone(),
                        state: ChangeState::Pending,
                        cursor: None,
                    };
                    let key = change_key(txn.revision(), txn.command());
                    reserve(txn, &key, change.encode()?).await?;
                } else {
                    principal.status = LifecycleState::Active;
                }
                txn.put(&principal_key(id), principal.encode()?)
                    .await
                    .map_err(identity_engine_error)?;
            }
            IdentityCommand::AdvanceDisable { .. } => {
                return Err(refuse("disable progress requires metastore proof"));
            }
            IdentityCommand::AdministratorAdd { id } => {
                if !admins.principals.contains(id) {
                    admins.principals.push(id.clone());
                }
            }
            IdentityCommand::AdministratorRemove { id } => {
                admins.principals.retain(|admin| admin != id);
                if before == admins {
                    return Err(refuse("principal is not a tenant administrator"));
                }
            }
            IdentityCommand::RegisterMetastore { id, operation_id } => {
                let key = metastore_key(id);
                let registration = Metastore {
                    id: id.clone(),
                    operation_id: *operation_id,
                };
                let existing = read(txn, &key).await?;
                if let Some(bytes) = &existing
                    && Metastore::decode(bytes)? != registration
                {
                    return Err(refuse("metastore has another allocation"));
                }
                Box::pin(deployment.check_registration(
                    &self.tenant,
                    &registration,
                    existing.is_none(),
                ))
                .await?;
                if existing.is_none() {
                    txn.put(&key, registration.encode()?)
                        .await
                        .map_err(identity_engine_error)?;
                }
            }
        }
        if admins != before {
            let bytes = admins.encode()?;
            txn.put(ADMINISTRATORS, bytes)
                .await
                .map_err(identity_engine_error)?;
        }
        self.check_administrators(authority, txn, &admins).await
    }
}
