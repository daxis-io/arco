//! Trusted offline commands for one indexed tenant identity authority.
//!
//! Only the provisioner holds the raw storage handles. The operator label is
//! attribution from that trusted boundary, never a credential from HTTP.
//! An acknowledged audit attempt precedes even the setup reservation. The
//! receipt, outcome audit and all row changes share one conditional HEAD write.

use std::sync::Arc;

use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditRecord,
    DecisionAuditScope, DecisionAuditSubmission, DurableAuditSink,
};
use arco_core::storage::StorageBackend;
use arco_core::{AuthorityScope, IdentityStorage};
use arco_indexed_state::{Allocation, Authority, FIRST_INCARNATION, PointTxn, RecordDigest};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::records::{valid_binding, valid_metastore, valid_principal, valid_provider};
use crate::catalog_authority::{
    identity_commit, identity_engine_error, key_starts_new_work, operation_id,
};
use crate::metastore::events::PrincipalKind;
use crate::storage_allocation::{AllocatedTenantIdentity, TenantIdentityProvisioner};
use crate::{CatalogError, Result};

mod disable;
mod effects;
mod evidence;
#[cfg(test)]
mod tests;

/// Input to a trusted offline command. Keep every field fixed for retries.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityRequest {
    /// Tenant whose root receives this mutation.
    pub tenant: String,
    /// Trusted operator label, without the reserved `operator:` prefix.
    pub operator: String,
    /// Configured credential issuer.
    pub issuer: String,
    /// Configured claim that identifies the principal.
    pub claim: String,
    /// Client-generated `UUIDv7`. Setup also uses it as the allocation ID.
    pub key: Uuid,
    /// A single mutation.
    pub command: IdentityCommand,
}

/// Operations available to the offline provisioner.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum IdentityCommand {
    /// Reserve a new tenant and bind its first administrator.
    Setup {
        /// Stable tenant-local principal ID.
        id: String,
        /// A user or service principal.
        kind: PrincipalKind,
        /// Exact verified claim value.
        subject: String,
    },
    /// Reserve one principal ID and one sign-in identity permanently.
    Onboard {
        /// Stable tenant-local principal ID.
        id: String,
        /// A user, service principal or workload.
        kind: PrincipalKind,
        /// Exact verified claim value.
        subject: String,
    },
    /// Disable the principal, remove tenant administration and record pending work.
    Disable {
        /// Principal to disable.
        id: String,
    },
    /// Advance one metastore in the membership selected by a disable.
    AdvanceDisable {
        /// Stable principal named by the disable.
        id: String,
        /// Tenant revision of the original disable, not a progress revision.
        revision: u64,
    },
    /// Enable after completed disablement. No administrator rights are restored.
    Enable {
        /// Principal to enable.
        id: String,
    },
    /// Add an active user or service principal to the tenant administrators.
    AdministratorAdd {
        /// Principal to add.
        id: String,
    },
    /// Remove a tenant administrator.
    AdministratorRemove {
        /// Principal to remove.
        id: String,
    },
    /// Record a fixed metastore allocation before it may serve requests.
    RegisterMetastore {
        /// Tenant-local metastore ID.
        id: String,
        /// The operation that allocated this metastore.
        operation_id: Uuid,
    },
}

/// The decision selected at a specific identity revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct IdentityOutcome {
    /// The tenant containing the selected revision.
    pub tenant: String,
    /// Immutable identity allocation established by setup.
    pub setup_key: Uuid,
    /// Idempotency key of this command.
    pub key: Uuid,
    /// Operation selected by this receipt.
    pub family: &'static str,
    /// Stable ID of the command's principal or metastore.
    pub target: String,
    /// First revision containing this operation.
    pub revision: u64,
    /// Whether the selected result included an incomplete disable walk.
    pub pending: bool,
    /// True when a previous call already published this receipt.
    pub replayed: bool,
}

fn refuse(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: message.into(),
    }
}

fn invalid() -> CatalogError {
    CatalogError::Validation {
        message: "invalid tenant identity command".into(),
    }
}

impl IdentityRequest {
    fn validate(&self) -> Result<()> {
        let (_, id) = self.command.details();
        let allowed = match &self.command {
            IdentityCommand::RegisterMetastore { operation_id, .. } => {
                valid_metastore(id)
                    && !operation_id.is_nil()
                    && valid_provider(&self.issuer, &self.claim)
            }
            IdentityCommand::Setup { kind, subject, .. }
            | IdentityCommand::Onboard { kind, subject, .. } => {
                valid_principal(id)
                    && valid_binding(&self.issuer, &self.claim, subject)
                    && (matches!(kind, PrincipalKind::User | PrincipalKind::ServicePrincipal)
                        || (*kind == PrincipalKind::Workload && !self.command.is_setup()))
            }
            IdentityCommand::AdvanceDisable { revision, .. } => {
                *revision > 1 && valid_principal(id) && valid_provider(&self.issuer, &self.claim)
            }
            _ => valid_principal(id) && valid_provider(&self.issuer, &self.claim),
        };
        if !allowed
            || !valid_principal(&self.operator)
            || self.key.get_variant() != uuid::Variant::RFC4122
            || self.key.get_version_num() != 7
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn digest(&self, authority: &Authority) -> Result<String> {
        // The ordinary key and caller select a receipt and are not request
        // input. Setup must also bind them before its receipt exists.
        let mut input = serde_json::json!({
            "issuer": self.issuer,
            "claim": self.claim,
            "command": self.command,
        });
        if self.command.is_setup() {
            let fields = input.as_object_mut().ok_or_else(invalid)?;
            fields.insert("operator".into(), self.operator.clone().into());
            fields.insert("key".into(), self.key.to_string().into());
        }
        let value = serde_json::json!({"family":self.command.details().0, "input":input});
        let bytes = serde_jcs::to_vec(&value).map_err(|_| invalid())?;
        Ok(authority.record_digest(RecordDigest::Request, &bytes))
    }
}

impl IdentityCommand {
    fn details(&self) -> (&'static str, &str) {
        match self {
            Self::Setup { id, .. } => ("setup", id),
            Self::Onboard { id, .. } => ("onboard", id),
            Self::Disable { id } => ("disable", id),
            Self::AdvanceDisable { id, .. } => ("advance_disable", id),
            Self::Enable { id } => ("enable", id),
            Self::AdministratorAdd { id } => ("administrator_add", id),
            Self::AdministratorRemove { id } => ("administrator_remove", id),
            Self::RegisterMetastore { id, .. } => ("register_metastore", id),
        }
    }

    fn is_setup(&self) -> bool {
        matches!(self, Self::Setup { .. })
    }

    fn pending(&self) -> bool {
        matches!(self, Self::Disable { .. })
    }
}

struct Frozen<'a> {
    request: &'a IdentityRequest,
    actor: String,
    operation: Uuid,
    digest: String,
    occurred_at_ms: i64,
    attempt: String,
}

impl<'a> Frozen<'a> {
    async fn acknowledge(
        request: &'a IdentityRequest,
        data: Arc<dyn StorageBackend>,
    ) -> Result<Self> {
        request.validate()?;
        let scope = AuthorityScope::tenant_identity(&request.tenant)?;
        // Scope is needed for the two digests before any root exists.
        // This handle performs no storage operation.
        let authority = Authority::new(
            IdentityStorage::new(Arc::clone(&data), &request.tenant)?,
            Allocation::new(request.key, FIRST_INCARNATION),
        );
        let actor = format!("operator:{}", request.operator);
        let operation = operation_id(&authority, request.key, &actor)?;
        let digest = request.digest(&authority)?;
        let occurred_at_ms = Utc::now().timestamp_millis();
        let record = DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(&scope),
                request_id: operation.to_string(),
                principal: actor.clone(),
                securable: format!("TENANT:{}", request.tenant),
                privilege: request.command.details().0.to_ascii_uppercase(),
                reason: "offline".into(),
                allow_via: Some("operator".into()),
                watermark: digest.clone(),
                identity_cut: None,
                operation: request.command.details().0.into(),
            },
        );
        let ack = DurableAuditSink::new(data)
            .submit(DecisionAuditClass::A, &record)
            .await?;
        if ack != DecisionAuditSubmission::Accepted {
            return Err(CatalogError::AuditUnavailable);
        }
        Ok(Self {
            request,
            actor,
            operation,
            digest,
            occurred_at_ms,
            attempt: record.id().into(),
        })
    }

    async fn open(
        &self,
        registry: Arc<dyn StorageBackend>,
        data: Arc<dyn StorageBackend>,
        bucket: &str,
    ) -> Result<AllocatedTenantIdentity> {
        let request = self.request;
        if request.command.is_setup() {
            let owner = TenantIdentityProvisioner::new(
                registry,
                data,
                &request.tenant,
                bucket,
                request.key,
                &self.digest,
            )?;
            owner
                .provision_request(key_starts_new_work(
                    request.key,
                    Utc::now().timestamp_millis(),
                ))
                .await?;
            return Ok(owner.open().await?);
        }
        Ok(TenantIdentityProvisioner::open_ready(registry, data, &request.tenant, bucket).await?)
    }

    async fn prepare(
        &self,
        root: &AllocatedTenantIdentity,
        txn: &mut PointTxn,
        deployment: &disable::Deployment<'_>,
    ) -> Result<((u64, bool, bool), bool)> {
        if let Some((revision, pending)) = self.proven_receipt(root, txn).await? {
            return Ok(((revision, true, pending), false));
        }
        if !self.request.command.is_setup()
            && !key_starts_new_work(self.request.key, Utc::now().timestamp_millis())
        {
            return Err(CatalogError::OutcomeUnavailable {
                message: "identity key has no stored result and is outside its admission window"
                    .into(),
            });
        }
        let pending =
            if let IdentityCommand::AdvanceDisable { id, revision } = &self.request.command {
                Box::pin(deployment.advance(self.request, root, txn, id, *revision)).await?
            } else {
                self.request
                    .apply(root.authority(), txn, deployment)
                    .await?;
                self.request.command.pending()
            };
        self.stage_records(root, txn, pending).await?;
        Ok(((txn.revision(), false, pending), true))
    }
}

/// Execute one offline command against the tenant's checked identity root.
///
/// The caller supplies trusted operator and binding configuration and holds
/// the deployment fence during setup and metastore registration. A failure
/// after publication may leave the effect selected. Retry with identical
/// input and key.
///
/// # Errors
/// Refuses invalid requests, unacknowledged audit, conflicting reservations,
/// unavailable history, unresolved outcomes and unsafe administrator changes.
pub async fn execute(
    registry: Arc<dyn StorageBackend>,
    data: Arc<dyn StorageBackend>,
    bucket: &str,
    request: &IdentityRequest,
) -> Result<IdentityOutcome> {
    let frozen = Frozen::acknowledge(request, Arc::clone(&data)).await?;
    let root = frozen.open(registry.clone(), data.clone(), bucket).await?;
    let deployment = disable::Deployment {
        registry,
        data,
        bucket,
    };
    let ((revision, replayed, pending), mut current) = Box::pin(identity_commit(
        root.authority(),
        async |txn: &mut PointTxn| frozen.prepare(&root, txn, &deployment).await,
    ))
    .await?;
    if !matches!(frozen.proven_receipt(&root, &mut current).await, Ok(Some(selected)) if selected == (revision, pending))
    {
        return Err(CatalogError::AmbiguousAuthorityOutcome {
            message: "identity command receipt could not be confirmed".into(),
        });
    }
    let (family, target) = request.command.details();
    Ok(IdentityOutcome {
        tenant: request.tenant.clone(),
        setup_key: root.operation_id(),
        key: request.key,
        family,
        target: target.into(),
        revision,
        pending,
        replayed,
    })
}
