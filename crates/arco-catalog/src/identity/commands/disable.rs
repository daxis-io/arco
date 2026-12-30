//! One cursor step per acknowledged operator command. No worker owns a lease.
//! The tenant CAS consumes the exact base from which the pending row was read.
//! A metastore barrier that wins before this CAS is safe to repeat.
use std::sync::Arc;

use arco_core::{ControlPlaneScope, storage::StorageBackend};
use arco_indexed_state::{PointTxn, Token};

use super::{
    IdentityCommand, IdentityRequest, Result, identity_engine_error, operation_id, refuse,
    valid_principal,
};
use crate::authz::decision::IdentityBinding;
use crate::identity::reader::IdentityReader;
use crate::identity::records::{
    Change, ChangeState, Metastore, Principal, change_key, metastore_key, principal_key,
};
use crate::identity::setup::Audit;
use crate::metastore::events::LifecycleState;
use crate::storage_allocation::{AllocatedTenantIdentity, CatalogStorageProvisioner};

pub(super) struct Deployment<'a> {
    pub registry: Arc<dyn StorageBackend>,
    pub data: Arc<dyn StorageBackend>,
    pub bucket: &'a str,
}

fn invalid() -> crate::CatalogError {
    refuse("missing or inconsistent disable evidence")
}

fn checked(bytes: &[u8], id: &str) -> Result<Change> {
    let change = Change::decode(bytes)?;
    if change.principal != id {
        return Err(invalid());
    }
    Ok(change)
}

async fn current(txn: &mut PointTxn, id: &str, revision: u64) -> Result<Change> {
    let Some((bytes, Some(generation), None)) = txn
        .get_with_expiry(&change_key(revision, 0))
        .await
        .map_err(identity_engine_error)?
    else {
        return Err(invalid());
    };
    let change = checked(&bytes, id)?;
    if generation < revision
        || (generation == revision
            && (change.cursor.is_some() || change.state != ChangeState::Pending))
    {
        return Err(invalid());
    }
    Ok(change)
}

// Only disable rewrites a principal into the disabled state. Its generation
// is the change revision, including for records selected before this runner.
async fn disabled_revision(txn: &mut PointTxn, id: &str) -> Result<u64> {
    let Some((bytes, Some(revision), None)) = txn
        .get_with_expiry(&principal_key(id))
        .await
        .map_err(identity_engine_error)?
    else {
        return Err(invalid());
    };
    let principal = Principal::decode(&bytes)?;
    if principal.id != id || principal.status != LifecycleState::Disabled {
        return Err(invalid());
    }
    Ok(revision)
}

pub(super) async fn require_completed(txn: &mut PointTxn, id: &str) -> Result<()> {
    let revision = disabled_revision(txn, id).await?;
    if current(txn, id, revision).await?.state != ChangeState::Complete {
        return Err(refuse(
            "disable must finish before another lifecycle change",
        ));
    }
    Ok(())
}

pub(super) async fn pending_at(
    root: &AllocatedTenantIdentity,
    token: &Token,
    id: &str,
    revision: u64,
) -> Result<bool> {
    let (bytes, _) = root
        .authority()
        .get_at(token, &change_key(revision, 0))
        .await
        .map_err(identity_engine_error)?;
    Ok(checked(&bytes.ok_or_else(invalid)?, id)?.state == ChangeState::Pending)
}

async fn membership(
    request: &IdentityRequest,
    root: &AllocatedTenantIdentity,
    txn: &mut PointTxn,
    id: &str,
    revision: u64,
) -> Result<(Token, Audit)> {
    let (bytes, commit) = txn
        .capture_base()
        .map_err(identity_engine_error)?
        .permanent_identity_record(&format!("audit/{revision:020}/00"), revision)
        .await
        .map_err(identity_engine_error)?;
    let audit: Audit = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    let mut disable = request.clone();
    disable.command = IdentityCommand::Disable { id: id.into() };
    let [decision] = &audit.decisions;
    if !audit
        .principal
        .strip_prefix("operator:")
        .is_some_and(valid_principal)
        || audit.operation_id != operation_id(root.authority(), audit.receipt, &audit.principal)?
        || decision.securable != format!("TENANT:{}", root.tenant_id())
        || decision.privilege != "DISABLE"
        || decision.id != audit.request_id
        || decision.at_ms != audit.occurred_at_ms
        || decision.allow_via != "operator"
        || decision.reason != "offline"
        || audit.version != 1
        || audit.revision != revision
        || audit.command != 0
        || audit.commit_id != commit
        || audit.restore_generation != 0
        || audit.family != "disable"
        || audit.request_digest != disable.digest(root.authority())?
        || audit.identity != (revision - 1).to_string()
        || serde_json::to_vec(&audit).map_err(|_| invalid())? != bytes
    {
        return Err(invalid());
    }
    let token = txn
        .source_token(&commit, revision)
        .await
        .map_err(identity_engine_error)?;
    if !pending_at(root, &token, id, revision).await? {
        return Err(invalid());
    }
    Ok((token, audit))
}

impl Deployment<'_> {
    pub(super) async fn advance(
        &self,
        request: &IdentityRequest,
        root: &AllocatedTenantIdentity,
        txn: &mut PointTxn,
        id: &str,
        revision: u64,
    ) -> Result<bool> {
        let mut change = current(txn, id, revision).await?;
        if change.state != ChangeState::Pending {
            return Err(refuse("this disable is already complete"));
        }
        // A pre-upgrade operator could have enabled or disabled the same
        // principal again while an older change still said pending.
        if disabled_revision(txn, id).await? != revision {
            return Err(invalid());
        }
        let (selected, audit) = membership(request, root, txn, id, revision).await?;
        // '!' is the lowest admissible key byte and precedes every ID byte.
        // This excludes exactly the cursor, preserving longer IDs with that prefix.
        let start = change.cursor.as_deref().map_or_else(
            || "metastore/".into(),
            |last| format!("{}!", metastore_key(last)),
        );
        let page = root
            .authority()
            .scan_at(&selected, &start, "metastore0", 2)
            .await
            .map_err(identity_engine_error)?;
        if let Some((key, bytes)) = page.entries.first() {
            let row = Metastore::decode(bytes)?;
            if *key != metastore_key(&row.id) {
                return Err(invalid());
            }
            let reader = IdentityReader::open(root).await.map_err(|_| invalid())?;
            let cut = reader
                .read(reader.ticket(), &[])
                .await
                .map_err(|_| invalid())?;
            if cut.revision() < txn.base_token().revision()
                || !cut
                    .registered(&row.id, row.operation_id)
                    .await
                    .map_err(|_| invalid())?
            {
                return Err(invalid());
            }
            let scope = ControlPlaneScope::workspace_alias(root.tenant_id(), &row.id)?;
            let owner = CatalogStorageProvisioner::new_indexed_metastore(
                self.registry.clone(),
                self.data.clone(),
                &scope,
                self.bucket,
                row.operation_id,
            )?;
            let catalog = Box::pin(owner.open_indexed_catalog()).await?;
            let binding = IdentityBinding::new(&request.issuer, &request.claim);
            Box::pin(catalog.fence_disable(root, &cut, &binding, &audit, id)).await?;
            change.cursor = Some(row.id);
        } else if !page.complete {
            return Err(refuse("metastore scan stopped without progress"));
        }
        // Never infer exhaustion from row count alone. A second row is
        // lookahead only. Its own barrier belongs to the next operation.
        let pending = !page.complete || page.entries.len() > 1;
        if !pending {
            change.state = ChangeState::Complete;
        }
        txn.put(&change_key(revision, 0), change.encode()?)
            .await
            .map_err(identity_engine_error)?;
        Ok(pending)
    }
}
