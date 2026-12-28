//! Offline disable on the indexed catalog/schema surface. With no external
//! owners, the membership selection and completion can be one HEAD CAS.
//! Even an empty metastore needs this CAS to consume pre-disable decisions.
use arco_indexed_state::{Permissions, Token};
use serde::{Deserialize, Serialize};

use super::{
    AllocatedTenantIdentity, Authority, IdentityBinding, IdentityCut, IndexedCatalog,
    PermissionPin, PointTxn, Result, Uuid, closed,
};
use crate::catalog_authority::{indexed_commit::offline_commit, indexed_records::engine_error};
use crate::identity::setup::Audit;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Revocation {
    setup: Uuid,
    setup_digest: String,
    tenant: String,
    metastore: String,
    principal: String,
    disable_revision: u64,
    disable_commit: String,
    operator: String,
    request_id: String,
    request_digest: String,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Barrier {
    version: u8,
    source: Revocation,
    allocation: Uuid,
    membership_revision: u64,
    membership_commit: String,
    permissions: Option<Permissions>,
    revision: u64,
    commit_id: String,
}

impl Revocation {
    fn key(&self) -> String {
        format!(
            "intent/revoke/{}.{:020}",
            self.setup.simple(),
            self.disable_revision
        )
    }

    async fn selected(&self, txn: &mut PointTxn) -> Result<Option<Barrier>> {
        let Some((bytes, generation, expiry)) = txn
            .get_with_expiry(&self.key())
            .await
            .map_err(engine_error)?
        else {
            return Ok(None);
        };
        let row: Barrier = serde_json::from_slice(&bytes).map_err(|_| closed())?;
        if row.version != 1
            || row.source != *self
            || row.allocation != txn.allocation().operation_id()
            || generation != Some(row.revision)
            || expiry.is_some()
            || row.membership_revision.checked_add(1) != Some(row.revision)
            || row.permissions.as_ref().is_some_and(|old| {
                txn.permissions().is_none_or(|now| {
                    now.sequence < old.sequence || (now.sequence == old.sequence && now != old)
                })
            })
            || serde_json::to_vec(&row).map_err(|_| closed())? != bytes
        {
            return Err(closed());
        }
        txn.source_token(&row.membership_commit, row.membership_revision)
            .await
            .map_err(engine_error)?;
        txn.source_token(&row.commit_id, row.revision)
            .await
            .map_err(engine_error)?;
        Ok(Some(row))
    }

    async fn stage(&self, txn: &mut PointTxn) -> Result<(Barrier, bool)> {
        if let Some(row) = self.selected(txn).await? {
            return Ok((row, false));
        }
        let row = Barrier {
            version: 1,
            source: self.clone(),
            allocation: txn.allocation().operation_id(),
            membership_revision: txn.base_token().revision(),
            membership_commit: txn.base_token().logical_id().into(),
            permissions: txn.permissions().cloned(),
            revision: txn.revision(),
            commit_id: txn.logical_id().into(),
        };
        let bytes = serde_json::to_vec(&row).map_err(|_| closed())?;
        txn.put(&self.key(), bytes).await.map_err(engine_error)?;
        Ok((row, true))
    }
}

/// One witness suffices to refuse this surface. Only exhaustion proves absence.
/// All ranges use the *same* membership token, never a rolling latest view.
async fn no_owners(authority: &Authority, token: &Token, staged: bool) -> Result<()> {
    // Object and name tags 01 and 02, followed by kind 03 (TABLE) or
    // higher. Before the initial permission publication no objects are legal.
    let ranges: &[(&str, &str)] = if staged {
        &[("kv/", "kv0"), ("guard/", "intent/revoke/")]
    } else {
        &[
            ("kv/0103", "kv/0201"),
            ("kv/0203", "kv0"),
            // Includes table guards, hidden creates and restores. Completed
            // disable intents under intent/revoke/ are deliberately excluded.
            ("guard/3", "intent/revoke/"),
        ]
    };
    for (start, end) in ranges
        .iter()
        .copied()
        .chain([("path/table/", "path/table0"), ("table/", "table0")])
    {
        let page = authority
            .scan_at(token, start, end, 1)
            .await
            .map_err(engine_error)?;
        if !page.complete || !page.entries.is_empty() {
            return Err(closed());
        }
    }
    Ok(())
}

impl IndexedCatalog {
    async fn check_membership(
        &self,
        txn: &mut PointTxn,
        root: &AllocatedTenantIdentity,
        cut: &IdentityCut,
        binding: &IdentityBinding,
        checked: Option<&Barrier>,
    ) -> Result<()> {
        if txn.restore_generation() != 0 || txn.command() != 0 {
            return Err(closed());
        }
        txn.verify_pinned_roots().await.map_err(engine_error)?;
        self.permission_ledger
            .verify_fence_identity(root, cut, txn.allocation().operation_id(), binding)
            .await?;
        // The original proof still applies if this is precisely the CAS
        // which only added the barrier, or an unchanged replay of it. Any
        // intervening logical or policy write requires new owner evidence.
        if !checked.is_some_and(|row| {
            row.revision == txn.base_token().revision()
                && row.commit_id == txn.base_token().logical_id()
                && row.permissions.as_ref() == txn.permissions()
        }) {
            self.check_owners(txn, root.operation_id()).await?;
        }
        root.check_binding().await?;
        cut.ensure_current().map_err(|_| closed())
    }

    async fn check_owners(&self, txn: &PointTxn, setup: Uuid) -> Result<()> {
        if let Some(pin) = PermissionPin::from_txn(txn) {
            let view = self
                .permission_ledger
                .clone()
                .expect_tenant_identity(setup)
                .indexed_permissions(&pin)
                .await?;
            if !view.table_securables.is_empty()
                || view
                    .catalog_objects
                    .values()
                    .any(|row| row.object_type.eq_ignore_ascii_case("TABLE"))
                || view
                    .grants
                    .values()
                    .any(|row| row.object_type.eq_ignore_ascii_case("TABLE"))
            {
                return Err(closed());
            }
        }
        no_owners(
            &self.authority,
            txn.base_token(),
            txn.permissions().is_none(),
        )
        .await
    }

    /// The tenant worker has verified the permanent audit, request digest,
    /// pending change and exact registration at the original disable revision.
    pub(crate) async fn fence_disable(
        &self,
        root: &AllocatedTenantIdentity,
        cut: &IdentityCut,
        binding: &IdentityBinding,
        audit: &Audit,
        principal: &str,
    ) -> Result<()> {
        if self.immutable_reads.tenant.is_some()
            || !self.immutable_reads.paired(root)
            || self.scope.tenant_id() != root.tenant_id()
            || !cut.matches_root(root)
            || cut.revision() < audit.revision
            || audit.revision <= 1
            || audit.family != "disable"
        {
            return Err(closed());
        }
        let source = Revocation {
            setup: root.operation_id(),
            setup_digest: root.setup_digest().into(),
            tenant: root.tenant_id().into(),
            metastore: self.scope.metastore_id().into(),
            principal: principal.into(),
            disable_revision: audit.revision,
            disable_commit: audit.commit_id.clone(),
            operator: audit.principal.clone(),
            request_id: audit.request_id.clone(),
            request_digest: audit.request_digest.clone(),
        };
        let (selected, mut fresh) = Box::pin(offline_commit(
            &self.authority,
            Some(&self.immutable_reads),
            async |txn: &mut PointTxn| {
                self.check_membership(txn, root, cut, binding, None).await?;
                source.stage(txn).await
            },
        ))
        .await?;
        self.check_membership(&mut fresh, root, cut, binding, Some(&selected))
            .await?;
        if source.selected(&mut fresh).await?.as_ref() != Some(&selected)
            || !fresh.base_is_current().await.map_err(engine_error)?.0
        {
            return Err(closed());
        }
        cut.ensure_current().map_err(|_| closed())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arco_core::{ControlPlaneScope, ScopedStorage, storage::MemoryBackend};
    use arco_indexed_state::{Allocation, Error, FIRST_INCARNATION};

    use super::*;

    async fn empty() -> Authority {
        let scope = ControlPlaneScope::new("tenant", "main", "main").unwrap();
        let storage =
            ScopedStorage::new_metastore_scoped(Arc::new(MemoryBackend::new()), &scope).unwrap();
        let authority = Authority::new(
            storage,
            Allocation::new(Uuid::from_u128(1), FIRST_INCARNATION),
        );
        authority.initialize_empty().await.unwrap();
        authority
    }

    fn source() -> Revocation {
        Revocation {
            setup: Uuid::from_u128(2),
            setup_digest: "a".repeat(64),
            tenant: "tenant".into(),
            metastore: "main".into(),
            principal: "alice".into(),
            disable_revision: 4,
            disable_commit: "b".repeat(32),
            operator: "operator:bootstrap".into(),
            request_id: "attempt".into(),
            request_digest: "c".repeat(64),
        }
    }

    #[tokio::test]
    async fn hidden_or_orphaned_table_evidence_alone_blocks_closure() {
        for key in [
            "guard/3/id",
            "intent/create/id",
            "intent/restore/id",
            "path/table/location",
            "table/id",
            "kv/010300",
            "kv/020300",
            "kv/010400",
        ] {
            let authority = empty().await;
            let mut txn = authority.begin_points().await.unwrap();
            txn.put(key, b"{}".to_vec()).await.unwrap();
            let (token, _) = txn.publish().await.unwrap();
            assert!(no_owners(&authority, &token, false).await.is_err(), "{key}");
        }
    }

    #[tokio::test]
    async fn membership_observation_cannot_be_reused_after_an_owner_wins() {
        let authority = empty().await;
        let mut fence = authority.begin_points().await.unwrap();
        no_owners(&authority, fence.base_token(), true)
            .await
            .unwrap();
        let (_, staged) = source().stage(&mut fence).await.unwrap();
        assert!(staged);
        let mut writer = authority.begin_points().await.unwrap();
        writer.put("guard/3/id", b"{}".to_vec()).await.unwrap();
        writer.publish().await.unwrap();
        assert!(matches!(fence.publish().await, Err(Error::Conflict)));
        let mut fresh = authority.begin_points().await.unwrap();
        assert!(source().selected(&mut fresh).await.unwrap().is_none());
        assert!(
            no_owners(&authority, fresh.base_token(), false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn barrier_preserves_permissions_and_rejects_rewritten_evidence() {
        let authority = empty().await;
        let position = Permissions {
            sequence: 1,
            event_id: "granted".into(),
        };
        authority
            .begin_points()
            .await
            .unwrap()
            .publish_permissions(position.clone())
            .await
            .0
            .unwrap();
        let mut txn = authority.begin_points().await.unwrap();
        for key in [
            "kv/010100",
            "kv/010200",
            "kv/020100",
            "kv/020200",
            "guard/1/id",
            "guard/2/id",
        ] {
            txn.put(key, b"{}".to_vec()).await.unwrap();
        }
        let (membership, _) = txn.publish().await.unwrap();
        no_owners(&authority, &membership, false).await.unwrap();
        assert!(no_owners(&authority, &membership, true).await.is_err());

        let source = source();
        let mut txn = authority.begin_points().await.unwrap();
        let (barrier, staged) = source.stage(&mut txn).await.unwrap();
        assert!(staged);
        txn.publish().await.unwrap();

        let mut proof = authority.begin_points().await.unwrap();
        assert_eq!(proof.permissions(), Some(&position));
        let (replayed, staged) = source.stage(&mut proof).await.unwrap();
        assert!(!staged && barrier == replayed);
        let mut wrong = source.clone();
        wrong.principal = "bob".into();
        assert!(wrong.selected(&mut proof).await.is_err());

        // Even a byte-identical replacement no longer proves the selected
        // generation. An offline retry must leave this failure visible.
        proof
            .put(&source.key(), serde_json::to_vec(&barrier).unwrap())
            .await
            .unwrap();
        proof.publish().await.unwrap();
        let mut fresh = authority.begin_points().await.unwrap();
        assert!(source.stage(&mut fresh).await.is_err());
    }
}
