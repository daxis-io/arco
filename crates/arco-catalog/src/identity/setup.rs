//! Proof required before an allocated identity root can serve reads.
//!
//! The allocation fixes a UUID and a request digest, but not the operator.
//! Look up the sole audit row at revision one to address the caller-specific
//! receipt. Only at open, prove that both cells are unchanged since revision
//! one using its exact root under the same captured HEAD.

use arco_indexed_state::{CapturedRevision, RecordDigest};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::records::valid_principal;
use crate::catalog_authority::operation_id;
use crate::storage_allocation::AllocatedTenantIdentity;
use crate::{CatalogError, Result};

const SETUP_AUDIT: &str = "audit/00000000000000000001/00";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Audit {
    pub(super) version: u32,
    pub(super) commit_id: String,
    pub(super) revision: u64,
    pub(super) command: u8,
    pub(super) restore_generation: u64,
    pub(super) receipt: Uuid,
    pub(super) operation_id: Uuid,
    pub(super) principal: String,
    pub(super) family: String,
    pub(super) request_id: String,
    pub(super) request_digest: String,
    pub(super) occurred_at_ms: i64,
    pub(super) identity: String,
    pub(super) permissions: (),
    pub(super) decisions: [Decision; 1],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    pub(super) id: String,
    pub(super) at_ms: i64,
    pub(super) securable: String,
    pub(super) privilege: String,
    pub(super) allow_via: String,
    pub(super) reason: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt<T = Body> {
    pub(super) version: u32,
    pub(super) key: Uuid,
    pub(super) principal: String,
    pub(super) family: String,
    pub(super) request_digest: String,
    pub(super) commit_id: String,
    pub(super) revision: u64,
    pub(super) command: u8,
    pub(super) restore_generation: u64,
    pub(super) target: String,
    // Permanent setup receipts have no replay deadline.
    pub(super) replayable_until_ms: Option<i64>,
    pub(super) result: Stored<T>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Stored<T> {
    #[serde(rename = "type")]
    pub(super) kind: String,
    pub(super) body: T,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Body {
    pub(super) tenant: String,
    pub(super) administrator: String,
}

fn unavailable() -> CatalogError {
    CatalogError::PreconditionFailed {
        message: "tenant setup evidence is unavailable".into(),
    }
}

fn receipt_key(root: &AllocatedTenantIdentity, principal: &str) -> String {
    let caller = root
        .authority()
        .record_digest(RecordDigest::Principal, principal.as_bytes());
    format!("receipt/{}/{caller}", root.operation_id().simple())
}

fn audit_operation(root: &AllocatedTenantIdentity, principal: &str) -> Result<Uuid> {
    operation_id(root.authority(), root.operation_id(), principal)
}

async fn read<T: DeserializeOwned + Serialize>(
    pin: &mut CapturedRevision,
    key: &str,
) -> Result<(T, String)> {
    let (bytes, commit_id) = pin
        .permanent_identity_record(key, 1)
        .await
        .map_err(|_| unavailable())?;
    if bytes.len() > 2048 {
        return Err(unavailable());
    }
    let row = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
    if serde_json::to_vec(&row).map_err(|_| unavailable())? != bytes {
        return Err(unavailable());
    }
    Ok((row, commit_id))
}

pub(super) async fn verify_setup(
    root: &AllocatedTenantIdentity,
    pin: &mut CapturedRevision,
) -> Result<Receipt> {
    if pin.token().revision() == 0 {
        return Err(unavailable());
    }
    let (audit, commit_id): (Audit, _) = read(pin, SETUP_AUDIT).await?;
    let target = format!("TENANT:{}", root.tenant_id());
    if audit.version != 1
        || audit.revision != 1
        || audit.command != 0
        || audit.restore_generation != 0
        || audit.receipt != root.operation_id()
        || audit.family != "setup"
        || audit.request_digest != root.setup_digest()
        || audit.identity != "0"
        || audit.decisions[0].securable != target
        || audit.decisions[0].privilege != "SETUP"
        || audit.decisions[0].id != audit.request_id
        || audit.decisions[0].at_ms != audit.occurred_at_ms
        || audit.decisions[0].allow_via != "operator"
        || audit.decisions[0].reason != "offline"
        || !audit
            .principal
            .strip_prefix("operator:")
            .is_some_and(valid_principal)
        || audit.operation_id != audit_operation(root, &audit.principal)?
        || audit.commit_id != commit_id
    {
        return Err(unavailable());
    }
    let (receipt, _): (Receipt, _) = read(pin, &receipt_key(root, &audit.principal)).await?;
    if receipt.version != 1
        || receipt.key != audit.receipt
        || receipt.principal != audit.principal
        || receipt.family != audit.family
        || receipt.request_digest != audit.request_digest
        || receipt.commit_id != audit.commit_id
        || receipt.revision != audit.revision
        || receipt.command != audit.command
        || receipt.restore_generation != audit.restore_generation
        || receipt.target != target
        || receipt.replayable_until_ms.is_some()
        || receipt.result.kind != "setup.v1"
        || receipt.result.body.tenant != root.tenant_id()
        || !valid_principal(&receipt.result.body.administrator)
    {
        return Err(unavailable());
    }
    Ok(receipt)
}

#[cfg(test)]
pub(crate) async fn test_root(
    identity: std::sync::Arc<dyn arco_core::storage::StorageBackend>,
) -> AllocatedTenantIdentity {
    setup_with(identity, |_, _| {}).await
}

#[cfg(test)]
async fn setup_with(
    identity: std::sync::Arc<dyn arco_core::storage::StorageBackend>,
    adjust: impl FnOnce(&mut Audit, &mut Receipt),
) -> AllocatedTenantIdentity {
    use super::records::{
        ADMINISTRATORS, Administrators, Principal, Subject, principal_key, subject_digest,
        subject_key,
    };
    use crate::metastore::events::{LifecycleState, PrincipalKind};
    use crate::storage_allocation::TenantIdentityProvisioner;
    use arco_core::storage::MemoryBackend;
    let owner = TenantIdentityProvisioner::new(
        std::sync::Arc::new(MemoryBackend::default()),
        identity,
        "acme",
        "bucket",
        Uuid::now_v7(),
        "a".repeat(64),
    )
    .unwrap();
    owner.provision().await.unwrap();
    let root = owner.open().await.unwrap();
    let authority = root.authority();
    let mut txn = authority.begin_points().await.unwrap();
    let hash = subject_digest(authority, "issuer", "sub", "alice").unwrap();
    let principal = Principal {
        id: "alice".into(),
        kind: PrincipalKind::User,
        status: LifecycleState::Active,
        subject: hash.clone(),
    };
    let subject = Subject {
        issuer: "issuer".into(),
        claim: "sub".into(),
        subject: "alice".into(),
        principal: principal.id.clone(),
    };
    let admins = Administrators {
        principals: vec![principal.id.clone()],
    };
    let actor = "operator:bootstrap";
    let mut audit = Audit {
        version: 1,
        commit_id: txn.logical_id().into(),
        revision: 1,
        command: 0,
        restore_generation: 0,
        receipt: root.operation_id(),
        operation_id: audit_operation(&root, actor).unwrap(),
        principal: actor.into(),
        family: "setup".into(),
        request_id: "initial".into(),
        request_digest: root.setup_digest().into(),
        occurred_at_ms: 1,
        identity: "0".into(),
        permissions: (),
        decisions: [Decision {
            id: "initial".into(),
            at_ms: 1,
            securable: "TENANT:acme".into(),
            privilege: "SETUP".into(),
            allow_via: "operator".into(),
            reason: "offline".into(),
        }],
    };
    let mut receipt = Receipt {
        version: 1,
        key: audit.receipt,
        principal: actor.into(),
        family: audit.family.clone(),
        request_digest: audit.request_digest.clone(),
        commit_id: audit.commit_id.clone(),
        revision: 1,
        command: 0,
        restore_generation: 0,
        target: "TENANT:acme".into(),
        replayable_until_ms: None,
        result: Stored {
            kind: "setup.v1".into(),
            body: Body {
                tenant: "acme".into(),
                administrator: principal.id.clone(),
            },
        },
    };
    adjust(&mut audit, &mut receipt);
    for (key, row) in [
        (principal_key("alice"), principal.encode().unwrap()),
        (subject_key(&hash), subject.encode().unwrap()),
        (ADMINISTRATORS.into(), admins.encode().unwrap()),
        (SETUP_AUDIT.into(), serde_json::to_vec(&audit).unwrap()),
        (
            receipt_key(&root, actor),
            serde_json::to_vec(&receipt).unwrap(),
        ),
    ] {
        txn.put(&key, row).await.unwrap();
    }
    txn.publish().await.unwrap();
    root
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::reader::IdentityReader;
    use crate::identity::records::{Metastore, metastore_key};
    use crate::state_store::indexed_capture::test_support::Backend;
    use arco_core::IdentityStorage;
    use arco_core::storage::MemoryBackend;
    use arco_indexed_state::{Allocation, Authority, FIRST_INCARNATION};
    use std::sync::Arc;

    async fn advance_past_setup(root: &AllocatedTenantIdentity) {
        let authority = root.authority();
        authority.pack().await.unwrap();
        authority.checkpoint().await.unwrap();
        let mut tx = authority.begin_points().await.unwrap();
        let registration = Metastore {
            id: "m".into(),
            operation_id: Uuid::now_v7(),
        };
        tx.put(&metastore_key("m"), registration.encode().unwrap())
            .await
            .unwrap();
        tx.publish().await.unwrap();
    }

    #[tokio::test]
    async fn setup_requires_the_decision_to_name_the_acknowledged_attempt() {
        let root = setup_with(Arc::new(MemoryBackend::default()), |audit, _| {
            audit.decisions[0].id = "another".into();
        })
        .await;
        assert!(IdentityReader::open(&root).await.is_err());
    }

    #[tokio::test]
    async fn setup_must_name_the_actual_first_commit_even_at_a_later_revision() {
        let root = setup_with(Arc::new(MemoryBackend::default()), |audit, receipt| {
            audit.commit_id = "0".repeat(64);
            receipt.commit_id.clone_from(&audit.commit_id);
        })
        .await;
        advance_past_setup(&root).await;
        assert!(IdentityReader::open(&root).await.is_err());
    }

    #[tokio::test]
    async fn setup_rows_cannot_be_rewritten_even_with_identical_bytes() {
        for change in ["pair", "administrator", "identical"] {
            let root = test_root(Arc::new(MemoryBackend::default())).await;
            advance_past_setup(&root).await;
            let authority = root.authority();
            let mut pin = authority.capture_current().await.unwrap();
            let key = receipt_key(&root, "operator:bootstrap");
            let (mut receipt, _): (Receipt, _) = read(&mut pin, &key).await.unwrap();
            let mut tx = authority.begin_points().await.unwrap();
            if change == "pair" {
                let (mut audit, _): (Audit, _) = read(&mut pin, SETUP_AUDIT).await.unwrap();
                audit.commit_id = "1".repeat(64);
                receipt.commit_id.clone_from(&audit.commit_id);
                tx.put(SETUP_AUDIT, serde_json::to_vec(&audit).unwrap())
                    .await
                    .unwrap();
            } else if change == "administrator" {
                receipt.result.body.administrator = "bob".into();
            }
            tx.put(&key, serde_json::to_vec(&receipt).unwrap())
                .await
                .unwrap();
            tx.publish().await.unwrap();
            assert!(IdentityReader::open(&root).await.is_err(), "{change}");
        }
    }

    #[tokio::test]
    async fn setup_proof_uses_only_the_captured_history_and_charges_both_versions() {
        let backend = Arc::new(Backend::default());
        let root = test_root(backend.clone()).await;
        advance_past_setup(&root).await;
        backend.counts.reset();
        IdentityReader::open(&root).await.unwrap();
        // One checked pin (HEAD and claim), even with revision one archived.
        assert_eq!(backend.counts.snapshot()[0], 2);
        let cold = Authority::new(
            IdentityStorage::new(backend.clone(), root.tenant_id()).unwrap(),
            Allocation::new(root.operation_id(), FIRST_INCARNATION),
        );
        let mut pin = cold.capture_current().await.unwrap();
        let mut tx = root.authority().begin_points().await.unwrap();
        assert!(tx.remove(SETUP_AUDIT).await.unwrap());
        tx.publish().await.unwrap();
        assert!(IdentityReader::open(&root).await.is_err());

        backend.counts.reset();
        backend
            .fail_range
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(verify_setup(&root, &mut pin.new_session()).await.is_err());
        backend
            .fail_range
            .store(false, std::sync::atomic::Ordering::SeqCst);
        verify_setup(&root, &mut pin).await.unwrap();
        assert!(pin.work().range_reads > 0);
        assert_eq!(backend.counts.snapshot()[0], 0);
        assert!(pin.get_many(&[SETUP_AUDIT; 29]).await.is_err());
        pin.get_many(&[SETUP_AUDIT; 28]).await.unwrap();
    }

    #[tokio::test]
    async fn setup_must_survive_packing_and_match_both_permanent_rows() {
        for damage_audit in [true, false] {
            let root = test_root(Arc::new(MemoryBackend::default())).await;
            let authority = root.authority();
            let mut pin = authority.capture_current().await.unwrap();
            let key = receipt_key(&root, "operator:bootstrap");
            let (mut receipt, _): (Receipt, _) = read(&mut pin, &key).await.unwrap();
            let (mut audit, _): (Audit, _) = read(&mut pin, SETUP_AUDIT).await.unwrap();
            assert_ne!(audit.operation_id, root.operation_id());
            assert_eq!(audit.operation_id.get_version_num(), 8);
            authority.pack_with_checkpoint().await.unwrap();
            assert!(IdentityReader::open(&root).await.is_ok());
            let mut tx = authority.begin_points().await.unwrap();
            if damage_audit {
                audit.operation_id = root.operation_id();
                tx.put(SETUP_AUDIT, serde_json::to_vec(&audit).unwrap())
                    .await
                    .unwrap();
            } else {
                receipt.request_digest = "f".repeat(64);
                tx.put(&key, serde_json::to_vec(&receipt).unwrap())
                    .await
                    .unwrap();
            }
            tx.publish().await.unwrap();
            assert!(IdentityReader::open(&root).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_missing_receipt_cannot_be_replaced_by_the_setup_audit_row() {
        let root = test_root(Arc::new(MemoryBackend::default())).await;
        let mut tx = root.authority().begin_points().await.unwrap();
        assert!(
            tx.remove(&receipt_key(&root, "operator:bootstrap"))
                .await
                .unwrap()
        );
        tx.publish().await.unwrap();
        assert!(IdentityReader::open(&root).await.is_err());
    }
}
