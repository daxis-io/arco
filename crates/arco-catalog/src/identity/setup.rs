//! Proof required before an allocated identity root can serve reads.
//!
//! The allocation fixes a UUID and a request digest, but not the operator.
//! Look up the sole audit row at revision one to address the caller-specific
//! receipt. Both point reads use the same captured revision, only on open.

use arco_indexed_state::{CapturedRevision, RecordDigest};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::records::valid_principal;
use crate::storage_allocation::AllocatedTenantIdentity;
use crate::{CatalogError, Result};

const SETUP_AUDIT: &str = "audit/00000000000000000001/00";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Audit {
    version: u32,
    commit_id: String,
    revision: u64,
    command: u8,
    restore_generation: u64,
    receipt: Uuid,
    operation_id: Uuid,
    principal: String,
    family: String,
    request_id: String,
    request_digest: String,
    occurred_at_ms: i64,
    identity: String,
    permissions: (),
    decisions: [Decision; 1],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    id: String,
    at_ms: i64,
    securable: String,
    privilege: String,
    allow_via: String,
    reason: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u32,
    key: Uuid,
    principal: String,
    family: String,
    request_digest: String,
    commit_id: String,
    revision: u64,
    command: u8,
    restore_generation: u64,
    target: String,
    // Permanent setup receipts have no replay deadline.
    replayable_until_ms: (),
    result: Stored,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    #[serde(rename = "type")]
    kind: String,
    body: Body,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    tenant: String,
    administrator: String,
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
    let identity =
        serde_json::to_vec(&(root.operation_id(), principal)).map_err(|_| unavailable())?;
    let digest = root
        .authority()
        .record_digest(RecordDigest::Operation, &identity);
    let mut bytes = [0; 16];
    hex::decode_to_slice(digest.get(..32).ok_or_else(unavailable)?, &mut bytes)
        .map_err(|_| unavailable())?;
    Ok(uuid::Builder::from_custom_bytes(bytes).into_uuid())
}

async fn read<T: DeserializeOwned + Serialize>(pin: &mut CapturedRevision, key: &str) -> Result<T> {
    let bytes = pin
        .get_many(&[key])
        .await
        .map_err(|_| unavailable())?
        .pop()
        .flatten()
        .ok_or_else(unavailable)?;
    if bytes.len() > 2048 {
        return Err(unavailable());
    }
    let row = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
    if serde_json::to_vec(&row).map_err(|_| unavailable())? != bytes {
        return Err(unavailable());
    }
    Ok(row)
}

pub(crate) async fn verify_setup(
    root: &AllocatedTenantIdentity,
    pin: &mut CapturedRevision,
) -> Result<()> {
    if pin.token().revision() == 0 {
        return Err(unavailable());
    }
    let audit: Audit = read(pin, SETUP_AUDIT).await?;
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
        || !audit
            .principal
            .strip_prefix("operator:")
            .is_some_and(valid_principal)
        || audit.operation_id != audit_operation(root, &audit.principal)?
        || audit.commit_id.len() != 64
        || !audit
            .commit_id
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        || (pin.token().revision() == 1 && pin.token().logical_id() != audit.commit_id)
    {
        return Err(unavailable());
    }
    let receipt: Receipt = read(pin, &receipt_key(root, &audit.principal)).await?;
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
        || receipt.result.kind != "setup.v1"
        || receipt.result.body.tenant != root.tenant_id()
        || !valid_principal(&receipt.result.body.administrator)
    {
        return Err(unavailable());
    }
    Ok(())
}

#[cfg(test)]
pub(crate) async fn test_root(
    identity: std::sync::Arc<dyn arco_core::storage::StorageBackend>,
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
    let audit = Audit {
        version: 1,
        commit_id: txn.logical_id().into(),
        revision: 1,
        command: 0,
        restore_generation: 0,
        receipt: root.operation_id(),
        operation_id: audit_operation(&root, actor).unwrap(),
        principal: actor.into(),
        family: "setup".into(),
        request_id: "setup".into(),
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
    let receipt = Receipt {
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
        replayable_until_ms: (),
        result: Stored {
            kind: "setup.v1".into(),
            body: Body {
                tenant: "acme".into(),
                administrator: principal.id.clone(),
            },
        },
    };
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
    use arco_core::storage::MemoryBackend;
    use std::sync::Arc;

    #[tokio::test]
    async fn setup_must_survive_packing_and_match_both_permanent_rows() {
        for damage_audit in [true, false] {
            let root = test_root(Arc::new(MemoryBackend::default())).await;
            let authority = root.authority();
            let mut pin = authority.capture_current().await.unwrap();
            let key = receipt_key(&root, "operator:bootstrap");
            let mut receipt: Receipt = read(&mut pin, &key).await.unwrap();
            let mut audit: Audit = read(&mut pin, SETUP_AUDIT).await.unwrap();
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
