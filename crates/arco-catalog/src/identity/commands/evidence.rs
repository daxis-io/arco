//! Selection, replay and disclosure use only the command's exact HEAD.

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{
    AllocatedTenantIdentity, Frozen, PointTxn, RecordDigest, Result, identity_engine_error, refuse,
};
use crate::catalog_authority::CATALOG_RECEIPT_RETENTION_MS;
use crate::identity::setup::{Audit, Body, Decision, Receipt, Stored, verify_setup};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CommandBody {
    tenant: String,
    target: String,
    pending: bool,
}

fn encode(row: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(row).map_err(|_| refuse("cannot encode identity evidence"))?;
    if bytes.len() > 2048 {
        return Err(refuse("identity evidence exceeds the inline limit"));
    }
    Ok(bytes)
}

fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T> {
    let row = serde_json::from_slice(bytes).map_err(|_| refuse("malformed identity evidence"))?;
    if encode(&row)? != bytes {
        return Err(refuse("noncanonical identity evidence"));
    }
    Ok(row)
}

fn audit_key(revision: u64) -> String {
    format!("audit/{revision:020}/00")
}

impl Frozen<'_> {
    fn receipt_key(&self, root: &AllocatedTenantIdentity) -> String {
        let principal = root
            .authority()
            .record_digest(RecordDigest::Principal, self.actor.as_bytes());
        format!("receipt/{}/{principal}", self.request.key.simple())
    }

    fn securable(&self) -> String {
        format!("TENANT:{}", self.request.tenant)
    }

    fn audit(&self, txn: &PointTxn) -> Audit {
        let family = self.request.command.details().0;
        Audit {
            version: 1,
            commit_id: txn.logical_id().into(),
            revision: txn.revision(),
            command: 0,
            restore_generation: 0,
            receipt: self.request.key,
            operation_id: self.operation,
            principal: self.actor.clone(),
            family: family.into(),
            request_id: self.attempt.clone(),
            request_digest: self.digest.clone(),
            occurred_at_ms: self.occurred_at_ms,
            identity: txn.base_token().revision().to_string(),
            permissions: (),
            decisions: [Decision {
                id: self.attempt.clone(),
                at_ms: self.occurred_at_ms,
                securable: self.securable(),
                privilege: family.to_ascii_uppercase(),
                allow_via: "operator".into(),
                reason: "offline".into(),
            }],
        }
    }

    fn receipt<T>(&self, txn: &PointTxn, body: T, expiry: Option<i64>) -> Receipt<T> {
        let family = self.request.command.details().0;
        Receipt {
            version: 1,
            key: self.request.key,
            principal: self.actor.clone(),
            family: family.into(),
            request_digest: self.digest.clone(),
            commit_id: txn.logical_id().into(),
            revision: txn.revision(),
            command: 0,
            restore_generation: 0,
            target: self.securable(),
            replayable_until_ms: expiry,
            result: Stored {
                kind: format!("{family}.v1"),
                body,
            },
        }
    }

    pub(super) async fn stage_records(
        &self,
        root: &AllocatedTenantIdentity,
        txn: &mut PointTxn,
        pending: bool,
    ) -> Result<()> {
        let key = self.receipt_key(root);
        let audit = audit_key(txn.revision());
        txn.assert_absent(&key)
            .await
            .map_err(identity_engine_error)?;
        txn.assert_absent(&audit)
            .await
            .map_err(identity_engine_error)?;
        let tenant = self.request.tenant.clone();
        let target = self.request.command.details().1.into();
        if self.request.command.is_setup() {
            let row = self.receipt(
                txn,
                Body {
                    tenant,
                    administrator: target,
                },
                None,
            );
            txn.put(&key, encode(&row)?)
                .await
                .map_err(identity_engine_error)?;
        } else {
            let expiry = self
                .occurred_at_ms
                .saturating_add(CATALOG_RECEIPT_RETENTION_MS);
            let body = CommandBody {
                tenant,
                target,
                pending,
            };
            let row = self.receipt(txn, body, Some(expiry));
            txn.put_with_expiry(&key, encode(&row)?, expiry)
                .await
                .map_err(identity_engine_error)?;
        }
        txn.put(&audit, encode(&self.audit(txn))?)
            .await
            .map_err(identity_engine_error)
    }

    /// Verify the immutable setup proof and current result together. No
    /// separate HEAD is read between admission and conditional publication.
    pub(super) async fn proven_receipt(
        &self,
        root: &AllocatedTenantIdentity,
        txn: &mut PointTxn,
    ) -> Result<Option<(u64, bool)>> {
        let setup = self.request.command.is_setup();
        if setup && (root.operation_id() != self.request.key || root.setup_digest() != self.digest)
        {
            return Err(refuse("setup request differs from the allocation"));
        }
        if txn.base_token().revision() == 0 {
            return if setup {
                Ok(None)
            } else {
                Err(refuse("tenant setup is incomplete"))
            };
        }
        let mut base = txn.capture_base().map_err(identity_engine_error)?;
        let reservation = verify_setup(root, &mut base).await?;
        if setup {
            if reservation.principal != self.actor
                || reservation.result.body.administrator != self.request.command.details().1
            {
                return Err(refuse(
                    "setup receipt differs from the requested administrator",
                ));
            }
            return Ok(Some((1, false)));
        }
        if self.request.key == root.operation_id() && reservation.principal == self.actor {
            return Err(refuse("the key belongs to the permanent tenant setup"));
        }
        let Some((bytes, generation, expiry)) = txn
            .get_with_expiry(&self.receipt_key(root))
            .await
            .map_err(identity_engine_error)?
        else {
            return Ok(None);
        };
        let receipt: Receipt<CommandBody> = decode(&bytes)?;
        let (family, target) = self.request.command.details();
        if receipt.family != family || receipt.request_digest != self.digest {
            return Err(refuse(
                "idempotency key already used for a different identity request",
            ));
        }
        if receipt.version != 1
            || receipt.key != self.request.key
            || receipt.principal != self.actor
            || receipt.revision < 2
            || generation != Some(receipt.revision)
            || receipt.command != 0
            || receipt.restore_generation != 0
            || receipt.target != self.securable()
            || expiry.is_none()
            || expiry != receipt.replayable_until_ms
            || receipt.result.kind != format!("{family}.v1")
            || receipt.result.body.tenant != root.tenant_id()
            || receipt.result.body.target != target
        {
            return Err(refuse("identity receipt differs from its selected result"));
        }
        let source = txn
            .source_token(&receipt.commit_id, receipt.revision)
            .await
            .map_err(identity_engine_error)?;
        self.verify_audit(txn, &receipt).await?;
        let pending = match &self.request.command {
            super::IdentityCommand::AdvanceDisable { id, revision } => {
                // Replays describe this step even when a later step finished.
                super::disable::pending_at(root, &source, id, *revision).await?
            }
            command => command.pending(),
        };
        if pending != receipt.result.body.pending {
            return Err(refuse(
                "identity receipt differs from its selected progress",
            ));
        }
        Ok(Some((receipt.revision, pending)))
    }

    async fn verify_audit(&self, txn: &mut PointTxn, receipt: &Receipt<CommandBody>) -> Result<()> {
        let Some((bytes, generation, None)) = txn
            .get_with_expiry(&audit_key(receipt.revision))
            .await
            .map_err(identity_engine_error)?
        else {
            return Err(refuse("identity outcome audit unavailable"));
        };
        let audit: Audit = decode(&bytes)?;
        let [decision] = audit.decisions;
        if audit.version != 1
            || generation != Some(receipt.revision)
            || audit.commit_id != receipt.commit_id
            || audit.revision != receipt.revision
            || audit.command != 0
            || audit.restore_generation != 0
            || audit.receipt != receipt.key
            || audit.operation_id != self.operation
            || audit.principal != self.actor
            || audit.family != receipt.family
            || audit.request_digest != self.digest
            || audit.identity != (receipt.revision - 1).to_string()
            || Some(
                audit
                    .occurred_at_ms
                    .saturating_add(CATALOG_RECEIPT_RETENTION_MS),
            ) != receipt.replayable_until_ms
            || decision.securable != receipt.target
            || decision.privilege != receipt.family.to_ascii_uppercase()
            || decision.id != audit.request_id
            || decision.at_ms != audit.occurred_at_ms
            || decision.allow_via != "operator"
            || decision.reason != "offline"
        {
            return Err(refuse("identity outcome audit differs from the receipt"));
        }
        Ok(())
    }
}
