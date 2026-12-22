//! Qualification only: production freeze/binding/receipt/audit codecs, no publication.
use super::CommitSource;
use crate::authz::formats::{FormatAccess, load_format_gate};
use crate::authz::ownership::WriteIdentity;
use crate::catalog_authority::schema_point_txn::SchemaCreateFixture;
use crate::catalog_authority::schema_point_txn::SchemaPointTxn;
use crate::catalog_authority::{
    CATALOG_PARQUET_PROJECTION_CONSUMER_ID, FrozenCommand, FrozenMutation, MutationResponseV1,
    ReceiptLifetime, StoredReceipt, commit_record_bytes, create_schema, encode_json,
    freeze_mutation, load_receipt, rename_table,
};
use crate::error::{CatalogError, Result};
use crate::{ProjectionIntentV1, StateScope, WriteOptions};
use arco_core::ScopedStorage;
use bytes::Bytes;

/// Scope-owned qualification context using the real production active-marker cache.
///
/// Only an admitted active marker is cached; pre-marker attempts reload. This is
/// format capability evidence, not an authorization or revocation decision cache.
pub struct PointCommitContext {
    storage: ScopedStorage,
    active: std::sync::OnceLock<Box<crate::authz::formats::FormatCapabilityMarkerV1>>,
}
impl PointCommitContext {
    /// Binds cache ownership to this exact backend, scope and physical prefix.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self {
            storage,
            active: std::sync::OnceLock::new(),
        }
    }
    /// Returns the cache's immutable storage binding.
    #[must_use]
    pub const fn storage(&self) -> &ScopedStorage {
        &self.storage
    }
    /// Prepares with the same active-marker reuse as the production writer.
    /// # Errors
    /// Propagates admission, scope, interpreter and record errors.
    pub async fn prepare(
        &self,
        txn: &mut impl SchemaPointTxn,
        frozen: &FrozenPointCommit,
        source: CommitSource,
    ) -> Result<PointCommitPreparation> {
        let gate =
            crate::authz::formats::cached_write_format_gate(&self.storage, &self.active).await?;
        prepare_with_gate(txn, &self.storage, frozen, source, gate).await
    }
}

/// Opaque frozen production request reused across CAS attempts.
pub struct FrozenPointCommit(FrozenMutation);

/// Staged records or an admitted original-result replay; never a durable ACK.
pub struct PointCommitPreparation {
    /// Production response bytes.
    pub response: Bytes,
    /// Original source for replay, or the candidate source for new records.
    pub source: CommitSource,
    /// True only after the production receipt admits this request binding.
    pub duplicate: bool,
    /// Receipt bytes and expiry hint, present only for a new mutation.
    pub receipt: Option<(Vec<u8>, Bytes, i64)>,
    /// Production audit projection envelope, present only for a new mutation.
    pub intent: Option<ProjectionIntentV1>,
}

/// Freezes the production command and idempotency digest for qualification.
///
/// The command's free owner field is ignored; existing caller/format rules decide ownership.
/// # Errors
/// Returns production command encoding errors; class-B policy audit is not qualified here.
pub fn freeze_schema_commit(
    command: SchemaCreateFixture<'_>,
    options: WriteOptions,
) -> Result<FrozenPointCommit> {
    let frozen_command = FrozenCommand::CreateSchema {
        id: command.id.into(),
        catalog: command.catalog.into(),
        name: command.name.into(),
        description: command.description,
        properties: command.properties,
        storage_root: command.storage_root,
    };
    freeze_point_commit(
        "create_schema",
        &frozen_command,
        command.occurred_at_ms,
        options,
    )
}

/// Freezes the stock table rename and binds its ordinary idempotency record.
///
/// # Errors
/// Refuses unsupported options and propagates production freeze errors.
pub fn freeze_rename_commit(
    catalog: &str,
    schema: &str,
    name: &str,
    new_name: &str,
    occurred_at_ms: i64,
    options: WriteOptions,
) -> Result<FrozenPointCommit> {
    freeze_point_commit(
        "rename_table",
        &FrozenCommand::RenameTable {
            catalog: catalog.into(),
            schema: schema.into(),
            name: name.into(),
            new_name: new_name.into(),
        },
        occurred_at_ms,
        options,
    )
}

fn freeze_point_commit(
    family: &'static str,
    command: &FrozenCommand,
    occurred_at_ms: i64,
    options: WriteOptions,
) -> Result<FrozenPointCommit> {
    if options.decision_audit.is_some()
        || options.decision_sink.is_some()
        || options.if_match.is_some()
        || options.transaction_identity.is_some()
    {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: "indexed class-B audit, decision sinks, snapshot preconditions and participant writes are not qualified".into(),
        });
    }
    let mut frozen = freeze_mutation(family, command, options)?;
    frozen.occurred_at_ms = occurred_at_ms;
    Ok(FrozenPointCommit(frozen))
}

/// Prepares actual production record bytes through a pinned point transaction.
///
/// Loads the real format gate and validates caller scope on every attempt. This
/// preserves write identity rules, not an ACL authorization decision. The caller
/// must stage both returned records and publish once, or discard on any error.
/// # Errors
/// Propagates scope, format, receipt admission, interpreter and codec failures.
pub async fn prepare_point_commit(
    txn: &mut impl SchemaPointTxn,
    storage: &ScopedStorage,
    frozen: &FrozenPointCommit,
    source: CommitSource,
) -> Result<PointCommitPreparation> {
    let gate = load_format_gate(storage, FormatAccess::Write).await?;
    prepare_with_gate(txn, storage, frozen, source, gate).await
}

async fn prepare_with_gate(
    txn: &mut impl SchemaPointTxn,
    storage: &ScopedStorage,
    frozen: &FrozenPointCommit,
    source: CommitSource,
    gate: crate::authz::formats::FormatGate,
) -> Result<PointCommitPreparation> {
    let frozen = &frozen.0;
    let expected_scope = StateScope::from_authority_scope(storage.scope(), "catalog")?;
    if source.scope != expected_scope
        || source.sequence == 0
        || source.manifest_id.trim().is_empty()
    {
        return Err(CatalogError::InvariantViolation {
            message: "indexed commit source differs from authority scope".into(),
        });
    }
    let owners_allowed = crate::authz::formats::new_format_permit(&gate, storage.scope()).is_some();
    let identity = WriteIdentity::resolve_with(storage.scope(), frozen.caller.as_ref(), || {
        std::future::ready(Ok(gate))
    })
    .await?;
    let request_binding = identity.request_binding(frozen.family, &frozen.digest)?;
    if let Some(receipt) = load_receipt(txn, &frozen.receipt_key).await? {
        let (manifest_id, sequence) = match &receipt {
            StoredReceipt::Unbound(r) => (r.authority_manifest_id.clone(), r.logical_sequence),
            StoredReceipt::Bound(r) => (r.authority_manifest_id.clone(), r.logical_sequence),
        };
        let response = receipt.replay(frozen.family, &frozen.digest, request_binding.as_ref())?;
        return Ok(PointCommitPreparation {
            response: encode_json(&response, "point commit replay")?,
            source: CommitSource {
                manifest_id,
                sequence,
                scope: expected_scope,
            },
            duplicate: true,
            receipt: None,
            intent: None,
        });
    }
    let response = interpret_point_command(txn, frozen, &identity, owners_allowed).await?;
    let binding = identity.record_binding(frozen.family, &frozen.digest)?;
    let (receipt, expiry, audit) = commit_record_bytes(
        frozen,
        &response,
        &source,
        binding
            .as_ref()
            .map(crate::authz::formats::PermittedBinding::binding),
        ReceiptLifetime::default(),
    )?;
    let intent = ProjectionIntentV1::from_source(
        frozen.operation_id.clone(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID.into(),
        source.scope.clone(),
        source.sequence,
        source.manifest_id.clone(),
        audit.to_vec(),
    )?;
    Ok(PointCommitPreparation {
        response: encode_json(&response, "point commit response")?,
        source,
        duplicate: false,
        receipt: Some((frozen.receipt_key.clone(), receipt, expiry)),
        intent: Some(intent),
    })
}

async fn interpret_point_command(
    txn: &mut impl SchemaPointTxn,
    frozen: &FrozenMutation,
    identity: &WriteIdentity,
    owners_allowed: bool,
) -> Result<MutationResponseV1> {
    match &frozen.command {
        FrozenCommand::CreateSchema {
            id,
            catalog,
            name,
            description,
            properties,
            storage_root,
        } => {
            let owner = identity.owner_for_create();
            if owner.is_some() && !owners_allowed {
                return Err(CatalogError::InvariantViolation {
                    message: "owner without format permit".into(),
                });
            }
            create_schema(
                txn,
                id,
                catalog,
                name,
                description.clone(),
                properties.clone(),
                storage_root.clone(),
                frozen.occurred_at_ms,
                owner.as_deref(),
            )
            .await
        }
        FrozenCommand::RenameTable {
            catalog,
            schema,
            name,
            new_name,
        } => {
            rename_table(
                txn,
                catalog,
                schema,
                name,
                new_name,
                frozen.occurred_at_ms,
                owners_allowed,
            )
            .await
        }
        _ => Err(CatalogError::InvariantViolation {
            message: "unsupported point commit fixture".into(),
        }),
    }
}

impl FrozenPointCommit {
    /// The production receipt key bound to the frozen request.
    #[must_use]
    pub fn receipt_key(&self) -> &[u8] {
        &self.0.receipt_key
    }

    /// The projection intent identity bound to the frozen request.
    #[must_use]
    pub fn intent_id(&self) -> &str {
        &self.0.operation_id
    }

    /// Runs this fixture request through the stock format-9 writer and retry loop.
    ///
    /// # Errors
    /// Returns the stock writer's admission, validation or publication error.
    pub async fn execute_stock(
        self,
        authority: &super::super::ControlCatalogAuthority,
    ) -> Result<Bytes> {
        let occurred_at_ms = self.0.occurred_at_ms;
        let response = Box::pin(authority.execute_mutation(self.0, Some(occurred_at_ms))).await?;
        encode_json(&response, "stock point commit response")
    }

    /// Checks a stock receipt, catalog row, name entry and intent at a known revision.
    ///
    /// # Errors
    /// Refuses missing or inconsistent records and unauthenticated history.
    pub async fn verify_stock(
        &self,
        store: &crate::state_store::ControlMvpStateStore,
        sequence: u64,
        expected: &[u8],
    ) -> Result<()> {
        use super::super::{
            MutationResponseV1, SCHEMA_KIND, TABLE_KIND, name_index_key, object_key,
        };
        use crate::state_store::ArcoStateReader;
        let mismatch = || CatalogError::InvariantViolation {
            message: "stock exact revision differs from acknowledgement".into(),
        };
        let history = store.migration_revisions(Some(0), 32).await?;
        let (token, _) = history
            .revisions
            .into_iter()
            .find(|(token, _)| token.logical_sequence() == sequence)
            .ok_or_else(mismatch)?;
        let reader = store.read_at(token.clone()).await?;
        let receipt = reader
            .get(&self.0.receipt_key)
            .await?
            .ok_or_else(mismatch)?;
        let StoredReceipt::Bound(receipt) = StoredReceipt::decode(&receipt)? else {
            return Err(mismatch());
        };
        if receipt.logical_sequence != sequence
            || receipt.authority_manifest_id != token.authority_manifest_id()
            || serde_json::to_value(&receipt.response)
                .map_err(|e| super::super::serialization_error(&e))?
                != serde_json::from_slice::<serde_json::Value>(expected)
                    .map_err(|e| super::super::serialization_error(&e))?
        {
            return Err(mismatch());
        }
        let (key, name, id, encoded) = match (receipt.response, &self.0.command) {
            (MutationResponseV1::Schema(schema), FrozenCommand::CreateSchema { .. }) => (
                object_key(SCHEMA_KIND, &schema.id),
                name_index_key(SCHEMA_KIND, Some(&schema.catalog_id), &schema.name),
                schema.id.clone(),
                encode_json(&schema, "stock exact schema")?,
            ),
            (MutationResponseV1::Table(table), FrozenCommand::RenameTable { name, .. }) => {
                if name != &table.name
                    && reader
                        .get(&name_index_key(TABLE_KIND, Some(&table.schema_id), name))
                        .await?
                        .is_some()
                {
                    return Err(mismatch());
                }
                (
                    object_key(TABLE_KIND, &table.id),
                    name_index_key(TABLE_KIND, Some(&table.schema_id), &table.name),
                    table.id.clone(),
                    encode_json(&table, "stock exact table")?,
                )
            }
            _ => return Err(mismatch()),
        };
        if reader.get(&key).await? != Some(encoded)
            || reader.get(&name).await?.as_deref() != Some(id.as_bytes())
        {
            return Err(mismatch());
        }
        let intents = store.projection_outbox_at(token.clone()).await?;
        let mut matching = 0;
        for row in intents {
            let intent: ProjectionIntentV1 = serde_json::from_slice(row.payload())
                .map_err(|error| super::super::serialization_error(&error))?;
            if intent.intent_id() == self.0.operation_id
                && intent.source_logical_sequence() == sequence
                && intent.source_authority_manifest_id() == token.authority_manifest_id()
            {
                matching += 1;
            }
        }
        if matching != 1 {
            return Err(mismatch());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "synthetic unsupported-input fixtures")]
    use super::*;
    use crate::write_options::{CatalogTransactionIdentity, DecisionSink, SnapshotVersion};
    use crate::writer::CatalogTransactionRequest;
    use arco_core::audit::{
        DecisionAuditFields, DecisionAuditKind, DecisionAuditRecord, DecisionAuditScope,
        DurableAuditSink,
    };
    use arco_core::storage::StorageBackend;
    use std::sync::Arc;

    #[tokio::test]
    async fn every_unsupported_option_is_rejected_before_freezing_or_side_effects() {
        let backend = Arc::new(arco_core::MemoryBackend::new());
        let scope = arco_core::AuthorityScope::workspace("tenant", "workspace").unwrap();
        let decision = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(&scope),
                request_id: "fixture".into(),
                principal: "alice".into(),
                securable: "fixture".into(),
                privilege: "CREATE_SCHEMA".into(),
                reason: "fixture-only".into(),
                allow_via: None,
                watermark: "1".into(),
                identity_cut: None,
                operation: "create_schema".into(),
            },
        );
        let sink = WriteOptions {
            decision_sink: Some(DecisionSink::new(Arc::new(DurableAuditSink::new(
                backend.clone(),
            )))),
            ..WriteOptions::default()
        };
        let snapshot = WriteOptions {
            if_match: Some(SnapshotVersion::new(1)),
            ..WriteOptions::default()
        };
        // Deliberately non-authorizing fixture: presence must be refused, never interpreted.
        let participant = WriteOptions {
            transaction_identity: Some(CatalogTransactionIdentity {
                tx_id: "fixture".into(),
                request_hash: "fixture".into(),
                tenant_id: "tenant".into(),
                workspace_id: "workspace".into(),
                request_id: "fixture".into(),
                idempotency_key: "fixture".into(),
                handle_id: "fixture".into(),
                ordinal: 1,
                staged_sha256: "fixture".into(),
                reviewed_request: CatalogTransactionRequest::CreateSchema {
                    catalog: "parent".into(),
                    schema: "new".into(),
                    description: None,
                },
                mutation_authorized: false,
            }),
            ..WriteOptions::default()
        };
        for (label, options) in [
            (
                "policy audit",
                WriteOptions::default().with_decision_audit(decision),
            ),
            ("decision sink", sink),
            ("snapshot", snapshot),
            ("participant", participant),
        ] {
            let command = SchemaCreateFixture {
                id: "id",
                catalog: "parent",
                name: "new",
                description: None,
                properties: None,
                storage_root: None,
                occurred_at_ms: 1,
                owner: None,
            };
            assert!(
                matches!(
                    freeze_schema_commit(command, options),
                    Err(CatalogError::UnsupportedAuthorityFormat { .. })
                ),
                "{label}"
            );
            assert!(
                backend.list("").await.unwrap().is_empty(),
                "{label} wrote an object"
            );
        }
    }
}
