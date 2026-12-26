//! Experimental indexed schema command using the catalog's existing record codecs.
use std::future::Future;
use std::sync::OnceLock;

use arco_core::audit::{
    DecisionAuditFields, DecisionAuditKind, DecisionAuditRecord, DecisionAuditScope,
};
use arco_core::{AuthorityScope, ControlPlaneScope, ScopedAuthorityStore};
use arco_indexed_state::{Allocation, Authority, Error, PointTxn, Token, Work};
use serde::Serialize;
use serde_json::value::RawValue;

use super::commit_records::CommitSource;
use super::{
    Bytes, CATALOG_PARQUET_PROJECTION_CONSUMER_ID, CatalogError, FormatCapabilityMarkerV1,
    FrozenCommand, FrozenMutation, Instant, MutationResponseV1, ProjectionIntentV1, RETRY_BUDGET,
    ReceiptLifetime, Result, Schema, SchemaPointTxn, ScopedStorage, StateScope, StoredReceipt, Utc,
    Uuid, WriteIdentity, WriteOptions, commit_record_bytes, conflict_backoff,
    conflict_budget_exhausted, encode_json, freeze_mutation, load_receipt, resolve_catalog,
    response_schema, sleep, stage_schema, validate_name,
};
use crate::authz::access::CatalogOperation;
use crate::authz::enforce::{
    AccessRequest, CatalogAuthorizer, CatalogCaller, DecisionMode, Verdict,
};
use crate::authz::formats::cached_write_format_gate;
use crate::authz::securable::{ChainElement, SecurableChain, SecurableRef};
use crate::authz::visibility::ResolvedPath;
use crate::state_store::VersionedValue;

/// Schema command bound to one explicitly allocated indexed metastore.
pub struct IndexedSchemaWriter {
    storage: ScopedStorage,
    authority: Authority,
    immutable_reads: Option<ScopedAuthorityStore>,
    scope: StateScope,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
}

/// Result of a selected indexed schema mutation or a verified retry.
pub struct IndexedSchemaCommit {
    /// The original catalog response.
    pub schema: Schema,
    /// Exact indexed revision for experimental readback.
    pub revision: Token,
    /// Engine work across attempted publications and fresh reconciliation.
    pub work: Work,
}

fn key(bytes: &[u8]) -> String {
    format!("kv/{}", hex::encode(bytes))
}

pub(super) fn engine_error(error: Error) -> CatalogError {
    match error {
        Error::Storage(source) => source.into(),
        Error::Conflict => CatalogError::CasFailed {
            message: "indexed HEAD changed".into(),
        },
        Error::Limit(_) => CatalogError::Validation {
            message: "catalog record exceeds the indexed value limit".into(),
        },
        Error::Backpressure(message) => CatalogError::MaintenanceBackpressure {
            message: message.into(),
        },
        Error::Invalid("point absence precondition") => CatalogError::PreconditionFailed {
            message: "indexed point must be absent".into(),
        },
        other => CatalogError::storage(other),
    }
}

impl SchemaPointTxn for PointTxn {
    async fn point_get(&mut self, bytes: &[u8]) -> Result<Option<VersionedValue>> {
        Ok(self
            .get(&key(bytes))
            .await
            .map_err(engine_error)?
            .map(|(value, generation)| VersionedValue::new(Bytes::from(value), generation)))
    }

    async fn point_put(&mut self, bytes: &[u8], value: Bytes) -> Result<()> {
        self.put(&key(bytes), value.to_vec())
            .await
            .map_err(engine_error)
    }

    async fn point_assert_absent(&mut self, bytes: &[u8]) -> Result<()> {
        self.assert_absent(&key(bytes)).await.map_err(engine_error)
    }
}

struct Admitted {
    txn: PointTxn,
    catalog_id: String,
    audit: DecisionAuditRecord,
}

impl IndexedSchemaWriter {
    pub(crate) fn new(
        storage: ScopedStorage,
        immutable_reads: Option<ScopedAuthorityStore>,
        allocation: Allocation,
    ) -> Result<Self> {
        let scope = StateScope::from_authority_scope(storage.scope(), "catalog")?;
        Ok(Self {
            authority: Authority::new(storage.clone(), allocation),
            immutable_reads,
            storage,
            scope,
            active_marker: OnceLock::new(),
        })
    }

    /// Creates a schema using the existing catalog authorization and record formats.
    ///
    /// The trusted embedder must load the latest enforcing authorizer for the exact
    /// caller metastore each time it is called. The command loads it after pinning
    /// the parent and before replay or mutation, including after a stale CAS or
    /// unknown write outcome. Its allow record and projection intent publish together.
    /// Use a stable idempotency key for retries across requests.
    ///
    /// # Errors
    /// Refuses missing admission, inactive caller binding, unsupported write options,
    /// incompatible state, and writes whose outcome cannot be reconciled.
    pub async fn create_schema<Load, LoadFuture>(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
        load: Load,
    ) -> Result<IndexedSchemaCommit>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let mut frozen = freeze_schema(catalog, name, description, opts)?;
        let caller = frozen.caller.clone().ok_or_else(refused)?;
        let gate = cached_write_format_gate(&self.storage, &self.active_marker).await?;
        let identity = WriteIdentity::resolve_with(self.storage.scope(), Some(&caller), || {
            std::future::ready(Ok(gate))
        })
        .await?;
        let binding = identity
            .record_binding(frozen.family, &frozen.digest)?
            .ok_or_else(|| CatalogError::UnsupportedAuthorityFormat {
                message: "indexed schema create requires active caller-bound records".into(),
            })?;
        let started = Instant::now();
        let mut attempts = 0_u32;
        let mut work = Work::default();
        loop {
            attempts = attempts.saturating_add(1);
            let Admitted {
                mut txn,
                catalog_id,
                audit,
            } = self.admit(catalog, &caller, &load).await?;
            if let Some((response, token)) = self
                .replay(&mut txn, &frozen, binding.binding(), &catalog_id, &mut work)
                .await?
            {
                return result(response, token, work);
            }
            frozen.decision_audit = Some(Box::new(audit));
            let source = CommitSource {
                scope: self.scope.clone(),
                sequence: txn.revision(),
                manifest_id: txn.logical_id().to_string(),
            };
            let response = stage(
                &mut txn,
                &frozen,
                catalog_id,
                &source,
                &identity,
                binding.binding(),
            )
            .await?;
            let (outcome, attempt_work) =
                txn.publish_tracked_at(Utc::now().timestamp_millis()).await;
            work.add(&attempt_work);
            match outcome {
                Ok(token) if matches_source(&token, &source) => {
                    return result(response, token, work);
                }
                Ok(_) => {
                    return Err(CatalogError::InvariantViolation {
                        message: "indexed publication differs from its staged source".into(),
                    });
                }
                Err(Error::Conflict) if started.elapsed() < RETRY_BUDGET => {
                    sleep(conflict_backoff(attempts)).await;
                }
                Err(Error::Conflict) => {
                    return Err(conflict_budget_exhausted(
                        "indexed_schema",
                        attempts,
                        started,
                        RETRY_BUDGET,
                        None,
                    ));
                }
                Err(Error::Ambiguous) => {
                    let recovery = async {
                        let mut current = self.admit(catalog, &caller, &load).await?;
                        self.replay(
                            &mut current.txn,
                            &frozen,
                            binding.binding(),
                            &current.catalog_id,
                            &mut work,
                        )
                        .await
                    }
                    .await;
                    if let Ok(Some((original, token))) = recovery
                        && matches_source(&token, &source)
                        && encode_json(&original, "indexed schema replay")?
                            == encode_json(&response, "indexed schema response")?
                    {
                        return result(original, token, work);
                    }
                    return Err(CatalogError::AmbiguousAuthorityOutcome {
                        message: "indexed schema receipt could not prove the original publication"
                            .into(),
                    });
                }
                Err(error) => return Err(engine_error(error)),
            }
        }
    }

    async fn admit<Load, LoadFuture>(
        &self,
        catalog: &str,
        caller: &CatalogCaller,
        load: &Load,
    ) -> Result<Admitted>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let mut txn = begin_points(&self.authority, self.immutable_reads.as_ref()).await?;
        let (_, parent) =
            resolve_catalog(&mut txn, catalog)
                .await
                .map_err(|error| match error {
                    CatalogError::NotFound { .. } => refused(),
                    other => other,
                })?;
        let chain = SecurableChain::metastore(caller.scope().metastore_id(), None)
            .child(ChainElement::new(
                SecurableRef::catalog(&parent.id),
                parent.owner_principal_id.as_deref(),
            ))
            .map_err(|error| CatalogError::InvariantViolation {
                message: error.to_string(),
            })?;
        let request = AccessRequest::new(
            CatalogOperation::CreateSchema {
                custom_storage_root: false,
            },
            ResolvedPath::found(chain),
            txn.base_token().logical_id(),
        );
        let authorizer = load(caller.scope().clone()).await?;
        let audit = allow_record(
            &authorizer,
            caller,
            &request,
            self.storage.scope(),
            format!("CATALOG:{}", parent.id),
            "CREATE_SCHEMA",
        )
        .ok_or_else(refused)?;
        Ok(Admitted {
            txn,
            catalog_id: parent.id,
            audit,
        })
    }

    async fn replay(
        &self,
        txn: &mut PointTxn,
        frozen: &FrozenMutation,
        binding: &arco_core::ReplayBinding,
        catalog_id: &str,
        work: &mut Work,
    ) -> Result<Option<(MutationResponseV1, Token)>> {
        load_replay(
            &self.authority,
            self.immutable_reads.is_some(),
            txn,
            frozen,
            binding,
            |response| {
                if matches!(response, MutationResponseV1::Schema(schema) if schema.catalog_id == catalog_id)
                {
                    Ok(())
                } else {
                    Err(refused())
                }
            },
            work,
        )
        .await
    }
}

/// Pins the current HEAD for one attempt.
pub(super) async fn begin_points(
    authority: &Authority,
    immutable_reads: Option<&ScopedAuthorityStore>,
) -> Result<PointTxn> {
    match immutable_reads {
        Some(reads) => {
            authority
                .begin_points_with_immutable_reads(reads.clone())
                .await
        }
        None => authority.begin_points().await,
    }
    .map_err(engine_error)
}

/// Decides one attempt and returns its allow record, or nothing when refused.
pub(super) fn allow_record(
    authorizer: &CatalogAuthorizer,
    caller: &CatalogCaller,
    request: &AccessRequest<'_>,
    scope: &AuthorityScope,
    securable: String,
    privilege: &str,
) -> Option<DecisionAuditRecord> {
    if authorizer.mode() != DecisionMode::Enforce {
        return None;
    }
    let decision = authorizer.authorize(caller, request);
    let Verdict::Allow(allow_via) = decision.verdict() else {
        return None;
    };
    let evidence = decision.evidence()?;
    Some(DecisionAuditRecord::new(
        DecisionAuditKind::Allow,
        DecisionAuditFields {
            scope: DecisionAuditScope::new(scope),
            request_id: caller.request_record_id().into(),
            principal: caller.principal_id().into(),
            securable,
            privilege: privilege.into(),
            reason: "requirements_satisfied".into(),
            allow_via: Some(allow_via.as_str().into()),
            watermark: evidence.permission_watermark().into(),
            identity_cut: evidence
                .identity_cut()
                .map(|cut| cut.authority_manifest_id().into()),
            operation: request.operation().name().into(),
        },
    ))
}

/// Finds this request's receipt in the pinned revision. The caller must
/// check permissions before it reports the result or an error.
pub(super) async fn load_replay(
    authority: &Authority,
    immutable_reads: bool,
    txn: &mut PointTxn,
    frozen: &FrozenMutation,
    binding: &arco_core::ReplayBinding,
    accept: impl Fn(&MutationResponseV1) -> Result<()> + Send,
    work: &mut Work,
) -> Result<Option<(MutationResponseV1, Token)>> {
    let Some(receipt) = load_receipt(txn, &frozen.receipt_key).await? else {
        return Ok(None);
    };
    let StoredReceipt::Bound(bound) = &receipt else {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: "indexed replay requires a caller-bound receipt".into(),
        });
    };
    let source_id = bound.authority_manifest_id.clone();
    let sequence = bound.logical_sequence;
    let response = receipt.replay(frozen.family, &frozen.digest, Some(binding))?;
    accept(&response)?;
    let token = txn
        .source_token(&source_id, sequence)
        .await
        .map_err(engine_error)?;
    work.add(txn.work());
    if immutable_reads && txn.work().range_reads > 0 {
        // Replay has no publication fence after reading immutable objects.
        work.add(
            &authority
                .verify_current_root()
                .await
                .map_err(engine_error)?,
        );
    }
    Ok(Some((response, token)))
}

fn refused() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 403,
        message: "catalog schema creation is forbidden".into(),
    }
}

fn freeze_schema(
    catalog: &str,
    name: &str,
    description: Option<&str>,
    opts: WriteOptions,
) -> Result<FrozenMutation> {
    validate_name(name, "schema")?;
    if opts.if_match.is_some()
        || opts.decision_audit.is_some()
        || opts.decision_sink.is_some()
        || opts.transaction_identity.is_some()
        || opts.validated_transaction_request_hash.is_some()
    {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: "indexed schema create requires its own fresh decision and a direct write"
                .into(),
        });
    }
    let command = FrozenCommand::CreateSchema {
        id: Uuid::now_v7().to_string(),
        catalog: catalog.into(),
        name: name.into(),
        description: description.map(str::to_string),
        properties: None,
        storage_root: None,
    };
    freeze_mutation("create_schema", &command, opts)
}

async fn stage(
    txn: &mut PointTxn,
    frozen: &FrozenMutation,
    catalog_id: String,
    source: &CommitSource,
    identity: &WriteIdentity,
    binding: &arco_core::ReplayBinding,
) -> Result<MutationResponseV1> {
    let FrozenCommand::CreateSchema {
        id,
        name,
        description,
        ..
    } = &frozen.command
    else {
        return Err(CatalogError::InvariantViolation {
            message: "expected a frozen schema create".into(),
        });
    };
    let response = stage_schema(
        txn,
        id,
        catalog_id,
        name,
        description.clone(),
        None,
        None,
        Utc::now().timestamp_millis(),
        identity.owner_for_create().as_deref(),
    )
    .await?;
    stage_records(txn, frozen, &response, source, binding).await?;
    Ok(response)
}

/// Stages the caller-bound receipt and the audit intent of one mutation.
pub(super) async fn stage_records(
    txn: &mut PointTxn,
    frozen: &FrozenMutation,
    response: &MutationResponseV1,
    source: &CommitSource,
    binding: &arco_core::ReplayBinding,
) -> Result<()> {
    let (receipt, expiry, audit) = commit_record_bytes(
        frozen,
        response,
        source,
        Some(binding),
        ReceiptLifetime::default(),
    )?;
    txn.put_with_expiry(&key(&frozen.receipt_key), receipt.to_vec(), expiry)
        .await
        .map_err(engine_error)?;
    let intent = ProjectionIntentV1::from_source(
        frozen.operation_id.clone(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID.into(),
        source.scope.clone(),
        source.sequence,
        source.manifest_id.clone(),
        audit.to_vec(),
    )?;
    let intent_key = format!("outbox/{}", intent.intent_id());
    txn.assert_absent(&intent_key).await.map_err(engine_error)?;
    let bytes = encode_indexed_audit_intent(&intent)?;
    txn.put(&intent_key, bytes.to_vec())
        .await
        .map_err(engine_error)?;
    Ok(())
}

/// Indexed storage keeps the JSON audit payload inline to fit the point-value
/// budget. The logical intent retains the existing projection contract.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IndexedAuditIntent<'a> {
    contract_version: u32,
    intent_id: &'a str,
    projection_kind: &'a str,
    source_scope: &'a StateScope,
    source_logical_sequence: u64,
    source_authority_manifest_id: &'a str,
    payload: &'a RawValue,
}

fn encode_indexed_audit_intent(intent: &ProjectionIntentV1) -> Result<Bytes> {
    let payload =
        serde_json::from_slice(intent.payload()).map_err(|error| CatalogError::Serialization {
            message: format!("indexed schema audit payload: {error}"),
        })?;
    encode_json(
        &IndexedAuditIntent {
            contract_version: intent.contract_version(),
            intent_id: intent.intent_id(),
            projection_kind: intent.projection_kind(),
            source_scope: intent.source_scope(),
            source_logical_sequence: intent.source_logical_sequence(),
            source_authority_manifest_id: intent.source_authority_manifest_id(),
            payload,
        },
        "indexed schema projection intent",
    )
}

pub(super) fn matches_source(token: &Token, source: &CommitSource) -> bool {
    token.logical_id() == source.manifest_id && token.revision() == source.sequence
}

fn result(
    response: MutationResponseV1,
    revision: Token,
    work: Work,
) -> Result<IndexedSchemaCommit> {
    Ok(IndexedSchemaCommit {
        schema: response_schema(response)?,
        revision,
        work,
    })
}

#[cfg(all(test, feature = "test-utils"))]
mod tests;
