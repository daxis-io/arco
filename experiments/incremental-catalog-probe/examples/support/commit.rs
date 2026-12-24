//! Qualification owner: stage schema, production receipt and intent, publish once.

use super::production::{Indexed, key};
use arco_catalog::catalog_authority::commit_records::{
    CommitSource, FrozenSchemaCommit, SchemaCommitContext, prepare_schema_commit,
};
use arco_catalog::{CatalogError, StateScope};
use arco_core::ScopedStorage;
use arco_incremental_catalog_probe::{Authority, Error, PointTxn, Successor, Token, Work};
use bytes::Bytes;

pub(crate) struct Outcome {
    pub(crate) response: Bytes,
    pub(crate) token: Token,
    pub(crate) duplicate: bool,
    pub(crate) work: Work,
}
pub(crate) struct Pending {
    txn: PointTxn,
    response: Bytes,
    source: CommitSource,
    selected: Option<Token>,
    pub(crate) records: Vec<(String, Vec<u8>, Option<i64>)>,
}
fn storage_error(error: impl std::fmt::Display) -> CatalogError {
    CatalogError::Storage {
        message: error.to_string(),
    }
}
pub(crate) async fn prepare(
    authority: &Authority,
    storage: &ScopedStorage,
    frozen: &FrozenSchemaCommit,
) -> arco_catalog::Result<Pending> {
    prepare_inner(authority, storage, None, frozen, None).await
}

pub(crate) async fn prepare_cached(
    authority: &Authority,
    context: &SchemaCommitContext,
    frozen: &FrozenSchemaCommit,
) -> arco_catalog::Result<Pending> {
    prepare_inner(authority, context.storage(), Some(context), frozen, None).await
}

// Qualification-only: speculative validation/replay must refresh before returning a result.
#[allow(dead_code)]
pub(crate) async fn prepare_successor(
    authority: &Authority,
    context: &SchemaCommitContext,
    frozen: &FrozenSchemaCommit,
    successor: Successor,
) -> arco_catalog::Result<Pending> {
    let txn = authority
        .begin_successor(successor)
        .map_err(storage_error)?;
    match prepare_inner(
        authority,
        context.storage(),
        Some(context),
        frozen,
        Some(txn),
    )
    .await
    {
        Ok(pending) if pending.selected.is_none() => Ok(pending),
        _ => prepare_cached(authority, context, frozen).await,
    }
}

async fn prepare_inner(
    authority: &Authority,
    storage: &ScopedStorage,
    context: Option<&SchemaCommitContext>,
    frozen: &FrozenSchemaCommit,
    successor: Option<PointTxn>,
) -> arco_catalog::Result<Pending> {
    if !authority.matches_storage(storage) {
        return Err(CatalogError::InvariantViolation {
            message: "format evidence belongs to another backend/root".into(),
        });
    }
    let mut indexed = match successor {
        Some(successor) => Indexed {
            txn: successor,
            reads: Vec::new(),
            writes: Vec::new(),
        },
        None => Indexed::open(authority).await.map_err(storage_error)?,
    };
    let source = CommitSource {
        scope: StateScope::from_authority_scope(storage.scope(), "catalog")?,
        sequence: indexed.txn.revision(),
        manifest_id: indexed.txn.logical_id().into(),
    };
    let records = match context {
        Some(context) => context.prepare(&mut indexed, frozen, source).await?,
        None => prepare_schema_commit(&mut indexed, storage, frozen, source).await?,
    };
    if records.duplicate {
        let selected = indexed
            .txn
            .source_token(&records.source.manifest_id, records.source.sequence)
            .await
            .map_err(storage_error)?;
        return Ok(Pending {
            txn: indexed.txn,
            response: records.response,
            source: records.source,
            selected: Some(selected),
            records: Vec::new(),
        });
    }
    let mut writes: Vec<_> = indexed
        .writes
        .iter()
        .map(|(k, v)| (key(k), v.to_vec(), None))
        .collect();
    let (receipt_key, receipt, expiry) =
        records
            .receipt
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "new mutation has no receipt".into(),
            })?;
    indexed
        .txn
        .put_with_expiry(&key(&receipt_key), receipt.to_vec(), expiry)
        .await
        .map_err(storage_error)?;
    writes.push((key(&receipt_key), receipt.to_vec(), Some(expiry)));
    let intent = records
        .intent
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: "new mutation has no projection intent".into(),
        })?;
    let intent_key = format!("outbox/{}", intent.intent_id());
    if indexed
        .txn
        .get(&intent_key)
        .await
        .map_err(storage_error)?
        .is_some()
    {
        return Err(CatalogError::AlreadyExists {
            entity: "projection intent".into(),
            name: intent.intent_id().into(),
        });
    }
    // Retained intent IDs cannot be silently overwritten after receipt reclamation.
    indexed
        .txn
        .assert_absent(&intent_key)
        .await
        .map_err(storage_error)?;
    let bytes = serde_json::to_vec(&intent).map_err(storage_error)?;
    indexed
        .txn
        .put(&intent_key, bytes.clone())
        .await
        .map_err(storage_error)?;
    writes.push((intent_key, bytes, None));
    Ok(Pending {
        txn: indexed.txn,
        response: records.response,
        source: records.source,
        selected: None,
        records: writes,
    })
}
impl Pending {
    #[allow(dead_code)]
    pub(crate) async fn publish_successor(self) -> Result<(Outcome, Successor), Error> {
        if self.selected.is_some() {
            return Err(Error::Invalid("replay needs fresh execution"));
        }
        let (token, work, successor) = self.txn.publish_successor().await?;
        let successor =
            successor.ok_or(Error::Invalid("published, but the reply has no version"))?;
        if token.logical_id() != self.source.manifest_id || token.revision() != self.source.sequence
        {
            return Err(Error::Invalid(
                "published source differs from staged records",
            ));
        }
        Ok((
            Outcome {
                response: self.response,
                token,
                duplicate: false,
                work,
            },
            successor,
        ))
    }

    pub(crate) async fn publish(self) -> Result<Outcome, Error> {
        self.publish_tracked().await.0
    }

    async fn publish_tracked(self) -> (Result<Outcome, Error>, Work) {
        if let Some(token) = self.selected {
            let work = self.txn.work().clone();
            return (
                Ok(Outcome {
                    response: self.response,
                    token,
                    duplicate: true,
                    work: work.clone(),
                }),
                work,
            );
        }
        let (result, work) = self.txn.publish_tracked().await;
        let result = result.and_then(|token| {
            if token.logical_id() != self.source.manifest_id
                || token.revision() != self.source.sequence
            {
                return Err(Error::Invalid(
                    "published source differs from staged records",
                ));
            }
            Ok(Outcome {
                response: self.response,
                token,
                duplicate: false,
                work: work.clone(),
            })
        });
        (result, work)
    }
}

pub(crate) async fn execute(
    authority: &Authority,
    storage: &ScopedStorage,
    frozen: &FrozenSchemaCommit,
) -> arco_catalog::Result<Outcome> {
    execute_inner(authority, storage, None, frozen).await
}

pub(crate) async fn execute_cached(
    authority: &Authority,
    context: &SchemaCommitContext,
    frozen: &FrozenSchemaCommit,
) -> arco_catalog::Result<Outcome> {
    execute_inner(authority, context.storage(), Some(context), frozen).await
}

async fn execute_inner(
    authority: &Authority,
    storage: &ScopedStorage,
    context: Option<&SchemaCommitContext>,
    frozen: &FrozenSchemaCommit,
) -> arco_catalog::Result<Outcome> {
    let pending = prepare_inner(authority, storage, context, frozen, None).await?;
    let source = pending.source.clone();
    let response = pending.response.clone();
    let (result, attempted) = pending.publish_tracked().await;
    match result {
        Ok(outcome) => Ok(outcome),
        Err(Error::Ambiguous) => {
            // Recovery is read-only: an absent receipt must never submit a new candidate.
            if let Ok(recovered) = prepare_inner(authority, storage, context, frozen, None).await
                && recovered.selected.as_ref().is_some_and(|t| {
                    t.logical_id() == source.manifest_id && t.revision() == source.sequence
                })
                && recovered.response == response
            {
                let mut outcome = recovered.publish().await.map_err(storage_error)?;
                outcome.work.add(&attempted);
                return Ok(outcome);
            }
            Err(CatalogError::AmbiguousAuthorityOutcome {
                message: "indexed receipt recovery is unresolved".into(),
            })
        }
        Err(Error::Conflict) => Err(CatalogError::CasFailed {
            message: "indexed HEAD changed; reprepare the entire command".into(),
        }),
        Err(error) => Err(storage_error(error)),
    }
}
