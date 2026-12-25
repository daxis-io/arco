//! Schema create on one indexed metastore, with the catalog's shared interpreter.
use std::future::Future;
use std::sync::OnceLock;

use arco_core::{ControlPlaneScope, ScopedAuthorityStore};
use arco_indexed_state::{
    Allocation, Attempt, Authority, Error, PointTxn, Resolution, Token, Work,
};
use serde::Serialize;
use serde_json::value::RawValue;

use super::indexed_permissions::pinned_permissions;
use super::indexed_records::{
    Allow, Answer, Original, Request, SchemaBody, Source, check_caller, current_owner,
    engine_error, from_stored, stage_guard, to_stored,
};
use super::{
    Bytes, CATALOG_KIND, CatalogError, FormatCapabilityMarkerV1, Instant, RETRY_BUDGET, Result,
    SCHEMA_KIND, SchemaPointTxn, ScopedStorage, Utc, Uuid, WriteOptions, conflict_backoff,
    conflict_budget_exhausted, name_index_key, require_index, response_schema, sleep, stage_schema,
    validate_name,
};
use crate::authz::access::CatalogOperation;
use crate::authz::enforce::{AccessRequest, CatalogAuthorizer, CatalogCaller};
use crate::authz::securable::{ChainElement, SecurableChain, SecurableRef};
use crate::authz::visibility::ResolvedPath;
use crate::metastore::ledger::MetastoreLedgerWatermark;
use crate::state_store::VersionedValue;
use crate::write_options::IdempotencyKey;

/// Schema command bound to one explicitly allocated indexed metastore.
pub struct IndexedSchemaWriter {
    storage: ScopedStorage,
    authority: Authority,
    immutable_reads: Option<ScopedAuthorityStore>,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
}

/// Result of a selected indexed schema mutation or a verified retry.
pub struct IndexedSchemaCommit {
    /// The JSON of a [`SchemaBody`], as it was stored with the schema.
    pub response: Box<RawValue>,
    /// Exact indexed revision for experimental readback.
    pub revision: Token,
    /// Engine work across attempted publications and fresh reconciliation.
    pub work: Work,
}

fn key(bytes: &[u8]) -> String {
    format!("kv/{}", hex::encode(bytes))
}

/// Catalog-tree rows. Names have their own encoding here, so that the shared
/// interpreter and `control/v1` stay as they are.
impl SchemaPointTxn for PointTxn {
    async fn point_get(&mut self, bytes: &[u8]) -> Result<Option<VersionedValue>> {
        self.get(&key(bytes))
            .await
            .map_err(engine_error)?
            .map(|(value, generation)| {
                Ok(VersionedValue::new(from_stored(bytes, value)?, generation))
            })
            .transpose()
    }

    async fn point_put(&mut self, bytes: &[u8], value: Bytes) -> Result<()> {
        self.put(&key(bytes), to_stored(bytes, value)?.to_vec())
            .await
            .map_err(engine_error)
    }

    async fn point_assert_absent(&mut self, bytes: &[u8]) -> Result<()> {
        self.assert_absent(&key(bytes)).await.map_err(engine_error)
    }
}

/// The input of a create. The request digest covers every field but the ID,
/// which the server draws once for all attempts.
#[derive(Serialize)]
struct NewSchema<'a> {
    #[serde(skip)]
    id: String,
    catalog: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    name: &'a str,
}

/// A write whose reply was lost, and the parent that it was authorized on.
struct Lost {
    attempt: Attempt,
    catalog_id: String,
}

/// Where a request finds its parent if no receipt names it.
#[derive(Clone, Copy)]
enum Parent<'a> {
    Named(&'a str),
    Of(&'a Lost),
}

/// One pinned and authorized attempt.
struct Admitted {
    txn: PointTxn,
    catalog_id: String,
    allow: Allow,
    /// The receipt of an earlier request with the same key.
    original: Option<Original>,
    /// The revision of the lost write, if it is proved to be published.
    published: Option<Token>,
}

impl IndexedSchemaWriter {
    pub(crate) fn new(
        storage: ScopedStorage,
        immutable_reads: Option<ScopedAuthorityStore>,
        allocation: Allocation,
    ) -> Self {
        Self {
            authority: Authority::new(storage.clone(), allocation),
            immutable_reads,
            storage,
            active_marker: OnceLock::new(),
        }
    }

    /// Creates a schema, or returns the original result of the same request.
    ///
    /// The trusted embedder must load the enforcing authorizer for exactly the
    /// given metastore and ledger position, which is the one that the pinned HEAD
    /// names. The command loads it for every attempt before replay or mutation,
    /// also after a stale CAS or an unknown write outcome. The schema and its records publish together.
    ///
    /// The idempotency key, if there is one, is the caller's canonical `UUIDv7`.
    /// Without a key there is no receipt, and a second request is a second create.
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
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        validate_name(name, "schema")?;
        check_options(&opts)?;
        let caller = opts.caller.as_ref().ok_or_else(refused)?;
        let command = NewSchema {
            id: Uuid::now_v7().to_string(),
            catalog,
            description,
            name,
        };
        let key = opts.idempotency_key.as_ref().map(IdempotencyKey::as_str);
        let request = Request::freeze(&self.authority, "create_schema", &command, caller, key)?;
        check_caller(&self.storage, &self.active_marker, caller).await?;
        let started = Instant::now();
        let mut attempts = 0_u32;
        let mut work = Work::default();
        loop {
            attempts = attempts.saturating_add(1);
            let Admitted {
                mut txn,
                catalog_id,
                allow,
                original,
                ..
            } = self
                .admit(&request, Parent::Named(catalog), caller, &load, &mut work)
                .await?;
            if let Some(original) = original {
                return replayed(original, work);
            }
            request.check_key_window()?;
            let source = Source::open(&txn);
            let answer = stage(&mut txn, &request, &command, &catalog_id, &allow).await?;
            let lost = Lost {
                attempt: txn.attempt(),
                catalog_id,
            };
            let (outcome, attempt_work) =
                txn.publish_tracked_at(Utc::now().timestamp_millis()).await;
            work.add(&attempt_work);
            match outcome {
                Ok(revision) if matches_source(&revision, &source) => {
                    return Ok(IndexedSchemaCommit {
                        response: answer.body,
                        revision,
                        work,
                    });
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
                    if let Some(proved) = self
                        .recover(&request, &lost, answer.body, caller, &load, work)
                        .await
                    {
                        return Ok(proved);
                    }
                    return Err(CatalogError::AmbiguousAuthorityOutcome {
                        message: "the indexed schema publication could not be proved".into(),
                    });
                }
                Err(error) => return Err(engine_error(error)),
            }
        }
    }

    /// Proves the result of a write whose reply was lost: by its receipt, or
    /// without a key by the commit itself. Only a caller who is still allowed
    /// may learn of it.
    async fn recover<Load, LoadFuture>(
        &self,
        request: &Request,
        lost: &Lost,
        response: Box<RawValue>,
        caller: &CatalogCaller,
        load: &Load,
        mut work: Work,
    ) -> Option<IndexedSchemaCommit>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let found = self
            .admit(request, Parent::Of(lost), caller, load, &mut work)
            .await
            .ok()?;
        if let Some(original) = found.original {
            return replayed(original, work).ok();
        }
        Some(IndexedSchemaCommit {
            response,
            revision: found.published?,
            work,
        })
    }

    /// Pins HEAD, finds an earlier result and authorizes the caller on the
    /// parent, with the owner that its guard has in this HEAD.
    ///
    /// The parent is the one of the earlier result or of the lost write, by its
    /// immutable ID. Only a new request looks up the name.
    async fn admit<Load, LoadFuture>(
        &self,
        request: &Request,
        parent: Parent<'_>,
        caller: &CatalogCaller,
        load: &Load,
        work: &mut Work,
    ) -> Result<Admitted>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let mut txn = begin_points(&self.authority, self.immutable_reads.as_ref()).await?;
        let original = request.original(&mut txn).await?;
        let published = match parent {
            Parent::Of(lost) => match txn.resolve(&lost.attempt).await.map_err(engine_error)? {
                Resolution::Published(revision) => Some(*revision),
                _ => None,
            },
            Parent::Named(_) => None,
        };
        let catalog_id = if let Some(target) = original.as_ref().and_then(Original::replay_target) {
            let id = target.strip_prefix(CATALOG_TARGET);
            Some(
                id.map(str::to_owned)
                    .ok_or_else(|| CatalogError::InvariantViolation {
                        message: "a schema receipt has another kind of target".into(),
                    })?,
            )
        } else {
            match parent {
                Parent::Of(lost) => Some(lost.catalog_id.clone()),
                Parent::Named(name) => find_catalog(&mut txn, name).await?,
            }
        };
        let owner = match &catalog_id {
            Some(id) => current_owner(&mut txn, CATALOG_KIND, id).await?,
            None => None,
        };
        // An absent parent loads permissions too, so that it costs the same
        // calls as a hidden one.
        let authorizer = pinned_permissions(&txn, caller, load).await?;
        let (Some(catalog_id), Some(owner)) = (catalog_id, owner) else {
            return Err(refused());
        };
        let chain = SecurableChain::metastore(caller.scope().metastore_id(), None)
            .child(ChainElement::new(
                SecurableRef::catalog(&catalog_id),
                Some(&owner),
            ))
            .map_err(|error| CatalogError::InvariantViolation {
                message: error.to_string(),
            })?;
        let access = AccessRequest::new(
            CatalogOperation::CreateSchema {
                custom_storage_root: false,
            },
            ResolvedPath::found(chain),
            txn.base_token().logical_id(),
        );
        let target = format!("{CATALOG_TARGET}{catalog_id}");
        let allow = Allow::decide(&authorizer, caller, &access, &target, "CREATE_SCHEMA")
            .ok_or_else(refused)?;
        if original.is_some() || published.is_some() {
            work.add(txn.work());
            if self.immutable_reads.is_some() && txn.work().range_reads > 0 {
                // An answer without a write has no publication fence after
                // reading immutable objects.
                let verified = self.authority.verify_current_root().await;
                work.add(&verified.map_err(engine_error)?);
            }
        }
        Ok(Admitted {
            txn,
            catalog_id,
            allow,
            original,
            published,
        })
    }
}

const CATALOG_TARGET: &str = "CATALOG:";

/// The ID that a catalog name has in the pinned revision.
async fn find_catalog(txn: &mut PointTxn, name: &str) -> Result<Option<String>> {
    let key = name_index_key(CATALOG_KIND, None, name);
    match require_index(txn, &key, "catalog", name).await {
        Ok(id) => Ok(Some(id)),
        Err(CatalogError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error),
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

fn refused() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 403,
        message: "catalog schema creation is forbidden".into(),
    }
}

fn check_options(opts: &WriteOptions) -> Result<()> {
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
    Ok(())
}

/// Stages every cell of one create in the open command and freezes its answer:
/// the schema, its name, its guard, the receipt if there is a key, and the
/// audit row. It only reads the parent.
async fn stage(
    txn: &mut PointTxn,
    request: &Request,
    command: &NewSchema<'_>,
    catalog_id: &str,
    allow: &Allow,
) -> Result<Answer> {
    let created = stage_schema(
        txn,
        &command.id,
        catalog_id.into(),
        command.name,
        command.description.map(str::to_string),
        None,
        None,
        request.occurred_at_ms,
        Some(&request.principal),
    )
    .await?;
    stage_guard(txn, SCHEMA_KIND, &command.id, &request.principal).await?;
    let answer = Answer::schema(&SchemaBody::new(
        command.catalog,
        response_schema(created)?,
    )?)?;
    let target = format!("{CATALOG_TARGET}{catalog_id}");
    request.stage_records(txn, &target, &answer, allow).await?;
    Ok(answer)
}

pub(super) fn matches_source(token: &Token, source: &Source) -> bool {
    token.logical_id() == source.commit_id && token.revision() == source.revision
}

fn replayed(original: Original, work: Work) -> Result<IndexedSchemaCommit> {
    let revision = original.revision.clone();
    Ok(IndexedSchemaCommit {
        response: original.answer(SchemaBody::TYPE)?,
        revision,
        work,
    })
}

#[cfg(all(test, feature = "test-utils"))]
mod tests;
