//! Catalog create and point read on one indexed metastore.
//!
//! Every attempt pins the current HEAD and reads what it needs from it. It then
//! loads a fresh enforcing decision, and only after that uses or reports a
//! receipt, a name or an error. A create also checks permissions before it
//! reads anything. A get cannot, because visibility depends on the catalog. A
//! caller who is not authorized gets
//! one fixed refusal, whatever state the metastore is in; the reason goes to
//! the server log. A create publishes the catalog, its unique name, the
//! caller-bound receipt and the allow intent in one HEAD write. Engine and
//! record formats stay behind this module.
//!
//! [`IndexedCatalog::commit`] is the commit loop. Only its calls to
//! `admit_create` and `stage_create` know which command runs, so a
//! shared loop for all commands can take it over.
use std::future::Future;
use std::sync::OnceLock;

use arco_core::audit::DecisionAuditRecord;
use arco_core::{ControlPlaneScope, ScopedAuthorityStore};
use arco_indexed_state::{Allocation, Authority, Error, PointTxn, Token, TokenKeys, Work};

use super::commit_records::CommitSource;
use super::indexed_schema::{
    allow_record, begin_points, engine_error, load_replay, matches_source, stage_records,
};
use super::{
    CATALOG_RECEIPT_RETENTION_MS, Catalog, CatalogError, CatalogRecordV1, FormatCapabilityMarkerV1,
    FrozenCommand, FrozenMutation, Instant, MutationResponseV1, RETRY_BUDGET, Result,
    ScopedStorage, StateScope, Utc, Uuid, WriteIdentity, WriteOptions, conflict_backoff,
    conflict_budget_exhausted, encode_json, freeze_mutation, resolve_catalog, response_catalog,
    sleep, stage_catalog, validate_name, validate_uuidv7,
};
use crate::authz::access::CatalogOperation;
use crate::authz::enforce::{AccessRequest, CatalogAuthorizer, CatalogCaller, DecisionMode};
use crate::authz::formats::{PermittedBinding, cached_write_format_gate};
use crate::authz::securable::{ChainElement, SecurableChain, SecurableRef, SecurableType};
use crate::authz::visibility::ResolvedPath;

/// One pinned attempt of a create.
struct Attempt {
    txn: PointTxn,
    identity: WriteIdentity,
    binding: PermittedBinding,
    /// The result of an earlier run of the same request.
    original: Option<(MutationResponseV1, Token)>,
}

/// Catalog commands bound to one explicitly allocated indexed metastore.
pub struct IndexedCatalog {
    storage: ScopedStorage,
    authority: Authority,
    immutable_reads: ScopedAuthorityStore,
    scope: StateScope,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
}

impl IndexedCatalog {
    pub(crate) fn new(
        storage: ScopedStorage,
        immutable_reads: ScopedAuthorityStore,
        allocation: Allocation,
        token_keys: Option<TokenKeys>,
    ) -> Result<Self> {
        Ok(Self {
            scope: StateScope::from_authority_scope(storage.scope(), "catalog")?,
            authority: Authority::new(storage.clone(), allocation).with_token_keys(token_keys),
            storage,
            immutable_reads,
            active_marker: OnceLock::new(),
        })
    }

    /// Creates a catalog, or returns the original result of the same request.
    ///
    /// `idempotency_key` is the caller's canonical `UUIDv7`. A key without a
    /// receipt starts a new create only while its timestamp is recent, so a
    /// key whose receipt may be gone can never run a second time.
    ///
    /// `load` must return the latest enforcing authorizer for the caller's
    /// scope. It runs twice for each attempt: before the first read of the
    /// indexed root, and after the last one before any result is used. Only a
    /// [`CatalogError::Storage`] from it is reported to the caller; other
    /// evidence errors refuse.
    ///
    /// # Errors
    /// Refuses an invalid name or key, a denied or unverifiable caller, a taken
    /// name, a key used for another request or outside its window, records over
    /// the engine limits, full
    /// unpacked history, and a publication whose outcome is unknown.
    pub async fn create_catalog<Load, LoadFuture>(
        &self,
        name: &str,
        caller: CatalogCaller,
        idempotency_key: &str,
        load: Load,
    ) -> Result<Catalog>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        validate_name(name, "catalog")?;
        let key = validate_uuidv7(idempotency_key).map_err(|error| CatalogError::Validation {
            message: error.to_string(),
        })?;
        let frozen = freeze_catalog(name, caller.clone(), key)?;
        self.commit(frozen, key, &caller, &load).await
    }

    /// Runs one frozen create until it is published, replayed or refused.
    async fn commit<Load, LoadFuture>(
        &self,
        mut frozen: FrozenMutation,
        key: Uuid,
        caller: &CatalogCaller,
        load: &Load,
    ) -> Result<Catalog>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let started = Instant::now();
        let mut attempts = 0_u32;
        loop {
            attempts = attempts.saturating_add(1);
            let (attempt, audit) = self.admit_create(&frozen, caller, load).await?;
            let Attempt {
                mut txn,
                identity,
                binding,
                original,
            } = attempt;
            if let Some((original, _)) = original {
                return response_catalog(original);
            }
            if !key_starts_new_work(key, Utc::now().timestamp_millis()) {
                return Err(CatalogError::OutcomeUnavailable {
                    message: "this Idempotency-Key has no stored result and its time is outside \
                              the retry window; use a new key for a new request"
                        .into(),
                });
            }
            frozen.decision_audit = Some(Box::new(audit));
            let source = CommitSource {
                scope: self.scope.clone(),
                sequence: txn.revision(),
                manifest_id: txn.logical_id().to_string(),
            };
            let response = stage_create(&mut txn, &frozen, &identity).await?;
            stage_records(&mut txn, &frozen, &response, &source, binding.binding()).await?;
            let (outcome, _) = txn.publish_tracked_at(Utc::now().timestamp_millis()).await;
            match outcome {
                Ok(token) if matches_source(&token, &source) => return response_catalog(response),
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
                        "indexed_catalog",
                        attempts,
                        started,
                        RETRY_BUDGET,
                        None,
                    ));
                }
                Err(Error::Ambiguous) => {
                    // Only this publication's own receipt proves success, and
                    // only a caller who is still allowed may learn of it.
                    let recovered = self.admit_create(&frozen, caller, load).await;
                    if let Ok((attempt, _)) = recovered
                        && let Some((original, token)) = attempt.original
                        && matches_source(&token, &source)
                        && encode_json(&original, "indexed catalog replay")?
                            == encode_json(&response, "indexed catalog response")?
                    {
                        return response_catalog(original);
                    }
                    return Err(CatalogError::AmbiguousAuthorityOutcome {
                        message: "indexed catalog receipt could not prove the publication".into(),
                    });
                }
                Err(error) => return Err(engine_error(error)),
            }
        }
    }

    /// Reads one catalog by name from a single pinned revision.
    ///
    /// # Errors
    /// Returns the same not-found error for an absent and a hidden catalog,
    /// and for a metastore that cannot authorize anyone. Only a caller who may
    /// create catalogs learns that the metastore itself is unusable.
    pub async fn get_catalog<Load, LoadFuture>(
        &self,
        name: &str,
        caller: &CatalogCaller,
        load: Load,
    ) -> Result<Catalog>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let not_found = || catalog_not_found(name);
        validate_name(name, "catalog").map_err(|_| not_found())?;
        let pinned = self.pin_catalog(name, caller).await;
        let Some(authorizer) = latest_permissions(&load, caller).await? else {
            return Err(not_found());
        };
        let (txn, record) = match pinned {
            Ok(pinned) => pinned,
            Err(error @ CatalogError::Storage { .. }) => return Err(error),
            Err(error)
                if self
                    .allows_create(&authorizer, caller, "unpinned")
                    .is_some() =>
            {
                return Err(error);
            }
            Err(error) => {
                tracing::warn!(%error, "the indexed metastore is unusable");
                return Err(not_found());
            }
        };
        let metastore = SecurableChain::metastore(caller.scope().metastore_id(), None);
        let path = match &record {
            Some(record) => metastore
                .child(ChainElement::new(
                    SecurableRef::catalog(&record.id),
                    record.owner_principal_id.as_deref(),
                ))
                .map(ResolvedPath::found),
            None => ResolvedPath::missing_child(metastore, SecurableType::Catalog),
        }
        .map_err(|error| CatalogError::InvariantViolation {
            message: error.to_string(),
        })?;
        // The decision runs for an absent name too, so both answers do the same work.
        let request = AccessRequest::new(
            CatalogOperation::GetDescriptive,
            path,
            txn.base_token().logical_id(),
        );
        let allowed = authorizer.mode() == DecisionMode::Enforce
            && authorizer.authorize(caller, &request).is_allowed();
        record
            .filter(|_| allowed)
            .map(Catalog::from)
            .ok_or_else(not_found)
    }

    /// Checks that the caller belongs to this metastore and that its format
    /// marker is active.
    async fn identity(&self, caller: &CatalogCaller) -> Result<WriteIdentity> {
        let gate = cached_write_format_gate(&self.storage, &self.active_marker).await?;
        let identity = WriteIdentity::resolve_with(self.storage.scope(), Some(caller), || {
            std::future::ready(Ok(gate))
        })
        .await?;
        if !identity.writes_new_formats() {
            return Err(unsupported_marker());
        }
        Ok(identity)
    }

    /// Checks current permissions, prepares one attempt and checks them again.
    ///
    /// The first check keeps a refused caller away from the indexed root, so
    /// the work done for them does not depend on what is stored. The second is
    /// the last step before a stored result or a new write, so an attempt
    /// never uses permissions that are older than what it read.
    async fn admit_create<Load, LoadFuture>(
        &self,
        frozen: &FrozenMutation,
        caller: &CatalogCaller,
        load: &Load,
    ) -> Result<(Attempt, DecisionAuditRecord)>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        self.authorize_create(caller, load, "unpinned").await?;
        let prepared = self.prepare(frozen, caller).await;
        let revision = prepared
            .as_ref()
            .map_or("unpinned", |attempt| attempt.txn.base_token().logical_id());
        let audit = self.authorize_create(caller, load, revision).await?;
        Ok((prepared?, audit))
    }

    /// Loads current permissions and returns the allow record, or refuses.
    async fn authorize_create<Load, LoadFuture>(
        &self,
        caller: &CatalogCaller,
        load: &Load,
        revision: &str,
    ) -> Result<DecisionAuditRecord>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        latest_permissions(load, caller)
            .await?
            .and_then(|authorizer| self.allows_create(&authorizer, caller, revision))
            .ok_or_else(catalog_create_forbidden)
    }

    /// The allow record of a metastore-level create decision, if allowed.
    fn allows_create(
        &self,
        authorizer: &CatalogAuthorizer,
        caller: &CatalogCaller,
        revision: &str,
    ) -> Option<DecisionAuditRecord> {
        let metastore = caller.scope().metastore_id();
        let request = AccessRequest::new(
            CatalogOperation::CreateCatalog {
                custom_storage_root: false,
            },
            ResolvedPath::found(SecurableChain::metastore(metastore, None)),
            revision,
        );
        allow_record(
            authorizer,
            caller,
            &request,
            self.storage.scope(),
            format!("METASTORE:{metastore}"),
            "CREATE_CATALOG",
        )
    }

    /// Pins the current revision, finds `name` in it and finishes every read
    /// of the indexed root, so that the caller can check permissions last.
    async fn pin_catalog(
        &self,
        name: &str,
        caller: &CatalogCaller,
    ) -> Result<(PointTxn, Option<CatalogRecordV1>)> {
        self.identity(caller).await?;
        let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
        let record = match resolve_catalog(&mut txn, name).await {
            Ok((_, record)) => Some(record),
            Err(CatalogError::NotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        if txn.work().range_reads > 0 {
            // A read has no publication fence after reading immutable objects.
            self.authority
                .verify_current_root()
                .await
                .map_err(engine_error)?;
        }
        Ok((txn, record))
    }

    /// Pins the current revision and finds this request's receipt in it. The
    /// result, also an error, is private until the caller is authorized.
    async fn prepare(&self, frozen: &FrozenMutation, caller: &CatalogCaller) -> Result<Attempt> {
        let identity = self.identity(caller).await?;
        let binding = identity
            .record_binding(frozen.family, &frozen.digest)?
            .ok_or_else(unsupported_marker)?;
        let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
        let original = load_replay(
            &self.authority,
            true,
            &mut txn,
            frozen,
            binding.binding(),
            |response| response_catalog(response.clone()).map(|_| ()),
            &mut Work::default(),
        )
        .await?;
        Ok(Attempt {
            txn,
            identity,
            binding,
            original,
        })
    }
}

/// The one answer to a caller who may not create catalogs.
#[must_use]
pub fn catalog_create_forbidden() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 403,
        message: "catalog creation is forbidden".into(),
    }
}

/// The one answer for a catalog that is absent or that the caller may not see.
#[must_use]
pub fn catalog_not_found(name: &str) -> CatalogError {
    CatalogError::NotFound {
        entity: "catalog".into(),
        name: name.into(),
    }
}

/// Loads the latest permissions, or `None` when the evidence cannot authorize
/// anyone. The reason can say whether the root exists, so it is only logged.
async fn latest_permissions<Load, LoadFuture>(
    load: &Load,
    caller: &CatalogCaller,
) -> Result<Option<CatalogAuthorizer>>
where
    Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
    LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
{
    match load(caller.scope().clone()).await {
        Ok(authorizer) => Ok(Some(authorizer)),
        Err(error @ CatalogError::Storage { .. }) => Err(error),
        Err(error) => {
            tracing::warn!(%error, "enforcing authorization is unavailable");
            Ok(None)
        }
    }
}

fn unsupported_marker() -> CatalogError {
    CatalogError::UnsupportedAuthorityFormat {
        message: "indexed catalog commands require an active format marker".into(),
    }
}

/// How long after its timestamp a key can start a new create. This is one hour
/// less than receipts are kept, to allow for clock differences.
const KEY_WINDOW_MS: i64 = CATALOG_RECEIPT_RETENTION_MS - 60 * 60 * 1000;
/// How far ahead of the server clock a key's timestamp may be.
const KEY_FUTURE_MS: i64 = 5 * 60 * 1000;

/// Whether a `UUIDv7` key without a receipt may still start a create.
fn key_starts_new_work(key: Uuid, now_ms: i64) -> bool {
    let created_ms = key
        .get_timestamp()
        .map(|time| time.to_unix())
        .and_then(|(seconds, nanos)| {
            i64::try_from(seconds)
                .ok()?
                .checked_mul(1000)?
                .checked_add(i64::from(nanos / 1_000_000))
        });
    created_ms.is_some_and(|created| {
        created >= now_ms - KEY_WINDOW_MS && created <= now_ms + KEY_FUTURE_MS
    })
}

fn freeze_catalog(name: &str, caller: CatalogCaller, key: Uuid) -> Result<FrozenMutation> {
    let opts = WriteOptions::default()
        .with_caller(caller)
        .with_idempotency_key(key.to_string());
    let command = FrozenCommand::CreateCatalog {
        id: Uuid::now_v7().to_string(),
        name: name.into(),
        description: None,
        properties: None,
        storage_root: None,
    };
    freeze_mutation("create_catalog", &command, opts)
}

async fn stage_create(
    txn: &mut PointTxn,
    frozen: &FrozenMutation,
    identity: &WriteIdentity,
) -> Result<MutationResponseV1> {
    let FrozenCommand::CreateCatalog { id, name, .. } = &frozen.command else {
        return Err(CatalogError::InvariantViolation {
            message: "expected a frozen catalog create".into(),
        });
    };
    stage_catalog(
        txn,
        id,
        name,
        None,
        None,
        None,
        Utc::now().timestamp_millis(),
        identity.owner_for_create().as_deref(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_starts_new_work_only_near_its_own_time() {
        let now = 1_800_000_000_000_i64;
        let key = |ms: i64| {
            uuid::Builder::from_unix_timestamp_millis(ms.unsigned_abs(), &[7; 10]).into_uuid()
        };
        for (created, allowed) in [
            (now, true),
            (now - KEY_WINDOW_MS, true),
            (now - KEY_WINDOW_MS - 1, false),
            (now + KEY_FUTURE_MS, true),
            (now + KEY_FUTURE_MS + 1, false),
        ] {
            assert_eq!(key_starts_new_work(key(created), now), allowed, "{created}");
        }
    }
}
