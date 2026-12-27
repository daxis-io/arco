//! Catalog create and point read on one indexed metastore.
//!
//! Every attempt pins the current HEAD, loads exactly the permissions that this
//! HEAD names and reads the rest from the same HEAD. A create is authorized
//! before it reads a tree. A get cannot be, because visibility depends on the
//! catalog. A caller who is not authorized gets one fixed refusal, whatever the
//! trees hold; the reason goes to the server log. If HEAD itself cannot be used,
//! nobody can be authorized, and every caller gets the same error. A create publishes the catalog, its unique name, its guard,
//! the caller's receipt and the audit row in one HEAD write. Engine and
//! record formats stay behind this module.
//!
//! [`IndexedCatalog::commit`] is the commit loop. Only its calls to
//! `admit_create` and `stage_create` know which command runs, so a
//! shared loop for all commands can take it over.
use std::future::Future;
use std::sync::OnceLock;

use arco_core::{ControlPlaneScope, ScopedAuthorityStore};
use arco_indexed_state::{Allocation, Authority, Error, PointTxn};
use serde::Serialize;
use serde_json::value::RawValue;

use super::indexed_permissions::pinned_permissions;
use super::indexed_records::{
    Allow, Answer, CatalogBody, Original, Request, Source, check_caller, current_owner,
    engine_error, stage_guard,
};
use super::indexed_schema::{begin_points, matches_source};
use super::{
    CATALOG_KIND, CatalogError, CatalogRecordV1, FormatCapabilityMarkerV1, Instant, RETRY_BUDGET,
    Result, ScopedStorage, Utc, Uuid, conflict_backoff, conflict_budget_exhausted, resolve_catalog,
    response_catalog, sleep, stage_catalog, validate_name,
};
use crate::authz::access::CatalogOperation;
use crate::authz::enforce::{AccessRequest, CatalogAuthorizer, CatalogCaller, DecisionMode};
use crate::authz::securable::{ChainElement, SecurableChain, SecurableRef, SecurableType};
use crate::authz::visibility::ResolvedPath;
use crate::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};

/// One pinned attempt of a create.
struct Attempt {
    txn: PointTxn,
    /// The receipt of an earlier request with the same key.
    original: Option<Original>,
}

/// The input of a create. The request digest covers every field but the ID,
/// which the server draws once for all attempts.
#[derive(Serialize)]
struct NewCatalog<'a> {
    #[serde(skip)]
    id: String,
    name: &'a str,
}

/// Catalog commands bound to one explicitly allocated indexed metastore.
pub struct IndexedCatalog {
    pub(super) scope: ControlPlaneScope,
    storage: ScopedStorage,
    pub(super) authority: Authority,
    immutable_reads: ScopedAuthorityStore,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
    /// The workspace ledger next to the root, which requests load.
    pub(super) permission_ledger: MetastoreLedger,
}

impl IndexedCatalog {
    pub(crate) fn new(
        scope: ControlPlaneScope,
        storage: ScopedStorage,
        immutable_reads: ScopedAuthorityStore,
        allocation: Allocation,
        permission_ledger: MetastoreLedger,
    ) -> Self {
        Self {
            scope,
            authority: Authority::new(storage.clone(), allocation),
            storage,
            immutable_reads,
            active_marker: OnceLock::new(),
            permission_ledger,
        }
    }

    /// Creates a catalog, or returns the original result of the same request.
    ///
    /// The result is the JSON of a [`CatalogBody`]. It was stored with the
    /// catalog, so every reply to this request has the same bytes.
    ///
    /// `idempotency_key` is the caller's canonical `UUIDv7`. A key without a
    /// receipt starts a new create only while its timestamp is recent, so a
    /// key whose receipt may be gone can never run a second time.
    ///
    /// `load` must return the enforcing authorizer for exactly the given scope
    /// and ledger position. It runs once for each attempt, after HEAD is pinned
    /// and before any other read of the indexed root. Only a
    /// [`CatalogError::Storage`] from it is reported to the caller; other
    /// evidence errors refuse.
    ///
    /// # Errors
    /// Refuses an invalid name or key, a denied or unverifiable caller, a taken
    /// name, a key used for another request or outside its window, records over
    /// their limits, full unpacked history, and a publication whose outcome is unknown.
    pub async fn create_catalog<Load, LoadFuture>(
        &self,
        name: &str,
        caller: CatalogCaller,
        idempotency_key: &str,
        load: Load,
    ) -> Result<Box<RawValue>>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        validate_name(name, "catalog")?;
        let command = NewCatalog {
            id: Uuid::now_v7().to_string(),
            name,
        };
        let request = Request::freeze(
            &self.authority,
            "create_catalog",
            &command,
            &caller,
            Some(idempotency_key),
        )?;
        self.commit(&request, &command, &caller, &load).await
    }

    /// Runs one frozen create until it is published, replayed or refused.
    async fn commit<Load, LoadFuture>(
        &self,
        request: &Request,
        command: &NewCatalog<'_>,
        caller: &CatalogCaller,
        load: &Load,
    ) -> Result<Box<RawValue>>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let started = Instant::now();
        let mut attempts = 0_u32;
        loop {
            attempts = attempts.saturating_add(1);
            let (Attempt { mut txn, original }, allow) =
                self.admit_create(request, caller, load).await?;
            if let Some(original) = original {
                return original.answer(CatalogBody::TYPE);
            }
            request.check_key_window()?;
            let source = Source::open(&txn);
            let answer = stage_create(&mut txn, request, command).await?;
            request
                .stage_records(&mut txn, &metastore_target(caller), &answer, &allow)
                .await?;
            let (outcome, _) = txn.publish_tracked_at(Utc::now().timestamp_millis()).await;
            match outcome {
                Ok(token) if matches_source(&token, &source) => return Ok(answer.body),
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
                    // Only the receipt of this request proves success, and only
                    // a caller who is still allowed may learn of it.
                    if let Ok((attempt, _)) = self.admit_create(request, caller, load).await
                        && let Some(original) = attempt.original
                        && let Ok(stored) = original.answer(CatalogBody::TYPE)
                    {
                        return Ok(stored);
                    }
                    return Err(CatalogError::AmbiguousAuthorityOutcome {
                        message: "indexed catalog receipt could not prove the publication".into(),
                    });
                }
                Err(error) => return Err(engine_error(error)),
            }
        }
    }

    /// Reads one catalog by name from a single pinned revision. Visibility
    /// depends on its current guard, not on the owner in its row.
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
    ) -> Result<CatalogBody>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let not_found = || catalog_not_found(name);
        validate_name(name, "catalog").map_err(|_| not_found())?;
        let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
        let Some(authorizer) = admitted_permissions(&txn, caller, &load).await? else {
            return Err(not_found());
        };
        let found = match self.find_catalog(&mut txn, name, caller).await {
            Ok(found) => found,
            Err(error @ CatalogError::Storage { .. }) => return Err(error),
            Err(error) if Self::allows_create(&authorizer, caller, "unpinned").is_some() => {
                return Err(error);
            }
            Err(error) => {
                tracing::warn!(%error, "the indexed metastore is unusable");
                return Err(not_found());
            }
        };
        let metastore = SecurableChain::metastore(caller.scope().metastore_id(), None);
        let path = match &found {
            Some((record, owner)) => metastore
                .child(ChainElement::new(
                    SecurableRef::catalog(&record.id),
                    Some(owner),
                ))
                .map(ResolvedPath::found),
            None => ResolvedPath::missing_child(metastore, SecurableType::Catalog),
        }
        .map_err(|error| CatalogError::InvariantViolation {
            message: error.to_string(),
        })?;
        // The decision runs for an absent name too, and both answers are equal. The
        // reads can differ: only a name that exists has a row and a guard to read,
        // which need requests of their own if they are neither cached nor in HEAD.
        let request = AccessRequest::new(
            CatalogOperation::GetDescriptive,
            path,
            txn.base_token().logical_id(),
        );
        let allowed = authorizer.mode() == DecisionMode::Enforce
            && authorizer.authorize(caller, &request).is_allowed();
        let (record, _) = found.filter(|_| allowed).ok_or_else(not_found)?;
        CatalogBody::new(record.into())
    }

    /// Pins HEAD, authorizes the caller at the position that it names, and only
    /// then finds this request's receipt.
    ///
    /// The decision needs no tree data, so a refused caller costs one HEAD read
    /// whatever is stored. A new position is a new HEAD, so a write that was
    /// prepared before it fails and is authorized again.
    async fn admit_create<Load, LoadFuture>(
        &self,
        request: &Request,
        caller: &CatalogCaller,
        load: &Load,
    ) -> Result<(Attempt, Allow)>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
        let allow = admitted_permissions(&txn, caller, load)
            .await?
            .and_then(|authorizer| {
                Self::allows_create(&authorizer, caller, txn.base_token().logical_id())
            })
            .ok_or_else(catalog_create_forbidden)?;
        check_caller(&self.storage, &self.active_marker, caller).await?;
        let original = request.original(&mut txn).await?;
        if original.is_some() {
            self.verify_after_reads(&txn).await?;
        }
        Ok((Attempt { txn, original }, allow))
    }

    /// The evidence of a metastore-level create decision, if allowed.
    fn allows_create(
        authorizer: &CatalogAuthorizer,
        caller: &CatalogCaller,
        revision: &str,
    ) -> Option<Allow> {
        let metastore = caller.scope().metastore_id();
        let request = AccessRequest::new(
            CatalogOperation::CreateCatalog {
                custom_storage_root: false,
            },
            ResolvedPath::found(SecurableChain::metastore(metastore, None)),
            revision,
        );
        Allow::decide(
            authorizer,
            caller,
            &request,
            &metastore_target(caller),
            "CREATE_CATALOG",
        )
    }

    /// Finds `name` and its owner in the pinned revision and finishes every read
    /// of the indexed root. A catalog without a usable guard counts as absent.
    async fn find_catalog(
        &self,
        txn: &mut PointTxn,
        name: &str,
        caller: &CatalogCaller,
    ) -> Result<Option<(CatalogRecordV1, String)>> {
        check_caller(&self.storage, &self.active_marker, caller).await?;
        let found = match resolve_catalog(txn, name).await {
            Ok((_, record)) => current_owner(txn, CATALOG_KIND, &record.id)
                .await?
                .map(|owner| (record, owner)),
            Err(CatalogError::NotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        self.verify_after_reads(txn).await?;
        Ok(found)
    }

    /// An answer without a write has no publication fence, so the root is
    /// checked again after reading immutable objects.
    async fn verify_after_reads(&self, txn: &PointTxn) -> Result<()> {
        if txn.work().range_reads > 0 {
            self.authority
                .verify_current_root()
                .await
                .map_err(engine_error)?;
        }
        Ok(())
    }
}

/// The object on which a create is authorized. A metastore has no guard.
fn metastore_target(caller: &CatalogCaller) -> String {
    format!("METASTORE:{}", caller.scope().metastore_id())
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

/// The permissions that the pinned HEAD names, or `None` when they cannot
/// authorize anyone. The reason can say whether the root exists, so it is only
/// logged.
async fn admitted_permissions<Load, LoadFuture>(
    txn: &PointTxn,
    caller: &CatalogCaller,
    load: &Load,
) -> Result<Option<CatalogAuthorizer>>
where
    Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
    LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
{
    match pinned_permissions(txn, caller, load).await {
        Ok(authorizer) => Ok(Some(authorizer)),
        Err(error @ CatalogError::Storage { .. }) => Err(error),
        Err(error) => {
            tracing::warn!(%error, "enforcing authorization is unavailable");
            Ok(None)
        }
    }
}

/// Stages the catalog, its name and its guard, and freezes the answer.
async fn stage_create(
    txn: &mut PointTxn,
    request: &Request,
    command: &NewCatalog<'_>,
) -> Result<Answer> {
    let created = stage_catalog(
        txn,
        &command.id,
        command.name,
        None,
        None,
        None,
        request.occurred_at_ms,
        Some(&request.principal),
    )
    .await?;
    stage_guard(txn, CATALOG_KIND, &command.id, &request.principal).await?;
    Answer::catalog(&CatalogBody::new(response_catalog(created)?)?)
}
