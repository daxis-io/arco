//! Catalog create and point read on one indexed metastore.
//!
//! Every attempt pins the current HEAD and reads what it needs from it. It then
//! loads a fresh enforcing decision, and only after that uses or reports a
//! receipt, a name or an error. A create also checks permissions before it
//! reads anything. A get cannot, because visibility depends on the catalog. A
//! caller who is not authorized gets
//! one fixed refusal, whatever state the metastore is in; the reason goes to
//! the server log. A create publishes the catalog, its unique name, its guard,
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
    storage: ScopedStorage,
    authority: Authority,
    immutable_reads: ScopedAuthorityStore,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
}

impl IndexedCatalog {
    pub(crate) fn new(
        storage: ScopedStorage,
        immutable_reads: ScopedAuthorityStore,
        allocation: Allocation,
    ) -> Self {
        Self {
            authority: Authority::new(storage.clone(), allocation),
            storage,
            immutable_reads,
            active_marker: OnceLock::new(),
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
    /// `load` must return the latest enforcing authorizer for the caller's
    /// scope. It runs twice for each attempt: before the first read of the
    /// indexed root, and after the last one before any result is used. Only a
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
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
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
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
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
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let not_found = || catalog_not_found(name);
        validate_name(name, "catalog").map_err(|_| not_found())?;
        let pinned = self.pin_catalog(name, caller).await;
        let Some(authorizer) = latest_permissions(&load, caller).await? else {
            return Err(not_found());
        };
        let (txn, found) = match pinned {
            Ok(pinned) => pinned,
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

    /// Checks current permissions, prepares one attempt and checks them again.
    ///
    /// The first check keeps a refused caller away from the indexed root, so
    /// the work done for them does not depend on what is stored. The second is
    /// the last step before a stored result or a new write, so an attempt
    /// never uses permissions that are older than what it read.
    async fn admit_create<Load, LoadFuture>(
        &self,
        request: &Request,
        caller: &CatalogCaller,
        load: &Load,
    ) -> Result<(Attempt, Allow)>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        self.authorize_create(caller, load, "unpinned").await?;
        let prepared = self.prepare(request, caller).await;
        let revision = prepared
            .as_ref()
            .map_or("unpinned", |attempt| attempt.txn.base_token().logical_id());
        let allow = self.authorize_create(caller, load, revision).await?;
        Ok((prepared?, allow))
    }

    /// Loads current permissions and returns the allow decision, or refuses.
    async fn authorize_create<Load, LoadFuture>(
        &self,
        caller: &CatalogCaller,
        load: &Load,
        revision: &str,
    ) -> Result<Allow>
    where
        Load: Fn(ControlPlaneScope) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        latest_permissions(load, caller)
            .await?
            .and_then(|authorizer| Self::allows_create(&authorizer, caller, revision))
            .ok_or_else(catalog_create_forbidden)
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

    /// Pins the current revision, finds `name` and its owner in it and finishes
    /// every read of the indexed root, so that the caller can check permissions
    /// last. A catalog without a usable guard counts as absent.
    async fn pin_catalog(
        &self,
        name: &str,
        caller: &CatalogCaller,
    ) -> Result<(PointTxn, Option<(CatalogRecordV1, String)>)> {
        check_caller(&self.storage, &self.active_marker, caller).await?;
        let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
        let found = match resolve_catalog(&mut txn, name).await {
            Ok((_, record)) => current_owner(&mut txn, CATALOG_KIND, &record.id)
                .await?
                .map(|owner| (record, owner)),
            Err(CatalogError::NotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        self.verify_after_reads(&txn).await?;
        Ok((txn, found))
    }

    /// Pins the current revision and finds this request's receipt in it. The
    /// result, also an error, is private until the caller is authorized.
    async fn prepare(&self, request: &Request, caller: &CatalogCaller) -> Result<Attempt> {
        check_caller(&self.storage, &self.active_marker, caller).await?;
        let mut txn = begin_points(&self.authority, Some(&self.immutable_reads)).await?;
        let original = request.original(&mut txn).await?;
        if original.is_some() {
            self.verify_after_reads(&txn).await?;
        }
        Ok(Attempt { txn, original })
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
