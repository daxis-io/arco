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
//! The common indexed publisher owns retries, settlement and disclosure.
use std::future::Future;
use std::sync::OnceLock;

use arco_core::ControlPlaneScope;
use arco_indexed_state::{Allocation, Authority, PointTxn};
use serde::Serialize;
use serde_json::value::RawValue;

use super::indexed_commit::{Command, Create, Publisher, pin};
use super::indexed_identity::Admission;
use super::indexed_permissions::pinned_permissions;
use super::indexed_records::{
    Allow, Answer, CatalogBody, Request, check_caller, current_owner, engine_error, stage_guard,
};
use super::{
    CATALOG_KIND, CatalogError, CatalogRecordV1, FormatCapabilityMarkerV1, Result, ScopedStorage,
    Uuid, resolve_catalog, response_catalog, stage_catalog, validate_name,
};
use crate::authz::access::CatalogOperation;
use crate::authz::enforce::{AccessRequest, CatalogAuthorizer, CatalogCaller, DecisionMode};
use crate::authz::securable::{ChainElement, SecurableChain, SecurableRef, SecurableType};
use crate::authz::visibility::ResolvedPath;
use crate::metastore::ledger::permission_checkpoint::PermissionPin;
use crate::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use crate::storage_allocation::IndexedReads;

/// The input of a create. The request digest covers every field but the ID,
/// which the server draws once for all attempts.
#[derive(Serialize)]
pub(super) struct NewCatalog<'a> {
    #[serde(skip)]
    pub(super) id: String,
    pub(super) name: &'a str,
}

/// Catalog commands bound to one explicitly allocated indexed metastore.
pub struct IndexedCatalog {
    pub(super) scope: ControlPlaneScope,
    storage: ScopedStorage,
    pub(super) authority: Authority,
    pub(super) immutable_reads: IndexedReads,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
    /// The workspace ledger next to the root, which requests load.
    pub(super) permission_ledger: MetastoreLedger,
}

impl IndexedCatalog {
    pub(crate) fn new(
        scope: ControlPlaneScope,
        storage: ScopedStorage,
        immutable_reads: IndexedReads,
        allocation: Allocation,
        permission_ledger: MetastoreLedger,
    ) -> Self {
        Self {
            scope,
            authority: Authority::new(storage.clone(), allocation),
            storage,
            immutable_reads,
            active_marker: OnceLock::new(),
            permission_ledger: permission_ledger.with_bounded_evidence(),
        }
    }

    /// Creates a catalog, or returns the original result of the same request.
    ///
    /// The result is the JSON of a [`CatalogBody`]. It was stored with the
    /// catalog. Only committed status is returned if the created ID is hidden.
    ///
    /// `idempotency_key` is the caller's canonical `UUIDv7`. A key without a
    /// receipt starts a new create only while its timestamp is recent, so a
    /// key whose receipt may be gone can never run a second time.
    ///
    /// `load` must return the enforcing authorizer for exactly the given scope
    /// and ledger position. It runs at admission and disclosure after HEAD is pinned
    /// and before any other read of the indexed root.
    ///
    /// If `load` fails at admission, nobody is admitted and nothing is written.
    /// A [`CatalogError::Storage`] from it is returned unchanged, with its message.
    /// Any other error is logged and becomes a [`CatalogError::Storage`] without
    /// the reason. Neither is a denial. Only the HTTP response hides the reason in
    /// both cases. If `load` fails at disclosure, the outcome is unknown.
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
        self.create_catalog_pinned(name, caller, idempotency_key, |scope, pin| {
            load(scope, pin.into_position())
        })
        .await
    }

    /// Like [`Self::create_catalog`], with the immutable proof from the same pinned HEAD.
    ///
    /// # Errors
    /// The same errors as [`Self::create_catalog`], including an uncovered permission prefix.
    pub async fn create_catalog_pinned<Load, LoadFuture>(
        &self,
        name: &str,
        caller: CatalogCaller,
        idempotency_key: &str,
        load: Load,
    ) -> Result<Box<RawValue>>
    where
        Load: Fn(ControlPlaneScope, PermissionPin) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let command = self.catalog_command(name, caller, idempotency_key)?;
        let (saved, _) = self.publisher().single(command, &load).await?;
        Ok(saved.response)
    }

    pub(super) fn catalog_command<'a>(
        &self,
        name: &'a str,
        caller: CatalogCaller,
        idempotency_key: &str,
    ) -> Result<Command<'a>> {
        validate_name(name, "catalog")?;
        Command::for_caller(
            &self.authority,
            Some(&self.immutable_reads),
            caller,
            Create::Catalog(NewCatalog {
                id: Uuid::now_v7().to_string(),
                name,
            }),
            Some(idempotency_key),
        )
    }

    pub(super) fn publisher(&self) -> Publisher<'_> {
        Publisher::new(
            &self.authority,
            &self.storage,
            Some(&self.immutable_reads),
            &self.active_marker,
            true,
        )
    }

    /// Exercise a preassembled burst through the real indexed publisher.
    ///
    /// Only for qualification with verified test callers on one tenant-bound
    /// catalog. No production queue, scheduling window or cross-request state.
    /// A full revision leaves its frozen suffix first in line.
    ///
    /// # Errors
    /// Fails the sample on invalid input or a publisher failure. If a later
    /// suffix fails, earlier revisions may already be durable.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn benchmark_catalog_group<Load, LoadFuture>(
        &self,
        inputs: Vec<(&str, CatalogCaller, &str)>,
        load: Load,
    ) -> Result<Vec<Result<Box<RawValue>>>>
    where
        Load: Fn(ControlPlaneScope, PermissionPin) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        if self.immutable_reads.tenant.is_none() || !(1..=16).contains(&inputs.len()) {
            return Err(CatalogError::Validation {
                message: "expected 1 to 16 tenant-bound catalog creates".into(),
            });
        }
        let mut commands = inputs
            .into_iter()
            .map(|(name, caller, key)| self.catalog_command(name, caller, key))
            .collect::<Result<Vec<_>>>()?;
        let publisher = self.publisher();
        let mut results = Vec::with_capacity(commands.len());
        while !commands.is_empty() {
            let count = commands.len();
            let group = match publisher.commit(commands, &load).await {
                Ok(group) => group,
                // Only the outstanding commands lost their retry budget.
                // Keep any earlier, already settled prefix in the sample.
                Err(CatalogError::ConflictBudgetExhausted { message }) => {
                    results.extend((0..count).map(|_| {
                        Err(CatalogError::ConflictBudgetExhausted {
                            message: message.clone(),
                        })
                    }));
                    break;
                }
                Err(error) => return Err(error),
            };
            if group.outcomes.is_empty() || group.outcomes.len() + group.not_taken.len() != count {
                return Err(CatalogError::InvariantViolation {
                    message: "publisher did not return an ordered prefix".into(),
                });
            }
            results.extend(
                group
                    .outcomes
                    .into_iter()
                    .map(|item| item.map(|done| done.response)),
            );
            commands = group.not_taken;
        }
        Ok(results)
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
        self.get_catalog_pinned(name, caller, |scope, pin| load(scope, pin.into_position()))
            .await
    }

    /// Like [`Self::get_catalog`], with the immutable proof from the same pinned HEAD.
    ///
    /// # Errors
    /// The same errors as [`Self::get_catalog`], including an uncovered permission prefix.
    pub async fn get_catalog_pinned<Load, LoadFuture>(
        &self,
        name: &str,
        caller: &CatalogCaller,
        load: Load,
    ) -> Result<CatalogBody>
    where
        Load: Fn(ControlPlaneScope, PermissionPin) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let not_found = || catalog_not_found(name);
        validate_name(name, "catalog").map_err(|_| not_found())?;
        let gate = self.immutable_reads.tenant.as_deref();
        let (mut before, mut txn) = self.start_read().await?;
        let verified = caller;
        for _ in 0..3 {
            let permissions = admitted_permissions(&txn, caller, &load);
            let (policy, identity) = if let Some((gate, known)) = gate.zip(before) {
                let subjects = [verified.principal_id()];
                let (policy, cut) = tokio::join!(permissions, Box::pin(gate.resolve(&subjects)));
                (policy, Some((gate, known, cut)))
            } else {
                (permissions.await, None)
            };
            let Some(authorizer) = policy? else {
                return Err(not_found());
            };
            let resolved;
            let caller = if let Some((gate, known, cut)) = identity {
                let Some(cut) = Box::pin(gate.confirm(
                    known,
                    &txn,
                    &self.authority,
                    &self.immutable_reads,
                    &authorizer,
                    cut?,
                ))
                .await?
                else {
                    (before, txn) = self.start_read().await?;
                    continue;
                };
                let id = gate
                    .principal(&cut, 0, verified, &authorizer)
                    .ok_or_else(not_found)?;
                resolved = verified.resolved(id);
                &resolved
            } else {
                verified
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
            // Denial at admission cannot become a grant. A changed HEAD can
            // move only permissions or pack locations, leaving the token intact.
            let admitted = Self::can_read(&txn, &authorizer, caller, found.as_ref())?;
            if txn.used_pack() {
                self.immutable_reads.validate().await?;
            }
            before = gate.map(super::TenantGate::known);
            let current = pin(&self.authority, Some(&self.immutable_reads)).await?;
            if !txn.same_base(&current) && admitted {
                txn = current;
                continue;
            }
            let Some(policy) = admitted_permissions(&current, caller, &load).await? else {
                return Err(not_found());
            };
            if let Some((gate, known)) = gate.zip(before) {
                let Some(cut) = Box::pin(gate.confirm(
                    known,
                    &current,
                    &self.authority,
                    &self.immutable_reads,
                    &policy,
                    Box::pin(gate.resolve(&[verified.principal_id()])).await?,
                ))
                .await?
                else {
                    (before, txn) = self.start_read().await?;
                    continue;
                };
                if gate.principal(&cut, 0, verified, &policy) != Some(caller.principal_id()) {
                    return Err(not_found());
                }
            }
            check_caller(&self.storage, &self.active_marker, caller).await?;
            if !admitted || !Self::can_read(&current, &policy, caller, found.as_ref())? {
                return Err(not_found());
            }
            let (record, _) = found.ok_or_else(not_found)?;
            return CatalogBody::new(record.into());
        }
        Err(CatalogError::AmbiguousAuthorityOutcome {
            message: "indexed read could not confirm its selection".into(),
        })
    }

    // Always sample the identity witness before starting the catalog pin,
    // including when a moving pair forces admission to restart.
    async fn start_read(&self) -> Result<(Option<u64>, PointTxn)> {
        let before = self
            .immutable_reads
            .tenant
            .as_deref()
            .map(super::TenantGate::known);
        let txn = Admission::Read
            .start(&self.authority, &self.immutable_reads)
            .await?;
        Ok((before, txn))
    }

    fn can_read(
        txn: &PointTxn,
        authorizer: &CatalogAuthorizer,
        caller: &CatalogCaller,
        found: Option<&(CatalogRecordV1, String)>,
    ) -> Result<bool> {
        let metastore = SecurableChain::metastore(caller.scope().metastore_id(), None);
        let path = match found {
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
        Ok(authorizer.mode() == DecisionMode::Enforce
            && authorizer.authorize(caller, &request).is_allowed())
    }

    /// The evidence of a metastore-level create decision, if allowed.
    pub(super) fn allows_create(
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
        txn.verify_pinned_roots().await.map_err(engine_error)?;
        let found = match resolve_catalog(txn, name).await {
            Ok((_, record)) => current_owner(txn, CATALOG_KIND, &record.id)
                .await?
                .map(|owner| (record, owner)),
            Err(CatalogError::NotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        Ok(found)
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
    Load: Fn(ControlPlaneScope, PermissionPin) -> LoadFuture + Send + Sync,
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
pub(super) async fn stage_create(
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
