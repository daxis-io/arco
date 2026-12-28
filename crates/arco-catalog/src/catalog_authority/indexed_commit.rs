//! Ordered creates on one checked indexed root. Nothing produced by preparation
//! can be returned until publication (if any) and the separate disclosure check.
mod queue;
pub use queue::IndexedCatalogQueue;

use std::future::Future;
use std::sync::OnceLock;

use arco_core::ControlPlaneScope;
use arco_indexed_state::{Attempt, Authority, Error, PointTxn, Resolution, Token, Work};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::indexed_catalog::{self, IndexedCatalog, NewCatalog, catalog_create_forbidden};
use super::indexed_identity::Admission;
use super::indexed_permissions::pinned_permissions;
use super::indexed_records::{
    Allow, CatalogBody, Request, SchemaBody, Source, check_caller, current_owner, engine_error,
};
use super::indexed_schema::{self, NewSchema};
use super::{
    CATALOG_KIND, CatalogError, FormatCapabilityMarkerV1, Instant, RETRY_BUDGET, Result,
    SCHEMA_KIND, ScopedStorage, Utc, conflict_backoff, conflict_budget_exhausted, sleep,
};
use crate::authz::access::CatalogOperation;
use crate::authz::enforce::{AccessRequest, CatalogAuthorizer, CatalogCaller, DecisionMode};
use crate::authz::securable::{ChainElement, SecurableChain, SecurableRef};
use crate::authz::visibility::ResolvedPath;
use crate::metastore::ledger::permission_checkpoint::PermissionPin;
use crate::storage_allocation::IndexedReads;

/// Permission publication and lost-reply proof use independent, full checks.
pub(super) async fn begin_points(
    authority: &Authority,
    reads: Option<&IndexedReads>,
) -> Result<PointTxn> {
    let Some(reads) = reads else {
        return pin(authority, None).await;
    };
    let (checked, txn) = tokio::join!(reads.validate(), pin(authority, Some(reads)));
    checked?;
    txn
}

/// Private HEAD pin. The caller checks the binding once per attempt and the
/// layout before any disclosure, either in PUT preflight or on the read path.
pub(super) async fn pin(
    authority: &Authority,
    immutable_reads: Option<&IndexedReads>,
) -> Result<PointTxn> {
    match immutable_reads {
        Some(reads) => {
            authority
                .begin_points_with_immutable_reads(reads.pages.clone())
                .await
        }
        None => authority.begin_points().await,
    }
    .map_err(engine_error)
}

pub(super) enum Create<'a> {
    Catalog(NewCatalog<'a>),
    Schema(NewSchema<'a>),
}

/// The request, generated object ID and first resolved parent survive every CAS retry.
pub(super) struct Command<'a> {
    request: Option<Request>,
    // Only for tenant-bound serving. Retain the verified subject independently
    // of the pinned principal and never retarget a retry to a different ID.
    subject: Option<String>,
    key: Option<String>,
    admitted: bool,
    caller: CatalogCaller,
    create: Create<'a>,
    parent: Option<String>,
}

struct Admitted {
    parent: SecurableChain,
    allow: Allow,
}

/// None until the containing revision is selected, including for an earlier
/// command's staged receipt. A committed receipt keeps its original token.
struct Saved {
    staged: bool,
    revision: Option<Token>,
    response: Box<RawValue>,
}

pub(super) struct Completed {
    pub(super) response: Box<RawValue>,
    pub(super) revision: Token,
}

struct PreparedPrefix {
    txn: PointTxn,
    results: Vec<Result<Saved>>,
    source: Option<Source>,
}

pub(super) struct Group<'a> {
    pub(super) outcomes: Vec<Result<Completed>>,
    pub(super) not_taken: Vec<Command<'a>>,
    pub(super) work: Work,
}

/// A direct request owns one publisher. An ordered queue keeps the publisher
/// between groups. There is no lock between independent direct writers.
pub(super) struct Publisher<'a> {
    root: Publication<'a>,
    storage: &'a ScopedStorage,
    marker: &'a OnceLock<Box<FormatCapabilityMarkerV1>>,
    deferred_roots: bool,
}

fn unknown() -> CatalogError {
    CatalogError::AmbiguousAuthorityOutcome {
        message: "the indexed outcome cannot be established for this caller".into(),
    }
}

fn invalid(message: &str) -> CatalogError {
    CatalogError::InvariantViolation {
        message: message.into(),
    }
}

impl<'a> Command<'a> {
    /// Bind the digest to the actual operation and the verified caller once.
    pub(super) fn freeze(
        authority: &Authority,
        caller: CatalogCaller,
        create: Create<'a>,
        key: Option<&str>,
    ) -> Result<Self> {
        let request = Self::request_for(authority, &caller, &create, key)?;
        Ok(Self {
            request: Some(request),
            subject: None,
            key: None,
            admitted: true,
            caller,
            create,
            parent: None,
        })
    }

    pub(super) fn for_caller(
        authority: &Authority,
        reads: Option<&IndexedReads>,
        caller: CatalogCaller,
        create: Create<'a>,
        key: Option<&str>,
    ) -> Result<Self> {
        if reads.is_none_or(|r| r.tenant.is_none()) {
            return Self::freeze(authority, caller, create, key);
        }
        if let Some(key) = key {
            super::validate_uuidv7(key).map_err(|error| CatalogError::Validation {
                message: error.to_string(),
            })?;
        }
        Ok(Self {
            request: None,
            subject: Some(caller.principal_id().to_owned()),
            key: key.map(str::to_owned),
            admitted: false,
            caller,
            create,
            parent: None,
        })
    }

    fn request_for(
        authority: &Authority,
        caller: &CatalogCaller,
        create: &Create<'_>,
        key: Option<&str>,
    ) -> Result<Request> {
        match create {
            Create::Catalog(input) => {
                Request::freeze(authority, "create_catalog", input, caller, key)
            }
            Create::Schema(input) => {
                Request::freeze(authority, "create_schema", input, caller, key)
            }
        }
    }

    fn admit(
        &mut self,
        authority: &Authority,
        principal: Option<&str>,
        revision: u64,
    ) -> Result<()> {
        self.admitted = false;
        let Some(id) = principal else {
            return Ok(());
        };
        if self.subject.is_none() {
            return Err(invalid("missing verified subject"));
        }
        if let Some(request) = &mut self.request {
            if request.principal != id {
                return Ok(());
            }
            request.identity_revision = Some(revision);
        } else {
            self.caller = self.caller.resolved(id);
            let mut request =
                Self::request_for(authority, &self.caller, &self.create, self.key.as_deref())?;
            request.identity_revision = Some(revision);
            self.request = Some(request);
        }
        self.admitted = true;
        Ok(())
    }

    fn denied(&self) -> CatalogError {
        match self.create {
            Create::Catalog(_) => catalog_create_forbidden(),
            Create::Schema(_) => indexed_schema::refused(),
        }
    }

    /// Evaluate each caller even if the position did not change. A schema replay
    /// is authorized against the saved parent ID, never a reused name.
    async fn authorize(&self, txn: &mut PointTxn, policy: &CatalogAuthorizer) -> Result<Admitted> {
        let caller = &self.caller;
        let metastore = SecurableChain::metastore(caller.scope().metastore_id(), None);
        match self.create {
            Create::Catalog(_) => {
                let allow =
                    IndexedCatalog::allows_create(policy, caller, txn.base_token().logical_id())
                        .ok_or_else(catalog_create_forbidden)?;
                Ok(Admitted {
                    parent: metastore,
                    allow,
                })
            }
            Create::Schema(_) => {
                let id = self.parent.as_deref().ok_or_else(indexed_schema::refused)?;
                let owner = current_owner(txn, CATALOG_KIND, id)
                    .await?
                    .ok_or_else(indexed_schema::refused)?;
                let parent = metastore
                    .child(ChainElement::new(SecurableRef::catalog(id), Some(&owner)))
                    .map_err(|error| invalid(&error.to_string()))?;
                let access = AccessRequest::new(
                    CatalogOperation::CreateSchema {
                        custom_storage_root: false,
                    },
                    ResolvedPath::found(parent.clone()),
                    txn.base_token().logical_id(),
                );
                let allow = Allow::decide(
                    policy,
                    caller,
                    &access,
                    &format!("CATALOG:{id}"),
                    "CREATE_SCHEMA",
                )
                .ok_or_else(indexed_schema::refused)?;
                Ok(Admitted { parent, allow })
            }
        }
    }

    async fn stage(&mut self, txn: &mut PointTxn, policy: &CatalogAuthorizer) -> Result<Saved> {
        let request = self
            .request
            .as_ref()
            .ok_or_else(|| invalid("missing admitted request"))?;
        // The catalog decision needs no private lookup. For a schema, inspect
        // the receipt privately to learn the immutable target before deciding.
        let (admitted, original, kind) = match &self.create {
            Create::Catalog(_) => {
                let admitted = self.authorize(txn, policy).await?;
                (admitted, request.original(txn).await?, CatalogBody::TYPE)
            }
            Create::Schema(command) => {
                let original = request.original(txn).await?;
                if let Some(target) = original.as_ref().and_then(|r| r.replay_target()) {
                    self.parent = Some(
                        target
                            .strip_prefix("CATALOG:")
                            .ok_or_else(|| invalid("a schema receipt has another kind of target"))?
                            .into(),
                    );
                } else {
                    let named = indexed_schema::find_catalog(txn, command.catalog).await?;
                    if self.parent.is_some() && self.parent != named {
                        return Err(indexed_schema::refused());
                    }
                    self.parent = named;
                }
                (
                    self.authorize(txn, policy).await?,
                    original,
                    SchemaBody::TYPE,
                )
            }
        };
        if let Some(original) = original {
            let (revision, response) = original.answer(txn, kind).await?;
            return Ok(Saved {
                staged: false,
                revision,
                response,
            });
        }
        request.check_key_window()?;
        let answer = match &self.create {
            Create::Catalog(command) => {
                indexed_catalog::stage_create(txn, request, command).await?
            }
            Create::Schema(command) => {
                let id = self.parent.as_deref().ok_or_else(indexed_schema::refused)?;
                indexed_schema::stage_create(txn, request, command, id).await?
            }
        };
        request
            .stage_records(
                txn,
                &admitted.allow.decision.securable,
                &answer,
                &admitted.allow,
            )
            .await?;
        Ok(Saved {
            staged: true,
            revision: None,
            response: answer.body,
        })
    }

    /// The allow decision on the parent permits the status. The response body
    /// also requires visibility of the created object under its immutable ID.
    async fn visible(
        &self,
        txn: &mut PointTxn,
        policy: &CatalogAuthorizer,
        parent: SecurableChain,
        body: &RawValue,
    ) -> Result<bool> {
        #[derive(Deserialize)]
        struct Child {
            id: String,
        }
        let child: Child = serde_json::from_str(body.get())
            .map_err(|_| invalid("invalid stored create response"))?;
        let (kind, object) = match self.create {
            Create::Catalog(_) => (CATALOG_KIND, SecurableRef::catalog(&child.id)),
            Create::Schema(_) => (SCHEMA_KIND, SecurableRef::schema(&child.id)),
        };
        let Some(owner) = current_owner(txn, kind, &child.id).await? else {
            return Ok(false);
        };
        let chain = parent
            .child(ChainElement::new(object, Some(&owner)))
            .map_err(|error| invalid(&error.to_string()))?;
        let access = AccessRequest::new(
            CatalogOperation::GetDescriptive,
            ResolvedPath::found(chain),
            txn.base_token().logical_id(),
        );
        Ok(policy.mode() == DecisionMode::Enforce
            && policy.authorize(&self.caller, &access).is_allowed())
    }
}

impl<'a> Publisher<'a> {
    pub(super) fn new(
        authority: &'a Authority,
        storage: &'a ScopedStorage,
        reads: Option<&'a IndexedReads>,
        marker: &'a OnceLock<Box<FormatCapabilityMarkerV1>>,
        deferred_roots: bool,
    ) -> Self {
        Self {
            root: Publication {
                authority,
                reads,
                pending: None,
            },
            storage,
            marker,
            deferred_roots,
        }
    }

    pub(super) async fn single<F>(
        &mut self,
        command: Command<'_>,
        load: &(impl Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync),
    ) -> Result<(Completed, Work)>
    where
        F: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let mut group = self.commit(vec![command], load).await?;
        if !group.not_taken.is_empty() || group.outcomes.len() != 1 {
            return Err(invalid(
                "a single create did not produce exactly one outcome",
            ));
        }
        let result = group
            .outcomes
            .pop()
            .ok_or_else(|| invalid("missing create outcome"))??;
        Ok((result, group.work))
    }

    /// Separate from publication so that a prefix can be discarded on a stale
    /// predicate. No pack upload or durable write is allowed during preparation.
    async fn prepare(
        &self,
        mut txn: PointTxn,
        commands: &mut [Command<'_>],
        policy: &CatalogAuthorizer,
    ) -> Result<PreparedPrefix> {
        let mut results = Vec::new();
        let mut source = None;
        let mut roots_checked = !self.deferred_roots;
        let count = commands.len();
        for (index, command) in commands.iter_mut().enumerate() {
            if !command.admitted {
                results.push(Err(command.denied()));
                continue;
            }
            if !roots_checked {
                // Catalog admission never needs a tree. Keep the physical HEAD
                // witness, but do not fetch even the packed root on denial.
                if matches!(command.create, Create::Catalog(_))
                    && IndexedCatalog::allows_create(
                        policy,
                        &command.caller,
                        txn.base_token().logical_id(),
                    )
                    .is_none()
                {
                    results.push(Err(command.denied()));
                    continue;
                }
                txn.verify_pinned_roots().await.map_err(engine_error)?;
                roots_checked = true;
            }
            let result = match check_caller(self.storage, self.marker, &command.caller).await {
                Ok(()) => command.stage(&mut txn, policy).await,
                Err(error) => Err(error),
            };
            let changed = result.as_ref().is_ok_and(|saved| saved.staged);
            results.push(result);
            if changed {
                source.get_or_insert_with(|| Source::open(&txn));
                if index + 1 == count {
                    break;
                }
                match txn.next_command() {
                    Ok(_) => {}
                    Err(Error::NextRevision) => break,
                    Err(error) => return Err(engine_error(error)),
                }
            } else {
                // Includes a duplicate of a staged receipt. Its revision is
                // supplied only if the earlier command is actually selected.
                txn.exclude_command();
            }
        }
        Ok(PreparedPrefix {
            txn,
            results,
            source,
        })
    }

    #[cfg(test)]
    pub(super) async fn settle(&mut self, work: &mut Work) -> Result<Resolution> {
        self.root.settle(work).await
    }

    /// Select at most one revision. Preserve the suffix, including the generated
    /// IDs, so the next group can place it before new arrivals. Bound the number
    /// of held results even when every request is a refusal or replay.
    pub(super) async fn commit<'c, F>(
        &mut self,
        commands: Vec<Command<'c>>,
        load: &(impl Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync),
    ) -> Result<Group<'c>>
    where
        F: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        // Keep concurrent admission and retry state off the caller's stack.
        // One allocation per group, including direct calls, outside all retries.
        Box::pin(self.commit_group(commands, load)).await
    }

    async fn commit_group<'c, F>(
        &mut self,
        mut commands: Vec<Command<'c>>,
        load: &(impl Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync),
    ) -> Result<Group<'c>>
    where
        F: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        const MAX_RESULTS: usize = 64;
        if self.root.pending.is_some() {
            return Err(unknown());
        }
        let started = Instant::now();
        let mut attempts = 0_u32;
        let mut work = Work::default();
        let limit = commands.len().min(MAX_RESULTS);
        loop {
            attempts = attempts.saturating_add(1);
            let first = commands
                .first()
                .ok_or_else(|| invalid("empty indexed group"))?;
            // Independent reads. No authorization, result or write can
            // proceed until both the physical pin and its binding succeeded.
            let gate = self
                .root
                .reads
                .and_then(|r| r.tenant.as_deref().map(|g| (r, g, g.known())));
            let txn = if let Some(reads) = self.root.reads {
                Admission::Command.start(self.root.authority, reads).await?
            } else {
                pin(self.root.authority, None).await?
            };
            // Check the schema adapter's marker before invoking the external
            // loader. A subsequent root replacement must fail PUT preflight
            // definitively, before there is a publication to settle.
            if gate.is_none() && matches!(first.create, Create::Schema(_)) {
                check_caller(self.storage, self.marker, &first.caller).await?;
            }
            let permissions = pinned_permissions(&txn, &first.caller, load);
            let (policy, identity) = if let Some((reads, gate, before)) = gate {
                let subjects = subjects(
                    commands
                        .get(..limit)
                        .ok_or_else(|| invalid("indexed prefix exceeds input"))?,
                )?;
                let (policy, cut) = tokio::join!(permissions, Box::pin(gate.resolve(&subjects)));
                (policy, Some((reads, gate, before, cut)))
            } else {
                (permissions.await, None)
            };
            let policy = match policy {
                Ok(policy) => policy,
                Err(error @ CatalogError::Storage { .. }) => return Err(error),
                Err(error) if matches!(first.create, Create::Catalog(_)) => {
                    tracing::warn!(%error, "enforcing authorization is unavailable");
                    return Err(catalog_create_forbidden());
                }
                Err(error) => return Err(error),
            };
            let prefix = commands
                .get_mut(..limit)
                .ok_or_else(|| invalid("indexed prefix exceeds input"))?;
            if let Some((reads, gate, before, cut)) = identity {
                let Some(cut) =
                    Box::pin(gate.confirm(before, &txn, self.root.authority, reads, &policy, cut?))
                        .await?
                else {
                    wait_for_retry("indexed_catalog", started, attempts).await?;
                    continue;
                };
                for (index, command) in prefix.iter_mut().enumerate() {
                    let principal = gate.principal(&cut, index, &command.caller, &policy);
                    command.admit(self.root.authority, principal, cut.revision())?;
                }
            }
            let PreparedPrefix {
                txn,
                results,
                source,
            } = self.prepare(txn, prefix, &policy).await?;
            let selected = if let Some(source) = source {
                if let Some(token) = self.root.publish(txn, &source, &mut work).await? {
                    Some(token)
                } else {
                    wait_for_retry("indexed_catalog", started, attempts).await?;
                    continue;
                }
            } else {
                work.add(txn.work());
                // With no submission there is no preflight. Check the layout
                // here, including for a refusal. Revalidate the allocation if
                // private preparation crossed into immutable storage.
                if let Some(reads) = self.root.reads {
                    if txn.used_pack() {
                        reads.validate().await?;
                    } else {
                        reads.layout().await?;
                    }
                }
                None
            };
            let not_taken = commands.split_off(results.len());
            let outcomes = self
                .disclose(&commands, results, selected.as_ref(), load, &mut work)
                .await;
            return Ok(Group {
                outcomes,
                not_taken,
                work,
            });
        }
    }
}

fn subjects<'a>(commands: &'a [Command<'_>]) -> Result<Vec<&'a str>> {
    commands
        .iter()
        .map(|command| {
            command
                .subject
                .as_deref()
                .ok_or_else(|| invalid("missing verified subject"))
        })
        .collect()
}

/// The write may already be settled even when the caller must receive Unknown.
enum Disclosure {
    Full,
    Status,
    Denied,
}

impl Publisher<'_> {
    async fn check_answers<F>(
        &self,
        commands: &[Command<'_>],
        results: &[Result<Saved>],
        load: &(impl Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync),
        work: &mut Work,
    ) -> Result<Vec<Result<Disclosure>>>
    where
        F: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let first = commands
            .first()
            .ok_or_else(|| invalid("empty indexed prefix"))?;
        // This pin must start *after* publication is settled. In particular a
        // revoke may have landed while an earlier pin was proving the outcome.
        for _ in 0..3 {
            let gate = self
                .root
                .reads
                .and_then(|r| r.tenant.as_deref().map(|g| (r, g, g.known())));
            let mut txn = pin(self.root.authority, self.root.reads).await?;
            let policy = pinned_permissions(&txn, &first.caller, load).await?;
            let observed = if let Some((reads, gate, before)) = gate {
                let subjects = subjects(commands)?;
                let Some(cut) = Box::pin(gate.confirm(
                    before,
                    &txn,
                    self.root.authority,
                    reads,
                    &policy,
                    Box::pin(gate.resolve(&subjects)).await?,
                ))
                .await?
                else {
                    continue;
                };
                Some((gate, cut))
            } else {
                None
            };
            let mut checked = Vec::with_capacity(commands.len());
            let mut roots_checked = !self.deferred_roots;
            for (index, (command, result)) in commands.iter().zip(results).enumerate() {
                if !command.admitted
                    || observed.as_ref().is_some_and(|(gate, cut)| {
                        gate.principal(cut, index, &command.caller, &policy)
                            != Some(command.caller.principal_id())
                    })
                {
                    checked.push(Ok(Disclosure::Denied));
                    continue;
                }
                if !roots_checked {
                    if matches!(command.create, Create::Catalog(_))
                        && IndexedCatalog::allows_create(
                            &policy,
                            &command.caller,
                            txn.base_token().logical_id(),
                        )
                        .is_none()
                    {
                        checked.push(Ok(Disclosure::Denied));
                        continue;
                    }
                    txn.verify_pinned_roots().await.map_err(engine_error)?;
                    roots_checked = true;
                }
                let answer = async {
                    check_caller(self.storage, self.marker, &command.caller).await?;
                    let admitted = match command.authorize(&mut txn, &policy).await {
                        Ok(admitted) => admitted,
                        Err(CatalogError::RequestFailed {
                            http_status: 403, ..
                        }) => return Ok(Disclosure::Denied),
                        Err(error) => return Err(error),
                    };
                    if let Ok(saved) = result
                        && !command
                            .visible(&mut txn, &policy, admitted.parent, &saved.response)
                            .await?
                    {
                        return Ok(Disclosure::Status);
                    }
                    Ok(Disclosure::Full)
                }
                .await;
                checked.push(answer);
                // Reset the read budget and any per-command error, keeping this pin.
                txn.exclude_command();
            }
            work.add(txn.work());
            if let Some(reads) = self.root.reads
                && txn.used_pack()
            {
                reads.validate().await?;
                let (same, checked_work) = txn.base_is_current().await.map_err(engine_error)?;
                work.add(&checked_work);
                if !same {
                    continue;
                }
            }
            if let Some((_, cut)) = observed {
                cut.ensure_current().map_err(|_| unknown())?;
            }
            return Ok(checked);
        }
        Err(unknown())
    }

    async fn disclose<F>(
        &self,
        commands: &[Command<'_>],
        results: Vec<Result<Saved>>,
        selected: Option<&Token>,
        load: &(impl Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync),
        work: &mut Work,
    ) -> Vec<Result<Completed>>
    where
        F: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        let Ok(checks) = self.check_answers(commands, &results, load, work).await else {
            return commands.iter().map(|_| Err(unknown())).collect();
        };
        commands
            .iter()
            .zip(results)
            .zip(checks)
            .map(|((command, result), check)| {
                let disclosure = check.map_err(|_| unknown())?;
                if matches!(disclosure, Disclosure::Denied) {
                    // Never turn a selected mutation into a definite failure. An
                    // already committed replay gets the same denial as a new request.
                    return Err(if result.is_ok_and(|saved| saved.revision.is_none()) {
                        unknown()
                    } else {
                        command.denied()
                    });
                }
                let saved = result?;
                let revision = saved
                    .revision
                    .or_else(|| selected.cloned())
                    .ok_or_else(unknown)?;
                let response = match disclosure {
                    Disclosure::Status => {
                        RawValue::from_string(r#"{"status":"committed","replayed":true}"#.into())
                            .map_err(|_| unknown())?
                    }
                    _ => saved.response,
                };
                Ok(Completed { response, revision })
            })
            .collect()
    }
}

/// A single conditional publication gate, independent of the command domain.
/// Every attempt uses a fresh base. Only a definite conflict may be retried.
struct Publication<'a> {
    authority: &'a Authority,
    reads: Option<&'a IndexedReads>,
    pending: Option<Attempt>,
}

impl Publication<'_> {
    /// A failed proof keeps the gate closed. A definite answer clears it
    /// before any caller-specific disclosure, even if that later check fails.
    pub(super) async fn settle(&mut self, work: &mut Work) -> Result<Resolution> {
        let attempt = self
            .pending
            .as_ref()
            .ok_or_else(|| invalid("no pending publication"))?;
        let mut proof = begin_points(self.authority, self.reads).await?;
        let resolution = proof.resolve(attempt).await;
        work.add(proof.work());
        let resolution = resolution.map_err(engine_error)?;
        if !matches!(resolution, Resolution::Unclear) {
            self.pending = None;
        }
        Ok(resolution)
    }

    async fn publish(
        &mut self,
        txn: PointTxn,
        source: &Source,
        work: &mut Work,
    ) -> Result<Option<Token>> {
        // Install the gate before awaiting submission, including cancellation.
        self.pending = Some(txn.attempt());
        let (outcome, spent) = txn.publish_tracked_at(Utc::now().timestamp_millis()).await;
        work.add(&spent);
        let token = match outcome {
            Err(Error::Ambiguous) => match self.settle(work).await {
                Ok(Resolution::Published(token)) => *token,
                Ok(Resolution::NotPublished) => return Ok(None),
                Ok(Resolution::Unclear) | Err(_) => return Err(unknown()),
            },
            definite => {
                self.pending = None;
                match definite {
                    Ok(token) => token,
                    Err(Error::Conflict) => return Ok(None),
                    Err(error) => return Err(engine_error(error)),
                }
            }
        };
        if token.logical_id() != source.commit_id || token.revision() != source.revision {
            return Err(unknown());
        }
        Ok(Some(token))
    }
}

async fn wait_for_retry(path: &'static str, started: Instant, attempts: u32) -> Result<()> {
    if started.elapsed() >= RETRY_BUDGET {
        return Err(conflict_budget_exhausted(
            path,
            attempts,
            started,
            RETRY_BUDGET,
            None,
        ));
    }
    sleep(conflict_backoff(attempts)).await;
    Ok(())
}

/// The offline operator owns a single-command gate. Preparation on every new
/// base must check both the receipt and all command predicates. A replay skips
/// submission. After publication or proof return only a new disclosure pin.
pub async fn identity_commit<T>(
    authority: &Authority,
    prepare: impl AsyncFnMut(&mut PointTxn) -> Result<(T, bool)>,
) -> Result<(T, PointTxn)> {
    offline_commit(authority, None, prepare).await
}

/// Catalog barriers use the same ambiguity gate, with the metastore binding
/// and layout checked on every attempt, settlement and fresh proof.
pub(super) async fn offline_commit<T>(
    authority: &Authority,
    reads: Option<&IndexedReads>,
    mut prepare: impl AsyncFnMut(&mut PointTxn) -> Result<(T, bool)>,
) -> Result<(T, PointTxn)> {
    let mut root = Publication {
        authority,
        reads,
        pending: None,
    };
    let started = Instant::now();
    let mut attempts = 0_u32;
    let mut packed = false;
    loop {
        attempts = attempts.saturating_add(1);
        let mut txn = begin_points(authority, reads).await?;
        let (value, staged) = prepare(&mut txn).await?;
        if staged {
            let source = Source::open(&txn);
            match root.publish(txn, &source, &mut Work::default()).await {
                Ok(Some(_)) => {}
                Ok(None) => {
                    let path = if reads.is_some() {
                        "indexed_catalog"
                    } else {
                        "indexed_identity"
                    };
                    wait_for_retry(path, started, attempts).await?;
                    continue;
                }
                Err(CatalogError::MaintenanceBackpressure { .. }) if !packed => {
                    packed = true;
                    // No command was submitted. Even an unclear maintenance
                    // result requires a new pin and admission on that pin.
                    match authority.pack_with_checkpoint().await {
                        Ok(_) | Err(Error::Conflict | Error::Ambiguous) => continue,
                        Err(error) => return Err(engine_error(error)),
                    }
                }
                Err(error) => return Err(error),
            }
        }
        let fresh = begin_points(authority, reads)
            .await
            .map_err(|_| unknown())?;
        return Ok((value, fresh));
    }
}
