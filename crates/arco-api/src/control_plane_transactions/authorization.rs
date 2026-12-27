//! Object authorization for the transaction service's catalog operations.
//!
//! HTTP, gRPC, root transactions and durable handles all reach the same
//! catalog executor, which accepts only an [`AuthorizedCatalogMutation`]. This
//! module is the only place that builds one, so no caller can skip the check.
//!
//! The rules and denial messages are those of the native table routes:
//! [`CatalogAccess`] evaluated by [`catalog_authz::require`]. An operation the
//! shared rules do not cover is refused for every caller.

use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::authz::ownership::request_replay_bindings;
use arco_catalog::{
    CatalogAuthorityKind, CatalogDdlEvent, CatalogError, CatalogReader, TableExpectation,
};
use arco_core::catalog_event::CatalogEvent;
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::control_plane_transactions::{
    CatalogTxReceipt, CatalogTxRecord, ControlPlaneIdempotencyRecord, ControlPlaneTxDomain,
    ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxStatus,
};
use arco_uc::catalog_access::CatalogAccess;

use crate::error::ApiError;
use crate::routes::catalog_authz;

use super::{
    CatalogMutation, ControlPlaneTransactionService, ResolvedRequestMetadata, RootMutation,
    TxRecordLifecycle, VersionedValue, admit_bound_claim, tx_kind_family,
};

/// What a stored claim says about the table it changes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedTarget {
    /// Its event changes no existing table.
    NoTable,
    /// It updates or drops this table.
    Table(String),
    /// Nothing readable records its table.
    Unknown,
}

/// The root transaction a catalog operation belongs to.
#[derive(Debug, Clone, Copy)]
pub(super) struct ParentRoot<'a> {
    meta: &'a ResolvedRequestMetadata,
    request_hash: &'a str,
}

/// The table a catalog operation names, and how its refusals are labelled.
#[derive(Debug, Clone, Copy)]
pub(super) struct Subject<'a> {
    operation: &'static str,
    catalog: &'a str,
    schema: &'a str,
    table: &'a str,
    /// Whether the operation changes a table that already exists, so that its
    /// recorded outcome belongs to one table ID.
    changes_existing: bool,
}

impl<'a> Subject<'a> {
    /// The subject of `command`, or a refusal when no privilege covers it.
    pub(super) fn of(command: &'a CatalogMutation) -> Result<Self, ApiError> {
        let (operation, catalog, schema, table, changes_existing) = match command {
            CatalogMutation::RegisterTable {
                catalog,
                schema,
                table,
                ..
            } => ("create_table_denied", catalog, schema, table, false),
            CatalogMutation::UpdateTable {
                catalog,
                schema,
                table,
                ..
            } => ("update_table_denied", catalog, schema, table, true),
            CatalogMutation::DropTable {
                catalog,
                schema,
                table,
            } => ("drop_table_denied", catalog, schema, table, true),
            CatalogMutation::CreateCatalog { .. } => {
                return Err(no_privilege_model("create_catalog_denied"));
            }
            CatalogMutation::CreateSchema { .. } => {
                return Err(no_privilege_model("create_schema_denied"));
            }
            CatalogMutation::RenameTable { .. } => {
                return Err(no_privilege_model("rename_table_denied"));
            }
        };
        Ok(Self {
            operation,
            catalog,
            schema,
            table,
            changes_existing,
        })
    }

    /// The name of the table this operation registers, if it registers one.
    pub(super) fn registers(&self) -> Option<[String; 3]> {
        (!self.changes_existing).then(|| self.name())
    }

    /// The name of the existing table this operation changes, if it changes one.
    pub(super) fn changes(&self) -> Option<[String; 3]> {
        self.changes_existing.then(|| self.name())
    }

    fn name(&self) -> [String; 3] {
        [self.catalog, self.schema, self.table].map(str::to_string)
    }
}

/// A catalog operation the request principal may perform, with the table
/// identity the decision covers.
///
/// It carries one request's decision into the execution of that request. It is
/// never stored, so a later or resumed request is authorized again.
#[derive(Debug, Clone)]
pub(super) struct AuthorizedCatalogMutation {
    command: CatalogMutation,
    target: TableExpectation,
    /// Whether the principal may manage the schema, so that an earlier claim of
    /// this request whose table nothing records is theirs to resolve.
    manages_schema: bool,
    /// Whether an earlier operation of the same handle registers the table, so
    /// that its ID is known only at execution.
    binds_at_execution: bool,
}

impl AuthorizedCatalogMutation {
    /// The authorized operation.
    pub(super) const fn command(&self) -> &CatalogMutation {
        &self.command
    }

    /// The identity an update or drop must bind at commit.
    pub(super) const fn target(&self) -> &TableExpectation {
        &self.target
    }

    /// The existing table the decision covers, which the claim records.
    pub(super) fn table_id(&self) -> Option<&str> {
        match &self.target {
            TableExpectation::Existing(id) | TableExpectation::ExistingWithFormat { id, .. } => {
                Some(id)
            }
            TableExpectation::Absent | TableExpectation::Unchecked => None,
        }
    }
}

fn no_privilege_model(operation: &str) -> ApiError {
    ApiError::forbidden(format!("{operation}:no_privilege_model"))
}

/// The refusal for a claim whose table the caller may not manage.
///
/// It is the native refusal for a table without a grant, and is the same
/// whatever state the claim is in and whether or not the request matches it.
fn unmanaged_claim(operation: &str) -> ApiError {
    ApiError::forbidden(format!(
        "{operation}:authz_absence_of_allow:requires_MANAGE_on_TABLE"
    ))
}

impl ControlPlaneTransactionService<'_> {
    /// Authorizes one catalog operation for the request principal.
    ///
    /// Reads only. Callers run it before they claim an idempotency key,
    /// disclose an earlier outcome, or write anything. `meta` names the
    /// operation's own idempotency key: a root participant's derived key inside
    /// `root`.
    pub(super) async fn authorize_catalog_mutation(
        &self,
        meta: &ResolvedRequestMetadata,
        command: CatalogMutation,
        root: Option<ParentRoot<'_>>,
    ) -> Result<AuthorizedCatalogMutation, ApiError> {
        // This transaction stack is part of the legacy synchronous-compactor
        // authority. A control/v1 root must never reach it, including through
        // root transactions or durable handles. The catalog-facing HTTP, UC,
        // and Iceberg routes use CatalogAuthority directly; until this legacy
        // receipt protocol is redesigned around StateToken it fails closed.
        if self
            .state
            .catalog_authority_bindings()
            .resolve(&self.ctx.tenant, &self.ctx.workspace)
            == CatalogAuthorityKind::ControlV1
        {
            return Err(ApiError::legacy_catalog_transaction_disabled()
                .with_request_id(meta.request_id.clone()));
        }
        // As on the native routes, a scope this binary cannot write is refused
        // before its catalog is read.
        load_format_gate(&self.storage, FormatAccess::Write)
            .await
            .map_err(ApiError::from)?;

        let subject = Subject::of(&command)?;
        // Resolve the name before looking for a claim, so that a name which a
        // concurrent attempt already dropped always has a claim to find.
        let current = self.authorize_current(&subject, &command).await?;

        let claims = request_claims(&command, meta, root)?;
        let mut manages_schema = current.as_ref().is_ok_and(|held| held.manages_schema);
        let mut claimed = None;
        for request in claims {
            let found = self
                .find_earlier_attempt(&subject, current.as_ref().ok(), &request)
                .await;
            match found {
                Ok(Some(RecordedTarget::Table(id))) => {
                    claimed.get_or_insert(id);
                }
                Ok(Some(RecordedTarget::Unknown)) => manages_schema = true,
                Ok(Some(RecordedTarget::NoTable) | None) => {}
                Err(refusal) => {
                    // A caller the current target refuses gets the refusal an
                    // unused key gives.
                    current?;
                    return Err(refusal);
                }
            }
        }
        let target = match claimed {
            Some(id) => TableExpectation::Existing(id),
            None => current?.target,
        };
        Ok(AuthorizedCatalogMutation {
            command,
            target,
            manages_schema,
            binds_at_execution: false,
        })
    }

    /// Authorizes every catalog operation of a root transaction, in order.
    /// `request_hash` is the root's.
    pub(super) async fn authorize_root_catalog_mutations(
        &self,
        meta: &ResolvedRequestMetadata,
        request_hash: &str,
        mutations: &[RootMutation],
    ) -> Result<Vec<AuthorizedCatalogMutation>, ApiError> {
        let mut authorized = Vec::new();
        for mutation in mutations {
            if let RootMutation::Catalog(command) = mutation {
                authorized.push(
                    self.authorize_root_catalog_mutation(meta, request_hash, command.clone())
                        .await?,
                );
            }
        }
        Ok(authorized)
    }

    /// Authorizes one catalog operation of the root that `meta` and
    /// `request_hash` identify.
    pub(super) async fn authorize_root_catalog_mutation(
        &self,
        meta: &ResolvedRequestMetadata,
        request_hash: &str,
        command: CatalogMutation,
    ) -> Result<AuthorizedCatalogMutation, ApiError> {
        let participant = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
        self.authorize_catalog_mutation(
            &participant,
            command,
            Some(ParentRoot { meta, request_hash }),
        )
        .await
    }

    /// Refuses decisions that are not for exactly the catalog operations in
    /// `mutations`.
    pub(super) fn require_same_operations(
        mutations: &[RootMutation],
        authorized: &[AuthorizedCatalogMutation],
    ) -> Result<(), ApiError> {
        let requested = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                RootMutation::Catalog(command) => Some(command.request_hash()),
                _ => None,
            })
            .collect::<Result<Vec<_>, _>>()?;
        let decided = authorized
            .iter()
            .map(|mutation| mutation.command().request_hash())
            .collect::<Result<Vec<_>, _>>()?;
        if requested == decided {
            Ok(())
        } else {
            Err(ApiError::internal(
                "root catalog operations do not match their authorization",
            ))
        }
    }

    /// Refuses a stored claim the principal may not learn about, and an earlier
    /// attempt of this request on a table other than the authorized one.
    ///
    /// Every path that reads a claim runs this before it compares, classifies,
    /// fences, repairs or returns the claim. `exact` says whether the claim is
    /// for this same request; the caller reports any other claim as a conflict.
    pub(super) async fn require_claim(
        &self,
        mutation: &AuthorizedCatalogMutation,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
        exact: bool,
    ) -> Result<(), ApiError> {
        let subject = Subject::of(mutation.command())?;
        let recorded = self
            .cover_claim(&subject, Some(mutation), domain, meta, claim, exact)
            .await?;
        // A table this handle registers is bound at execution, not here.
        if exact
            && subject.changes_existing
            && !mutation.binds_at_execution
            && let RecordedTarget::Table(id) = &recorded
            && mutation.table_id() != Some(id.as_str())
            && !self.claim_is_freed(domain, claim).await
        {
            // A new request finds this claim and is authorized for its table.
            return Err(ApiError::precondition_failed(
                "table identity changed after authorization",
            ));
        }
        Ok(())
    }

    /// Applies [`Self::require_claim`] to every claim that now holds a key of a
    /// durable handle's operation. `meta` and `request_hash` are those of the
    /// handle's participant, which is a root when `in_root`.
    pub(super) async fn require_participant_claims(
        &self,
        mutation: &AuthorizedCatalogMutation,
        meta: &ResolvedRequestMetadata,
        request_hash: &str,
        in_root: bool,
    ) -> Result<(), ApiError> {
        let child = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
        let (own, root) = if in_root {
            (&child, Some(ParentRoot { meta, request_hash }))
        } else {
            (meta, None)
        };
        let subject = Subject::of(mutation.command())?;
        for request in request_claims(mutation.command(), own, root)? {
            let path =
                ControlPlaneTxPaths::idempotency(request.domain, &request.meta.idempotency_key);
            if let Some(claim) = self.load_claim(&path, Some(&subject)).await? {
                let exact = claim.value.kind == request.kind
                    && claim.value.request_hash == request.request_hash;
                self.require_claim(mutation, request.domain, request.meta, &claim.value, exact)
                    .await?;
            }
        }
        Ok(())
    }

    /// Loads the claim at `path`. `subject` is the catalog operation of the
    /// request, if it has one.
    ///
    /// An undecodable claim cannot say which table it is for, so only a
    /// metastore administrator gets its diagnostics.
    pub(super) async fn load_claim(
        &self,
        path: &str,
        subject: Option<&Subject<'_>>,
    ) -> Result<Option<VersionedValue<ControlPlaneIdempotencyRecord>>, ApiError> {
        let absent = |error: &arco_core::Error| {
            matches!(
                error,
                arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }
            )
        };
        let version = match self.storage.head_raw(path).await {
            Ok(Some(object)) => object.version,
            Ok(None) => return Ok(None),
            Err(error) if absent(&error) => return Ok(None),
            Err(error) => return Err(ApiError::from(error)),
        };
        let bytes = match self.storage.get_raw(path).await {
            Ok(bytes) => bytes,
            Err(error) if absent(&error) => return Ok(None),
            Err(error) => return Err(ApiError::from(error)),
        };
        let error = match serde_json::from_slice(bytes.as_ref()) {
            Ok(value) => return Ok(Some(VersionedValue { value, version })),
            Err(error) => ApiError::internal(format!("failed to decode JSON at '{path}': {error}")),
        };
        let Some(subject) = subject else {
            return Err(error);
        };
        self.log_unreadable_claim(&error);
        let admin = CatalogAccess::manage_metastore();
        match self.require_access(&admin, subject.operation).await {
            Ok(()) => Err(error),
            Err(_) => Err(unmanaged_claim(subject.operation)),
        }
    }

    /// Authorizes an operation on a table that an earlier operation of the same
    /// handle registers. No grant can name that table yet, so this needs a
    /// metastore administrator; [`Self::bind_registered_table`] then binds the
    /// table's ID without deciding again.
    pub(super) async fn authorize_registered_table(
        &self,
        mut mutation: AuthorizedCatalogMutation,
    ) -> Result<AuthorizedCatalogMutation, ApiError> {
        let operation = Subject::of(mutation.command())?.operation;
        self.require_access(&CatalogAccess::manage_metastore(), operation)
            .await?;
        mutation.binds_at_execution = true;
        Ok(mutation)
    }

    /// Binds an operation [`Self::authorize_registered_table`] authorized to the
    /// table its name resolves to, now that it exists.
    pub(super) async fn bind_registered_table(
        &self,
        mut mutation: AuthorizedCatalogMutation,
    ) -> Result<AuthorizedCatalogMutation, ApiError> {
        if mutation.binds_at_execution {
            let subject = Subject::of(mutation.command())?;
            if let Some(id) = self.current_table_id(&subject).await? {
                mutation.target = TableExpectation::Existing(id);
            }
        }
        Ok(mutation)
    }

    fn log_unreadable_claim(&self, error: &ApiError) {
        tracing::warn!(
            error = ?error,
            request_id = %self.ctx.request_id,
            "an earlier catalog transaction claim, or the table it is for, is unreadable"
        );
    }

    async fn require_access(
        &self,
        access: &CatalogAccess,
        operation: &str,
    ) -> Result<(), ApiError> {
        catalog_authz::require(self.state, &self.ctx, access, operation).await
    }

    /// The ID the subject's name resolves to now.
    async fn current_table_id(&self, subject: &Subject<'_>) -> Result<Option<String>, ApiError> {
        match CatalogReader::new(self.storage.clone())
            .get_table_in_schema(subject.catalog, subject.schema, subject.table)
            .await
        {
            Ok(resolved) => Ok(resolved.map(|table| table.id)),
            Err(CatalogError::NotFound { .. }) => Ok(None),
            Err(error) => Err(ApiError::from(error)),
        }
    }

    /// Decides the operation on what its name resolves to now: a table, or the
    /// schema of a name that does not resolve or is to be registered. The outer
    /// error is a failed catalog read, the inner one the refusal.
    async fn authorize_current(
        &self,
        subject: &Subject<'_>,
        command: &CatalogMutation,
    ) -> Result<Result<AuthorizedCatalogMutation, ApiError>, ApiError> {
        let (catalog, schema) = (subject.catalog, subject.schema);
        let (access, target, manages_schema) = if !subject.changes_existing {
            (
                CatalogAccess::create_table(catalog, schema),
                TableExpectation::Absent,
                false,
            )
        } else if let Some(id) = self.current_table_id(subject).await? {
            (
                CatalogAccess::manage_table(catalog, schema, &id),
                TableExpectation::Existing(id),
                false,
            )
        } else {
            (
                CatalogAccess::manage_schema(catalog, schema),
                TableExpectation::Absent,
                true,
            )
        };
        Ok(self
            .require_access(&access, subject.operation)
            .await
            .map(|()| AuthorizedCatalogMutation {
                command: command.clone(),
                target,
                manages_schema,
                binds_at_execution: false,
            }))
    }

    /// The table an earlier attempt at exactly this request is for, once the
    /// principal is known to be allowed to learn of it. `None` when the key is
    /// free, or its claim is another request's, which claiming the key reports.
    async fn find_earlier_attempt(
        &self,
        subject: &Subject<'_>,
        held: Option<&AuthorizedCatalogMutation>,
        request: &RequestClaim<'_>,
    ) -> Result<Option<RecordedTarget>, ApiError> {
        let RequestClaim {
            domain,
            kind,
            meta,
            ref request_hash,
        } = *request;
        let path = ControlPlaneTxPaths::idempotency(domain, &meta.idempotency_key);
        let Some(claim) = self.load_claim(&path, Some(subject)).await? else {
            return Ok(None);
        };
        let claim = claim.value;
        let exact = if claim.kind == kind && claim.request_hash == *request_hash {
            let bindings = Box::pin(request_replay_bindings(
                &self.storage,
                self.ctx.catalog_caller().as_ref(),
                tx_kind_family(kind),
                request_hash,
            ))
            .await
            .map_err(ApiError::from)?;
            admit_bound_claim(&claim, bindings.request.as_ref()).is_ok()
        } else {
            false
        };
        let recorded = self
            .cover_claim(subject, held, domain, meta, &claim, exact)
            .await?;
        if !exact
            || !subject.changes_existing
            || (matches!(recorded, RecordedTarget::Table(_))
                && self.claim_is_freed(domain, &claim).await)
        {
            return Ok(None);
        }
        Ok(Some(recorded))
    }

    /// Requires that the principal may learn about `claim`, and returns its
    /// table.
    ///
    /// The claim's table must be one `held` already covers, or one the principal
    /// may manage. When nothing records the table of an earlier attempt at this
    /// request, managing the schema covers any table its name resolved to. For
    /// another request's claim the schema is not known either, so that takes a
    /// metastore administrator. The refusal is the same in every case, so it
    /// tells neither the claim's state nor whether the request matches it.
    ///
    /// A registration never needs an unrecorded table: if the claim is its own,
    /// no table was changed, and otherwise the caller learns only that the key
    /// is taken.
    async fn cover_claim(
        &self,
        subject: &Subject<'_>,
        held: Option<&AuthorizedCatalogMutation>,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
        exact: bool,
    ) -> Result<RecordedTarget, ApiError> {
        let recorded = self.recorded_target(domain, meta, claim).await;
        let (catalog, schema) = (subject.catalog, subject.schema);
        let needed = match &recorded {
            RecordedTarget::NoTable => None,
            RecordedTarget::Table(id) => (held.and_then(AuthorizedCatalogMutation::table_id)
                != Some(id.as_str()))
            .then(|| CatalogAccess::manage_table(catalog, schema, id)),
            RecordedTarget::Unknown if !subject.changes_existing => None,
            RecordedTarget::Unknown if exact => held
                .is_none_or(|held| !held.manages_schema)
                .then(|| CatalogAccess::manage_schema(catalog, schema)),
            RecordedTarget::Unknown => Some(CatalogAccess::manage_metastore()),
        };
        if let Some(access) = needed {
            self.require_access(&access, subject.operation)
                .await
                .map_err(|_| unmanaged_claim(subject.operation))?;
        }
        Ok(recorded)
    }

    /// Whether the claim's attempt was aborted, so that its key can be claimed
    /// again for the table the name resolves to now.
    async fn claim_is_freed(
        &self,
        domain: ControlPlaneTxDomain,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> bool {
        claim.tx_record.is_none()
            && matches!(
                self.load_json_required::<TxRecordLifecycle>(&ControlPlaneTxPaths::record(
                    domain,
                    &claim.tx_id,
                ))
                .await,
                Ok(Some(record)) if record.status == ControlPlaneTxStatus::Aborted
            )
    }

    /// The table `claim` is for: the one its event changes, or without a
    /// readable event, the one its caller was authorized on. A root's table is
    /// that of its catalog participant.
    async fn recorded_target(
        &self,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> RecordedTarget {
        let recorded = match domain {
            ControlPlaneTxDomain::Catalog => self.recorded_event_target(claim).await,
            ControlPlaneTxDomain::Root => self.recorded_participant_target(meta).await,
            ControlPlaneTxDomain::Orchestration => Ok(RecordedTarget::NoTable),
        };
        match recorded {
            Ok(RecordedTarget::Unknown) => {}
            Ok(recorded) => return recorded,
            Err(error) => self.log_unreadable_claim(&error),
        }
        claimed_table(claim)
    }

    /// The table of the catalog claim that the root holding `meta`'s key made.
    async fn recorded_participant_target(
        &self,
        meta: &ResolvedRequestMetadata,
    ) -> Result<RecordedTarget, ApiError> {
        let participant = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
        let claim = self
            .load_json_required::<ControlPlaneIdempotencyRecord>(&ControlPlaneTxPaths::idempotency(
                ControlPlaneTxDomain::Catalog,
                &participant.idempotency_key,
            ))
            .await?;
        let Some(claim) = claim else {
            return Ok(RecordedTarget::Unknown);
        };
        Ok(match self.recorded_event_target(&claim).await? {
            RecordedTarget::Unknown => claimed_table(&claim),
            recorded => recorded,
        })
    }

    /// The table the event of a catalog claim changes.
    async fn recorded_event_target(
        &self,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> Result<RecordedTarget, ApiError> {
        let mut record: Option<CatalogTxRecord> =
            self.record_from_idempotency::<CatalogTxReceipt>(claim)?;
        if record.is_none() {
            record = self
                .load_json_required(&ControlPlaneTxPaths::record(
                    ControlPlaneTxDomain::Catalog,
                    &claim.tx_id,
                ))
                .await?;
        }
        let Some(record) = record else {
            return Ok(RecordedTarget::Unknown);
        };
        let event: Option<CatalogEvent<CatalogDdlEvent>> = if let Some(json) = record
            .durable_append
            .as_ref()
            .and_then(|append| append.event_json.as_deref())
        {
            Some(serde_json::from_str(json).map_err(|error| {
                ApiError::internal(format!("failed to decode recorded catalog event: {error}"))
            })?)
        } else if let Some(receipt) = &record.result {
            self.load_json_required(&CatalogPaths::ledger_event(
                CatalogDomain::Catalog,
                &receipt.event_id,
            ))
            .await?
        } else {
            None
        };
        if let Some(event) = event {
            return Ok(event
                .payload
                .changed_table_id()
                .map_or(RecordedTarget::NoTable, |id| {
                    RecordedTarget::Table(id.to_string())
                }));
        }
        // A durable handle's transaction keeps its event in an intent.
        let table = self
            .catalog_writer()?
            .catalog_transaction_intent_table(&claim.tx_id)
            .await
            .map_err(ApiError::from)?;
        Ok(table.map_or(RecordedTarget::Unknown, RecordedTarget::Table))
    }
}

/// One key a catalog operation claims, with its request's kind and hash.
struct RequestClaim<'a> {
    domain: ControlPlaneTxDomain,
    kind: ControlPlaneTxKind,
    meta: &'a ResolvedRequestMetadata,
    request_hash: String,
}

/// The keys a catalog operation claims. A root claims its own key first, so it
/// can hold one while its catalog participant has none.
fn request_claims<'a>(
    command: &CatalogMutation,
    meta: &'a ResolvedRequestMetadata,
    root: Option<ParentRoot<'a>>,
) -> Result<Vec<RequestClaim<'a>>, ApiError> {
    let mut claims = vec![RequestClaim {
        domain: ControlPlaneTxDomain::Catalog,
        kind: ControlPlaneTxKind::CatalogDdl,
        meta,
        request_hash: command.request_hash()?,
    }];
    if let Some(root) = root {
        claims.push(RequestClaim {
            domain: ControlPlaneTxDomain::Root,
            kind: ControlPlaneTxKind::RootCommit,
            meta: root.meta,
            request_hash: root.request_hash.to_string(),
        });
    }
    Ok(claims)
}

fn claimed_table(claim: &ControlPlaneIdempotencyRecord) -> RecordedTarget {
    claim
        .authorized_table_id
        .clone()
        .map_or(RecordedTarget::Unknown, RecordedTarget::Table)
}
