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
    CatalogMutation, ControlPlaneTransactionService, IdempotencyClaim, ResolvedRequestMetadata,
    RootMutation, TxRecordLifecycle, admit_bound_claim, tx_kind_family,
};

/// The table an earlier claim of the same request is for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedTarget {
    /// There is no claim, or it cannot answer this request.
    None,
    /// The claim updates or drops this table.
    Table(String),
    /// There is a claim, and nothing records its table.
    Unknown,
}

/// The root transaction a catalog operation belongs to.
#[derive(Debug, Clone, Copy)]
pub(super) struct ParentRoot<'a> {
    meta: &'a ResolvedRequestMetadata,
    request_hash: &'a str,
}

/// A catalog operation the request principal may perform, with the table
/// identity the decision covers.
#[derive(Debug, Clone)]
pub(super) struct AuthorizedCatalogMutation {
    command: CatalogMutation,
    target: TableExpectation,
    /// Whether the principal may manage the schema, so that a claim whose table
    /// nothing records is theirs to resolve too.
    manages_schema: bool,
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
            TableExpectation::Existing(id) => Some(id),
            TableExpectation::Absent | TableExpectation::Unchecked => None,
        }
    }

    /// Whether this decision covers a claim for `recorded`. A claim of an
    /// unknown table needs a principal who manages the schema, unless it is
    /// `resumable`: continuing it applies only to the bound table and reports
    /// no earlier state.
    fn covers(&self, recorded: &RecordedTarget, resumable: bool) -> bool {
        match (recorded, &self.target) {
            (RecordedTarget::Table(recorded), TableExpectation::Existing(authorized)) => {
                recorded == authorized
            }
            (RecordedTarget::Table(_), _) => false,
            (RecordedTarget::None | RecordedTarget::Unknown, _) => resumable || self.manages_schema,
        }
    }

    /// Whether the operation changes a table that already exists, so that its
    /// recorded outcome belongs to one table ID.
    const fn changes_existing_table(&self) -> bool {
        matches!(
            self.command,
            CatalogMutation::UpdateTable { .. } | CatalogMutation::DropTable { .. }
        )
    }
}

fn no_privilege_model(operation: &str) -> ApiError {
    ApiError::forbidden(format!("{operation}:no_privilege_model"))
}

/// The refusal for a claim whose table the caller may not manage.
///
/// It is the native refusal for a table without a grant, and is the same
/// whatever state the claim is in, so it discloses none of it.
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

        let (target, manages_schema) = match &command {
            CatalogMutation::RegisterTable {
                catalog, schema, ..
            } => {
                self.require_access(
                    &CatalogAccess::create_table(catalog, schema),
                    "create_table_denied",
                )
                .await?;
                (TableExpectation::Absent, false)
            }
            CatalogMutation::UpdateTable {
                catalog,
                schema,
                table,
                ..
            } => {
                self.authorize_table_change(
                    meta,
                    &command,
                    root,
                    [catalog, schema, table],
                    "update_table_denied",
                )
                .await?
            }
            CatalogMutation::DropTable {
                catalog,
                schema,
                table,
            } => {
                self.authorize_table_change(
                    meta,
                    &command,
                    root,
                    [catalog, schema, table],
                    "drop_table_denied",
                )
                .await?
            }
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
        Ok(AuthorizedCatalogMutation {
            command,
            target,
            manages_schema,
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

    /// Refuses an earlier claim that the authorization does not cover, before
    /// its state is disclosed or it is settled, replayed or resumed.
    ///
    /// Authorization already looked for one, so this meets only a claim made or
    /// changed since. The refusal is the one a changed live identity gets.
    pub(super) async fn require_covered_claim(
        &self,
        mutation: &AuthorizedCatalogMutation,
        claim: &IdempotencyClaim,
    ) -> Result<(), ApiError> {
        let Some(existing) = claim.existing() else {
            return Ok(());
        };
        if !mutation.changes_existing_table() {
            return Ok(());
        }
        let recorded = self.recorded_target(existing).await;
        self.require_covered(mutation, recorded, claim.is_resumable())
    }

    /// Applies [`Self::require_covered_claim`] to the catalog participants of a
    /// root whose own claim is `root`.
    pub(super) async fn require_covered_root_claim(
        &self,
        meta: &ResolvedRequestMetadata,
        authorized: &[AuthorizedCatalogMutation],
        root: &ControlPlaneIdempotencyRecord,
        resumable: bool,
    ) -> Result<(), ApiError> {
        for mutation in authorized
            .iter()
            .filter(|mutation| mutation.changes_existing_table())
        {
            let recorded = self.recorded_participant_target(meta, root).await;
            self.require_covered(mutation, recorded, resumable)?;
        }
        Ok(())
    }

    fn require_covered(
        &self,
        mutation: &AuthorizedCatalogMutation,
        recorded: Result<RecordedTarget, ApiError>,
        resumable: bool,
    ) -> Result<(), ApiError> {
        let covered = match recorded {
            Ok(recorded) => mutation.covers(&recorded, resumable),
            Err(error) => {
                self.log_unreadable_claim(&error);
                false
            }
        };
        if covered {
            Ok(())
        } else {
            Err(ApiError::precondition_failed(
                "table identity changed after authorization",
            ))
        }
    }

    fn log_unreadable_claim(&self, error: &ApiError) {
        tracing::warn!(
            error = ?error,
            request_id = %self.ctx.request_id,
            "the table of an earlier catalog transaction claim is unreadable"
        );
    }

    async fn require_access(
        &self,
        access: &CatalogAccess,
        operation: &str,
    ) -> Result<(), ApiError> {
        catalog_authz::require(self.state, &self.ctx, access, operation).await
    }

    /// Authorizes an update or drop. Returns the identity it must bind, and
    /// whether the decision established that the principal manages the schema.
    ///
    /// The target is the table the name resolves to, or its schema when the
    /// name does not resolve. When an earlier attempt at the same request holds
    /// the key, the target is the table that attempt was for, such as one its
    /// drop already removed. A claim whose table is not recorded needs the
    /// schema, which covers any table the name resolved to.
    ///
    /// The decision on the current target comes first. A caller it refuses gets
    /// that refusal whether or not the key is in use, and a caller it allows
    /// gets one fixed refusal for a claim they may not manage. Neither depends
    /// on the claim's state, and an unreadable claim is reported as such only to
    /// a caller who may manage the schema.
    async fn authorize_table_change(
        &self,
        meta: &ResolvedRequestMetadata,
        command: &CatalogMutation,
        root: Option<ParentRoot<'_>>,
        [catalog, schema, table]: [&str; 3],
        operation: &str,
    ) -> Result<(TableExpectation, bool), ApiError> {
        // Resolve the name before looking for a claim, so that a name which a
        // concurrent attempt already dropped always has a claim to find.
        let current = match CatalogReader::new(self.storage.clone())
            .get_table_in_schema(catalog, schema, table)
            .await
        {
            Ok(resolved) => resolved.map(|table| table.id),
            Err(CatalogError::NotFound { .. }) => None,
            Err(error) => return Err(ApiError::from(error)),
        };
        let manage_schema = CatalogAccess::manage_schema(catalog, schema);
        let (decision, target) = if let Some(id) = current {
            let access = CatalogAccess::manage_table(catalog, schema, &id);
            (
                self.require_access(&access, operation).await,
                TableExpectation::Existing(id),
            )
        } else {
            (
                self.require_access(&manage_schema, operation).await,
                TableExpectation::Absent,
            )
        };

        let recorded = match self.recorded_target_for(meta, command, root).await {
            Ok(recorded) => recorded,
            Err(error) => {
                self.log_unreadable_claim(&error);
                decision?;
                return Err(match self.require_access(&manage_schema, operation).await {
                    Ok(()) => error,
                    Err(_) => unmanaged_claim(operation),
                });
            }
        };
        // An absent target was decided on the schema.
        let on_schema = target == TableExpectation::Absent;
        match recorded {
            RecordedTarget::None => decision.map(|()| (target, on_schema)),
            RecordedTarget::Table(recorded) => {
                let access = CatalogAccess::manage_table(catalog, schema, &recorded);
                let recorded = TableExpectation::Existing(recorded);
                if recorded == target {
                    return decision.map(|()| (target, false));
                }
                if self.require_access(&access, operation).await.is_ok() {
                    return Ok((recorded, false));
                }
                decision?;
                Err(unmanaged_claim(operation))
            }
            RecordedTarget::Unknown => {
                decision?;
                self.require_access(&manage_schema, operation)
                    .await
                    .map_err(|_| unmanaged_claim(operation))?;
                Ok((target, true))
            }
        }
    }

    /// The table an earlier attempt at exactly this request is for, when its
    /// claim admits the caller.
    async fn recorded_target_for(
        &self,
        meta: &ResolvedRequestMetadata,
        command: &CatalogMutation,
        root: Option<ParentRoot<'_>>,
    ) -> Result<RecordedTarget, ApiError> {
        let own = self
            .admitted_claim(
                ControlPlaneTxDomain::Catalog,
                ControlPlaneTxKind::CatalogDdl,
                meta,
                &command.request_hash()?,
            )
            .await?;
        if let Some(claim) = own {
            let recorded = self.recorded_target(&claim).await?;
            if recorded != RecordedTarget::None {
                return Ok(recorded);
            }
        }
        // A root claims its own key first, so it can hold one while its catalog
        // participant has none.
        let Some(root) = root else {
            return Ok(RecordedTarget::None);
        };
        match self
            .admitted_claim(
                ControlPlaneTxDomain::Root,
                ControlPlaneTxKind::RootCommit,
                root.meta,
                root.request_hash,
            )
            .await?
        {
            Some(claim) => self.recorded_root_target(&claim).await,
            None => Ok(RecordedTarget::None),
        }
    }

    /// The claim on `meta`'s key, if it is for this request and admits the
    /// caller. Claiming the key reports any other claim as a conflict.
    async fn admitted_claim(
        &self,
        domain: ControlPlaneTxDomain,
        kind: ControlPlaneTxKind,
        meta: &ResolvedRequestMetadata,
        request_hash: &str,
    ) -> Result<Option<ControlPlaneIdempotencyRecord>, ApiError> {
        let Some(claim) =
            self.load_json_required::<ControlPlaneIdempotencyRecord>(
                &ControlPlaneTxPaths::idempotency(domain, &meta.idempotency_key),
            )
            .await?
        else {
            return Ok(None);
        };
        if claim.kind != kind || claim.request_hash != request_hash {
            return Ok(None);
        }
        let bindings = Box::pin(request_replay_bindings(
            &self.storage,
            self.ctx.catalog_caller().as_ref(),
            tx_kind_family(kind),
            request_hash,
        ))
        .await
        .map_err(ApiError::from)?;
        Ok(admit_bound_claim(&claim, bindings.request.as_ref())
            .is_ok()
            .then_some(claim))
    }

    /// The table of a root's catalog participant: from the participant's own
    /// claim, or from the root's when the participant has none.
    async fn recorded_participant_target(
        &self,
        meta: &ResolvedRequestMetadata,
        root: &ControlPlaneIdempotencyRecord,
    ) -> Result<RecordedTarget, ApiError> {
        let participant = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
        let claim = self
            .load_json_required::<ControlPlaneIdempotencyRecord>(&ControlPlaneTxPaths::idempotency(
                ControlPlaneTxDomain::Catalog,
                &participant.idempotency_key,
            ))
            .await?;
        if let Some(claim) = claim {
            let recorded = self.recorded_target(&claim).await?;
            if recorded != RecordedTarget::None {
                return Ok(recorded);
            }
        }
        self.recorded_root_target(root).await
    }

    /// The table a root claim records. An aborted root frees its key.
    async fn recorded_root_target(
        &self,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> Result<RecordedTarget, ApiError> {
        let record: Option<TxRecordLifecycle> = self
            .load_json_required(&ControlPlaneTxPaths::record(
                ControlPlaneTxDomain::Root,
                &claim.tx_id,
            ))
            .await?;
        if claim.tx_record.is_none()
            && record.is_some_and(|record| record.status == ControlPlaneTxStatus::Aborted)
        {
            return Ok(RecordedTarget::None);
        }
        Ok(claimed_table(claim))
    }

    /// The table a catalog claim is for: the one its event changes, or before
    /// it has an event, the one its caller was authorized on. An aborted
    /// attempt frees its key.
    async fn recorded_target(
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
            return Ok(claimed_table(claim));
        };
        if record.status == ControlPlaneTxStatus::Aborted {
            return Ok(RecordedTarget::None);
        }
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
        let table = match event {
            Some(event) => event.payload.changed_table_id().map(str::to_string),
            // A durable handle's transaction keeps its event in an intent.
            None => self
                .catalog_writer()?
                .catalog_transaction_intent_table(&claim.tx_id)
                .await
                .map_err(ApiError::from)?,
        };
        Ok(table.map_or_else(|| claimed_table(claim), RecordedTarget::Table))
    }
}

fn claimed_table(claim: &ControlPlaneIdempotencyRecord) -> RecordedTarget {
    claim
        .authorized_table_id
        .clone()
        .map_or(RecordedTarget::Unknown, RecordedTarget::Table)
}
