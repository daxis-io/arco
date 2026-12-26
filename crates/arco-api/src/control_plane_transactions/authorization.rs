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
    admit_bound_claim, tx_kind_family,
};

/// A catalog operation the request principal may perform, with the table
/// identity the decision covers.
#[derive(Debug, Clone)]
pub(super) struct AuthorizedCatalogMutation {
    command: CatalogMutation,
    target: TableExpectation,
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

impl ControlPlaneTransactionService<'_> {
    /// Authorizes one catalog operation for the request principal.
    ///
    /// Reads only. Callers run it before they claim an idempotency key, look up
    /// an earlier outcome, or write anything. `meta` names the operation's own
    /// idempotency key: a root participant's derived key inside a root.
    pub(super) async fn authorize_catalog_mutation(
        &self,
        meta: &ResolvedRequestMetadata,
        command: CatalogMutation,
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

        let target = match &command {
            CatalogMutation::RegisterTable {
                catalog, schema, ..
            } => {
                self.require_access(
                    &CatalogAccess::create_table(catalog, schema),
                    "create_table_denied",
                )
                .await?;
                TableExpectation::Absent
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
        Ok(AuthorizedCatalogMutation { command, target })
    }

    /// Authorizes every catalog operation of a root transaction, in order.
    pub(super) async fn authorize_root_catalog_mutations(
        &self,
        meta: &ResolvedRequestMetadata,
        mutations: &[RootMutation],
    ) -> Result<Vec<AuthorizedCatalogMutation>, ApiError> {
        let mut authorized = Vec::new();
        for mutation in mutations {
            if let RootMutation::Catalog(command) = mutation {
                let participant = self.root_participant_metadata(meta, mutation.domain());
                authorized.push(
                    self.authorize_catalog_mutation(&participant, command.clone())
                        .await?,
                );
            }
        }
        Ok(authorized)
    }

    /// Refuses an earlier outcome that the authorization does not cover.
    ///
    /// An outcome can be recorded after authorization looked for one, or belong
    /// to a table the caller cannot manage. The refusal is the one a changed
    /// live identity gets, so it does not disclose the outcome.
    pub(super) async fn require_covered_outcome(
        &self,
        mutation: &AuthorizedCatalogMutation,
        marker: &ControlPlaneIdempotencyRecord,
    ) -> Result<(), ApiError> {
        if !mutation.changes_existing_table() {
            return Ok(());
        }
        match (self.recorded_table(marker).await?, mutation.target()) {
            (Some(recorded), TableExpectation::Existing(authorized)) if recorded == *authorized => {
                Ok(())
            }
            _ => Err(table_identity_changed()),
        }
    }

    /// Applies [`Self::require_covered_outcome`] to a visible root's catalog
    /// participants.
    pub(super) async fn require_covered_root_outcome(
        &self,
        meta: &ResolvedRequestMetadata,
        authorized: &[AuthorizedCatalogMutation],
    ) -> Result<(), ApiError> {
        let participant = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
        for mutation in authorized
            .iter()
            .filter(|mutation| mutation.changes_existing_table())
        {
            let marker = self
                .catalog_claim(&participant)
                .await?
                .ok_or_else(table_identity_changed)?;
            self.require_covered_outcome(mutation, &marker).await?;
        }
        Ok(())
    }

    async fn require_access(
        &self,
        access: &CatalogAccess,
        operation: &str,
    ) -> Result<(), ApiError> {
        catalog_authz::require(self.state, &self.ctx, access, operation).await
    }

    /// Authorizes an update or drop and returns the identity it must bind.
    ///
    /// The target is the table the name resolves to, or its schema when the
    /// name does not resolve. A retry whose first attempt recorded another
    /// table, such as a drop that already applied, is authorized on the
    /// recorded table instead, but only for a caller who may manage that table.
    /// Anyone else gets the answer they would get without a recorded outcome.
    async fn authorize_table_change(
        &self,
        meta: &ResolvedRequestMetadata,
        command: &CatalogMutation,
        [catalog, schema, table]: [&str; 3],
        operation: &str,
    ) -> Result<TableExpectation, ApiError> {
        // Resolve the name before looking for an outcome, so that a name which
        // a concurrent attempt already dropped always has an outcome to find.
        let current = match CatalogReader::new(self.storage.clone())
            .get_table_in_schema(catalog, schema, table)
            .await
        {
            Ok(resolved) => resolved.map(|table| table.id),
            Err(CatalogError::NotFound { .. }) => None,
            Err(error) => return Err(ApiError::from(error)),
        };
        if let Some(recorded) = self.recorded_table_for(meta, command).await?
            && current.as_deref() != Some(recorded.as_str())
            && self
                .require_access(
                    &CatalogAccess::manage_table(catalog, schema, &recorded),
                    operation,
                )
                .await
                .is_ok()
        {
            return Ok(TableExpectation::Existing(recorded));
        }
        let (access, target) = current.map_or_else(
            || {
                (
                    CatalogAccess::manage_schema(catalog, schema),
                    TableExpectation::Absent,
                )
            },
            |id| {
                (
                    CatalogAccess::manage_table(catalog, schema, &id),
                    TableExpectation::Existing(id),
                )
            },
        );
        self.require_access(&access, operation).await?;
        Ok(target)
    }

    /// The table an earlier attempt at exactly this request changed, when its
    /// claim admits the caller.
    async fn recorded_table_for(
        &self,
        meta: &ResolvedRequestMetadata,
        command: &CatalogMutation,
    ) -> Result<Option<String>, ApiError> {
        let Some(marker) = self.catalog_claim(meta).await? else {
            return Ok(None);
        };
        let request_hash = command.request_hash()?;
        if marker.kind != ControlPlaneTxKind::CatalogDdl || marker.request_hash != request_hash {
            return Ok(None);
        }
        let bindings = Box::pin(request_replay_bindings(
            &self.storage,
            self.ctx.catalog_caller().as_ref(),
            tx_kind_family(ControlPlaneTxKind::CatalogDdl),
            &request_hash,
        ))
        .await
        .map_err(ApiError::from)?;
        if admit_bound_claim(&marker, bindings.request.as_ref()).is_err() {
            return Ok(None);
        }
        self.recorded_table(&marker).await
    }

    async fn catalog_claim(
        &self,
        meta: &ResolvedRequestMetadata,
    ) -> Result<Option<ControlPlaneIdempotencyRecord>, ApiError> {
        self.load_json_required(&ControlPlaneTxPaths::idempotency(
            ControlPlaneTxDomain::Catalog,
            &meta.idempotency_key,
        ))
        .await
    }

    /// The table ID in the event a claim's transaction recorded, or `None` when
    /// it recorded no event or was aborted.
    async fn recorded_table(
        &self,
        marker: &ControlPlaneIdempotencyRecord,
    ) -> Result<Option<String>, ApiError> {
        let mut record: Option<CatalogTxRecord> =
            self.record_from_idempotency::<CatalogTxReceipt>(marker)?;
        if record.is_none() {
            record = self
                .load_json_required(&ControlPlaneTxPaths::record(
                    ControlPlaneTxDomain::Catalog,
                    &marker.tx_id,
                ))
                .await?;
        }
        let Some(record) = record.filter(|record| record.status != ControlPlaneTxStatus::Aborted)
        else {
            return Ok(None);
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
        Ok(event.and_then(|event| match event.payload {
            CatalogDdlEvent::TableUpdated { table } => Some(table.id),
            CatalogDdlEvent::TableDropped { table_id, .. } => Some(table_id),
            _ => None,
        }))
    }
}

/// The refusal the catalog writer gives for a changed live identity.
fn table_identity_changed() -> ApiError {
    ApiError::precondition_failed("table identity changed after authorization")
}
