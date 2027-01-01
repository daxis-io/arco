//! Object authorization for the transaction service's catalog operations.
//!
//! HTTP, gRPC and root transactions all reach the same catalog executor, which
//! accepts only an [`AuthorizedCatalogMutation`]. This module is the only place
//! that builds one, so no caller can skip the check. Durable handles refuse
//! catalog operations and never reach it.
//!
//! The rules and denial messages are those of the native table routes:
//! [`CatalogAccess`] evaluated by [`catalog_authz::require`].
//!
//! A table keeps the location it was registered with. An update that names one
//! is refused for every caller, because a grant on the table follows its stable
//! ID and would reach whatever the new location holds.

use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::metastore::publish::validate_governed_location_if_configured;
use arco_catalog::{
    CatalogAuthorityKind, CatalogDdlEvent, CatalogError, CatalogReader, TableExpectation,
};
use arco_core::catalog_event::CatalogEvent;
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::control_plane_transactions::{
    CatalogTxReceipt, CatalogTxRecord, ClaimCatalogScope, ControlPlaneIdempotencyRecord,
    ControlPlaneTxDomain, ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxRecord,
    ControlPlaneTxStatus, DomainCommit, RootTxReceipt, RootTxRecord,
};
use arco_uc::catalog_access::CatalogAccess;

use crate::error::ApiError;
use crate::routes::catalog_authz;

use super::{
    CatalogMutation, ControlPlaneTransactionService, ResolvedRequestMetadata, RootMutation,
    TxRecordLifecycle, VersionedValue,
};

/// The one refusal for an idempotency key whose claim the caller may not learn
/// about. It names neither the request's operation nor the claim's, and tells
/// neither the claim's state nor whether the request matches it.
const CLAIM_DENIED: &str = "idempotency_key_denied";

/// What a catalog operation acts on.
enum Target<'a> {
    NewCatalog,
    NewSchema {
        catalog: &'a str,
    },
    NewTable {
        catalog: &'a str,
        schema: &'a str,
    },
    /// A table that already exists, if its name resolves.
    Table {
        catalog: &'a str,
        schema: &'a str,
        table: &'a str,
    },
}

/// The object a catalog operation names, and how its refusals are labelled.
struct Subject<'a> {
    operation: &'static str,
    target: Target<'a>,
}

impl<'a> Subject<'a> {
    fn of(command: &'a CatalogMutation) -> Self {
        let (operation, target) = match command {
            CatalogMutation::CreateCatalog { .. } => ("create_catalog_denied", Target::NewCatalog),
            CatalogMutation::CreateSchema { catalog, .. } => {
                ("create_schema_denied", Target::NewSchema { catalog })
            }
            CatalogMutation::RegisterTable {
                catalog, schema, ..
            } => ("create_table_denied", Target::NewTable { catalog, schema }),
            CatalogMutation::UpdateTable {
                catalog,
                schema,
                table,
                ..
            } => (
                "update_table_denied",
                Target::Table {
                    catalog,
                    schema,
                    table,
                },
            ),
            CatalogMutation::RenameTable {
                catalog,
                schema,
                table,
                ..
            } => (
                "rename_table_denied",
                Target::Table {
                    catalog,
                    schema,
                    table,
                },
            ),
            CatalogMutation::DropTable {
                catalog,
                schema,
                table,
            } => (
                "drop_table_denied",
                Target::Table {
                    catalog,
                    schema,
                    table,
                },
            ),
        };
        Self { operation, target }
    }

    /// Whether the operation changes a table that already exists.
    const fn changes_existing(&self) -> bool {
        matches!(self.target, Target::Table { .. })
    }

    /// The scope of this operation when its name resolves to `table_id`.
    fn scope(&self, table_id: Option<String>) -> ClaimCatalogScope {
        match self.target {
            Target::NewCatalog => ClaimCatalogScope::NewCatalog,
            Target::NewSchema { catalog } => ClaimCatalogScope::NewSchema {
                catalog: catalog.to_string(),
            },
            Target::NewTable { catalog, schema } => ClaimCatalogScope::NewTable {
                catalog: catalog.to_string(),
                schema: schema.to_string(),
            },
            Target::Table {
                catalog, schema, ..
            } => {
                let (catalog, schema) = (catalog.to_string(), schema.to_string());
                match table_id {
                    Some(table_id) => ClaimCatalogScope::Table {
                        catalog,
                        schema,
                        table_id,
                    },
                    None => ClaimCatalogScope::Schema { catalog, schema },
                }
            }
        }
    }
}

/// The native rule for a scope. A claim whose scope is not known takes the
/// strictest one.
fn required_access(scope: Option<&ClaimCatalogScope>) -> Option<CatalogAccess> {
    match scope {
        Some(ClaimCatalogScope::NoCatalogOperation) => None,
        Some(ClaimCatalogScope::NewCatalog) => Some(CatalogAccess::create_catalog()),
        Some(ClaimCatalogScope::NewSchema { catalog }) => {
            Some(CatalogAccess::create_schema(catalog))
        }
        Some(ClaimCatalogScope::NewTable { catalog, schema }) => {
            Some(CatalogAccess::create_table(catalog, schema))
        }
        Some(ClaimCatalogScope::Schema { catalog, schema }) => {
            Some(CatalogAccess::manage_schema(catalog, schema))
        }
        Some(ClaimCatalogScope::Table {
            catalog,
            schema,
            table_id,
        }) => Some(CatalogAccess::manage_table(catalog, schema, table_id)),
        None => Some(CatalogAccess::manage_metastore()),
    }
}

fn is_catalog(commit: &DomainCommit) -> bool {
    commit.domain == ControlPlaneTxDomain::Catalog
}

/// A catalog operation the request principal may perform, with what the
/// decision covers. It is never stored, so a later request decides again.
#[derive(Debug, Clone)]
pub(super) struct AuthorizedCatalogMutation {
    command: CatalogMutation,
    scope: ClaimCatalogScope,
}

impl AuthorizedCatalogMutation {
    /// The authorized operation.
    pub(super) const fn command(&self) -> &CatalogMutation {
        &self.command
    }

    /// What the decision covers, which the claim records.
    pub(super) const fn scope(&self) -> &ClaimCatalogScope {
        &self.scope
    }

    /// The identity an update, rename or drop must bind at commit.
    pub(super) fn target(&self) -> TableExpectation {
        match &self.scope {
            ClaimCatalogScope::Table { table_id, .. } => {
                TableExpectation::Existing(table_id.clone())
            }
            _ => TableExpectation::Absent,
        }
    }
}

/// The answer to a caller who may not learn about the claim that holds its key.
///
/// A request without a catalog operation has no catalog decision to report. It
/// gets the conflict that any other use of the key gives, which does not say that
/// the key belongs to a catalog change.
pub(super) fn claim_refusal(has_catalog_operation: bool, error: ApiError) -> ApiError {
    if !has_catalog_operation && error.status() == axum::http::StatusCode::FORBIDDEN {
        return key_conflict();
    }
    error
}

/// The conflict of a key that was used for another request.
pub(super) fn key_conflict() -> ApiError {
    ApiError::conflict("Idempotency-Key already used with different request body")
}

impl ControlPlaneTransactionService<'_> {
    /// Authorizes one catalog operation for the request principal.
    ///
    /// Reads only. Callers run it before they claim an idempotency key,
    /// disclose an earlier outcome, or write anything. `meta` names the
    /// operation's own idempotency key: inside a root, the participant's
    /// derived key. `root` is that root's metadata and request hash.
    pub(super) async fn authorize_catalog_mutation(
        &self,
        meta: &ResolvedRequestMetadata,
        command: CatalogMutation,
        root: Option<(&ResolvedRequestMetadata, &str)>,
    ) -> Result<AuthorizedCatalogMutation, ApiError> {
        // This transaction stack is part of the legacy synchronous-compactor
        // authority. A control/v1 root must never reach it, including through
        // root transactions. The catalog-facing HTTP, UC, and Iceberg routes
        // use CatalogAuthority directly; until this legacy receipt protocol is
        // redesigned around StateToken it fails closed.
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

        let subject = Subject::of(&command);
        // Without a principal nothing is read: neither the name nor a claim.
        catalog_authz::require_principal(&self.ctx, subject.operation)?;
        // A rename also creates a name in the schema. No table scope covers
        // that, so it is required here for a first attempt and a retry alike.
        if let CatalogMutation::RenameTable {
            catalog, schema, ..
        } = &command
        {
            let access = CatalogAccess::create_table(catalog, schema);
            catalog_authz::require(self.state, &self.ctx, &access, subject.operation).await?;
        }
        // Resolve the name before looking for a claim, so that a name which a
        // concurrent attempt already dropped always has a claim to find.
        let current = self.authorize_current(&subject).await?;

        // A root claims its own key first, so it can hold one while its catalog
        // participant has none.
        let own_hash = command.request_hash()?;
        let mut keys = vec![(
            ControlPlaneTxDomain::Catalog,
            ControlPlaneTxKind::CatalogDdl,
            meta,
            own_hash.as_str(),
        )];
        if let Some((root_meta, root_hash)) = root {
            keys.push((
                ControlPlaneTxDomain::Root,
                ControlPlaneTxKind::RootCommit,
                root_meta,
                root_hash,
            ));
        }
        let mut claimed = None;
        for (domain, kind, meta, request_hash) in keys {
            let path = ControlPlaneTxPaths::idempotency(domain, &meta.idempotency_key);
            // A caller whom neither the current target nor the claim admits gets
            // the refusal of an unused key, so it does not learn that this one
            // was used.
            let claim = match self.load_claim(&path, true).await {
                Ok(Some(claim)) => claim.value,
                Ok(None) => continue,
                Err(error) => return Err(current.err().unwrap_or(error)),
            };
            let same = claim.kind == kind && claim.request_hash == request_hash;
            let covered = self
                .cover_claim(
                    Some(&subject),
                    current.as_ref().ok(),
                    domain,
                    meta,
                    &claim,
                    same,
                )
                .await;
            let scope = match covered {
                Ok(scope) => scope,
                Err(error) => return Err(current.err().unwrap_or(error)),
            };
            if same
                && matches!(scope, Some(ClaimCatalogScope::Table { .. }))
                && !self.claim_is_freed(domain, &claim).await
            {
                claimed = claimed.or(scope);
            }
        }
        // A retry is authorized on the table its earlier attempt was for.
        let scope = match claimed {
            Some(scope) => scope,
            None => current?,
        };
        self.require_locations(&command).await?;
        Ok(AuthorizedCatalogMutation { command, scope })
    }

    /// Refuses a table location that this service may not record. It runs after
    /// the decision, so only a caller that may make the change learns of it, and
    /// before a claim, so the key stays free.
    async fn require_locations(&self, command: &CatalogMutation) -> Result<(), ApiError> {
        match command {
            CatalogMutation::UpdateTable {
                location: Some(_), ..
            } => Err(ApiError::bad_request(
                "a table's location cannot be changed after registration",
            )),
            CatalogMutation::RegisterTable {
                location: Some(location),
                ..
            } => validate_governed_location_if_configured(
                &self.storage,
                &self.ctx.workspace,
                location,
            )
            .await
            .map_err(ApiError::from),
            _ => Ok(()),
        }
    }

    /// Authorizes the catalog operation of a root transaction, if it has one.
    /// Domains are unique in a root, so it has at most one. `request_hash` is
    /// the root's.
    pub(super) async fn authorize_root_catalog_mutation(
        &self,
        meta: &ResolvedRequestMetadata,
        request_hash: &str,
        mutations: &[RootMutation],
    ) -> Result<Option<AuthorizedCatalogMutation>, ApiError> {
        for mutation in mutations {
            if let RootMutation::Catalog(command) = mutation {
                let participant =
                    self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
                return self
                    .authorize_catalog_mutation(
                        &participant,
                        command.clone(),
                        Some((meta, request_hash)),
                    )
                    .await
                    .map(Some);
            }
        }
        Ok(None)
    }

    /// Resolve the permission view before observing whether a protected ID exists.
    pub(super) async fn lookup_transaction<T: serde::de::DeserializeOwned>(
        &self,
        domain: ControlPlaneTxDomain,
        id: &str,
        has_catalog: impl FnOnce(&T) -> bool,
    ) -> Result<ControlPlaneTxRecord<T>, ApiError> {
        let missing = || ApiError::not_found(format!("{domain} transaction not found"));
        if !super::is_canonical_transaction_ulid(id) {
            return Err(missing());
        }
        let view = if domain == ControlPlaneTxDomain::Orchestration {
            None
        } else {
            if self.ctx.user_id.as_deref().is_none_or(str::is_empty) {
                return Err(missing());
            }
            Some(catalog_authz::TableReadView::resolve(self.state, &self.ctx).await?)
        };
        let record = self
            .lookup_json::<ControlPlaneTxRecord<T>>(
                domain,
                id,
                "record",
                &ControlPlaneTxPaths::record(domain, id),
            )
            .await?
            .filter(|record| record.tx_id == id)
            .ok_or_else(missing)?;
        let Some(view) = view else {
            return Ok(record);
        };
        if record
            .result
            .as_ref()
            .is_some_and(|receipt| !has_catalog(receipt))
        {
            return Ok(record);
        }

        // A superseding claim describes a different attempt. Only metastore
        // MANAGE covers a record with no matching scope.
        let claim = if record.idempotency_key.is_empty() {
            None
        } else {
            let path = ControlPlaneTxPaths::idempotency(domain, &record.idempotency_key);
            self.lookup_json::<ControlPlaneIdempotencyRecord>(domain, id, "claim", &path)
                .await?
                .filter(|claim| super::idempotency_marker_matches_transaction(claim, &record))
        };
        let scope = claim
            .as_ref()
            .and_then(|claim| claim.catalog_scope.as_ref());
        let allowed = match required_access(scope) {
            Some(access) => view.allows(&access),
            None => domain == ControlPlaneTxDomain::Root && record.result.is_none(),
        };
        if !allowed {
            return Err(missing());
        }
        Ok(record)
    }

    /// Decode errors can contain stored values and the claim path identifies a key.
    async fn lookup_json<T: serde::de::DeserializeOwned>(
        &self,
        domain: ControlPlaneTxDomain,
        tx_id: &str,
        object: &'static str,
        path: &str,
    ) -> Result<Option<T>, ApiError> {
        match self.storage.get_raw(path).await {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|error| {
                tracing::warn!(
                    %domain, %tx_id, %object, request_id = %self.ctx.request_id,
                    category = ?error.classify(), line = error.line(), column = error.column(),
                    "unreadable transaction lookup evidence"
                );
                ApiError::not_found(format!("{domain} transaction not found"))
            }),
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                Ok(None)
            }
            Err(error) => Err(ApiError::from(error)),
        }
    }

    /// Refuses a stored catalog or root claim the principal may not learn
    /// about, and an earlier attempt of this request on a table other than the
    /// authorized one.
    ///
    /// Claiming a key runs this before it compares, classifies, fences, repairs
    /// or returns the claim that holds it, whatever the request contains.
    /// `held` is the request's catalog operation, if it has one, and `same`
    /// says whether the claim is for this same request body. Without a catalog
    /// operation the refusal is the conflict of any used key.
    pub(super) async fn require_claim(
        &self,
        held: Option<&AuthorizedCatalogMutation>,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
        same: bool,
    ) -> Result<(), ApiError> {
        let subject = held.map(|held| Subject::of(held.command()));
        let held = held.map(AuthorizedCatalogMutation::scope);
        let scope = self
            .cover_claim(subject.as_ref(), held, domain, meta, claim, same)
            .await
            .map_err(|error| claim_refusal(held.is_some(), error))?;
        if same
            && matches!(scope, Some(ClaimCatalogScope::Table { .. }))
            && scope.as_ref() != held
            && !self.claim_is_freed(domain, claim).await
        {
            // A new request finds this claim and is authorized for its table.
            return Err(ApiError::precondition_failed(
                "table identity changed after authorization",
            ));
        }
        Ok(())
    }

    /// Loads the claim at `path`.
    ///
    /// An undecodable catalog or root claim cannot say what it is for. When
    /// `guarded`, only a metastore administrator gets its diagnostics.
    pub(super) async fn load_claim(
        &self,
        path: &str,
        guarded: bool,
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
        match serde_json::from_slice(bytes.as_ref()) {
            Ok(value) => Ok(Some(VersionedValue { value, version })),
            Err(error) => {
                let error =
                    ApiError::internal(format!("failed to decode JSON at '{path}': {error}"));
                if guarded {
                    self.log_unreadable_claim(&error);
                    self.require_scope(None, None).await?;
                }
                Err(error)
            }
        }
    }

    fn log_unreadable_claim(&self, error: &ApiError) {
        tracing::warn!(
            error = ?error,
            request_id = %self.ctx.request_id,
            "an earlier catalog transaction claim, or the table it is for, is unreadable"
        );
    }

    /// Decides the operation on what its name resolves to now: a table, or the
    /// schema of a name that does not resolve or is to be registered. The outer
    /// error is a failed catalog read, the inner one the refusal.
    async fn authorize_current(
        &self,
        subject: &Subject<'_>,
    ) -> Result<Result<ClaimCatalogScope, ApiError>, ApiError> {
        let table = if let Target::Table {
            catalog,
            schema,
            table,
        } = subject.target
        {
            match CatalogReader::new(self.storage.clone())
                .get_table_in_schema(catalog, schema, table)
                .await
            {
                Ok(table) => table.map(|table| table.id),
                Err(CatalogError::NotFound { .. }) => None,
                Err(error) => return Err(ApiError::from(error)),
            }
        } else {
            None
        };
        let scope = subject.scope(table);
        if let Some(access) = required_access(Some(&scope))
            && let Err(refusal) =
                catalog_authz::require(self.state, &self.ctx, &access, subject.operation).await
        {
            return Ok(Err(refusal));
        }
        Ok(Ok(scope))
    }

    /// Requires that the principal may learn about `claim`, and returns its
    /// scope. The scope is the claim's own, never the request's, unless both are
    /// the same request.
    async fn cover_claim(
        &self,
        subject: Option<&Subject<'_>>,
        held: Option<&ClaimCatalogScope>,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
        same: bool,
    ) -> Result<Option<ClaimCatalogScope>, ApiError> {
        let scope = if claim.catalog_scope.is_some() {
            claim.catalog_scope.clone()
        } else {
            self.unrecorded_scope(subject, domain, meta, claim, same)
                .await
        };
        self.require_scope(held, scope.as_ref()).await?;
        Ok(scope)
    }

    async fn require_scope(
        &self,
        held: Option<&ClaimCatalogScope>,
        scope: Option<&ClaimCatalogScope>,
    ) -> Result<(), ApiError> {
        if held.is_some() && held == scope {
            return Ok(());
        }
        let Some(access) = required_access(scope) else {
            return Ok(());
        };
        catalog_authz::require(self.state, &self.ctx, &access, CLAIM_DENIED)
            .await
            .map_err(|_| ApiError::forbidden(format!("{CLAIM_DENIED}:authz_absence_of_allow")))
    }

    /// The scope of a claim from a version that did not record one, or `None`
    /// when it cannot be known. An update or drop needs evidence of its table:
    /// lost evidence looks the same as an attempt that changed nothing.
    async fn unrecorded_scope(
        &self,
        subject: Option<&Subject<'_>>,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
        same: bool,
    ) -> Option<ClaimCatalogScope> {
        if same {
            // The claim's hash covers the operation, its catalog and its schema.
            let Some(subject) = subject else {
                return Some(ClaimCatalogScope::NoCatalogOperation);
            };
            if !subject.changes_existing() {
                return Some(subject.scope(None));
            }
            return match self.recorded_table(domain, meta, claim).await {
                Ok(table) => table.map(|table| subject.scope(Some(table))),
                Err(error) => {
                    self.log_unreadable_claim(&error);
                    None
                }
            };
        }
        if domain == ControlPlaneTxDomain::Root {
            let record: Option<RootTxRecord> = self
                .claim_record::<RootTxReceipt>(domain, claim)
                .await
                .ok()?;
            if !record?.result?.domain_commits.iter().any(is_catalog) {
                return Some(ClaimCatalogScope::NoCatalogOperation);
            }
        }
        None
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

    async fn claim_record<T: serde::de::DeserializeOwned>(
        &self,
        domain: ControlPlaneTxDomain,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> Result<Option<ControlPlaneTxRecord<T>>, ApiError> {
        match self.record_from_idempotency::<T>(claim)? {
            Some(record) => Ok(Some(record)),
            None => {
                self.load_json_required(&ControlPlaneTxPaths::record(domain, &claim.tx_id))
                    .await
            }
        }
    }

    /// The ID of the table that the event of `claim` changes, if its evidence
    /// names one. A root's table is that of its catalog participant.
    async fn recorded_table(
        &self,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> Result<Option<String>, ApiError> {
        let child = if domain == ControlPlaneTxDomain::Root {
            self.claim_record::<RootTxReceipt>(domain, claim)
                .await?
                .and_then(|root| root.result)
                .and_then(|receipt| receipt.domain_commits.into_iter().find(is_catalog))
        } else {
            None
        };
        let record: Option<CatalogTxRecord> = if let Some(child) = child {
            let path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Catalog, &child.tx_id);
            self.load_json_required(&path).await?
        } else {
            let marker;
            let claim = if domain == ControlPlaneTxDomain::Root {
                let meta = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
                let path = ControlPlaneTxPaths::idempotency(
                    ControlPlaneTxDomain::Catalog,
                    &meta.idempotency_key,
                );
                marker = self
                    .load_json_required::<ControlPlaneIdempotencyRecord>(&path)
                    .await?;
                let Some(marker) = &marker else {
                    return Ok(None);
                };
                marker
            } else {
                claim
            };
            self.claim_record::<CatalogTxReceipt>(ControlPlaneTxDomain::Catalog, claim)
                .await?
        };
        let Some(record) = record else {
            return Ok(None);
        };
        let append = record.durable_append.and_then(|append| append.event_json);
        let event: Option<CatalogEvent<CatalogDdlEvent>> = if let Some(json) = append {
            Some(serde_json::from_str(&json).map_err(|error| {
                ApiError::internal(format!("failed to decode recorded catalog event: {error}"))
            })?)
        } else if let Some(receipt) = record.result {
            self.load_json_required(&CatalogPaths::ledger_event(
                CatalogDomain::Catalog,
                &receipt.event_id,
            ))
            .await?
        } else {
            None
        };
        Ok(event.and_then(|event| event.payload.changed_table_id().map(str::to_string)))
    }
}
