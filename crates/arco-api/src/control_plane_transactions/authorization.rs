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
//! The names of an operation are resolved once, to an [`ObjectPath`]. The decision
//! is made on its stable IDs, the claim records them, and the commit checks them.
//!
//! A table keeps the location it was registered with. An update that names one
//! is refused for every caller, because a grant on the table follows its stable
//! ID and would reach whatever the new location holds.

use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::metastore::publish::validate_governed_location_if_configured;
use arco_catalog::{CatalogAuthorityKind, CatalogDdlEvent, CatalogReader, TableExpectation};
use arco_core::catalog_event::CatalogEvent;
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::control_plane_transactions::{
    CatalogTxReceipt, CatalogTxRecord, ClaimCatalogScope, ControlPlaneIdempotencyRecord,
    ControlPlaneTxDomain, ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxRecord,
    ControlPlaneTxStatus, DomainCommit, RootTxReceipt, RootTxRecord,
};
use arco_uc::catalog_access::{CatalogAccess, ObjectPath};

use crate::error::ApiError;
use crate::routes::catalog_authz;

use super::{
    CatalogMutation, ControlPlaneTransactionService, ResolvedRequestMetadata, RootMutation,
    TxRecordLifecycle, VersionedValue, admit_bound_claim, tx_kind_family,
};

/// Why the evidence of an earlier attempt gives no answer.
enum Evidence {
    /// It is stored, but not in a form this binary understands.
    Undecodable(ApiError),
    /// Storage failed. It says nothing about the attempt.
    Unread(ApiError),
}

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

    /// The names of the catalog and schema that the operation acts in.
    const fn names(&self) -> Option<(&'a str, Option<&'a str>)> {
        match self.target {
            Target::NewCatalog => None,
            Target::NewSchema { catalog } => Some((catalog, None)),
            Target::NewTable { catalog, schema }
            | Target::Table {
                catalog, schema, ..
            } => Some((catalog, Some(schema))),
        }
    }

    /// The scope of this operation when its names resolve to `path`, if that is
    /// known, and to `table_id`.
    fn scope(&self, path: Option<&ObjectPath>, table_id: Option<String>) -> ClaimCatalogScope {
        let catalog_id = path.and_then(|path| path.catalog_id().map(str::to_string));
        let schema_id = path.and_then(|path| path.schema_id().map(str::to_string));
        match self.target {
            Target::NewCatalog => ClaimCatalogScope::NewCatalog,
            Target::NewSchema { catalog } => ClaimCatalogScope::NewSchema {
                catalog: catalog.to_string(),
                catalog_id,
            },
            Target::NewTable { catalog, schema } => ClaimCatalogScope::NewTable {
                catalog: catalog.to_string(),
                catalog_id,
                schema: schema.to_string(),
                schema_id,
            },
            Target::Table {
                catalog, schema, ..
            } => {
                let (catalog, schema) = (catalog.to_string(), schema.to_string());
                match table_id {
                    Some(table_id) => ClaimCatalogScope::Table {
                        catalog,
                        catalog_id,
                        schema,
                        schema_id,
                        table_id,
                    },
                    None => ClaimCatalogScope::Schema {
                        catalog,
                        catalog_id,
                        schema,
                        schema_id,
                    },
                }
            }
        }
    }
}

/// The table of a scope.
fn table_of(scope: Option<&ClaimCatalogScope>) -> Option<&str> {
    match scope {
        Some(ClaimCatalogScope::Table { table_id, .. }) => Some(table_id),
        _ => None,
    }
}

/// The catalog and schema of a scope, with the IDs that it recorded.
fn scope_path(scope: &ClaimCatalogScope) -> Option<ObjectPath> {
    match scope {
        ClaimCatalogScope::NoCatalogOperation | ClaimCatalogScope::NewCatalog => None,
        ClaimCatalogScope::NewSchema {
            catalog,
            catalog_id,
        } => Some(ObjectPath::catalog(catalog, catalog_id.clone())),
        ClaimCatalogScope::NewTable {
            catalog,
            catalog_id,
            schema,
            schema_id,
        }
        | ClaimCatalogScope::Schema {
            catalog,
            catalog_id,
            schema,
            schema_id,
        }
        | ClaimCatalogScope::Table {
            catalog,
            catalog_id,
            schema,
            schema_id,
            ..
        } => Some(
            ObjectPath::catalog(catalog, catalog_id.clone()).with_schema(schema, schema_id.clone()),
        ),
    }
}

/// The native rule for a scope. A claim whose scope is not known takes the
/// strictest one, and so does a scope without the IDs of its catalog and schema:
/// no grant covers an object that is not known.
fn required_access(scope: Option<&ClaimCatalogScope>) -> Option<CatalogAccess> {
    let Some(scope) = scope else {
        return Some(CatalogAccess::manage_metastore());
    };
    let Some(path) = scope_path(scope) else {
        return matches!(scope, ClaimCatalogScope::NewCatalog).then(CatalogAccess::create_catalog);
    };
    Some(match scope {
        ClaimCatalogScope::NewSchema { .. } => CatalogAccess::create_schema(&path),
        ClaimCatalogScope::NewTable { .. } => CatalogAccess::create_table(&path),
        ClaimCatalogScope::Table { table_id, .. } => CatalogAccess::manage_table(&path, table_id),
        _ => CatalogAccess::manage_schema(&path),
    })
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

    /// The catalog and schema that the operation must still find at commit.
    pub(super) fn path(&self) -> Option<ObjectPath> {
        scope_path(&self.scope)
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

/// The conflict of a key that was used for another request. A caller who may not
/// learn about the claim that holds its key gets it too, so it does not say whose
/// key it was, what for, or in which state the earlier transaction is.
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
        // Resolve the name before looking for a claim, so that a name which a
        // concurrent attempt already dropped always has a claim to find.
        let mut unread = false;
        let current = match self.current_scope(&subject).await {
            Ok(scope) => {
                // A rename also creates a name in the schema. No table scope covers
                // that, so it is required here for a first attempt and a retry alike.
                if matches!(command, CatalogMutation::RenameTable { .. })
                    && let Some(path) = scope_path(&scope)
                {
                    let access = CatalogAccess::create_table(&path);
                    catalog_authz::require(self.state, &self.ctx, &access, subject.operation)
                        .await?;
                }
                self.authorize_current(&subject, scope).await
            }
            // A retry of a create can still be decided on the IDs that its claim
            // recorded. Without such a claim this error is the answer.
            Err(error) if !subject.changes_existing() => {
                unread = true;
                Err(error)
            }
            Err(error) => return Err(error),
        };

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
        // A caller who may make the change learns first whether its location is
        // refused, so that answer does not depend on the key.
        let location_checked = current.is_ok();
        if location_checked
            && let Err(refusal) = self.require_locations(&command).await
            && !self.is_committed_registration(&command, &keys).await?
        {
            return Err(refusal);
        }
        let mut claimed = None;
        for &(domain, kind, meta, request_hash) in &keys {
            let path = ControlPlaneTxPaths::idempotency(domain, &meta.idempotency_key);
            // A caller whom neither the current target nor the claim admits gets
            // the refusal of an unused key, so it does not learn that this one
            // was used. One whom only the current target admits gets the conflict
            // of any used key.
            let claim = match self.load_claim(&path, true).await {
                Ok(Some(claim)) => claim.value,
                Ok(None) => continue,
                Err(error) => return Err(current.err().unwrap_or(error)),
            };
            let same = claim.kind == kind && claim.request_hash == request_hash;
            // Without a decision on the current target, only the claim can admit the
            // caller. One of another principal does not, whatever the caller may do.
            // The key then gets the answer of an unused one.
            if same && current.is_err() {
                match self.claim_admits_caller(kind, request_hash, &claim).await {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => return Err(current.err().unwrap_or(error)),
                }
            }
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
                && (unread || matches!(scope, Some(ClaimCatalogScope::Table { .. })))
                && !self.claim_is_freed(domain, &claim).await
            {
                claimed = claimed.or(scope);
            }
        }
        // A retry is authorized on the table its earlier attempt was for, and so is
        // one of a create when the catalog cannot be read now.
        let scope = match claimed {
            Some(scope) => scope,
            None => current?,
        };
        if !location_checked
            && let Err(refusal) = self.require_locations(&command).await
            && !self.is_committed_registration(&command, &keys).await?
        {
            return Err(refusal);
        }
        Ok(AuthorizedCatalogMutation { command, scope })
    }

    /// Whether `command` is a registration that already committed with one of
    /// `keys`, so that claiming the key only returns the recorded outcome. Such a
    /// retry records no location, whatever governs it now. An update that names a
    /// location is never answered this way: no update may name one.
    ///
    /// Only for a caller who may make the change: a failed read is an error, which
    /// says that the answer is not known.
    async fn is_committed_registration(
        &self,
        command: &CatalogMutation,
        keys: &[(
            ControlPlaneTxDomain,
            ControlPlaneTxKind,
            &ResolvedRequestMetadata,
            &str,
        )],
    ) -> Result<bool, ApiError> {
        if !matches!(command, CatalogMutation::RegisterTable { .. }) {
            return Ok(false);
        }
        for (domain, kind, meta, request_hash) in keys {
            let path = ControlPlaneTxPaths::idempotency(*domain, &meta.idempotency_key);
            let claim = self.evidence::<ControlPlaneIdempotencyRecord>(&path).await;
            let Some(claim) = self.understood(claim)? else {
                continue;
            };
            if claim.kind != *kind || claim.request_hash != *request_hash {
                continue;
            }
            if !self
                .claim_admits_caller(*kind, request_hash, &claim)
                .await?
            {
                continue;
            }
            // As when the key is claimed: a stored result, or a visible record.
            let visible = claim.tx_record.is_some() || {
                let path = ControlPlaneTxPaths::record(*domain, &claim.tx_id);
                let record = self.evidence::<TxRecordLifecycle>(&path).await;
                self.understood(record)?
                    .is_some_and(|record| record.status == ControlPlaneTxStatus::Visible)
            };
            if visible {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `claim` may answer this caller's request with `request_hash`: it names
    /// the caller, or it is from before claims named one.
    async fn claim_admits_caller(
        &self,
        kind: ControlPlaneTxKind,
        request_hash: &str,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> Result<bool, ApiError> {
        let bindings = Box::pin(arco_catalog::authz::ownership::request_replay_bindings(
            &self.storage,
            self.ctx.catalog_caller().as_ref(),
            tx_kind_family(kind),
            request_hash,
        ))
        .await
        .map_err(ApiError::from)?;
        Ok(admit_bound_claim(claim, bindings.request.as_ref()).is_ok())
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
    /// says whether the claim is for this same request body. The refusal is the
    /// conflict of any used key.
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
            .await?;
        if same
            && matches!(scope, Some(ClaimCatalogScope::Table { .. }))
            && table_of(scope.as_ref()) != table_of(held)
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

    /// What the operation's names resolve to now: a table, or the schema of a
    /// name that does not resolve or is to be registered. Reads only the catalog.
    async fn current_scope(&self, subject: &Subject<'_>) -> Result<ClaimCatalogScope, ApiError> {
        let Some((catalog, schema)) = subject.names() else {
            return Ok(subject.scope(None, None));
        };
        let reader = CatalogReader::new(self.storage.clone());
        let (path, table) = if let Target::Table {
            catalog,
            schema,
            table,
        } = subject.target
        {
            reader.resolve_table(catalog, schema, table).await
        } else {
            let path = reader.resolve_path(catalog, schema).await;
            path.map(|path| (path, None))
        }
        .map_err(ApiError::from)?;
        let table = table.map(|table| table.id);
        Ok(subject.scope(Some(&path), table))
    }

    /// Decides the operation on what its names resolve to now.
    async fn authorize_current(
        &self,
        subject: &Subject<'_>,
        scope: ClaimCatalogScope,
    ) -> Result<ClaimCatalogScope, ApiError> {
        if let Some(access) = required_access(Some(&scope)) {
            catalog_authz::require(self.state, &self.ctx, &access, subject.operation).await?;
        }
        Ok(scope)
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
            Ok(claim.catalog_scope.clone())
        } else {
            self.unrecorded_scope(subject, domain, meta, claim, same)
                .await
        };
        // An administrator is covered whatever the evidence says. Anyone else
        // gets a failed read as what it is, not as a conflict.
        let (scope, unread) = match scope {
            Ok(scope) => (scope, None),
            Err(error) => (None, Some(error)),
        };
        // A request without a catalog operation is never the one that made a
        // catalog claim. That conflict needs no permissions, so it is the same
        // when they cannot be read.
        if subject.is_none() && required_access(scope.as_ref()).is_some() {
            return Err(key_conflict());
        }
        match self.require_scope(held, scope.as_ref()).await {
            Ok(()) => Ok(scope),
            Err(refusal) => Err(unread.unwrap_or(refusal)),
        }
    }

    /// Requires that the principal may learn about a claim with `scope`. The
    /// refusal is the conflict of any used key. A permission view that cannot be
    /// read is `503`.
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
        // A root without a catalog operation may come without a principal.
        if self.ctx.user_id.as_deref().is_none_or(str::is_empty) {
            return Err(key_conflict());
        }
        let view = catalog_authz::TableReadView::resolve(self.state, &self.ctx).await?;
        if view.allows(&access) {
            Ok(())
        } else {
            Err(key_conflict())
        }
    }

    /// The scope of a claim from a version that did not record one, or `None`
    /// when it cannot be known. It needs evidence of the objects: lost evidence
    /// looks the same as an attempt that changed nothing. The error is a failed
    /// read.
    async fn unrecorded_scope(
        &self,
        subject: Option<&Subject<'_>>,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
        same: bool,
    ) -> Result<Option<ClaimCatalogScope>, ApiError> {
        if same {
            // The claim's hash covers the operation and the names of its catalog
            // and schema. Only the event says which objects had those names.
            let Some(subject) = subject else {
                return Ok(Some(ClaimCatalogScope::NoCatalogOperation));
            };
            let event = self.recorded_event(domain, meta, claim).await;
            let Some(event) = self.understood(event)? else {
                return Ok(None);
            };
            let table = event.changed_table_id().map(str::to_string);
            if subject.changes_existing() && table.is_none() {
                return Ok(None);
            }
            // A schema never changes its catalog.
            let path = CatalogReader::new(self.storage.clone())
                .schema_path(event.schema_id())
                .await
                .map_err(ApiError::from)?;
            return Ok(Some(subject.scope(path.as_ref(), table)));
        }
        if domain == ControlPlaneTxDomain::Root {
            let record = self.claim_record::<RootTxReceipt>(domain, claim).await;
            let record: Option<RootTxRecord> = self.understood(record)?;
            if record
                .and_then(|record| record.result)
                .is_some_and(|receipt| !receipt.domain_commits.iter().any(is_catalog))
            {
                return Ok(Some(ClaimCatalogScope::NoCatalogOperation));
            }
        }
        Ok(None)
    }

    /// Evidence that cannot be decoded names nothing. A failed read is an error.
    fn understood<T>(&self, evidence: Result<Option<T>, Evidence>) -> Result<Option<T>, ApiError> {
        match evidence {
            Ok(found) => Ok(found),
            Err(Evidence::Undecodable(error)) => {
                self.log_unreadable_claim(&error);
                Ok(None)
            }
            Err(Evidence::Unread(error)) => {
                self.log_unreadable_claim(&error);
                Err(error)
            }
        }
    }

    async fn evidence<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<Option<T>, Evidence> {
        match self.storage.get_raw(path).await {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|error| {
                Evidence::Undecodable(ApiError::internal(format!(
                    "failed to decode JSON at '{path}': {error}"
                )))
            }),
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                Ok(None)
            }
            Err(error) => Err(Evidence::Unread(ApiError::from(error))),
        }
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
    ) -> Result<Option<ControlPlaneTxRecord<T>>, Evidence> {
        match self
            .record_from_idempotency::<T>(claim)
            .map_err(Evidence::Undecodable)?
        {
            Some(record) => Ok(Some(record)),
            None => {
                self.evidence(&ControlPlaneTxPaths::record(domain, &claim.tx_id))
                    .await
            }
        }
    }

    /// The catalog event of `claim`, if there is evidence of one. A root's event is
    /// that of its catalog participant.
    async fn recorded_event(
        &self,
        domain: ControlPlaneTxDomain,
        meta: &ResolvedRequestMetadata,
        claim: &ControlPlaneIdempotencyRecord,
    ) -> Result<Option<CatalogDdlEvent>, Evidence> {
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
            self.evidence(&path).await?
        } else {
            let marker;
            let claim = if domain == ControlPlaneTxDomain::Root {
                let meta = self.root_participant_metadata(meta, ControlPlaneTxDomain::Catalog);
                let path = ControlPlaneTxPaths::idempotency(
                    ControlPlaneTxDomain::Catalog,
                    &meta.idempotency_key,
                );
                marker = self
                    .evidence::<ControlPlaneIdempotencyRecord>(&path)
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
                Evidence::Undecodable(ApiError::internal(format!(
                    "failed to decode recorded catalog event: {error}"
                )))
            })?)
        } else if let Some(receipt) = record.result {
            self.evidence(&CatalogPaths::ledger_event(
                CatalogDomain::Catalog,
                &receipt.event_id,
            ))
            .await?
        } else {
            None
        };
        Ok(event.map(|event| event.payload))
    }
}
