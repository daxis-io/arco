//! Permission compilation from authoritative metastore state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use arco_core::ControlPlaneScope;

use crate::error::{CatalogError, Result};
use crate::identity::memberships::IdentitySnapshot;
use crate::metastore::events::{GrantRecord, LifecycleState, PrincipalKind, PrincipalRecord};
use crate::metastore::replay::MetastoreState;
use crate::state_store::StateToken;

use super::decision::IdentityBinding;
use super::grants::ActiveGrant;
use super::object_access::METASTORE_OBJECT_TYPE;
use super::privileges::Privilege;
use super::securable::{SecurableRef, SecurableType};

/// Securable object metadata needed for permission inheritance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurableObject {
    /// Stable object ID. IDs are unique only within one object type.
    pub object_id: String,
    /// Stable object type.
    pub object_type: String,
    /// Optional stable ID of the parent securable. When the object type has a
    /// typed parent in the authority chain ([`SecurableType::parent_type`]),
    /// the ID names a securable of that parent type. Otherwise it must name
    /// exactly one securable in the compile input.
    pub parent_object_id: Option<String>,
    /// Owner principal ID.
    pub owner_principal_id: String,
}

impl SecurableObject {
    /// Creates a securable object descriptor.
    #[must_use]
    pub fn new(
        object_id: impl Into<String>,
        object_type: impl Into<String>,
        parent_object_id: Option<&str>,
        owner_principal_id: impl Into<String>,
    ) -> Self {
        Self {
            object_id: object_id.into(),
            object_type: object_type.into(),
            parent_object_id: parent_object_id.map(str::to_string),
            owner_principal_id: owner_principal_id.into(),
        }
    }
}

/// Input for permission compilation.
#[derive(Clone, Copy)]
pub struct PermissionCompileInput<'a> {
    /// Replayed authoritative metastore state.
    pub metastore: &'a MetastoreState,
    /// Identity and group expansion snapshot.
    pub identity: &'a IdentitySnapshot,
    /// Securable hierarchy descriptors.
    pub securables: &'a [SecurableObject],
    /// Ledger watermark used for the compiled view.
    pub ledger_watermark: &'a str,
}

/// One compiled permission row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledPermissionRow {
    /// Effective principal ID.
    pub principal_id: String,
    /// Effective object ID.
    pub object_id: String,
    /// Effective object type.
    pub object_type: String,
    /// Effective privilege.
    pub privilege: Privilege,
    /// Source kind, such as `grant` or `owner`.
    pub source: String,
    /// Source grant ID, if row was derived from a grant.
    pub source_grant_id: Option<String>,
    /// Source principal ID.
    pub source_principal_id: String,
    /// Source object ID.
    pub source_object_id: String,
    /// Slash-delimited stable object inheritance path.
    pub inheritance_path: String,
    /// Whether grant option applies.
    pub grant_option: bool,
    /// Group snapshot version used for expansion.
    pub group_snapshot_version: String,
}

/// Principal/object/object-type key for permission row lookup.
type PermissionIndexKey = (String, String, String);

/// Compiled permission view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledPermissionSet {
    /// Ledger watermark for the compiled view.
    pub ledger_watermark: String,
    /// Group snapshot version.
    pub group_snapshot_version: String,
    /// Whether this view is fresh enough for enforcement.
    pub fresh: bool,
    tenant_identity_cut: Option<StateToken>,
    /// Compiled permission rows.
    rows: Vec<CompiledPermissionRow>,
    by_principal_object: BTreeMap<PermissionIndexKey, Vec<usize>>,
}

impl CompiledPermissionSet {
    /// Creates a compiled permission set.
    #[must_use]
    pub fn new(
        ledger_watermark: impl Into<String>,
        group_snapshot_version: impl Into<String>,
        fresh: bool,
        rows: Vec<CompiledPermissionRow>,
    ) -> Self {
        let mut by_principal_object: BTreeMap<PermissionIndexKey, Vec<usize>> = BTreeMap::new();
        for (idx, row) in rows.iter().enumerate() {
            let key = (
                row.principal_id.clone(),
                row.object_id.clone(),
                row.object_type.to_ascii_uppercase(),
            );
            by_principal_object.entry(key).or_default().push(idx);
        }

        Self {
            ledger_watermark: ledger_watermark.into(),
            group_snapshot_version: group_snapshot_version.into(),
            fresh,
            tenant_identity_cut: None,
            rows,
            by_principal_object,
        }
    }

    /// Attach the authenticated tenant principal cut used to compile this view.
    #[must_use]
    pub fn with_tenant_identity_cut(mut self, cut: StateToken) -> Self {
        self.tenant_identity_cut = Some(cut);
        self
    }

    /// Return the tenant principal cut associated with this permission view.
    #[must_use]
    pub fn tenant_identity_cut(&self) -> Option<&StateToken> {
        self.tenant_identity_cut.as_ref()
    }

    /// Checks that a permission view carries the tenant identity evidence required by its source.
    #[must_use]
    pub fn admits_tenant_identity_cut(&self, tenant: &str, required: bool) -> bool {
        admits_identity_cut(self.tenant_identity_cut(), tenant, required)
    }

    /// Returns the compiled permission rows.
    #[must_use]
    pub fn rows(&self) -> &[CompiledPermissionRow] {
        &self.rows
    }

    /// Returns the number of rows in the principal/object/object-type index bucket.
    #[must_use]
    pub fn candidate_row_count(
        &self,
        principal_id: &str,
        object_id: &str,
        object_type: &str,
    ) -> usize {
        self.candidate_indices(principal_id, object_id, object_type)
            .len()
    }

    fn candidate_indices(
        &self,
        principal_id: &str,
        object_id: &str,
        object_type: &str,
    ) -> &[usize] {
        let key = (
            principal_id.to_string(),
            object_id.to_string(),
            object_type.to_ascii_uppercase(),
        );
        self.by_principal_object
            .get(&key)
            .map_or(&[], Vec::as_slice)
    }

    /// Iterates rows for principal, object, and privilege.
    pub fn rows_for_principal_object_privilege(
        &self,
        principal_id: &str,
        object_id: &str,
        object_type: &str,
        privilege: Privilege,
    ) -> impl Iterator<Item = &CompiledPermissionRow> {
        self.matching_candidates(principal_id, object_id, object_type, privilege)
            .1
    }

    /// Report the index bucket size for metrics without a second lookup.
    pub(crate) fn matching_candidates(
        &self,
        principal_id: &str,
        object_id: &str,
        object_type: &str,
        privilege: Privilege,
    ) -> (usize, impl Iterator<Item = &CompiledPermissionRow>) {
        let indices = self.candidate_indices(principal_id, object_id, object_type);
        let matches = indices
            .iter()
            .filter_map(|idx| self.rows.get(*idx))
            .filter(move |row| {
                row.principal_id == principal_id
                    && row.object_id == object_id
                    && row.object_type.eq_ignore_ascii_case(object_type)
            })
            .filter(move |row| row.privilege.legacy_implies(privilege));
        (indices.len(), matches)
    }
}

/// Checks that a view's tenant identity cut matches its source's requirement:
/// an identity-bound source needs a non-empty `TenantIdentity`/`principals`
/// cut for this tenant, and a workspace-only source needs no cut.
fn admits_identity_cut(cut: Option<&StateToken>, tenant: &str, required: bool) -> bool {
    cut.map_or(!required, |cut| {
        required
            && cut.logical_sequence() > 0
            && matches!(cut.scope().root(), arco_core::AuthorityRoot::TenantIdentity)
            && cut.scope().domain() == "principals"
            && cut.scope().tenant_id() == tenant
    })
}

/// Compiles grants and ownership into an enforcement view.
///
/// This is the legacy-arm compiler. Its rows use [`Privilege::legacy_implies`].
///
/// A grant applies to a securable only when it names that securable, or one of the
/// securable's ancestors, by both object ID and object type. Object types compare ignoring
/// ASCII case. A grant that names no securable of its type compiles to no rows.
///
/// # Errors
///
/// Returns an error if a securable references a missing or ambiguous parent, or if a parent
/// chain is cyclic.
pub fn compile_permissions(input: PermissionCompileInput<'_>) -> Result<CompiledPermissionSet> {
    compile_permissions_with_active(input, |principal_id| {
        principal_is_active(input.metastore, principal_id)
    })
}

pub(crate) fn compile_permissions_with_active(
    input: PermissionCompileInput<'_>,
    principal_is_active: impl Fn(&str) -> bool,
) -> Result<CompiledPermissionSet> {
    let parents = resolve_parents(input.securables)?;

    let mut rows = Vec::new();
    for object in input.securables {
        if !object.owner_principal_id.is_empty() && principal_is_active(&object.owner_principal_id)
        {
            rows.push(owner_row(object, input.identity.snapshot_version()));
        }
    }

    for record in input.metastore.grants.values() {
        let Some(grant) = ActiveGrant::from_record(record) else {
            continue;
        };
        // Grants of V2-only privileges stay invisible to the legacy arm.
        if !grant.privilege.is_legacy() {
            continue;
        }
        if !principal_is_active(&grant.principal_id) {
            continue;
        }
        for (index, object) in input.securables.iter().enumerate() {
            let Some(inheritance_path) =
                grant_inheritance_path(&grant, index, input.securables, &parents)
            else {
                continue;
            };
            for effective_principal in input.identity.effective_members(&grant.principal_id) {
                if !principal_is_active(&effective_principal) {
                    continue;
                }
                rows.push(CompiledPermissionRow {
                    principal_id: effective_principal,
                    object_id: object.object_id.clone(),
                    object_type: object.object_type.clone(),
                    privilege: grant.privilege,
                    source: "grant".to_string(),
                    source_grant_id: Some(grant.grant_id.clone()),
                    source_principal_id: grant.principal_id.clone(),
                    source_object_id: grant.object_id.clone(),
                    inheritance_path: inheritance_path.clone(),
                    grant_option: grant.grant_option,
                    group_snapshot_version: input.identity.snapshot_version().to_string(),
                });
            }
        }
    }

    rows.sort_by(|left, right| {
        (
            &left.principal_id,
            &left.object_id,
            left.privilege,
            &left.source,
        )
            .cmp(&(
                &right.principal_id,
                &right.object_id,
                right.privilege,
                &right.source,
            ))
    });

    Ok(CompiledPermissionSet::new(
        input.ledger_watermark,
        input.identity.snapshot_version(),
        true,
        rows,
    ))
}

/// Compiles the permission view for one metastore scope.
///
/// Securables are the scope's metastore root plus every active catalog object,
/// external location, and managed root in the replayed state. Grants and
/// ownership therefore resolve on exactly the object identities the UC routes
/// authorize against (`METASTORE`, `CATALOG`/`SCHEMA`/`TABLE`,
/// `EXTERNAL_LOCATION`, `MANAGED_ROOT`).
///
/// The typed metastore securable (`METASTORE`, `scope.metastore_id()`) is
/// always synthesized. Grants match securables by type and ID, so a catalog
/// object of another type that shares the metastore's ID is a separate
/// securable and never suppresses the metastore root. An active `METASTORE`
/// catalog-object record with the metastore's ID supplies the root's owner.
///
/// The metastore event model does not record parent linkage between securable
/// objects, so the compiled hierarchy is flat: a grant authorizes the object it
/// names, and inheritance from an ancestor is not synthesized. This is the
/// fail-closed direction — a caller is never granted more than the ledger
/// states — but it means a metastore-wide grant does not by itself imply
/// per-catalog privileges.
///
/// The server and the offline first-administrator command share this function,
/// so they agree on who administers a metastore.
///
/// # Errors
///
/// Returns an error when the securable hierarchy cannot be compiled.
pub fn compile_scope_permissions(
    scope: &ControlPlaneScope,
    state: &MetastoreState,
    ledger_watermark: &str,
) -> Result<CompiledPermissionSet> {
    if state.grants.values().any(|grant| {
        grant.lifecycle_state == LifecycleState::Active && grant.identity_cut.is_some()
    }) {
        return Err(CatalogError::Validation {
            message: "active grants require a tenant identity permission source".into(),
        });
    }

    let mut securables: Vec<SecurableObject> = Vec::new();
    let mut metastore_owner = String::new();

    for object in state.catalog_objects.values() {
        if object.lifecycle_state != LifecycleState::Active {
            continue;
        }
        if object.object_id == scope.metastore_id()
            && object
                .object_type
                .eq_ignore_ascii_case(METASTORE_OBJECT_TYPE)
        {
            metastore_owner.clone_from(&object.owner);
            continue;
        }
        securables.push(SecurableObject::new(
            object.object_id.clone(),
            object.object_type.clone(),
            None,
            object.owner.clone(),
        ));
    }
    for table in state.table_securables.values() {
        if state
            .catalog_objects
            .get(&table.table_id)
            .is_some_and(|object| object.object_type.eq_ignore_ascii_case("TABLE"))
        {
            return Err(CatalogError::Validation {
                message: "overlapping table securable authorities require migration".into(),
            });
        }
        if !table.retired {
            securables.push(SecurableObject::new(
                table.table_id.clone(),
                "TABLE",
                None,
                "",
            ));
        }
    }
    // The metastore root is a securable even when no catalog object describes
    // it: grants are made against `scope.metastore_id()`. Without an owner of
    // record it contributes no owner row.
    securables.push(SecurableObject::new(
        scope.metastore_id().to_string(),
        METASTORE_OBJECT_TYPE,
        None,
        metastore_owner,
    ));
    for location in state.external_locations.values() {
        if location.lifecycle_state != LifecycleState::Active {
            continue;
        }
        securables.push(SecurableObject::new(
            location.location_id.clone(),
            "EXTERNAL_LOCATION",
            None,
            location.owner.clone(),
        ));
    }
    for root in state.managed_roots.values() {
        if root.lifecycle_state != LifecycleState::Active {
            continue;
        }
        securables.push(SecurableObject::new(
            root.root_id.clone(),
            "MANAGED_ROOT",
            None,
            root.owner.clone(),
        ));
    }

    // The metastore event model carries no group-membership records, so the
    // identity snapshot expands each principal to itself. Its version is
    // pinned to the ledger watermark so a compiled view is never reported as
    // fresher than the state it came from.
    let identity = IdentitySnapshot::new(ledger_watermark.to_string(), Vec::new());
    compile_permissions(PermissionCompileInput {
        metastore: state,
        identity: &identity,
        securables: &securables,
        ledger_watermark,
    })
}

fn owner_row(object: &SecurableObject, group_snapshot_version: &str) -> CompiledPermissionRow {
    CompiledPermissionRow {
        principal_id: object.owner_principal_id.clone(),
        object_id: object.object_id.clone(),
        object_type: object.object_type.clone(),
        privilege: Privilege::Manage,
        source: "owner".to_string(),
        source_grant_id: None,
        source_principal_id: object.owner_principal_id.clone(),
        source_object_id: object.object_id.clone(),
        inheritance_path: object.object_id.clone(),
        grant_option: true,
        group_snapshot_version: group_snapshot_version.to_string(),
    }
}

fn principal_is_active(state: &MetastoreState, principal_id: &str) -> bool {
    state.principals.get(principal_id).is_some_and(|principal| {
        principal.lifecycle_state == LifecycleState::Active
            && !matches!(principal.principal_kind, PrincipalKind::ExternalSubject)
    })
}

/// Returns true when `grant` names `object`: the same stable ID and the same object type,
/// ignoring ASCII case. Securables of different types can share an ID, so an ID match alone
/// never applies a grant.
fn grant_names_securable(grant: &ActiveGrant, object: &SecurableObject) -> bool {
    grant.object_id == object.object_id
        && grant.object_type.eq_ignore_ascii_case(&object.object_type)
}

/// Yields `index`, then the index of each resolved ancestor, nearest first. `resolve_parents`
/// rejects cyclic chains, so the walk terminates.
fn parent_chain(index: usize, parents: &[Option<usize>]) -> impl Iterator<Item = usize> {
    std::iter::successors(Some(index), move |&at| parents.get(at).copied().flatten())
}

/// Returns the slash-delimited inheritance path of the row that `grant` compiles onto the
/// securable at `index`, or `None` when `grant` names neither that securable nor one of its
/// ancestors. A pair that does not match allocates nothing.
///
/// An inherited row's path runs from the securable the grant names down to the securable. A
/// direct grant's path is the securable's whole ancestry, root first, as before typed
/// matching.
fn grant_inheritance_path(
    grant: &ActiveGrant,
    index: usize,
    securables: &[SecurableObject],
    parents: &[Option<usize>],
) -> Option<String> {
    let depth = parent_chain(index, parents).position(|at| {
        securables
            .get(at)
            .is_some_and(|object| grant_names_securable(grant, object))
    })?;
    let length = if depth == 0 { usize::MAX } else { depth + 1 };
    let mut path = parent_chain(index, parents)
        .take(length)
        .filter_map(|at| securables.get(at).map(|object| object.object_id.as_str()))
        .collect::<Vec<_>>();
    path.reverse();
    Some(path.join("/"))
}

/// Resolves each `parent_object_id` to the index of exactly one securable over the typed
/// authority chain, and rejects missing or ambiguous parents and cyclic parent chains.
///
/// When the child's type has a typed parent ([`SecurableType::parent_type`]), the parent ID
/// is resolved only among securables of that type, so a securable of another type that
/// shares the ID is never taken for the parent. Other parent references resolve by ID and
/// must name exactly one securable.
fn resolve_parents(securables: &[SecurableObject]) -> Result<Vec<Option<usize>>> {
    let mut by_id: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    let mut by_typed_ref: BTreeMap<(SecurableType, &str), Vec<usize>> = BTreeMap::new();
    for (index, object) in securables.iter().enumerate() {
        by_id
            .entry(object.object_id.as_str())
            .or_default()
            .push(index);
        if let Some(securable_type) = SecurableType::parse(&object.object_type) {
            by_typed_ref
                .entry((securable_type, object.object_id.as_str()))
                .or_default()
                .push(index);
        }
    }
    let parents = securables
        .iter()
        .map(|object| {
            let Some(parent_id) = object.parent_object_id.as_deref() else {
                return Ok(None);
            };
            let parent_type =
                SecurableType::parse(&object.object_type).and_then(SecurableType::parent_type);
            let candidates = parent_type.map_or_else(
                || by_id.get(parent_id),
                |parent_type| by_typed_ref.get(&(parent_type, parent_id)),
            );
            match candidates.map(Vec::as_slice) {
                Some(&[parent]) => Ok(Some(parent)),
                Some([_, _, ..]) => Err(CatalogError::Validation {
                    message: format!(
                        "securable '{}' references ambiguous parent '{parent_id}'",
                        object.object_id
                    ),
                }),
                _ => Err(CatalogError::Validation {
                    message: format!(
                        "securable '{}' references missing parent '{parent_id}'",
                        object.object_id
                    ),
                }),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    // An acyclic chain visits each securable at most once, so a longer chain is cyclic.
    if let Some((_, object)) = securables.iter().enumerate().find(|&(start, _)| {
        parent_chain(start, &parents)
            .nth(securables.len())
            .is_some()
    }) {
        return Err(CatalogError::Validation {
            message: format!("securable '{}' has a cyclic parent chain", object.object_id),
        });
    }
    Ok(parents)
}

/// Where an active grant row came from (ADR-045 sections 12.3 and 14.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantProvenance {
    /// A row without grant-service provenance: a flat, name-keyed, extension or
    /// hand-written ledger row. The V2 rule matches it only by typed ID, and A1
    /// never counts it.
    Legacy,
    /// A typed row written new through the grant service. Only these rows
    /// count toward A1 in release 1.
    GrantService,
}

/// Provenance used when no record format carries it: every row is legacy.
#[must_use]
pub fn legacy_provenance(_record: &GrantRecord) -> GrantProvenance {
    GrantProvenance::Legacy
}

/// Identity binding used when no record format carries it: every principal is
/// unbound.
#[must_use]
pub fn no_identity_binding(_record: &PrincipalRecord) -> Option<IdentityBinding> {
    None
}

/// One active, typed grant row in the [`TypedPermissionIndex`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedGrant {
    /// Stable grant ID.
    pub grant_id: String,
    /// The securable the grant names, by type and ID.
    pub securable: SecurableRef,
    /// The principal named by the grant.
    pub principal_id: String,
    /// Granted privilege.
    pub privilege: Privilege,
    /// Whether the grantee can grant this privilege.
    pub grant_option: bool,
    /// Where the row came from.
    pub provenance: GrantProvenance,
}

/// A principal as the [`TypedPermissionIndex`] records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedPrincipal {
    /// Stable principal ID.
    pub principal_id: String,
    /// Principal family.
    pub kind: PrincipalKind,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// The issuer and claim the principal was provisioned under, if bound.
    pub identity_binding: Option<IdentityBinding>,
}

/// Input for [`compile_typed_index`].
///
/// Provenance and identity bindings are read through functions because no
/// persisted format carries them yet. The defaults treat every grant as legacy
/// and every principal as unbound.
#[derive(Clone, Copy)]
pub struct TypedIndexInput<'a> {
    /// Replayed authoritative metastore state.
    pub metastore: &'a MetastoreState,
    /// Ledger watermark the state was replayed at.
    pub ledger_watermark: &'a str,
    /// Reads a grant row's provenance. It must fail closed: any row without
    /// valid grant-service evidence is [`GrantProvenance::Legacy`], which A1
    /// never counts.
    pub provenance: &'a dyn Fn(&GrantRecord) -> GrantProvenance,
    /// Reads a principal's identity binding. It must fail closed: a record
    /// without a valid binding reads as `None`, which the new arm refuses.
    pub identity_binding: &'a dyn Fn(&PrincipalRecord) -> Option<IdentityBinding>,
}

impl<'a> TypedIndexInput<'a> {
    /// Creates an input in which every grant is legacy and every principal is
    /// unbound.
    #[must_use]
    pub fn new(metastore: &'a MetastoreState, ledger_watermark: &'a str) -> Self {
        Self {
            metastore,
            ledger_watermark,
            provenance: &legacy_provenance,
            identity_binding: &no_identity_binding,
        }
    }

    /// Sets the provenance reader.
    #[must_use]
    pub fn with_provenance(
        mut self,
        provenance: &'a dyn Fn(&GrantRecord) -> GrantProvenance,
    ) -> Self {
        self.provenance = provenance;
        self
    }

    /// Sets the identity-binding reader.
    #[must_use]
    pub fn with_identity_binding(
        mut self,
        identity_binding: &'a dyn Fn(&PrincipalRecord) -> Option<IdentityBinding>,
    ) -> Self {
        self.identity_binding = identity_binding;
        self
    }
}

/// The opaque identity of one compiled [`TypedPermissionIndex`].
///
/// Every compile, and every change to a view's freshness or identity cut,
/// gets a new identity. A clone keeps it, because a clone is the same view.
/// Principal admission records the identity of the view that admitted the
/// principal, and the chain rule refuses any other view, so an admission can
/// never be reused on another cut. There is no public constructor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ViewId(u64);

impl ViewId {
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// The typed permission index used by the V2 evaluator.
///
/// Grants are indexed by grantee and by the typed securable they name. Unlike
/// [`CompiledPermissionSet`], nothing is expanded or inherited at compile time:
/// the chain rule walks a request's typed authority chain at decision time
/// (`super::decision::ChainRule`). Ownership comes from the chain, so the index
/// holds no owner rows, and principal admission reads the indexed principals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedPermissionIndex {
    view_id: ViewId,
    ledger_watermark: String,
    fresh: bool,
    tenant_identity_cut: Option<StateToken>,
    principals: BTreeMap<String, IndexedPrincipal>,
    grants: BTreeMap<String, BTreeMap<SecurableRef, Vec<TypedGrant>>>,
}

impl TypedPermissionIndex {
    /// The view's opaque identity.
    #[must_use]
    pub const fn view_id(&self) -> ViewId {
        self.view_id
    }

    /// The ledger watermark of this view.
    #[must_use]
    pub fn ledger_watermark(&self) -> &str {
        &self.ledger_watermark
    }

    /// Whether this view is fresh enough for enforcement.
    #[must_use]
    pub const fn fresh(&self) -> bool {
        self.fresh
    }

    /// Marks the view's freshness. The result is a new view.
    #[must_use]
    pub fn with_freshness(mut self, fresh: bool) -> Self {
        self.fresh = fresh;
        self.view_id = ViewId::next();
        self
    }

    /// Attach the authenticated tenant principal cut used to compile this
    /// view. The result is a new view.
    #[must_use]
    pub fn with_tenant_identity_cut(mut self, cut: StateToken) -> Self {
        self.tenant_identity_cut = Some(cut);
        self.view_id = ViewId::next();
        self
    }

    /// The tenant principal cut associated with this view.
    #[must_use]
    pub const fn tenant_identity_cut(&self) -> Option<&StateToken> {
        self.tenant_identity_cut.as_ref()
    }

    /// Checks the view's tenant identity cut against its source's requirement,
    /// with the same rule as [`CompiledPermissionSet::admits_tenant_identity_cut`].
    #[must_use]
    pub fn admits_tenant_identity_cut(&self, tenant: &str, required: bool) -> bool {
        admits_identity_cut(self.tenant_identity_cut(), tenant, required)
    }

    /// The indexed principal, if known.
    #[must_use]
    pub fn principal(&self, principal_id: &str) -> Option<&IndexedPrincipal> {
        self.principals.get(principal_id)
    }

    /// Active grants to `principal_id` that name `securable`.
    #[must_use]
    pub fn grants_on(&self, principal_id: &str, securable: &SecurableRef) -> &[TypedGrant] {
        self.grants
            .get(principal_id)
            .and_then(|by_securable| by_securable.get(securable))
            .map_or(&[], Vec::as_slice)
    }

    /// Every indexed grant.
    pub fn grants(&self) -> impl Iterator<Item = &TypedGrant> {
        self.grants.values().flat_map(BTreeMap::values).flatten()
    }
}

/// Compiles the typed permission index from authoritative metastore state.
///
/// Every principal is indexed with its kind, lifecycle and binding. A grant is
/// indexed only when it is active, its privilege parses and its object type is
/// a known securable type. Grants are never expanded through groups (ADR-045
/// section 9).
#[must_use]
pub fn compile_typed_index(input: TypedIndexInput<'_>) -> TypedPermissionIndex {
    let principals = input
        .metastore
        .principals
        .values()
        .map(|record| {
            (
                record.principal_id.clone(),
                IndexedPrincipal {
                    principal_id: record.principal_id.clone(),
                    kind: record.principal_kind,
                    lifecycle_state: record.lifecycle_state,
                    identity_binding: (input.identity_binding)(record),
                },
            )
        })
        .collect();

    let mut grants: BTreeMap<String, BTreeMap<SecurableRef, Vec<TypedGrant>>> = BTreeMap::new();
    for record in input.metastore.grants.values() {
        let Some(grant) = ActiveGrant::from_record(record) else {
            continue;
        };
        let Some(securable_type) = SecurableType::parse(&grant.object_type) else {
            continue;
        };
        let securable = SecurableRef::new(securable_type, grant.object_id);
        grants
            .entry(grant.principal_id.clone())
            .or_default()
            .entry(securable.clone())
            .or_default()
            .push(TypedGrant {
                grant_id: grant.grant_id,
                securable,
                principal_id: grant.principal_id,
                privilege: grant.privilege,
                grant_option: grant.grant_option,
                provenance: (input.provenance)(record),
            });
    }
    for by_securable in grants.values_mut() {
        for rows in by_securable.values_mut() {
            rows.sort_by(|left, right| left.grant_id.cmp(&right.grant_id));
        }
    }

    TypedPermissionIndex {
        view_id: ViewId::next(),
        ledger_watermark: input.ledger_watermark.to_string(),
        fresh: true,
        tenant_identity_cut: None,
        principals,
        grants,
    }
}
