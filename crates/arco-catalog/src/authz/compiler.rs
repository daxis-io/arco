//! Permission compilation from authoritative metastore state.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, Result};
use crate::identity::memberships::IdentitySnapshot;
use crate::metastore::events::{LifecycleState, PrincipalKind};
use crate::metastore::replay::MetastoreState;
use crate::state_store::StateToken;

use super::grants::ActiveGrant;
use super::privileges::Privilege;

/// Securable object metadata needed for permission inheritance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurableObject {
    /// Stable object ID.
    pub object_id: String,
    /// Stable object type.
    pub object_type: String,
    /// Optional stable parent object ID.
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
        self.tenant_identity_cut().map_or(!required, |cut| {
            required
                && cut.logical_sequence() > 0
                && matches!(cut.scope().root(), arco_core::AuthorityRoot::TenantIdentity)
                && cut.scope().domain() == "principals"
                && cut.scope().tenant_id() == tenant
        })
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
        let key = (
            principal_id.to_string(),
            object_id.to_string(),
            object_type.to_ascii_uppercase(),
        );
        self.by_principal_object.get(&key).map_or(0, Vec::len)
    }

    /// Iterates rows for principal, object, and privilege.
    pub fn rows_for_principal_object_privilege(
        &self,
        principal_id: &str,
        object_id: &str,
        object_type: &str,
        privilege: Privilege,
    ) -> impl Iterator<Item = &CompiledPermissionRow> {
        let key = (
            principal_id.to_string(),
            object_id.to_string(),
            object_type.to_ascii_uppercase(),
        );
        self.by_principal_object
            .get(&key)
            .into_iter()
            .flatten()
            .filter_map(|idx| self.rows.get(*idx))
            .filter(move |row| {
                row.principal_id == principal_id
                    && row.object_id == object_id
                    && row.object_type.eq_ignore_ascii_case(object_type)
            })
            .filter(move |row| row.privilege.implies(privilege))
    }
}

/// Compiles grants and ownership into an enforcement view.
///
/// # Errors
///
/// Returns an error if the securable hierarchy references a missing parent.
pub fn compile_permissions(input: PermissionCompileInput<'_>) -> Result<CompiledPermissionSet> {
    compile_permissions_with_active(input, |principal_id| {
        principal_is_active(input.metastore, principal_id)
    })
}

pub(crate) fn compile_permissions_with_active(
    input: PermissionCompileInput<'_>,
    principal_is_active: impl Fn(&str) -> bool,
) -> Result<CompiledPermissionSet> {
    let objects = input
        .securables
        .iter()
        .map(|object| (object.object_id.clone(), object.clone()))
        .collect::<BTreeMap<_, _>>();
    validate_hierarchy(&objects)?;

    let mut rows = Vec::new();
    for object in input.securables {
        if principal_is_active(&object.owner_principal_id) {
            rows.push(owner_row(object, input.identity.snapshot_version()));
        }
    }

    for record in input.metastore.grants.values() {
        let Some(grant) = ActiveGrant::from_record(record) else {
            continue;
        };
        if !principal_is_active(&grant.principal_id) {
            continue;
        }
        for object in input.securables {
            if !grant_applies_to_object(&grant, object, &objects) {
                continue;
            }
            let inheritance_path = inheritance_path(&grant.object_id, &object.object_id, &objects);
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

fn grant_applies_to_object(
    grant: &ActiveGrant,
    object: &SecurableObject,
    objects: &BTreeMap<String, SecurableObject>,
) -> bool {
    grant.object_id == object.object_id
        || ancestors(&object.object_id, objects).contains(&grant.object_id)
}

fn ancestors(object_id: &str, objects: &BTreeMap<String, SecurableObject>) -> BTreeSet<String> {
    let mut ancestor_ids = BTreeSet::new();
    let mut current = objects
        .get(object_id)
        .and_then(|object| object.parent_object_id.as_ref());
    while let Some(parent_id) = current {
        ancestor_ids.insert(parent_id.clone());
        current = objects
            .get(parent_id)
            .and_then(|object| object.parent_object_id.as_ref());
    }
    ancestor_ids
}

fn inheritance_path(
    source_object_id: &str,
    target_object_id: &str,
    objects: &BTreeMap<String, SecurableObject>,
) -> String {
    let mut path = vec![target_object_id.to_string()];
    let mut current = objects
        .get(target_object_id)
        .and_then(|object| object.parent_object_id.as_ref());
    while let Some(parent_id) = current {
        path.push(parent_id.clone());
        if parent_id == source_object_id {
            break;
        }
        current = objects
            .get(parent_id)
            .and_then(|object| object.parent_object_id.as_ref());
    }
    path.reverse();
    path.join("/")
}

fn validate_hierarchy(objects: &BTreeMap<String, SecurableObject>) -> Result<()> {
    for object in objects.values() {
        if let Some(parent_id) = &object.parent_object_id {
            if !objects.contains_key(parent_id) {
                return Err(CatalogError::Validation {
                    message: format!(
                        "securable '{}' references missing parent '{}'",
                        object.object_id, parent_id
                    ),
                });
            }
        }
    }
    Ok(())
}
