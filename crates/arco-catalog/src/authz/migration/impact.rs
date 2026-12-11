//! Policy-only comparison of the known release-2 candidate, not a route
//! authorization result. No identity provider, network, or placement checks.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::super::compiler::{TypedIndexInput, compile_typed_index};
use super::super::decision::{AdmissionArm, Basis, ChainRule, IdentityBinding, admit_principal};
use super::super::privileges::Privilege;
use super::super::securable::{ChainElement, SecurableChain, SecurableRef};
use super::super::visibility::Visibility;
use super::{ObjectRef, Objects, Type};
use crate::metastore::events::{LifecycleState, PrincipalKind};
use crate::metastore::replay::MetastoreState;

#[derive(Debug, Serialize)]
pub(super) struct Report {
    additions: Vec<Change>,
    removals: Vec<Change>,
    objects_without_complete_chains: Vec<ObjectRef>,
}

#[derive(Debug, Serialize)]
struct Change {
    principal_id: String,
    object: ObjectRef,
    capability: &'static str,
    reason: &'static str,
}

#[allow(clippy::too_many_lines)] // Keep both policy arms visible in the comparison.
pub(super) fn compare(
    state: &MetastoreState,
    objects: &Objects,
    metastore_id: &str,
    baseline: &BTreeMap<String, ObjectRef>,
    release2: &BTreeMap<String, ObjectRef>,
    binding: Option<&IdentityBinding>,
) -> Report {
    let mut candidate = state.clone();
    candidate.grants.retain(|id, row| {
        let Some(target) = release2.get(id) else {
            return false;
        };
        row.object_id.clone_from(&target.id);
        row.object_type = target.kind.as_str().into();
        true
    });
    let watermark = state.ledger_watermark.as_deref().unwrap_or_default();
    let binding_for = |row: &crate::metastore::events::PrincipalRecord| {
        state.principal_bindings.get(&row.principal_id).cloned()
    };
    let index = compile_typed_index(
        TypedIndexInput::new(&candidate, watermark).with_identity_binding(&binding_for),
    );
    let legacy = legacy_privileges(state, baseline);
    let mut report = Report {
        additions: Vec::new(),
        removals: Vec::new(),
        objects_without_complete_chains: Vec::new(),
    };
    for object in objects.keys() {
        let Some(chain) = chain(objects, metastore_id, object) else {
            report.objects_without_complete_chains.push(object.clone());
            continue;
        };
        for principal in state.principals.values().filter(|row| {
            row.lifecycle_state == LifecycleState::Active
                && matches!(
                    row.principal_kind,
                    PrincipalKind::User | PrincipalKind::ServicePrincipal | PrincipalKind::Workload
                )
        }) {
            let id = principal.principal_id.as_str();
            let admitted = admit_principal(&index, id, AdmissionArm::New, binding);
            let rule = admitted
                .as_ref()
                .ok()
                .and_then(|p| ChainRule::new(&index, p, Basis::Full).ok());
            let visibility = rule.map(Visibility::new);
            let old = legacy.get(&(id, object));
            let old_holds = |p| {
                legacy_owner(state, object, id) && Privilege::Manage.legacy_implies(p)
                    || old.is_some_and(|privileges| {
                        privileges.iter().any(|held| held.legacy_implies(p))
                    })
            };
            let new_holds = |p| {
                rule.as_ref()
                    .is_some_and(|rule| rule.holds(&chain, p).is_some())
            };
            let has_usage = visibility.as_ref().is_some_and(|v| v.gates(&chain));
            for privilege in Privilege::ALL {
                let legacy_allows =
                    legacy_capability(object.kind, privilege) && old_holds(privilege);
                let needs_usage = usage_required(object.kind, privilege);
                let usage_passes = has_usage
                    && (privilege != Privilege::CreateTable || new_holds(Privilege::UseSchema));
                // Whole-workspace snapshots require an explicit metastore SELECT.
                let held = if object.kind == Type::Metastore && privilege == Privilege::Select {
                    rule.is_some()
                        && index
                            .grants_on(id, chain.target_ref())
                            .iter()
                            .any(|grant| grant.privilege == Privilege::Select)
                } else {
                    new_holds(privilege)
                };
                let release2_allows = held && (!needs_usage || usage_passes);
                let reason = if release2_allows {
                    "typed_policy"
                } else if !state.principal_bindings.contains_key(id) {
                    "unbound_principal"
                } else if binding.is_none() {
                    "identity_configuration_not_supplied"
                } else if admitted.is_err() {
                    "identity_binding_mismatch"
                } else if held && needs_usage {
                    "usage_gate"
                } else if old_holds(Privilege::Manage) && !Privilege::Manage.implies(privilege) {
                    "narrower_manage"
                } else {
                    "legacy_allow_not_reproduced"
                };
                report.record(
                    id,
                    object,
                    privilege.as_str(),
                    legacy_allows,
                    release2_allows,
                    reason,
                );
            }
            if object.kind.is_catalog_hierarchy() {
                let old_discover = old_holds(Privilege::Browse)
                    || (object.kind == Type::Table && old_holds(Privilege::Select));
                let new_discover = visibility.as_ref().is_some_and(|v| v.visible(&chain));
                report.record(
                    id,
                    object,
                    "DISCOVER",
                    old_discover,
                    new_discover,
                    "visibility_policy",
                );
            }
        }
    }
    report
}

fn legacy_privileges<'a>(
    state: &'a MetastoreState,
    baseline: &'a BTreeMap<String, ObjectRef>,
) -> BTreeMap<(&'a str, &'a ObjectRef), BTreeSet<Privilege>> {
    let mut legacy = BTreeMap::<(&str, &ObjectRef), BTreeSet<Privilege>>::new();
    for (id, key) in baseline {
        let Some(row) = state.grants.get(id) else {
            continue;
        };
        if row.lifecycle_state == LifecycleState::Active
            && let Ok(privilege) = row.privilege.parse::<Privilege>()
            && privilege.is_legacy()
        {
            legacy
                .entry((&row.principal_id, key))
                .or_default()
                .insert(privilege);
        }
    }
    legacy
}

impl Report {
    fn record(
        &mut self,
        id: &str,
        object: &ObjectRef,
        capability: &'static str,
        old: bool,
        new: bool,
        reason: &'static str,
    ) {
        let changes = match (old, new) {
            (false, true) => &mut self.additions,
            (true, false) => &mut self.removals,
            _ => return,
        };
        changes.push(Change {
            principal_id: id.into(),
            object: object.clone(),
            capability,
            reason,
        });
    }
}

fn legacy_owner(state: &MetastoreState, object: &ObjectRef, principal: &str) -> bool {
    match object.kind {
        Type::Metastore | Type::Catalog | Type::Schema | Type::Table => {
            state.catalog_objects.get(&object.id).is_some_and(|row| {
                row.lifecycle_state == LifecycleState::Active
                    && Type::parse(&row.object_type) == Some(object.kind)
                    && row.owner == principal
            })
        }
        Type::ExternalLocation => state
            .external_locations
            .get(&object.id)
            .is_some_and(|row| row.owner == principal),
        Type::ManagedRoot => state
            .managed_roots
            .get(&object.id)
            .is_some_and(|row| row.owner == principal),
        _ => false,
    }
}

fn legacy_capability(kind: Type, privilege: Privilege) -> bool {
    privilege.targets(kind) || (kind == Type::Metastore && privilege == Privilege::Select)
}

fn usage_required(kind: Type, privilege: Privilege) -> bool {
    use Privilege::{CreateSchema, CreateTable, Manage, Modify, Select};
    matches!(
        (kind, privilege),
        (Type::Catalog, CreateSchema)
            | (Type::Schema, CreateTable | Manage)
            | (Type::Table, Select | Modify | Manage)
    )
}

fn chain(objects: &Objects, metastore_id: &str, target: &ObjectRef) -> Option<SecurableChain> {
    let row = objects.get(target)?;
    let element = ChainElement::new(
        SecurableRef::new(target.kind, &target.id),
        row.owner.as_deref().filter(|_| {
            // The chain engine excludes storage privileges from ownership,
            // but storage management is also unchanged by this migration.
            !target.kind.is_storage_governance()
        }),
    );
    match target.kind {
        Type::Metastore | Type::ExternalLocation | Type::ManagedRoot | Type::StorageCredential => {
            SecurableChain::root(element).ok()
        }
        Type::Catalog => chain(
            objects,
            metastore_id,
            &ObjectRef::new(Type::Metastore, metastore_id),
        )?
        .child(element)
        .ok(),
        Type::Schema | Type::Table => {
            let parent = ObjectRef::new(target.kind.parent_type()?, row.parent.as_deref()?);
            chain(objects, metastore_id, &parent)?.child(element).ok()
        }
        _ => None,
    }
}
