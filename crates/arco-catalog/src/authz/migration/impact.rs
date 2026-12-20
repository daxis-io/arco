//! Policy-only comparison of the known release-2 candidate, not a route
//! authorization result. No identity provider, network, or placement checks.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::super::compiler::{TypedIndexInput, compile_typed_index};
use super::super::decision::{
    AdmissionArm, Basis, ChainRule, IdentityBinding, PrincipalDenial, admit_principal,
};
use super::super::privileges::Privilege;
use super::super::securable::{ChainElement, SecurableChain, SecurableRef};
use super::super::visibility::Visibility;
use super::{Finding, LegacyTarget, ObjectRef, Objects, Type};
use crate::metastore::events::{LifecycleState, PrincipalKind};
use crate::metastore::replay::MetastoreState;

#[derive(Debug, Default, Serialize)]
pub(super) struct Report {
    status: ComparisonStatus,
    incomplete: BTreeSet<Finding>,
    legacy_baseline_by_grant_id: BTreeMap<String, LegacyTarget>,
    additions: Vec<Change>,
    removals: Vec<Change>,
    conditional_additions: Vec<Change>,
    conditional_removals: Vec<Change>,
    potential_removals: Vec<PotentialRemoval>,
    unquantifiable_legacy_rows: BTreeSet<Finding>,
    objects_without_complete_chains: Vec<ObjectRef>,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "snake_case")]
enum ComparisonStatus {
    #[default]
    Complete,
    Incomplete,
}

#[derive(Debug, Serialize)]
struct Change {
    principal_id: String,
    object: ObjectRef,
    capability: &'static str,
    reason: &'static str,
    // All matching legacy grant inputs, not a claim that any one was necessary.
    legacy_matching_grant_ids: Vec<String>,
    // Inputs considered on the typed chain, including possible usage gates.
    release2_chain_grant_ids: Vec<String>,
    legacy_owner_of_record: bool,
    release2_owned_chain_elements: Vec<ObjectRef>,
}

#[derive(Debug, Serialize)]
struct PotentialRemoval {
    principal_id: String,
    object: ObjectRef,
    capability: &'static str,
    possible_legacy_rows: Vec<Finding>,
}

impl Report {
    pub(super) fn new(
        incomplete: BTreeSet<Finding>,
        legacy_baseline_by_grant_id: BTreeMap<String, LegacyTarget>,
        possible_legacy: &[(Finding, Vec<ObjectRef>)],
    ) -> Self {
        let status = if incomplete.is_empty() {
            ComparisonStatus::Complete
        } else {
            ComparisonStatus::Incomplete
        };
        let unquantifiable_legacy_rows = possible_legacy
            .iter()
            .filter(|(_, candidates)| candidates.is_empty())
            .map(|(finding, _)| finding)
            .chain(incomplete.iter().filter(|gap| {
                matches!(
                    gap.reason,
                    "principal_missing_from_current_inventory"
                        | "principal_kind_not_modeled"
                        | "group_grant_not_expanded"
                        | "unmodeled_grant"
                )
            }))
            .cloned()
            .collect();
        Self {
            status,
            incomplete,
            legacy_baseline_by_grant_id,
            unquantifiable_legacy_rows,
            ..Self::default()
        }
    }

    pub(super) const fn complete(&self) -> bool {
        matches!(self.status, ComparisonStatus::Complete)
    }

    #[allow(clippy::too_many_lines)] // Keep both policy arms visible in the comparison.
    pub(super) fn compare(
        &mut self,
        state: &MetastoreState,
        objects: &Objects,
        metastore_id: &str,
        release2: &BTreeMap<String, ObjectRef>,
        possible_legacy: &[(Finding, Vec<ObjectRef>)],
        binding: Option<&IdentityBinding>,
    ) {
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
        let legacy = legacy_privileges(state, &self.legacy_baseline_by_grant_id);
        let possible =
            self.possible_legacy_privileges(state, objects, metastore_id, possible_legacy);
        let incomplete_scope = self.incomplete.iter().any(|gap| {
            (gap.principal_id.is_none() && gap.object.is_none())
                || matches!(
                    gap.reason,
                    "group_grant_not_expanded" | "principal_missing_from_current_inventory"
                )
        });
        for object in objects.keys() {
            let Some(chain) = chain(objects, metastore_id, object) else {
                self.objects_without_complete_chains.push(object.clone());
                self.incomplete.insert(Finding {
                    object: Some(object.clone()),
                    ..Finding::new("incomplete_securable_chain")
                });
                self.status = ComparisonStatus::Incomplete;
                continue;
            };
            for principal in state.principals.values().filter(|row| {
                row.lifecycle_state == LifecycleState::Active
                    && matches!(
                        row.principal_kind,
                        PrincipalKind::User
                            | PrincipalKind::ServicePrincipal
                            | PrincipalKind::Workload
                    )
            }) {
                let id = principal.principal_id.as_str();
                let admitted = admit_principal(&index, id, AdmissionArm::New, binding);
                let rule = admitted
                    .as_ref()
                    .ok()
                    .and_then(|p| ChainRule::new(&index, p, Basis::Full).ok());
                let visibility = rule.map(Visibility::new);
                // Missing grant evidence cannot restore admission for a known unbound principal.
                let conditional = !matches!(admitted, Err(PrincipalDenial::IdentityUnbound))
                    && (incomplete_scope
                        || self.incomplete.iter().any(|gap| {
                            gap.principal_id.as_deref() == Some(id)
                                || gap.object.as_ref() == Some(object)
                        }));
                let key = (id, object.clone());
                let old = legacy.get(&key);
                let maybe_old = possible.get(&key);
                let possible_loss = |capability, privilege, table_discover| {
                    let possible_legacy_rows = maybe_old
                        .into_iter()
                        .flatten()
                        .filter(|(_, held)| {
                            legacy_matches_privilege(*held, privilege, table_discover)
                        })
                        .map(|(input, _)| (*input).clone())
                        .collect::<Vec<_>>();
                    (!possible_legacy_rows.is_empty()).then(|| PotentialRemoval {
                        principal_id: id.into(),
                        object: object.clone(),
                        capability,
                        possible_legacy_rows,
                    })
                };
                let legacy_owner_of_record = legacy_owner(state, object, id);
                let legacy_matches = |privilege, table_discover| {
                    old.into_iter()
                        .flatten()
                        .filter_map(|(grant_id, held)| {
                            legacy_matches_privilege(*held, privilege, table_discover)
                                .then_some((*grant_id).to_owned())
                        })
                        .collect::<Vec<_>>()
                };
                let release2_chain_grant_ids = chain
                    .elements()
                    .flat_map(|element| index.grants_on(id, element.securable()))
                    .map(|grant| grant.grant_id.clone())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                let release2_owned_chain_elements = chain
                    .elements()
                    .filter(|element| element.owner_principal_id() == Some(id))
                    .map(|element| {
                        ObjectRef::new(
                            element.securable().securable_type(),
                            element.securable().id(),
                        )
                    })
                    .collect::<Vec<_>>();
                let old_holds = |p| {
                    legacy_owner_of_record && Privilege::Manage.legacy_implies(p)
                        || old.is_some_and(|privileges| {
                            privileges.iter().any(|(_, held)| held.legacy_implies(p))
                        })
                };
                let new_holds = |p| {
                    rule.as_ref()
                        .is_some_and(|rule| rule.holds(&chain, p).is_some())
                };
                let has_usage = visibility.as_ref().is_some_and(|v| v.gates(&chain));
                for privilege in Privilege::ALL {
                    let legacy_applies = legacy_capability(object.kind, privilege);
                    let legacy_allows = legacy_applies && old_holds(privilege);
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
                    } else if old_holds(Privilege::Manage) && !Privilege::Manage.implies(privilege)
                    {
                        "narrower_manage"
                    } else {
                        "legacy_allow_not_reproduced"
                    };
                    if !legacy_allows && !release2_allows && legacy_applies {
                        self.potential_removals.extend(possible_loss(
                            privilege.as_str(),
                            privilege,
                            false,
                        ));
                    }
                    if legacy_allows != release2_allows {
                        push_change(
                            self,
                            conditional,
                            release2_allows,
                            Change {
                                principal_id: id.into(),
                                object: object.clone(),
                                capability: privilege.as_str(),
                                reason,
                                legacy_matching_grant_ids: if legacy_applies {
                                    legacy_matches(privilege, false)
                                } else {
                                    Vec::new()
                                },
                                release2_chain_grant_ids: release2_chain_grant_ids.clone(),
                                legacy_owner_of_record,
                                release2_owned_chain_elements: release2_owned_chain_elements
                                    .clone(),
                            },
                        );
                    }
                }
                if object.kind.is_catalog_hierarchy() {
                    let old_discover = old_holds(Privilege::Browse)
                        || (object.kind == Type::Table && old_holds(Privilege::Select));
                    let new_discover = visibility.as_ref().is_some_and(|v| v.visible(&chain));
                    if !old_discover && !new_discover {
                        self.potential_removals.extend(possible_loss(
                            "DISCOVER",
                            Privilege::Browse,
                            object.kind == Type::Table,
                        ));
                    }
                    if old_discover != new_discover {
                        push_change(
                            self,
                            conditional,
                            new_discover,
                            Change {
                                principal_id: id.into(),
                                object: object.clone(),
                                capability: "DISCOVER",
                                reason: "visibility_policy",
                                legacy_matching_grant_ids: legacy_matches(
                                    Privilege::Browse,
                                    object.kind == Type::Table,
                                ),
                                release2_chain_grant_ids,
                                legacy_owner_of_record,
                                release2_owned_chain_elements,
                            },
                        );
                    }
                }
            }
        }
    }

    fn possible_legacy_privileges<'a>(
        &mut self,
        state: &'a MetastoreState,
        objects: &Objects,
        metastore_id: &str,
        possible_legacy: &'a [(Finding, Vec<ObjectRef>)],
    ) -> BTreeMap<(&'a str, ObjectRef), Vec<(&'a Finding, Privilege)>> {
        let mut possible = BTreeMap::<_, Vec<_>>::new();
        for (finding, candidates) in possible_legacy.iter().filter(|(_, c)| !c.is_empty()) {
            let Some(row) = finding
                .grant_id
                .as_ref()
                .and_then(|id| state.grants.get(id))
            else {
                continue;
            };
            let principal_issue = match state.principals.get(&row.principal_id) {
                None => Some("principal_missing_from_current_inventory"),
                Some(r) if r.lifecycle_state != LifecycleState::Active => {
                    Some("principal_inactive")
                }
                Some(r) if r.principal_kind == PrincipalKind::Group => {
                    Some("group_grant_not_expanded")
                }
                Some(r) if r.principal_kind == PrincipalKind::ExternalSubject => {
                    Some("principal_kind_not_modeled")
                }
                _ => None,
            };
            let privilege = row.privilege.parse::<Privilege>().ok();
            for object in candidates {
                let issue = principal_issue.or_else(|| {
                    let effect = privilege.is_some_and(|held| {
                        held.is_legacy()
                            && (Privilege::ALL.iter().any(|p| {
                                legacy_capability(object.kind, *p) && held.legacy_implies(*p)
                            }) || (object.kind.is_catalog_hierarchy()
                                && legacy_matches_privilege(
                                    held,
                                    Privilege::Browse,
                                    object.kind == Type::Table,
                                )))
                    });
                    if !effect {
                        Some("no_modeled_legacy_privilege_effect")
                    } else if chain(objects, metastore_id, object).is_none() {
                        Some("incomplete_securable_chain")
                    } else {
                        None
                    }
                });
                if let Some(reason) = issue {
                    self.unquantifiable_legacy_rows.insert(Finding {
                        object: Some(object.clone()),
                        ..Finding::grant(reason, row)
                    });
                } else if let Some(privilege) = privilege {
                    possible
                        .entry((row.principal_id.as_str(), object.clone()))
                        .or_default()
                        .push((finding, privilege));
                }
            }
        }
        possible
    }
}

fn legacy_privileges<'a>(
    state: &'a MetastoreState,
    baseline: &BTreeMap<String, LegacyTarget>,
) -> BTreeMap<(&'a str, ObjectRef), Vec<(&'a str, Privilege)>> {
    let mut legacy = BTreeMap::<_, Vec<_>>::new();
    for (id, resolution) in baseline {
        let (Some(row), Some(key)) = (state.grants.get(id), resolution.target()) else {
            continue;
        };
        if row.lifecycle_state == LifecycleState::Active
            && let Ok(privilege) = row.privilege.parse::<Privilege>()
            && privilege.is_legacy()
        {
            legacy
                .entry((row.principal_id.as_str(), key.clone()))
                .or_default()
                .push((row.grant_id.as_str(), privilege));
        }
    }
    legacy
}

fn push_change(report: &mut Report, conditional: bool, added: bool, change: Change) {
    match (conditional, added) {
        (false, true) => &mut report.additions,
        (false, false) => &mut report.removals,
        (true, true) => &mut report.conditional_additions,
        (true, false) => &mut report.conditional_removals,
    }
    .push(change);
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

fn legacy_matches_privilege(held: Privilege, requested: Privilege, table_discover: bool) -> bool {
    held.legacy_implies(requested) || (table_discover && held.legacy_implies(Privilege::Select))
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
        // ChainRule itself keeps storage privileges from being satisfied by ownership.
        row.owner.as_deref(),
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
