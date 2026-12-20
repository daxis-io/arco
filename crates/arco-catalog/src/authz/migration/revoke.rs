//! Read-only lineage selection for ADR-045 sections 6.2 and 12.3.

// The planner is internal until a revoke caller can fence the selected predecessor.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Admission, Cut, Mapping, MigrationPlan, ObjectRef, Objects, Plan, PlanOptions, PreState, Proof,
    admissions, all_objects, authority_name, matching_names, read_cut, same_tuple,
};
use crate::authz::privileges::Privilege;
use crate::authz::securable::SecurableRef;
use crate::authz::securable::SecurableType as Type;
use crate::catalog_authority::CatalogAuthorityKind;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{GrantRecord, LifecycleState, deterministic_hash};
use crate::metastore::ledger::MetastoreLedgerWatermark;
use arco_core::ScopedStorage;

#[derive(Debug, PartialEq, Eq)]
pub struct LineageRevokePlan {
    /// Settled predecessor for these IDs. A future writer must fence this cut.
    pub predecessor: Option<MetastoreLedgerWatermark>,
    /// Exact grant IDs that still need tombstones, sorted by ID.
    pub grant_ids: Vec<String>,
}

/// Select the remaining rows for one revoke. `target` is an already resolved
/// authority ID and `frozen` is the in-memory report produced by migration planning.
/// A later cut can use that report for lineage if it still contains its exact
/// prefix. The report does not admit a fresh migration stage at a later cut.
pub async fn plan_lineage_revoke(
    storage: &ScopedStorage,
    authority: CatalogAuthorityKind,
    frozen: &MigrationPlan,
    target: &SecurableRef,
    principal_id: &str,
    privilege: Privilege,
) -> Result<LineageRevokePlan> {
    let frozen = &frozen.plan;
    if !frozen.scope.is(storage.scope()) || frozen.authority != authority_name(authority) {
        return Err(reconcile("frozen report scope or authority differs"));
    }
    let options = PlanOptions {
        authority,
        clock_skew_ms: frozen.clock_skew_ms,
        approvals: None,
        identity_binding: None,
    };
    let cut = read_cut(storage, &options, &BTreeMap::new())
        .await
        .map_err(|error| match error {
            CatalogError::PreconditionFailed { message } | CatalogError::CasFailed { message } => {
                reconcile(message)
            }
            other => other,
        })?;
    check_prefix(&cut, &frozen.pre_state)?;

    let mut mappings = BTreeMap::<&str, Option<&Mapping>>::new();
    for mapping in frozen
        .history_derived_mappings
        .iter()
        .chain(&frozen.operator_approved_mappings)
    {
        mappings
            .entry(&mapping.pre_state.legacy_grant.grant_id)
            .and_modify(|entry| *entry = None)
            .or_insert(Some(mapping));
    }
    let unresolved = unresolved_addresses(frozen);
    let metastore_id = storage
        .scope()
        .metastore_id()
        .unwrap_or_else(|| storage.workspace_id());
    let objects = all_objects(&cut.history.current, metastore_id, &cut.state);
    let admitted = admissions(&cut.retained.events, &cut.retained.witnesses);
    let kind = target.securable_type();
    let mut grant_ids = Vec::new();
    for row in cut.state.grants.values().filter(|row| {
        row.lifecycle_state != LifecycleState::Deleted
            && Type::parse(&row.object_type) == Some(kind)
            && row.principal_id == principal_id
            && row.privilege.parse::<Privilege>() == Ok(privilege)
    }) {
        let id = row.grant_id.as_str();
        let exact_target = target.is_named_by(&row.object_type, &row.object_id);
        let direct = !unresolved
            .get(id)
            .is_some_and(|prior| same_tuple(prior, row))
            && names_live_id(&objects, kind, &row.object_id);
        if let Some(mapping) = mappings.get(id) {
            let mapping =
                mapping.ok_or_else(|| grant_reconciliation(id, "conflicting frozen mappings"))?;
            if direct && !exact_target && !same_tuple(&mapping.pre_state.legacy_grant, row) {
                continue;
            }
            let selects_source =
                target.is_named_by(mapping.target.kind.as_str(), &mapping.target.id);
            validate_source(
                &cut,
                row,
                mapping,
                admitted.get(id).copied(),
                selects_source,
            )?;
            if selects_source {
                grant_ids.push(row.grant_id.clone());
            }
        } else if !direct {
            return Err(grant_reconciliation(
                id,
                "legacy source mapping is unproven",
            ));
        } else if exact_target {
            // A disabled direct row still names this tuple. Legacy selection needs admission evidence.
            grant_ids.push(row.grant_id.clone());
        }
    }
    Ok(LineageRevokePlan {
        predecessor: cut.pre_state.metastore_head,
        grant_ids,
    })
}

fn unresolved_addresses(frozen: &Plan) -> BTreeMap<&str, &GrantRecord> {
    let ids = frozen
        .blockers
        .iter()
        .filter(|finding| {
            matches!(
                finding.reason,
                "legacy_id_or_name_ambiguous"
                    | "legacy_baseline_target_ambiguous"
                    | "legacy_baseline_target_missing"
                    | "active_target_missing_or_opaque_name"
                    | "catalog_target_unavailable"
                    | "ambiguous_historical_name"
                    | "clock_skew_ambiguous_history"
                    | "historical_target_not_live"
            )
        })
        .filter_map(|finding| finding.grant_id.as_deref())
        .collect::<BTreeSet<_>>();
    frozen
        .unresolved_grants
        .iter()
        .map(|source| &source.legacy_grant)
        .filter(|row| ids.contains(row.grant_id.as_str()))
        .map(|row| (row.grant_id.as_str(), row))
        .collect()
}

fn validate_source(
    cut: &Cut,
    row: &GrantRecord,
    mapping: &Mapping,
    admission: Option<Admission<'_>>,
    selects_source: bool,
) -> Result<()> {
    let source = &mapping.pre_state;
    let id = row.grant_id.as_str();
    let identity = cut
        .identity_evidence
        .get(id)
        .map(std::result::Result::as_ref)
        .transpose();
    // Only history can independently exclude a metadata-updated source at the same admission.
    let requires_exact_row =
        selects_source || matches!(mapping.proof, Proof::OperatorApproval { .. });
    if (requires_exact_row && &source.legacy_grant != row)
        || !same_tuple(&source.legacy_grant, row)
        || source.legacy_grant.identity_cut != row.identity_cut
        || !admission.is_some_and(|(event, _)| {
            source.admission_event_id.as_deref() == Some(event.event_id.as_str())
                && source.admission_sequence == Some(event.sequence)
        })
        || identity.ok() != Some(source.identity_admission_manifest_sha256.as_ref())
    {
        return Err(grant_reconciliation(
            id,
            "frozen source incarnation differs",
        ));
    }
    if let Proof::RetainedCatalogHistory {
        lower_bound_ms,
        upper_bound_ms,
        ..
    } = mapping.proof
        && !cut
            .history
            .prove(
                mapping.target.kind,
                &row.object_id,
                lower_bound_ms,
                upper_bound_ms,
            )
            .is_ok_and(|(target, _)| target == mapping.target)
    {
        return Err(grant_reconciliation(
            id,
            "frozen target mapping no longer proven",
        ));
    }
    Ok(())
}

fn check_prefix(cut: &Cut, frozen: &PreState) -> Result<()> {
    if !frozen.metastore_history_complete || !cut.retained.complete {
        return Err(reconcile("metastore history is incomplete"));
    }
    let len = frozen
        .metastore_head
        .as_ref()
        .map_or(0, |head| head.sequence);
    let len = usize::try_from(len).map_err(|_| reconcile("frozen predecessor is unavailable"))?;
    let events = cut.retained.events.get(..len);
    let witnesses = cut
        .retained
        .witnesses
        .get(..len)
        .ok_or_else(|| reconcile("frozen predecessor is unavailable"))?;
    if !events.is_some_and(|prefix| {
        prefix
            .last()
            .map(|event| (event.sequence, event.event_id.as_str()))
            == frozen
                .metastore_head
                .as_ref()
                .map(|head| (head.sequence, head.event_id.as_str()))
    }) || deterministic_hash(&witnesses)? != frozen.metastore_events_sha256
    {
        return Err(reconcile("frozen predecessor differs from settled history"));
    }
    Ok(())
}

fn names_live_id(objects: &Objects, kind: Type, id: &str) -> bool {
    objects.contains_key(&ObjectRef::new(kind, id))
        && matching_names(objects, kind, id).is_empty()
        && !(kind.is_storage_governance()
            && objects
                .iter()
                .any(|(key, object)| key.kind == kind && key.id != id && object.name == id))
}

fn reconcile(reason: impl std::fmt::Display) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("lineage revoke requires reconciliation: {reason}"),
    }
}

fn grant_reconciliation(id: &str, reason: &str) -> CatalogError {
    reconcile(format_args!("grant {id}: {reason}"))
}
