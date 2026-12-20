//! Read-only lineage selection for ADR-045 sections 6.2 and 12.3.

// The planner is internal until a revoke caller can fence the selected predecessor.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Admission, Cut, GrantHistory, Mapping, MigrationPlan, ObjectRef, Objects, PLAN_VERSION, Plan,
    PlanOptions, PreState, Proof, admission_window, admissions, all_objects, authority_name,
    canonical, grant_admissions, is_canonical_uuid, names_live_id, proves_direct_admission,
    read_cut, same_tuple,
};
use crate::authz::privileges::Privilege;
use crate::authz::securable::SecurableRef;
use crate::authz::securable::SecurableType as Type;
use crate::catalog_authority::CatalogAuthorityKind;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{
    GrantRecord, LifecycleState, MetastoreMutation, deterministic_hash,
};
use crate::metastore::ledger::MetastoreLedgerWatermark;
use crate::metastore::ledger::migration::MigrationLedgerHistory;
use arco_core::{BoundScope, ScopedStorage};
use serde::Serialize;

#[derive(Debug, PartialEq, Eq)]
pub struct LineageRevokePlan {
    /// Settled predecessor for these IDs. A future writer must fence this cut.
    pub predecessor: Option<MetastoreLedgerWatermark>,
    /// Exact grant IDs that still need tombstones, sorted by ID.
    pub grant_ids: Vec<String>,
    /// Versioned evidence digest for a candidate checkpoint identity.
    pub binding: String,
}

#[derive(Serialize)]
struct RevokeEvidence<'a> {
    domain: &'static str,
    scope: &'a BoundScope,
    authority: &'static str,
    frozen_plan_id: &'a str,
    target: ObjectRef,
    principal_id: &'a str,
    privilege: &'static str,
    // The settled predecessor is part of pre-state, and each selected row carries its ID.
    pre_state: &'a PreState,
    selected_rows: &'a [&'a GrantRecord],
}

pub(super) struct GrantTuple<'a> {
    kind: Type,
    principal_id: &'a str,
    privilege: Privilege,
}

impl GrantTuple<'_> {
    fn matches(&self, row: &GrantRecord) -> bool {
        row.lifecycle_state != LifecycleState::Deleted
            && Type::parse(&row.object_type) == Some(self.kind)
            && row.principal_id == self.principal_id
            && row.privilege.parse::<Privilege>() == Ok(self.privilege)
    }

    pub(super) fn oldest_catalog_admission(
        &self,
        retained: &MigrationLedgerHistory,
        margin: i64,
    ) -> Option<i64> {
        if !matches!(self.kind, Type::Catalog | Type::Schema | Type::Table) {
            return None;
        }
        grant_admissions(&retained.events, &retained.witnesses, true)
            .into_values()
            .filter_map(|(event, witness)| match &event.mutation {
                MetastoreMutation::GrantUpserted(row) if self.matches(row) => {
                    admission_window(row, witness, margin).map(|(lower, _)| lower)
                }
                _ => None,
            })
            .min()
    }
}

/// Select the remaining rows for one revoke. `target` is an already resolved
/// authority ID and `frozen` is the in-memory report produced by migration planning.
/// A later cut can use that report for lineage if it still contains its exact
/// prefix. The report does not admit a fresh migration stage at a later cut.
/// The caller supplies the trusted planner report. Its digest verifies content
/// identity, while provenance and approvals remain the caller's responsibility.
/// Direct rows need a live object and unambiguous address evidence at admission.
/// Catalogs, schemas, and tables use the retained admission window. External
/// locations, managed roots, and storage credentials use the ledger predecessor.
/// Dropped IDs, other direct kinds, and missing proof require reconciliation.
/// For approved catalog, schema, and table mappings, a canonical UUID-shaped
/// address that differs from its approved ID requires reconciliation for either
/// target, even when the address has never been live or has since been dropped.
/// A competing live ID also requires reconciliation. These checks are specific
/// to revoke planning and preserve the CLI report's classification.
pub async fn plan_lineage_revoke(
    storage: &ScopedStorage,
    authority: CatalogAuthorityKind,
    frozen: &MigrationPlan,
    target: &SecurableRef,
    principal_id: &str,
    privilege: Privilege,
) -> Result<LineageRevokePlan> {
    let MigrationPlan { plan_id, plan } = frozen;
    if !plan.scope.is(storage.scope()) || plan.authority != authority_name(authority) {
        return Err(reconcile("frozen report scope or authority differs"));
    }
    if plan.version != PLAN_VERSION {
        return Err(reconcile("unsupported frozen plan version"));
    }
    if canonical::plan_hash(plan)? != *plan_id {
        return Err(reconcile("frozen plan digest mismatch"));
    }
    let options = PlanOptions {
        authority,
        clock_skew_ms: plan.clock_skew_ms,
        approvals: None,
        identity_binding: None,
    };
    let tuple = GrantTuple {
        kind: target.securable_type(),
        principal_id,
        privilege,
    };
    let cut = read_cut(storage, &options, GrantHistory::Revoke(&tuple))
        .await
        .map_err(|error| match error {
            CatalogError::PreconditionFailed { message } | CatalogError::CasFailed { message } => {
                reconcile(message)
            }
            other => other,
        })?;
    check_prefix(&cut, &plan.pre_state)?;

    let metastore_id = storage
        .scope()
        .metastore_id()
        .unwrap_or_else(|| storage.workspace_id());
    let rows = select_rows(&cut, plan, target, &tuple, metastore_id)?;
    let binding = canonical::plan_hash(&RevokeEvidence {
        domain: "adr-045-lineage-revoke/v1",
        scope: &plan.scope,
        authority: plan.authority,
        frozen_plan_id: plan_id,
        target: ObjectRef::new(tuple.kind, target.id()),
        principal_id,
        privilege: privilege.as_str(),
        pre_state: &cut.pre_state,
        selected_rows: &rows,
    })?;
    let grant_ids = rows.into_iter().map(|row| row.grant_id.clone()).collect();
    Ok(LineageRevokePlan {
        predecessor: cut.pre_state.metastore_head,
        grant_ids,
        binding,
    })
}

/// Replan against a fresh read-only cut and require the expected evidence binding.
/// Even unrelated changes to bound state invalidate it. A match identifies only
/// the observed cut. Callers still need separate authorization and a write fence.
pub async fn verify_lineage_revoke(
    storage: &ScopedStorage,
    authority: CatalogAuthorityKind,
    frozen: &MigrationPlan,
    target: &SecurableRef,
    principal_id: &str,
    privilege: Privilege,
    expected_binding: &str,
) -> Result<LineageRevokePlan> {
    let plan =
        plan_lineage_revoke(storage, authority, frozen, target, principal_id, privilege).await?;
    if plan.binding != expected_binding {
        return Err(reconcile("revoke evidence binding differs"));
    }
    Ok(plan)
}

fn select_rows<'a>(
    cut: &'a Cut,
    frozen: &Plan,
    target: &SecurableRef,
    tuple: &GrantTuple<'_>,
    metastore_id: &str,
) -> Result<Vec<&'a GrantRecord>> {
    let mappings = frozen_mappings(frozen);
    let unresolved = unresolved_addresses(frozen);
    let objects = all_objects(&cut.history.current, metastore_id, &cut.state);
    let admitted = admissions(&cut.retained.events, &cut.retained.witnesses);
    // Disabling a row keeps its original address evidence, rather than resetting its time window.
    // This evidence never substitutes for an active legacy mapping admission.
    let addresses = grant_admissions(&cut.retained.events, &cut.retained.witnesses, true);
    let mut rows = Vec::new();
    for row in cut.state.grants.values().filter(|row| tuple.matches(row)) {
        let id = row.grant_id.as_str();
        let exact_target = target.is_named_by(&row.object_type, &row.object_id);
        let direct = || {
            let key = ObjectRef::new(tuple.kind, &row.object_id);
            if unresolved
                .get(id)
                .is_some_and(|prior| same_tuple(prior, row))
                || !names_live_id(&objects, &key)
            {
                return Ok(false);
            }
            proves_direct_admission(
                &cut.history,
                &cut.retained.events,
                &key,
                addresses.get(id).copied(),
                frozen.clock_skew_ms,
            )
        };
        if let Some(mapping) = mappings.get(id) {
            let mapping =
                mapping.ok_or_else(|| grant_reconciliation(id, "conflicting frozen mappings"))?;
            if !exact_target && !same_tuple(&mapping.pre_state.legacy_grant, row) && direct()? {
                continue;
            }
            let selects_source =
                target.is_named_by(mapping.target.kind.as_str(), &mapping.target.id);
            validate_source(
                cut,
                &objects,
                row,
                mapping,
                admitted.get(id).copied(),
                selects_source,
            )?;
            if selects_source {
                rows.push(row);
            }
        } else if !direct()? {
            return Err(grant_reconciliation(
                id,
                "legacy source mapping is unproven",
            ));
        } else if exact_target {
            // A disabled direct row still names this tuple. Legacy selection needs admission evidence.
            rows.push(row);
        }
    }
    Ok(rows)
}

fn frozen_mappings(frozen: &Plan) -> BTreeMap<&str, Option<&Mapping>> {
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
    mappings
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
    objects: &Objects,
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
    if matches!(mapping.proof, Proof::OperatorApproval { .. })
        && mapping.target.id != row.object_id
        && (is_canonical_uuid(&row.object_id)
            || objects.contains_key(&ObjectRef::new(mapping.target.kind, &row.object_id)))
    {
        return Err(grant_reconciliation(
            id,
            "frozen operator approval redirects a canonical UUID or live ID",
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

fn reconcile(reason: impl std::fmt::Display) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("lineage revoke requires reconciliation: {reason}"),
    }
}

fn grant_reconciliation(id: &str, reason: &str) -> CatalogError {
    reconcile(format_args!("grant {id}: {reason}"))
}
