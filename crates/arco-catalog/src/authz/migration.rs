//! Offline, read-only ADR-045 migration planning and frozen-plan validation.

mod canonical;
mod history;
mod impact;
pub(crate) mod revoke;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use arco_core::{BoundScope, IdentityStorage, ScopedStorage};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::decision::IdentityBinding;
use super::formats::{FORMAT_MARKER_PATH, FormatAccess, FormatGate, load_format_gate};
use super::privileges::Privilege;
use super::securable::SecurableType as Type;
use crate::catalog_authority::CatalogAuthorityKind;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
    deterministic_hash,
};
use crate::metastore::ledger::migration::{
    MIGRATION_WATERMARK_PATHS, MigrationEventWitness, MigrationLedgerHistory,
};
use crate::metastore::ledger::protocol::LEDGER_PROTOCOL_ACTIVATION_PATH;
use crate::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use crate::metastore::replay::{MetastoreState, replay_events};
use crate::state_store::StateToken;
use crate::state_store::principal_authority::{IdentityState, PrincipalIdentityStore};

use history::{Failure, History, Objects, Revision, matching_names};

const PLAN_VERSION: u32 = 2;

/// Scope-bound operator assertions. The local file is the approval input, not
/// an authorization token and not a persisted grant.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedMappings {
    version: u32,
    scope: BoundScope,
    mappings: Vec<Approval>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    grant_id: String,
    legacy_row_sha256: String,
    effective_admission_event_id: String,
    target_type: String,
    target_id: String,
    approved_by: String,
}

/// Inputs supplied by the offline operator.
pub struct PlanOptions {
    /// The catalog authority selected for this exact root by deployment configuration.
    pub authority: CatalogAuthorityKind,
    /// Bound on inter-authority timestamp uncertainty, including publication lag.
    /// Without a bound, no cross-authority historical inference is attempted.
    pub clock_skew_ms: Option<i64>,
    /// Reviewed exact mappings, if supplied.
    pub approvals: Option<ApprovedMappings>,
    /// Issuer and claim used for the release-2 comparison, if known.
    pub identity_binding: Option<IdentityBinding>,
}

/// Canonical report envelope. `plan_id` hashes the RFC 8785 JSON of `plan`.
#[derive(Debug, Serialize)]
pub struct MigrationPlan {
    plan_id: String,
    plan: Plan,
}

impl MigrationPlan {
    /// Whether unresolved items, duplicate destinations, or incomplete impact block a clean plan.
    /// A false result is not readiness.
    #[must_use]
    pub fn has_blockers(&self) -> bool {
        !self.plan.blockers.is_empty()
            || !self.plan.duplicate_destination_evidence.is_empty()
            || !self.plan.impact.complete()
    }
}

#[derive(Debug, Serialize)]
struct Plan {
    version: u32,
    scope: BoundScope,
    authority: &'static str,
    clock_skew_ms: Option<i64>,
    identity_binding: Option<IdentityBinding>,
    pre_state: PreState,
    direct_immutable_id_grants: Vec<DirectGrant>,
    history_derived_mappings: Vec<Mapping>,
    operator_approved_mappings: Vec<Mapping>,
    duplicate_destination_evidence: Vec<DuplicateDestination>,
    inert_grants: BTreeSet<Finding>,
    group_grants: BTreeSet<Finding>,
    blockers: BTreeSet<Finding>,
    unresolved_grants: Vec<GrantPreState>,
    impact: impact::Report,
}

#[derive(Debug, Serialize)]
struct PreState {
    metastore_head: Option<MetastoreLedgerWatermark>,
    metastore_events_sha256: String,
    metastore_replay_sha256: String,
    metastore_history_complete: bool,
    catalog_head: Option<Revision>,
    catalog_objects_sha256: Option<String>,
    catalog_history_boundary: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog_history_chronology_boundary: Option<history::ChronologyBoundary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog_history_rows_unavailable_at: Option<Revision>,
    tenant_identity_head: Option<IdentityHead>,
    protocol_activation_id: Option<String>,
    format_marker_id: Option<String>,
    anchor_versions: BTreeMap<String, Option<String>>,
}

#[derive(Debug, Serialize)]
struct IdentityHead {
    manifest_id: String,
    sequence: u64,
    manifest_sha256: String,
    pointer_version: String,
}

#[derive(Debug, Serialize)]
struct GrantPreState {
    legacy_grant: GrantRecord,
    legacy_row_sha256: String,
    admission_event_id: Option<String>,
    admission_sequence: Option<u64>,
    admission_event_sha256: Option<String>,
    admission_event_last_modified_ms: Option<i64>,
    admission_intent_sha256: Option<String>,
    identity_admission_manifest_sha256: Option<String>,
}

impl GrantPreState {
    fn new(
        row: &GrantRecord,
        admission: Option<Admission<'_>>,
        identity_digest: Option<String>,
    ) -> Result<Self> {
        Ok(Self {
            legacy_grant: row.clone(),
            legacy_row_sha256: deterministic_hash(row)?,
            admission_event_id: admission.map(|(event, _)| event.event_id.clone()),
            admission_sequence: admission.map(|(event, _)| event.sequence),
            admission_event_sha256: admission.map(|(_, witness)| witness.sha256.clone()),
            admission_event_last_modified_ms: admission
                .and_then(|(_, witness)| witness.last_modified_ms),
            admission_intent_sha256: admission
                .and_then(|(_, witness)| witness.intent_sha256.clone()),
            identity_admission_manifest_sha256: identity_digest,
        })
    }
}

type Admission<'a> = (&'a MetastoreEvent, &'a MigrationEventWitness);

#[derive(Debug, Serialize)]
struct DirectGrant {
    #[serde(flatten)]
    pre_state: GrantPreState,
    target: ObjectRef,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", content = "target", rename_all = "snake_case")]
enum LegacyTarget {
    ImmutableId(ObjectRef),
    CurrentNameModel(ObjectRef),
    Missing,
    Ambiguous,
}

impl LegacyTarget {
    fn target(&self) -> Option<&ObjectRef> {
        match self {
            Self::ImmutableId(target) | Self::CurrentNameModel(target) => Some(target),
            Self::Missing | Self::Ambiguous => None,
        }
    }
}

#[derive(Debug, Serialize)]
struct Mapping {
    #[serde(flatten)]
    pre_state: GrantPreState,
    target: ObjectRef,
    destination_rows: Vec<GrantRecord>,
    proof: Proof,
}

#[derive(Debug, Serialize)]
struct DuplicateDestination {
    target: ObjectRef,
    principal_id: String,
    privilege: &'static str,
    grant_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Proof {
    RetainedCatalogHistory {
        lower_bound_ms: i64,
        upper_bound_ms: i64,
        revisions: Vec<Revision>,
    },
    OperatorApproval {
        approval: Approval,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Serialize)]
struct Finding {
    reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    grant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    principal_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object: Option<ObjectRef>,
}

impl Finding {
    fn new(reason: &'static str) -> Self {
        Self {
            reason,
            grant_id: None,
            principal_id: None,
            object: None,
        }
    }

    fn grant(reason: &'static str, grant: &GrantRecord) -> Self {
        Self {
            grant_id: Some(grant.grant_id.clone()),
            principal_id: Some(grant.principal_id.clone()),
            ..Self::new(reason)
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
struct ObjectRef {
    kind: Type,
    id: String,
}

impl ObjectRef {
    fn new(kind: Type, id: &str) -> Self {
        Self {
            kind,
            id: id.into(),
        }
    }
}

impl Serialize for ObjectRef {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            object_type: &'a str,
            object_id: &'a str,
        }
        Wire {
            object_type: self.kind.as_str(),
            object_id: &self.id,
        }
        .serialize(serializer)
    }
}

#[derive(Debug, Clone, Serialize)]
struct Object {
    name: String,
    parent: Option<String>,
    owner: Option<String>,
}

fn invalid(message: impl Into<String>) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: message.into(),
    }
}

const fn authority_name(authority: CatalogAuthorityKind) -> &'static str {
    match authority {
        CatalogAuthorityKind::Legacy => "legacy",
        CatalogAuthorityKind::ControlV1 => "control/v1",
    }
}

/// Identity of the report matched by preflight at the observed cut.
#[allow(
    dead_code,
    reason = "internal migration checkpoint awaits an admission caller"
)]
pub(crate) struct ValidatedPlan {
    plan_id: String,
    plan: Plan,
}

impl ValidatedPlan {
    #[allow(
        dead_code,
        reason = "internal migration checkpoint awaits an admission caller"
    )]
    pub(crate) fn stage_pre_state(
        &self,
        storage: &ScopedStorage,
        activation_id: &str,
    ) -> Result<(&str, Option<&MetastoreLedgerWatermark>)> {
        let pre_state = &self.plan.pre_state;
        if !self.plan.scope.is(storage.scope())
            || pre_state.protocol_activation_id.as_deref() != Some(activation_id)
            || pre_state.format_marker_id.is_none()
        {
            return Err(invalid("authz migration plan scope or activation mismatch"));
        }
        Ok((&self.plan_id, pre_state.metastore_head.as_ref()))
    }

    pub(crate) fn validate_stage_mapping(
        &self,
        source_id: &str,
        grant: &GrantRecord,
    ) -> Result<()> {
        let plan = &self.plan;
        if !plan.pre_state.metastore_history_complete {
            return Err(invalid(
                "authz migration stage requires complete ledger history",
            ));
        }
        if plan.blockers.iter().any(|finding| {
            finding.grant_id.is_none() && finding.principal_id.is_none() && finding.object.is_none()
        }) {
            return Err(invalid(
                "authz migration stage has unresolved scope-wide evidence",
            ));
        }
        let mut mappings = plan
            .history_derived_mappings
            .iter()
            .chain(&plan.operator_approved_mappings)
            .filter(|mapping| mapping.pre_state.legacy_grant.grant_id == source_id);
        let Some(mapping) = mappings.next() else {
            return Err(invalid(
                "authz migration stage source has no validated mapping",
            ));
        };
        let source = &mapping.pre_state.legacy_grant;
        if mappings.next().is_some()
            || plan.blockers.iter().any(|finding| {
                finding.grant_id.as_deref() == Some(source_id)
                    || (finding.grant_id.is_none()
                        && (finding.principal_id.as_ref() == Some(&source.principal_id)
                            || finding.object.as_ref() == Some(&mapping.target)))
            })
        {
            return Err(invalid(
                "authz migration stage source or target has ambiguous or incomplete evidence",
            ));
        }
        let source_privilege = source
            .privilege
            .parse::<Privilege>()
            .map_err(|_| invalid("authz migration stage source privilege is invalid"))?;
        let candidate_privilege = grant
            .privilege
            .parse::<Privilege>()
            .map_err(|_| invalid("authz migration stage candidate privilege is invalid"))?;
        if grant.privilege != candidate_privilege.as_str() {
            return Err(invalid(
                "authz migration stage candidate privilege must be canonical",
            ));
        }
        if candidate_privilege != source_privilege {
            return Err(invalid(
                "authz migration stage candidate privilege differs from its mapping",
            ));
        }
        // The plan binds the tuple. The exact predecessor proof checks that
        // the caller's chosen grant ID is new.
        if grant.grant_id.trim().is_empty()
            || grant.object_type != mapping.target.kind.as_str()
            || grant.object_id != mapping.target.id
            || grant.principal_id != source.principal_id
            || grant.owner != source.owner
            || grant.properties != source.properties
        {
            return Err(invalid(
                "authz migration stage candidate differs from its mapping",
            ));
        }
        if grant.identity_cut != source.identity_cut {
            return Err(invalid(
                "authz migration stage candidate identity cut differs from its source",
            ));
        }
        if !mapping.destination_rows.is_empty() {
            return Err(invalid(
                "authz migration stage destination tuple is occupied",
            ));
        }
        if plan
            .duplicate_destination_evidence
            .iter()
            .any(|duplicate| duplicate.grant_ids.iter().any(|id| id == source_id))
        {
            return Err(invalid(
                "authz migration stage destination tuple has competing mappings",
            ));
        }
        Ok(())
    }
}

/// Verifies a frozen v2 report against a fresh read-only cut. The caller supplies
/// the expected planning options, including any approvals, independently of the
/// report. Success establishes evidence equality for the observed cut.
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "internal preflight awaits a caller")
)]
pub(crate) async fn preflight(
    storage: ScopedStorage,
    options: PlanOptions,
    report: &Value,
) -> Result<ValidatedPlan> {
    let envelope = report
        .as_object()
        .filter(|fields| fields.len() == 2)
        .ok_or_else(|| invalid("invalid authz migration report envelope"))?;
    let frozen = envelope
        .get("plan")
        .ok_or_else(|| invalid("missing authz migration plan"))?;
    if frozen.get("version").and_then(Value::as_u64) != Some(u64::from(PLAN_VERSION)) {
        return Err(invalid("unsupported authz migration plan version"));
    }
    let digest = canonical::plan_hash(frozen)?;
    if envelope.get("plan_id").and_then(Value::as_str) != Some(digest.as_str()) {
        return Err(invalid("authz migration plan digest mismatch"));
    }
    let scope = BoundScope::from_authority_scope(storage.scope())?;
    let scope = serde_json::to_value(scope).map_err(|error| canonical::json_error(&error))?;
    if frozen.get("scope") != Some(&scope) {
        return Err(invalid("authz migration plan scope mismatch"));
    }
    if frozen.get("authority").and_then(Value::as_str) != Some(authority_name(options.authority)) {
        return Err(invalid("authz migration plan authority mismatch"));
    }
    let current = plan(storage, options).await?;
    let evidence =
        serde_json::to_value(&current.plan).map_err(|error| canonical::json_error(&error))?;
    if frozen.get("pre_state") != evidence.get("pre_state") {
        return Err(CatalogError::CasFailed {
            message: "authz migration plan pre-state differs from the selected cut".into(),
        });
    }
    if frozen != &evidence {
        return Err(invalid("authz migration plan evidence mismatch"));
    }
    Ok(ValidatedPlan {
        plan_id: digest,
        plan: current.plan,
    })
}

/// Builds a deterministic migration preview without settling or writing storage.
///
/// # Errors
///
/// Refuses unstable cuts, bad storage evidence, and out-of-scope or stale
/// operator approvals.
#[allow(clippy::too_many_lines)] // Assemble the single report after the read-only cut.
pub async fn plan(storage: ScopedStorage, mut options: PlanOptions) -> Result<MigrationPlan> {
    let scope = BoundScope::from_authority_scope(storage.scope())?;
    if options.clock_skew_ms.is_some_and(|value| value < 1) {
        return Err(invalid("clock-skew bound must be positive"));
    }
    let authority = authority_name(options.authority);
    let metastore_id = storage
        .scope()
        .metastore_id()
        .unwrap_or_else(|| storage.workspace_id());
    let metastores_use_tenant_identity = storage.scope().metastore_id().is_some();
    let mut approvals = approvals_for_scope(options.approvals.take(), &scope)?;
    let Cut {
        retained,
        state,
        pre_state,
        history,
        identity_evidence,
    } = read_cut(&storage, &options, GrantHistory::Migration(&approvals)).await?;
    let admission = admissions(&retained.events, &retained.witnesses);
    let mut body = Plan {
        version: PLAN_VERSION,
        scope,
        authority,
        clock_skew_ms: options.clock_skew_ms,
        identity_binding: options.identity_binding,
        pre_state,
        direct_immutable_id_grants: Vec::new(),
        history_derived_mappings: Vec::new(),
        operator_approved_mappings: Vec::new(),
        duplicate_destination_evidence: Vec::new(),
        inert_grants: BTreeSet::new(),
        group_grants: BTreeSet::new(),
        blockers: BTreeSet::new(),
        unresolved_grants: Vec::new(),
        impact: impact::Report::default(),
    };
    if !retained.complete {
        body.blockers
            .insert(Finding::new("incomplete_metastore_history"));
        if !approvals.is_empty() {
            return Err(invalid(
                "operator approvals cannot be applied to incomplete metastore evidence",
            ));
        }
    }
    if metastores_use_tenant_identity && body.pre_state.tenant_identity_head.is_none() {
        body.blockers
            .insert(Finding::new("tenant_identity_head_missing"));
    }
    if history.head.is_none() {
        body.blockers
            .insert(Finding::new("catalog_authority_pointer_missing"));
    }
    let objects = all_objects(&history.current, metastore_id, &state);
    body.inventory(&state, &objects);
    let mut baseline = BTreeMap::new();
    let mut release2 = BTreeMap::new();
    let mut possible_legacy = Vec::new();
    for row in state.grants.values() {
        let approval = approvals.remove(&row.grant_id);
        let identity = identity_evidence.get(&row.grant_id);
        if row.lifecycle_state == LifecycleState::Active {
            if history.head.is_none() || !retained.complete {
                let reason = if retained.complete {
                    "catalog_authority_pointer_missing"
                } else {
                    "incomplete_metastore_history"
                };
                possible_legacy.push((Finding::grant(reason, row), Vec::new()));
            } else {
                let (target, mut candidates) = legacy_baseline_target(row, &objects);
                let issue = match &target {
                    LegacyTarget::Missing => Some("legacy_baseline_target_missing"),
                    LegacyTarget::Ambiguous => Some("legacy_baseline_target_ambiguous"),
                    _ => None,
                };
                if let Some(reason) = issue {
                    body.blockers.insert(Finding::grant(reason, row));
                }
                if let Some(Err(reason)) = identity {
                    candidates.extend(target.target().cloned());
                    let reason = if candidates.is_empty() {
                        "legacy_baseline_target_missing"
                    } else {
                        reason
                    };
                    possible_legacy.push((Finding::grant(reason, row), candidates));
                } else {
                    if let Some(reason) = issue {
                        possible_legacy.push((Finding::grant(reason, row), candidates));
                    }
                    baseline.insert(row.grant_id.clone(), target);
                }
            }
        }
        let identity_digest = match identity {
            Some(Err(reason)) => {
                body.blockers.insert(Finding::grant(reason, row));
                if approval.is_some() {
                    return Err(invalid(format!(
                        "approval cannot substitute for grant identity evidence: {}",
                        row.grant_id
                    )));
                }
                continue;
            }
            Some(Ok(digest)) => Some(digest.clone()),
            None => None,
        };
        let effective = retained
            .complete
            .then(|| admission.get(row.grant_id.as_str()).copied())
            .flatten();
        if let Some(target) = body.classify(
            row,
            approval,
            effective,
            &state,
            &objects,
            &history,
            &retained.events,
            identity_digest,
        )? {
            release2.insert(row.grant_id.clone(), target);
        }
    }
    if !approvals.is_empty() {
        return Err(invalid(
            "approval names a grant absent from the selected cut",
        ));
    }
    body.record_duplicate_destinations();
    let unresolved = body
        .blockers
        .iter()
        .filter_map(|finding| finding.grant_id.as_deref())
        .collect::<BTreeSet<_>>();
    for id in unresolved {
        if let Some(row) = state.grants.get(id) {
            let effective = retained
                .complete
                .then(|| admission.get(id).copied())
                .flatten();
            let digest = identity_evidence
                .get(id)
                .and_then(|result| result.as_ref().ok())
                .cloned();
            body.unresolved_grants
                .push(GrantPreState::new(row, effective, digest)?);
        }
    }
    let gaps = body
        .blockers
        .iter()
        .filter(|finding| {
            !matches!(
                finding.reason,
                "unbound_principal" | "identity_binding_mismatch"
            )
        })
        .chain(&body.group_grants)
        .cloned()
        .collect();
    body.impact = impact::Report::new(gaps, baseline, &possible_legacy);
    if retained.complete && history.head.is_some() {
        body.impact.compare(
            &state,
            &objects,
            metastore_id,
            &release2,
            &possible_legacy,
            body.identity_binding.as_ref(),
        );
    }
    let plan_id = canonical::plan_hash(&body)?;
    Ok(MigrationPlan {
        plan_id,
        plan: body,
    })
}

struct Cut {
    state: MetastoreState,
    retained: MigrationLedgerHistory,
    pre_state: PreState,
    history: History,
    identity_evidence: IdentityEvidence,
}

enum GrantHistory<'a> {
    Migration(&'a BTreeMap<String, Approval>),
    Revoke(&'a revoke::GrantTuple<'a>),
}

#[allow(clippy::too_many_lines)] // Keep the read-only fencing and evidence collection together.
async fn read_cut(
    storage: &ScopedStorage,
    options: &PlanOptions,
    history_for: GrantHistory<'_>,
) -> Result<Cut> {
    let ledger = MetastoreLedger::new(storage.clone())?;
    let legacy_path = history::pointer_path(CatalogAuthorityKind::Legacy);
    let control_path = history::pointer_path(CatalogAuthorityKind::ControlV1);
    let paths = [
        legacy_path.as_str(),
        control_path.as_str(),
        FORMAT_MARKER_PATH,
        LEDGER_PROTOCOL_ACTIVATION_PATH,
        MIGRATION_WATERMARK_PATHS[0],
        MIGRATION_WATERMARK_PATHS[1],
    ];
    let anchors = anchor_versions(storage, &paths).await?;
    let before = ledger.migration_head().await?;
    let format_marker_id = match load_format_gate(storage, FormatAccess::Read).await? {
        FormatGate::PreMarker => None,
        FormatGate::Active(marker) => Some(marker.marker_id),
    };
    let identity_reader = if storage.scope().metastore_id().is_some() {
        Some(PrincipalIdentityStore::new(IdentityStorage::new(
            storage.backend().clone(),
            storage.tenant_id(),
        )?)?)
    } else {
        None
    };
    let identity_cut = identity_head(identity_reader.as_ref()).await?;
    let retained = ledger.migration_history(&before).await?;
    let mut state = replay_events(retained.events.iter())?;
    let ledger_digest = state.try_deterministic_digest()?;
    let current = match (&identity_reader, &identity_cut) {
        (Some(reader), Some((token, _))) => Some(replay_identity(reader, token).await?),
        _ => None,
    };
    let admission = admissions(&retained.events, &retained.witnesses);
    let identity_evidence = match &identity_reader {
        Some(reader) => {
            verify_identity_grants(
                reader,
                &state,
                &admission,
                identity_cut.as_ref().map(|(token, _)| token),
                current.as_ref(),
            )
            .await
        }
        None => state
            .grants
            .values()
            .filter(|row| {
                row.lifecycle_state == LifecycleState::Active && row.identity_cut.is_some()
            })
            .map(|row| {
                (
                    row.grant_id.clone(),
                    Err("grant_identity_cut_scope_mismatch"),
                )
            })
            .collect(),
    };
    if identity_reader.is_some() {
        materialize_identity(&mut state, current);
    }
    let oldest_needed = options.clock_skew_ms.and_then(|margin| match history_for {
        GrantHistory::Migration(approvals) => admission
            .values()
            .filter_map(|(event, witness)| {
                let MetastoreMutation::GrantUpserted(row) = &event.mutation else {
                    return None;
                };
                let kind = Type::parse(&row.object_type)?;
                if !matches!(kind, Type::Catalog | Type::Schema | Type::Table)
                    || approvals.contains_key(&row.grant_id)
                {
                    return None;
                }
                // Keep legacy-name reads as before. Only eligible direct grants need new history.
                if is_canonical_uuid(&row.object_id)
                    && (!retained.complete
                        || identity_evidence
                            .get(&row.grant_id)
                            .is_some_and(std::result::Result::is_err)
                        || !row
                            .privilege
                            .parse::<Privilege>()
                            .is_ok_and(|p| p.grantable_on(kind))
                        || !state
                            .principals
                            .get(&row.principal_id)
                            .is_some_and(|principal| {
                                principal.lifecycle_state == LifecycleState::Active
                                    && !matches!(
                                        principal.principal_kind,
                                        PrincipalKind::Group | PrincipalKind::ExternalSubject
                                    )
                            }))
                {
                    return None;
                }
                admission_window(row, witness, margin).map(|(lower, _)| lower)
            })
            .min(),
        GrantHistory::Revoke(tuple) => tuple.oldest_catalog_admission(&retained, margin),
    });
    let history = history::read(
        storage,
        options.authority,
        oldest_needed,
        options.clock_skew_ms,
    )
    .await?;
    let after = ledger.migration_head().await?;
    if before != after
        || !same_identity_cut(
            identity_cut.as_ref(),
            identity_head(identity_reader.as_ref()).await?.as_ref(),
        )?
        || anchors != anchor_versions(storage, &paths).await?
    {
        return Err(CatalogError::CasFailed {
            message: "authz migration scope cut moved during planning; no plan produced".into(),
        });
    }

    let pre_state = PreState {
        metastore_head: before.watermark,
        metastore_events_sha256: deterministic_hash(&retained.witnesses)?,
        metastore_replay_sha256: ledger_digest,
        metastore_history_complete: retained.complete,
        catalog_head: history.head.clone(),
        catalog_objects_sha256: history.digest()?,
        catalog_history_boundary: history.boundary_reason(),
        catalog_history_chronology_boundary: history.chronology_boundary.clone(),
        catalog_history_rows_unavailable_at: history.rows_unavailable_at.clone(),
        tenant_identity_head: identity_cut
            .map(|(token, pointer_version)| {
                Ok::<_, CatalogError>(IdentityHead {
                    manifest_id: token.authority_manifest_id().into(),
                    sequence: token.logical_sequence(),
                    manifest_sha256: token.manifest_witness()?.into(),
                    pointer_version,
                })
            })
            .transpose()?,
        protocol_activation_id: before.activation.map(|record| record.activation_id),
        format_marker_id,
        anchor_versions: anchors,
    };
    Ok(Cut {
        state,
        retained,
        pre_state,
        history,
        identity_evidence,
    })
}

type IdentityEvidence = BTreeMap<String, std::result::Result<String, &'static str>>;

async fn verify_identity_grants(
    reader: &PrincipalIdentityStore,
    state: &MetastoreState,
    admissions: &BTreeMap<&str, Admission<'_>>,
    head: Option<&StateToken>,
    current: Option<&IdentityState>,
) -> IdentityEvidence {
    let mut cache = BTreeMap::new();
    let mut evidence = IdentityEvidence::new();
    for row in state
        .grants
        .values()
        .filter(|row| row.lifecycle_state == LifecycleState::Active)
    {
        let result = async {
            let cut = row
                .identity_cut
                .as_ref()
                .ok_or("grant_identity_cut_missing")?;
            let head = head.ok_or("grant_identity_head_unavailable")?;
            if cut.tenant_id != head.scope().tenant_id() {
                return Err("grant_identity_cut_scope_mismatch");
            }
            if cut.identity_manifest_id.is_empty()
                || cut.identity_sequence == 0
                || cut.identity_sequence > head.logical_sequence()
            {
                return Err("grant_identity_cut_invalid");
            }
            if !admissions
                .get(row.grant_id.as_str())
                .is_some_and(|(event, _)| {
                    matches!(&event.mutation, MetastoreMutation::GrantUpserted(admitted)
                    if admitted.identity_cut.as_ref() == Some(cut))
                })
            {
                return Err("grant_identity_cut_not_at_admission");
            }
            let key = (&cut.identity_manifest_id, cut.identity_sequence);
            let (token, historical) = match cache.entry(key) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let value = match reader.named_token(head, key.0, key.1).await {
                        Ok(Some(token)) if &token == head => current
                            .cloned()
                            .map(|current| (token, current))
                            .ok_or("grant_identity_head_unavailable"),
                        Ok(Some(token)) => replay_identity(reader, &token)
                            .await
                            .map(|state| (token, state))
                            .map_err(|_| "grant_identity_history_unavailable"),
                        Ok(None) => Err("grant_identity_cut_not_in_ancestry"),
                        Err(_) => Err("grant_identity_history_unavailable"),
                    };
                    entry.insert(value)
                }
            }
            .as_ref()
            .map_err(|reason| *reason)?;
            let principal = historical
                .principals
                .get(&row.principal_id)
                .filter(|r| r.active && r.kind != PrincipalKind::ExternalSubject)
                .ok_or("grant_principal_not_eligible_at_identity_cut")?;
            if principal.membership_revision != cut.membership_revision {
                return Err("grant_identity_membership_revision_mismatch");
            }
            token
                .manifest_witness()
                .map(str::to_owned)
                .map_err(|_| "grant_identity_history_unavailable")
        }
        .await;
        evidence.insert(row.grant_id.clone(), result);
    }
    evidence
}

async fn replay_identity(
    reader: &PrincipalIdentityStore,
    token: &StateToken,
) -> Result<IdentityState> {
    let state = reader.replay_at(token.clone()).await?;
    // The principal authority writes exactly one identity event per logical commit.
    if u64::try_from(state.events.len()) != Ok(token.logical_sequence()) {
        return Err(invalid(
            "identity event replay does not cover the authenticated sequence",
        ));
    }
    Ok(state)
}

fn materialize_identity(state: &mut MetastoreState, current: Option<IdentityState>) {
    state.principals = current
        .into_iter()
        .flat_map(|identity| identity.principals)
        .map(|(id, r)| {
            let principal = PrincipalRecord {
                principal_id: id.clone(),
                name: r.name,
                principal_kind: r.kind,
                owner: String::new(),
                lifecycle_state: if r.active {
                    LifecycleState::Active
                } else {
                    LifecycleState::Disabled
                },
                updated_at_ms: 0,
                properties: BTreeMap::new(),
            };
            (id, principal)
        })
        .collect();
}

async fn identity_head(
    reader: Option<&PrincipalIdentityStore>,
) -> Result<Option<(StateToken, String)>> {
    let Some(reader) = reader else {
        return Ok(None);
    };
    reader.migration_head().await
}

fn same_identity_cut(
    a: Option<&(StateToken, String)>,
    b: Option<&(StateToken, String)>,
) -> Result<bool> {
    match (a, b) {
        (Some((a, version_a)), Some((b, version_b))) => Ok(version_a == version_b
            && a == b
            && a.manifest_witness()? == b.manifest_witness()?),
        (None, None) => Ok(true),
        _ => Ok(false),
    }
}

async fn anchor_versions(
    storage: &ScopedStorage,
    paths: &[&str],
) -> Result<BTreeMap<String, Option<String>>> {
    let mut versions = BTreeMap::new();
    for path in paths {
        let version = storage.head_raw(path).await?.map(|meta| meta.version);
        if version.as_ref().is_some_and(String::is_empty) {
            return Err(invalid(
                "authz migration anchor is missing a storage version",
            ));
        }
        versions.insert((*path).to_string(), version);
    }
    Ok(versions)
}

fn approvals_for_scope(
    approved: Option<ApprovedMappings>,
    scope: &BoundScope,
) -> Result<BTreeMap<String, Approval>> {
    let mut approvals = BTreeMap::new();
    if let Some(file) = approved {
        if file.version != 1 || &file.scope != scope {
            return Err(invalid(
                "approval file version or exact authority scope does not match",
            ));
        }
        for entry in file.mappings {
            if entry.approved_by.trim().is_empty()
                || entry.target_id.is_empty()
                || approvals.insert(entry.grant_id.clone(), entry).is_some()
            {
                return Err(invalid("invalid or duplicate exact mapping approval"));
            }
        }
    }
    Ok(approvals)
}

// A metadata-only upsert is not an admission. A reactivation or target,
// grantee, or privilege change replaces it, even on the same grant ID.
fn admissions<'a>(
    events: &'a [MetastoreEvent],
    witnesses: &'a [MigrationEventWitness],
) -> BTreeMap<&'a str, Admission<'a>> {
    grant_admissions(events, witnesses, false)
}

fn grant_admissions<'a>(
    events: &'a [MetastoreEvent],
    witnesses: &'a [MigrationEventWitness],
    include_disabled: bool,
) -> BTreeMap<&'a str, Admission<'a>> {
    let mut current = BTreeMap::<&str, &GrantRecord>::new();
    let mut admitted = BTreeMap::new();
    for (event, witness) in events.iter().zip(witnesses) {
        let MetastoreMutation::GrantUpserted(row) = &event.mutation else {
            continue;
        };
        let id = row.grant_id.as_str();
        let previous = current.insert(id, row);
        if row.lifecycle_state == LifecycleState::Deleted
            || (!include_disabled && row.lifecycle_state == LifecycleState::Disabled)
        {
            admitted.remove(id);
        } else if previous.is_none_or(|previous| {
            previous.lifecycle_state == LifecycleState::Deleted
                || (row.lifecycle_state == LifecycleState::Active
                    && previous.lifecycle_state == LifecycleState::Disabled)
                || !same_tuple(previous, row)
        }) {
            admitted.insert(id, (event, witness));
        }
    }
    admitted
}

fn admission_window(
    row: &GrantRecord,
    witness: &MigrationEventWitness,
    margin: i64,
) -> Option<(i64, i64)> {
    let recorded = row.updated_at_ms;
    let landed = witness.last_modified_ms?;
    if recorded <= 0 || landed <= 0 {
        return None;
    }
    // A slow append or byte-for-byte adoption widens the window. A row's
    // payload timestamp alone is not evidence that the event had landed.
    Some((
        recorded.min(landed).saturating_sub(margin),
        recorded.max(landed).saturating_add(margin),
    ))
}

fn same_tuple(a: &GrantRecord, b: &GrantRecord) -> bool {
    a.object_id == b.object_id
        && a.object_type.eq_ignore_ascii_case(&b.object_type)
        && a.principal_id == b.principal_id
        && match (
            a.privilege.parse::<Privilege>(),
            b.privilege.parse::<Privilege>(),
        ) {
            (Ok(a), Ok(b)) => a == b,
            _ => a.privilege == b.privilege,
        }
}

fn is_catalog_name_candidate(kind: Type, id: &str) -> bool {
    matches!(kind, Type::Catalog | Type::Schema | Type::Table) && !is_canonical_uuid(id)
}

fn is_canonical_uuid(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id)
}

// This current-name lookup models legacy behavior for comparison only. It
// cannot supply the destination of a migration step.
fn legacy_baseline_target(row: &GrantRecord, objects: &Objects) -> (LegacyTarget, Vec<ObjectRef>) {
    let Some(kind) = Type::parse(&row.object_type) else {
        return (LegacyTarget::Missing, Vec::new());
    };
    let direct = ObjectRef::new(kind, &row.object_id);
    let names = matching_names(objects, kind, &row.object_id);
    let target = match (objects.contains_key(&direct), names.as_slice()) {
        (true, []) => LegacyTarget::ImmutableId(direct),
        (false, [(key, _)]) => LegacyTarget::CurrentNameModel(key.clone()),
        (true, [(key, _)]) if *key == direct => LegacyTarget::ImmutableId(direct),
        (false, []) => LegacyTarget::Missing,
        (has_id, _) => {
            let candidates = names
                .into_iter()
                .map(|(key, _)| key)
                .chain(has_id.then_some(direct))
                .collect::<BTreeSet<_>>();
            return (LegacyTarget::Ambiguous, candidates.into_iter().collect());
        }
    };
    (target, Vec::new())
}

fn all_objects(current: &Objects, metastore_id: &str, state: &MetastoreState) -> Objects {
    let mut objects = storage_objects(state);
    objects.extend(current.clone());
    // The synthetic typed root has no catalog owner record in either format.
    objects.insert(
        ObjectRef::new(Type::Metastore, metastore_id),
        Object {
            name: metastore_id.into(),
            parent: None,
            owner: None,
        },
    );
    objects
}

fn storage_objects(state: &MetastoreState) -> Objects {
    let mut objects = Objects::new();
    for (kind, id, name, owner, lifecycle) in state
        .external_locations
        .values()
        .map(|r| {
            (
                Type::ExternalLocation,
                &r.location_id,
                &r.name,
                &r.owner,
                r.lifecycle_state,
            )
        })
        .chain(state.managed_roots.values().map(|r| {
            (
                Type::ManagedRoot,
                &r.root_id,
                &r.name,
                &r.owner,
                r.lifecycle_state,
            )
        }))
        .chain(state.storage_credentials.values().map(|r| {
            (
                Type::StorageCredential,
                &r.credential_id,
                &r.name,
                &r.owner,
                r.lifecycle_state,
            )
        }))
    {
        if lifecycle == LifecycleState::Active {
            objects.insert(
                ObjectRef::new(kind, id),
                Object {
                    name: name.clone(),
                    parent: None,
                    owner: Some(owner.clone()),
                },
            );
        }
    }
    objects
}

fn proves_direct_admission(
    history: &History,
    events: &[MetastoreEvent],
    key: &ObjectRef,
    admission: Option<Admission<'_>>,
    clock_skew_ms: Option<i64>,
) -> Result<bool> {
    let Some((event, witness)) = admission else {
        return Ok(false);
    };
    match key.kind {
        Type::Catalog | Type::Schema | Type::Table => {
            let MetastoreMutation::GrantUpserted(row) = &event.mutation else {
                return Ok(false);
            };
            Ok(clock_skew_ms
                .and_then(|margin| admission_window(row, witness, margin))
                .is_some_and(|(lower, upper)| history.proves_direct_id(key, lower, upper)))
        }
        kind if kind.is_storage_governance() => {
            // Storage metadata and grants share the same settled event order.
            let predecessor = replay_events(
                events
                    .iter()
                    .take_while(|prior| prior.sequence < event.sequence),
            )?;
            Ok(names_live_id(&storage_objects(&predecessor), key))
        }
        _ => Ok(false),
    }
}

fn names_live_id(objects: &Objects, key: &ObjectRef) -> bool {
    let id = key.id.as_str();
    objects.contains_key(key)
        && matching_names(objects, key.kind, id).is_empty()
        && !(key.kind.is_storage_governance()
            && objects
                .iter()
                .any(|(other, object)| other.kind == key.kind && other != key && object.name == id))
}

impl Plan {
    fn record_duplicate_destinations(&mut self) {
        let mut by_destination = BTreeMap::<_, BTreeSet<_>>::new();
        let mappings = self
            .history_derived_mappings
            .iter()
            .chain(&self.operator_approved_mappings)
            .map(|mapping| (&mapping.target, &mapping.pre_state.legacy_grant));
        let direct = self
            .direct_immutable_id_grants
            .iter()
            .map(|grant| (&grant.target, &grant.pre_state.legacy_grant));
        for (target, row) in mappings.chain(direct) {
            if let Ok(privilege) = row.privilege.parse::<Privilege>() {
                by_destination
                    .entry((target, &row.principal_id, privilege.as_str()))
                    .or_default()
                    .insert(&row.grant_id);
            }
        }
        self.duplicate_destination_evidence = by_destination
            .into_iter()
            .filter(|(_, ids)| ids.len() > 1)
            .map(
                |((target, principal_id, privilege), ids)| DuplicateDestination {
                    target: target.clone(),
                    principal_id: principal_id.clone(),
                    privilege,
                    grant_ids: ids.into_iter().cloned().collect(),
                },
            )
            .collect();
    }

    fn inventory(&mut self, state: &MetastoreState, objects: &Objects) {
        for principal in state
            .principals
            .values()
            .filter(|r| r.lifecycle_state == LifecycleState::Active)
        {
            let binding = state.principal_bindings.get(&principal.principal_id);
            let reason = match (binding, &self.identity_binding) {
                (None, _) => "unbound_principal",
                (Some(record), Some(configured)) if record != configured => {
                    "identity_binding_mismatch"
                }
                _ => continue,
            };
            self.blockers.insert(Finding {
                principal_id: Some(principal.principal_id.clone()),
                ..Finding::new(reason)
            });
        }
        if self.identity_binding.is_none() && !state.principal_bindings.is_empty() {
            self.blockers
                .insert(Finding::new("identity_configuration_not_supplied"));
        }
        for (key, row) in objects {
            let reason = match (key.kind, row.parent.as_ref()) {
                (Type::Schema, None) => "null_parent_namespace",
                (Type::Schema | Type::Table, Some(parent)) => {
                    let parent_kind = if key.kind == Type::Schema {
                        Type::Catalog
                    } else {
                        Type::Schema
                    };
                    if objects.contains_key(&ObjectRef::new(parent_kind, parent)) {
                        continue;
                    }
                    "missing_catalog_parent"
                }
                _ => continue,
            };
            self.blockers.insert(Finding {
                object: Some(key.clone()),
                ..Finding::new(reason)
            });
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn classify(
        &mut self,
        row: &GrantRecord,
        approval: Option<Approval>,
        effective: Option<Admission<'_>>,
        state: &MetastoreState,
        objects: &Objects,
        history: &History,
        events: &[MetastoreEvent],
        identity_digest: Option<String>,
    ) -> Result<Option<ObjectRef>> {
        let ordinary = || {
            invalid(format!(
                "approval for grant {} has no exact migratable pre-state",
                row.grant_id
            ))
        };
        if row.lifecycle_state != LifecycleState::Active {
            if approval.is_some() {
                return Err(ordinary());
            }
            self.inert_grants
                .insert(Finding::grant("inactive_grant", row));
            return Ok(None);
        }
        let kind = Type::parse(&row.object_type);
        let privilege = row.privilege.parse::<Privilege>().ok();
        let direct = kind.map(|kind| ObjectRef::new(kind, &row.object_id));
        let catalog_name = kind.is_some_and(|kind| is_catalog_name_candidate(kind, &row.object_id));
        let browse = matches!(kind, Some(Type::Schema | Type::Table))
            && privilege == Some(Privilege::Browse);
        let principal = state.principals.get(&row.principal_id);
        let group = principal.is_some_and(|r| r.principal_kind == PrincipalKind::Group);
        if group {
            self.group_grants
                .insert(Finding::grant("group_grant_not_expanded", row));
        }
        if browse {
            self.blockers.insert(Finding::grant(
                "schema_or_table_browse_requires_disposition",
                row,
            ));
        }
        let (inert, incomplete) = match principal {
            None => (Some("principal_missing_from_current_inventory"), true),
            Some(r) if r.lifecycle_state != LifecycleState::Active => {
                (Some("principal_inactive"), false)
            }
            Some(_) if group => (Some("group_grant"), false),
            Some(r) if r.principal_kind == PrincipalKind::ExternalSubject => {
                (Some("principal_kind_not_modeled"), true)
            }
            Some(_)
                if !kind.is_some_and(|kind| {
                    kind.is_catalog_hierarchy() || kind.is_storage_governance()
                }) || privilege.is_none_or(|p| p.class().is_none()) =>
            {
                (Some("unmodeled_grant"), true)
            }
            _ => (None, false),
        };
        if let Some(reason) = inert {
            self.inert_grants.insert(Finding::grant(reason, row));
            if incomplete {
                self.blockers.insert(Finding::grant(reason, row));
            }
        }
        if history.head.is_none()
            && kind.is_some_and(|kind| matches!(kind, Type::Catalog | Type::Schema | Type::Table))
        {
            self.blockers
                .insert(Finding::grant("catalog_target_unavailable", row));
            if approval.is_some() {
                return Err(ordinary());
            }
            return Ok(None);
        }

        let Some((kind, privilege)) = kind.zip(privilege) else {
            if approval.is_some() {
                return Err(ordinary());
            }
            return Ok(None);
        };
        let id_or_name_collision = matches!(kind, Type::Catalog | Type::Schema | Type::Table)
            && !catalog_name
            && !matching_names(objects, kind, &row.object_id).is_empty();
        if !catalog_name && approval.is_none() {
            if id_or_name_collision {
                self.blockers
                    .insert(Finding::grant("legacy_id_or_name_ambiguous", row));
                return Ok(None);
            }
            if let Some(target) = direct.filter(|target| objects.contains_key(target)) {
                if inert.is_none() && privilege.grantable_on(kind) {
                    let reason = if effective.is_none() {
                        "effective_admission_unproven"
                    } else if kind == Type::Metastore {
                        "direct_id_kind_unsupported"
                    } else if names_live_id(objects, &target)
                        && proves_direct_admission(
                            history,
                            events,
                            &target,
                            effective,
                            self.clock_skew_ms,
                        )?
                    {
                        self.direct_immutable_id_grants.push(DirectGrant {
                            pre_state: GrantPreState::new(row, effective, identity_digest)?,
                            target: target.clone(),
                        });
                        return Ok(Some(target));
                    } else {
                        "direct_id_admission_unproven"
                    };
                    self.blockers.insert(Finding::grant(reason, row));
                }
                if !browse && !privilege.grantable_on(kind) {
                    let reason = "privilege_not_applicable";
                    self.inert_grants.insert(Finding::grant(reason, row));
                    self.blockers.insert(Finding::grant(reason, row));
                }
            } else if kind.is_catalog_hierarchy() || kind.is_storage_governance() {
                self.blockers
                    .insert(Finding::grant("active_target_missing_or_opaque_name", row));
            }
            return Ok(None);
        }
        if !matches!(kind, Type::Catalog | Type::Schema | Type::Table)
            || !privilege.grantable_on(kind)
            || inert.is_some()
        {
            if approval.is_some() {
                return Err(ordinary());
            }
            self.blockers
                .insert(Finding::grant("legacy_grant_requires_disposition", row));
            return Ok(None);
        }
        let Some((event, witness)) =
            effective.filter(|_| self.pre_state.metastore_history_complete)
        else {
            if approval.is_some() {
                return Err(ordinary());
            }
            self.blockers
                .insert(Finding::grant("effective_admission_unproven", row));
            return Ok(None);
        };
        let pre_state = GrantPreState::new(row, effective, identity_digest)?;
        let (target, proof) = if let Some(approval) = approval {
            let expected_admission = event.event_id.as_str();
            if approval.legacy_row_sha256 != pre_state.legacy_row_sha256
                || approval.effective_admission_event_id != expected_admission
                || approval.target_type != kind.as_str()
                || (!catalog_name && direct.as_ref().is_some_and(|key| objects.contains_key(key)))
            {
                return Err(ordinary());
            }
            let target = ObjectRef::new(kind, &approval.target_id);
            if !objects.contains_key(&target) {
                return Err(ordinary());
            }
            (target, Proof::OperatorApproval { approval })
        } else {
            let MetastoreMutation::GrantUpserted(admitted) = &event.mutation else {
                return Err(ordinary());
            };
            let Some((lower, upper)) = self
                .clock_skew_ms
                .and_then(|margin| admission_window(admitted, witness, margin))
            else {
                self.blockers
                    .insert(Finding::grant("admission_timing_unproven", row));
                return Ok(None);
            };
            match history.prove(kind, &row.object_id, lower, upper) {
                Ok((target, revisions)) if objects.contains_key(&target) => (
                    target,
                    Proof::RetainedCatalogHistory {
                        lower_bound_ms: lower,
                        upper_bound_ms: upper,
                        revisions,
                    },
                ),
                Ok((target, _)) => {
                    self.blockers.insert(Finding {
                        object: Some(target),
                        ..Finding::grant("historical_target_not_live", row)
                    });
                    return Ok(None);
                }
                Err(reason) => {
                    let reason = match reason {
                        Failure::Incomplete(reason) => reason,
                        Failure::SkewAmbiguous => "clock_skew_ambiguous_history",
                        Failure::AmbiguousName => "ambiguous_historical_name",
                        Failure::NameNotFound => "name_unresolved_at_admission",
                    };
                    self.blockers.insert(Finding::grant(reason, row));
                    return Ok(None);
                }
            }
        };
        let mut destination = row.clone();
        destination.object_id.clone_from(&target.id);
        destination.object_type = kind.as_str().into();
        let destination_rows = state
            .grants
            .values()
            .filter(|r| same_tuple(r, &destination))
            .cloned()
            .collect();
        let mapping = Mapping {
            pre_state,
            target: target.clone(),
            destination_rows,
            proof,
        };
        match mapping.proof {
            Proof::RetainedCatalogHistory { .. } => self.history_derived_mappings.push(mapping),
            Proof::OperatorApproval { .. } => self.operator_approved_mappings.push(mapping),
        }
        Ok(Some(target))
    }
}
