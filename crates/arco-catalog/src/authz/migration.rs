//! Offline, read-only ADR-045 migration planning. This module owns no writer,
//! grant-service permit, checkpoint, or cutover operation.

mod history;
mod impact;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use arco_core::{BoundScope, IdentityStorage, ScopedStorage};
use serde::{Deserialize, Serialize};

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
use crate::state_store::principal_authority::PrincipalIdentityStore;

use history::{Failure, History, Objects, Revision, matching_names};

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
    /// Whether the plan contains unresolved items. A false result is not readiness.
    #[must_use]
    pub fn has_blockers(&self) -> bool {
        !self.plan.blockers.is_empty()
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
    history_derived_mappings: Vec<Mapping>,
    operator_approved_mappings: Vec<Mapping>,
    inert_grants: BTreeSet<Finding>,
    group_grants: BTreeSet<Finding>,
    blockers: BTreeSet<Finding>,
    unresolved_grants: Vec<GrantPreState>,
    impact: Option<impact::Report>,
}

#[derive(Debug, Serialize)]
struct PreState {
    metastore_head: Option<MetastoreLedgerWatermark>,
    metastore_events_sha256: String,
    metastore_replay_sha256: String,
    metastore_history_complete: bool,
    catalog_head: Option<Revision>,
    catalog_objects_sha256: String,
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
}

impl GrantPreState {
    fn new(row: &GrantRecord, admission: Option<Admission<'_>>) -> Result<Self> {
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
        })
    }
}

type Admission<'a> = (&'a MetastoreEvent, &'a MigrationEventWitness);

#[derive(Debug, Serialize)]
struct Mapping {
    #[serde(flatten)]
    pre_state: GrantPreState,
    target: ObjectRef,
    destination_rows: Vec<GrantRecord>,
    proof: Proof,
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
    let authority = match options.authority {
        CatalogAuthorityKind::Legacy => "legacy",
        CatalogAuthorityKind::ControlV1 => "control/v1",
    };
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
    } = read_cut(&storage, &options, &approvals).await?;
    let admission = admissions(&retained.events, &retained.witnesses);
    let mut body = Plan {
        version: 1,
        scope,
        authority,
        clock_skew_ms: options.clock_skew_ms,
        identity_binding: options.identity_binding,
        pre_state,
        history_derived_mappings: Vec::new(),
        operator_approved_mappings: Vec::new(),
        inert_grants: BTreeSet::new(),
        group_grants: BTreeSet::new(),
        blockers: BTreeSet::new(),
        unresolved_grants: Vec::new(),
        impact: None,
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
    let objects = all_objects(&history.current, metastore_id, &state);
    body.inventory(&state, &objects);
    let mut baseline = BTreeMap::new();
    let mut release2 = BTreeMap::new();
    for row in state.grants.values() {
        let approval = approvals.remove(&row.grant_id);
        if body.grant_identity_in_scope(row, metastores_use_tenant_identity)
            && let Some(target) = current_target(row, &objects)
        {
            baseline.insert(row.grant_id.clone(), target);
        }
        let effective = admission.get(row.grant_id.as_str()).copied();
        if let Some(target) = body.classify(
            row,
            approval,
            effective,
            &state,
            &objects,
            &history,
            metastores_use_tenant_identity,
        )? {
            release2.insert(row.grant_id.clone(), target);
        }
    }
    if !approvals.is_empty() {
        return Err(invalid(
            "approval names a grant absent from the selected cut",
        ));
    }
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
            body.unresolved_grants
                .push(GrantPreState::new(row, effective)?);
        }
    }
    if retained.complete {
        body.impact = Some(impact::compare(
            &state,
            &objects,
            metastore_id,
            &baseline,
            &release2,
            body.identity_binding.as_ref(),
        ));
    }
    let plan_id = deterministic_hash(&body)?;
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
}

async fn read_cut(
    storage: &ScopedStorage,
    options: &PlanOptions,
    approvals: &BTreeMap<String, Approval>,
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
    let (selected, other) = match options.authority {
        CatalogAuthorityKind::Legacy => (&legacy_path, &control_path),
        CatalogAuthorityKind::ControlV1 => (&control_path, &legacy_path),
    };
    if anchors.get(selected).and_then(Option::as_ref).is_none()
        && anchors.get(other).and_then(Option::as_ref).is_some()
    {
        return Err(invalid(
            "selected catalog authority has no head, but another authority has one",
        ));
    }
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
    let identity_cut = current_identity(identity_reader.as_ref()).await?;
    let retained = ledger.migration_history(&before).await?;
    let mut state = replay_events(retained.events.iter())?;
    let ledger_digest = state.try_deterministic_digest()?;
    let identity_head =
        materialize_identity(&mut state, identity_reader.as_ref(), identity_cut.as_ref()).await?;
    let admission = admissions(&retained.events, &retained.witnesses);
    let oldest_needed = options.clock_skew_ms.and_then(|margin| {
        admission
            .values()
            .filter_map(|(event, witness)| {
                let MetastoreMutation::GrantUpserted(row) = &event.mutation else {
                    return None;
                };
                let kind = Type::parse(&row.object_type)?;
                if !is_catalog_name_candidate(kind, &row.object_id)
                    || approvals.contains_key(&row.grant_id)
                {
                    return None;
                }
                admission_window(row, witness, margin).map(|(lower, _)| lower)
            })
            .min()
    });
    let history = history::read(storage, options.authority, oldest_needed).await?;
    let after = ledger.migration_head().await?;
    if before != after
        || !same_identity_cut(
            identity_cut.as_ref(),
            current_identity(identity_reader.as_ref()).await?.as_ref(),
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
        tenant_identity_head: identity_head,
        protocol_activation_id: before.activation.map(|record| record.activation_id),
        format_marker_id,
        anchor_versions: anchors,
    };
    Ok(Cut {
        state,
        retained,
        pre_state,
        history,
    })
}

async fn materialize_identity(
    state: &mut MetastoreState,
    reader: Option<&PrincipalIdentityStore>,
    token: Option<&StateToken>,
) -> Result<Option<IdentityHead>> {
    if let (Some(reader), Some(token)) = (reader, token) {
        let principals = reader.replay_at(token.clone()).await?.principals;
        state.principals = principals
            .into_iter()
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
        Ok(Some(IdentityHead {
            manifest_id: token.authority_manifest_id().into(),
            sequence: token.logical_sequence(),
            manifest_sha256: token.manifest_witness()?.into(),
        }))
    } else {
        if reader.is_some() {
            state.principals.clear();
        }
        Ok(None)
    }
}

async fn current_identity(reader: Option<&PrincipalIdentityStore>) -> Result<Option<StateToken>> {
    let Some(reader) = reader else {
        return Ok(None);
    };
    match reader.current_token().await {
        Ok(token) => Ok(Some(token)),
        Err(CatalogError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

fn same_identity_cut(a: Option<&StateToken>, b: Option<&StateToken>) -> Result<bool> {
    match (a, b) {
        (Some(a), Some(b)) => Ok(a == b && a.manifest_witness()? == b.manifest_witness()?),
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
    let mut current = BTreeMap::<&str, &GrantRecord>::new();
    let mut admitted = BTreeMap::new();
    for (event, witness) in events.iter().zip(witnesses) {
        let MetastoreMutation::GrantUpserted(row) = &event.mutation else {
            continue;
        };
        let id = row.grant_id.as_str();
        let previous = current.insert(id, row);
        if row.lifecycle_state != LifecycleState::Active {
            admitted.remove(id);
        } else if previous.is_none_or(|previous| {
            previous.lifecycle_state != LifecycleState::Active || !same_tuple(previous, row)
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
    matches!(kind, Type::Catalog | Type::Schema | Type::Table)
        && !uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id)
}

fn current_target(row: &GrantRecord, objects: &Objects) -> Option<ObjectRef> {
    let kind = Type::parse(&row.object_type)?;
    let direct = ObjectRef::new(kind, &row.object_id);
    let names = matching_names(objects, kind, &row.object_id);
    match (objects.contains_key(&direct), names.as_slice()) {
        (true, []) => Some(direct),
        (false, [(key, _)]) => Some(key.clone()),
        (true, [(key, _)]) if *key == direct => Some(direct),
        _ => None,
    }
}

fn all_objects(current: &Objects, metastore_id: &str, state: &MetastoreState) -> Objects {
    let mut objects = current.clone();
    let root_owner = state
        .catalog_objects
        .get(metastore_id)
        .filter(|row| {
            row.lifecycle_state == LifecycleState::Active
                && Type::parse(&row.object_type) == Some(Type::Metastore)
        })
        .map(|row| row.owner.clone())
        .filter(|owner| !owner.is_empty());
    objects.insert(
        ObjectRef::new(Type::Metastore, metastore_id),
        Object {
            name: metastore_id.into(),
            parent: None,
            owner: root_owner,
        },
    );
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

impl Plan {
    fn grant_identity_in_scope(&self, row: &GrantRecord, tenant_identity: bool) -> bool {
        row.identity_cut
            .as_ref()
            .is_none_or(|cut| tenant_identity && cut.tenant_id == self.scope.tenant_id)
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
        metastores_use_tenant_identity: bool,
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
        let inert = if !self.grant_identity_in_scope(row, metastores_use_tenant_identity) {
            self.blockers
                .insert(Finding::grant("grant_identity_cut_scope_mismatch", row));
            Some("tenant_identity_not_in_impact")
        } else if group {
            Some("group_grant")
        } else if principal.is_none_or(|r| {
            r.lifecycle_state != LifecycleState::Active
                || r.principal_kind == PrincipalKind::ExternalSubject
        }) {
            Some("principal_inactive_missing_or_ineligible")
        } else if !kind
            .is_some_and(|kind| kind.is_catalog_hierarchy() || kind.is_storage_governance())
            || privilege.is_none_or(|p| p.class().is_none())
        {
            Some("unmodeled_grant")
        } else {
            None
        };
        if let Some(reason) = inert {
            self.inert_grants.insert(Finding::grant(reason, row));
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
                    return Ok(Some(target));
                }
                if !browse && !privilege.grantable_on(kind) {
                    self.inert_grants
                        .insert(Finding::grant("privilege_not_applicable", row));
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
        let pre_state = GrantPreState::new(row, effective)?;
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
                        Failure::Incomplete => "incomplete_catalog_history",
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
