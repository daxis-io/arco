//! Offline metastore administration under ADR-045, sections 5.1–5.5.

mod orphan;

use std::collections::{BTreeMap, BTreeSet};

use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission, DurableAuditSink,
};
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{AuthorityRoot, BoundScope, ControlPlaneScope, IdentityStorage};
use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use ulid::Ulid;

use crate::authz::decision::IdentityBinding;
use crate::authz::formats::{FormatAccess, load_format_gate};
use crate::authz::privileges::Privilege;
use crate::error::{CatalogError, Result};
use crate::identity::memberships::{GroupMembership, IdentitySnapshot};
use crate::metastore::events::{
    GrantIdentityCut, GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
    PrincipalKind, PrincipalRecord, deterministic_hash,
};
use crate::metastore::publish::{
    load_published_storage_governance, publish_storage_governance_projection,
};
use crate::metastore::replay::MetastoreState;
use crate::state_store::principal_authority::{IdentityState, PrincipalIdentityStore};

use super::protocol::{LedgerProtocolActivationV1, require_ledger_protocol};
use super::slots::{ExactPut, OwnedFailure};
use super::{MetastoreLedger, event_path};

pub use orphan::{
    BOOTSTRAP_SCOPE_EVIDENCE_PATH, BootstrapScopeEvidence, ORPHAN_RECOVERY_RECEIPT_PATH,
    OrphanRecovery, OrphanRecoveryReport,
};

/// Initial per-scope bootstrap receipt. Explicit principal recovery uses a successor.
pub const BOOTSTRAP_RECEIPT_PATH: &str = "admin/metastore-bootstrap/initial.json";
const SUCCESSORS: &str = "admin/metastore-bootstrap/successors/";
const ADMIN_PRIVILEGES: [Privilege; 2] = [Privilege::Manage, Privilege::CreateCatalog];

/// Authenticated tenant principal authority revision, named by the operator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedIdentityCut {
    /// Authority manifest ID.
    pub manifest_id: String,
    /// Logical identity sequence.
    pub sequence: u64,
}

/// Fixed bootstrap inputs. No credentials or token contents belong here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapSpec {
    /// Initial or replacement administrator ID.
    pub principal: String,
    /// Explicit additional administrators.
    #[serde(default)]
    pub break_glass: Vec<String>,
    /// Probe identities are provisioned in the pilot without administrator privileges.
    #[serde(default)]
    pub probe_principals: Vec<String>,
    /// Explicit starter grants on named, active native catalog or schema objects.
    #[serde(default)]
    pub starter_grants: Vec<StarterGrant>,
    /// Named tenant identity cut, required on metastore roots and forbidden in the pilot.
    pub identity_cut: Option<NamedIdentityCut>,
    /// Issuer and principal claim the administrators authenticate with. Required by every run.
    pub binding: Option<IdentityBinding>,
}

/// An opt-in D4 starter grant on a stable native securable ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StarterGrant {
    /// Administrator or probe ID named in this bootstrap.
    pub principal: String,
    /// Stable catalog or schema ID (not a mutable name).
    pub object_id: String,
    /// `USE_CATALOG`, `CREATE_SCHEMA`, `USE_SCHEMA` or `CREATE_TABLE`.
    pub privilege: String,
}

impl StarterGrant {
    fn target_type(&self) -> Result<&'static str> {
        match self.privilege.as_str() {
            "USE_CATALOG" | "CREATE_SCHEMA" => Ok("CATALOG"),
            "USE_SCHEMA" | "CREATE_TABLE" => Ok("SCHEMA"),
            _ => Err(refusal("bootstrap_starter_privilege_not_allowed")),
        }
    }
}

impl BootstrapSpec {
    fn admins(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.principal.as_str()).chain(self.break_glass.iter().map(String::as_str))
    }

    fn principals(&self) -> impl Iterator<Item = &str> {
        self.admins()
            .chain(self.probe_principals.iter().map(String::as_str))
    }

    fn validate(&self) -> Result<()> {
        let mut ids = BTreeSet::new();
        for id in self.principals() {
            if !valid_label(id) || !ids.insert(id) {
                return Err(refusal("invalid or duplicate bootstrap principal"));
            }
        }
        let mut grants = BTreeSet::new();
        for grant in &self.starter_grants {
            grant.target_type()?;
            if !ids.contains(grant.principal.as_str())
                || !valid_label(&grant.object_id)
                || !grants.insert((&grant.principal, &grant.object_id, &grant.privilege))
            {
                return Err(refusal("invalid or duplicate bootstrap starter grant"));
            }
        }
        if let Some(binding) = &self.binding
            && (!valid_label(&binding.issuer) || !valid_label(&binding.principal_claim))
        {
            return Err(refusal("invalid bootstrap identity configuration"));
        }
        Ok(())
    }
}

/// Outcome of a committed bootstrap operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BootstrapReport {
    /// Durable receipt ID.
    pub receipt_id: String,
    /// Administrator from the committed operation.
    pub principal: String,
    /// Last event sequence in the receipt, if the grant state already existed.
    pub last_event_sequence: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Initial,
    Replace {
        previous: String,
        principal: String,
        evidence_id: String,
    },
    Orphan {
        recovery: String,
    },
}

impl Mode {
    fn audit_reason(&self) -> &'static str {
        match self {
            Self::Initial => "offline_bootstrap",
            Self::Replace { .. } => "bootstrap_principal_recovery",
            Self::Orphan { .. } => orphan::REASON,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Prepared,
    EventsCommitted,
    Committed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u32,
    id: String,
    scope: BoundScope,
    activation_id: String,
    deployment_id: String,
    mode: Mode,
    spec: BootstrapSpec,
    operator: String,
    attempt: String,
    phase: Phase,
    bound: bool,
    batch: Batch,
}

impl Receipt {
    fn report(&self) -> Result<BootstrapReport> {
        Ok(BootstrapReport {
            receipt_id: self.id.clone(),
            principal: self.spec.principal.clone(),
            last_event_sequence: self
                .batch
                .events
                .last()
                .map(|event| decode::<MetastoreEvent>(event.as_bytes()))
                .transpose()?
                .map(|event| event.sequence),
        })
    }
}

// Exact bytes are persisted before the corresponding slot intent can exist.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    events: Vec<String>,
    applied: usize,
}

struct Stored<T> {
    record: T,
    version: String,
}

enum Identity {
    Pilot,
    Tenant {
        named: IdentityState,
        current: IdentityState,
        cut: NamedIdentityCut,
    },
}

impl Identity {
    fn active(&self, state: &MetastoreState, id: &str) -> bool {
        match self {
            Self::Pilot => state.principals.get(id).is_some_and(|principal| {
                principal.lifecycle_state == LifecycleState::Active
                    && eligible_kind(principal.principal_kind)
            }),
            Self::Tenant { current, .. } => tenant_principal_active(current, id),
        }
    }

    fn recorded_lifecycle(&self, state: &MetastoreState, id: &str) -> Option<LifecycleState> {
        match self {
            Self::Pilot => state
                .principals
                .get(id)
                .map(|record| record.lifecycle_state),
            Self::Tenant { current, .. } => current.principals.get(id).map(|record| {
                if record.active {
                    LifecycleState::Active
                } else {
                    LifecycleState::Disabled
                }
            }),
        }
    }

    fn active_at_cut(&self, id: &str) -> bool {
        match self {
            Self::Pilot => true,
            Self::Tenant { named, .. } => tenant_principal_active(named, id),
        }
    }

    fn evidence(&self, tenant: &str, id: &str) -> Result<Option<GrantIdentityCut>> {
        match self {
            Self::Pilot => Ok(None),
            Self::Tenant { named, cut, .. } => {
                let principal = named
                    .principals
                    .get(id)
                    .ok_or_else(|| refusal("bootstrap_principal_inactive"))?;
                Ok(Some(GrantIdentityCut {
                    tenant_id: tenant.into(),
                    identity_manifest_id: cut.manifest_id.clone(),
                    identity_sequence: cut.sequence,
                    membership_revision: principal.membership_revision,
                }))
            }
        }
    }

    fn admit(&self, state: &MetastoreState, spec: &BootstrapSpec) -> Result<()> {
        for id in spec.principals() {
            let absent_pilot = matches!(self, Self::Pilot) && !state.principals.contains_key(id);
            if absent_pilot {
                if state.principal_id_by_name(id).is_some() {
                    return Err(refusal("bootstrap_principal_mismatch"));
                }
            } else if !self.active(state, id) || !self.active_at_cut(id) {
                return Err(refusal("bootstrap_principal_inactive"));
            }
        }
        for grant in &spec.starter_grants {
            let object_type = grant.target_type()?;
            if !state
                .catalog_objects
                .get(&grant.object_id)
                .is_some_and(|object| {
                    object.lifecycle_state == LifecycleState::Active
                        && object.object_type.eq_ignore_ascii_case(object_type)
                })
            {
                return Err(refusal("bootstrap_starter_securable_not_active"));
            }
        }
        Ok(())
    }
}

fn tenant_principal_active(state: &IdentityState, id: &str) -> bool {
    state
        .principals
        .get(id)
        .is_some_and(|principal| principal.active && eligible_kind(principal.kind))
}

fn eligible_kind(kind: PrincipalKind) -> bool {
    matches!(
        kind,
        PrincipalKind::User | PrincipalKind::ServicePrincipal | PrincipalKind::Workload
    )
}

impl MetastoreLedger {
    /// Runs or resumes one audited offline bootstrap, or explicitly replaces an ineligible admin.
    ///
    /// Every run names the identity configuration its administrators authenticate with. In a
    /// scope that already has its format marker, the first bootstrap needs an empty ledger and
    /// binds each administrator in the same batch as its grants. In a scope without a marker the
    /// identity is recorded in the receipt only: the ADR-045 cutover binds it later, and until
    /// then enforcing authorization refuses the administrator.
    ///
    /// # Errors
    /// Refuses a missing identity configuration, inactive protocols, changed receipts, inactive
    /// principals, unauthorized recovery of an eligible admin, a change to an existing identity
    /// binding, unresolved slots, and unacknowledged audit or storage effects.
    pub async fn bootstrap_metastore(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        recover: bool,
    ) -> Result<BootstrapReport> {
        if self.orphan_recovery_pending().await?
            || self
                .read_bootstrap_scope_evidence()
                .await?
                .is_some_and(|evidence| evidence.privileged_apis_closed)
        {
            return Err(refusal("orphan_recovery_owns_scope"));
        }
        spec.validate()?;
        if !valid_label(operator) || spec.binding.is_none() {
            return Err(refusal(
                "bootstrap operator and identity configuration required",
            ));
        }
        let activation = require_ledger_protocol(&self.storage).await?;
        let gate = load_format_gate(&self.storage, FormatAccess::Write).await?;
        let (path, stored) = self.bootstrap_tip().await?;
        let mode = match stored.as_ref() {
            None if recover => {
                return Err(refusal("bootstrap_recovery_requires_committed_receipt"));
            }
            None => Mode::Initial,
            Some(existing)
                if recover
                    && existing.record.phase == Phase::Committed
                    && existing.record.spec.principal != spec.principal =>
            {
                let old = &existing.record;
                if old.version != 1 || !old.scope.is(self.storage.scope()) {
                    return Err(refusal("bootstrap_receipt_mismatch"));
                }
                self.verify_batch(&old.batch, true).await?;
                let identity = self.bootstrap_identity(spec).await?;
                let (state, _) = self.bootstrap_view(false).await?;
                let previous = old.spec.principal.as_str();
                let evidence = self
                    .require_bootstrap_scope_evidence(&activation, spec)
                    .await?;
                self.ensure_replacement_allowed(
                    &identity,
                    &state,
                    &evidence.binding,
                    previous,
                    gate.is_active(),
                )?;
                let mode = Mode::Replace {
                    previous: old.id.clone(),
                    principal: previous.into(),
                    evidence_id: evidence.evidence_id,
                };
                let path = successor_path(&old.id)?;
                return self
                    .run_bootstrap(
                        &path,
                        None,
                        BootstrapRun {
                            activation: &activation,
                            spec,
                            operator,
                            mode: &mode,
                            bind: gate.is_active(),
                        },
                    )
                    .await;
            }
            Some(existing) => match (&existing.record.mode, recover) {
                (Mode::Initial, false) => Mode::Initial,
                (mode @ Mode::Replace { .. }, true) => mode.clone(),
                _ => return Err(refusal("bootstrap_principal_mismatch")),
            },
        };
        // A receipt fixes whether its run binds; only a new run follows the marker.
        let bind = stored
            .as_ref()
            .map_or_else(|| gate.is_active(), |stored| stored.record.bound);
        self.run_bootstrap(
            &path,
            stored,
            BootstrapRun {
                activation: &activation,
                spec,
                operator,
                mode: &mode,
                bind,
            },
        )
        .await
    }

    fn ensure_replacement_allowed(
        &self,
        identity: &Identity,
        state: &MetastoreState,
        binding: &IdentityBinding,
        previous: &str,
        post_marker: bool,
    ) -> Result<()> {
        match identity.recorded_lifecycle(state, previous) {
            Some(LifecycleState::Disabled | LifecycleState::Deleted) => return Ok(()),
            Some(LifecycleState::Active) if identity.active(state, previous) => {}
            _ => return Err(refusal("bootstrap_recorded_principal_status_unproven")),
        }
        if !self.has_effective_manage(identity, state, previous) {
            return Ok(());
        }
        // An absent binding is normal before cutover and does not prove loss even
        // after the marker, which can precede the binding step.
        if !post_marker {
            return Err(refusal("bootstrap_recorded_principal_still_eligible"));
        }
        match state.principal_bindings.get(previous) {
            Some(recorded) if recorded == binding => {
                Err(refusal("bootstrap_recorded_principal_still_eligible"))
            }
            Some(recorded)
                if valid_label(&recorded.issuer) && valid_label(&recorded.principal_claim) =>
            {
                Ok(())
            }
            _ => Err(refusal("bootstrap_recorded_principal_binding_unproven")),
        }
    }

    fn has_effective_manage(&self, identity: &Identity, state: &MetastoreState, id: &str) -> bool {
        if self.has_admin_grant(state, id, Privilege::Manage)
            || state
                .catalog_objects
                .get(self.metastore_id())
                .is_some_and(|root| {
                    root.lifecycle_state == LifecycleState::Active
                        && root.object_type.eq_ignore_ascii_case("metastore")
                        && root.owner == id
                })
        {
            return true;
        }
        let Identity::Tenant { current, .. } = identity else {
            return false;
        };
        let active_group = |id: &str| {
            current
                .principals
                .get(id)
                .is_some_and(|record| record.active && record.kind == PrincipalKind::Group)
        };
        let memberships = current
            .principals
            .values()
            .filter(|record| record.active)
            .flat_map(|record| {
                record
                    .group_ids
                    .iter()
                    .filter(|group| active_group(group))
                    .map(|group| GroupMembership::new(&record.principal_id, group))
            })
            .collect();
        let snapshot = IdentitySnapshot::new("bootstrap-recovery", memberships);
        current
            .principals
            .keys()
            .filter(|group| active_group(group))
            .any(|group| {
                self.has_admin_grant(state, group, Privilege::Manage)
                    && snapshot
                        .effective_members(group)
                        .iter()
                        .any(|member| member == id)
            })
    }

    async fn bootstrap_tip(&self) -> Result<(String, Option<Stored<Receipt>>)> {
        let mut path = BOOTSTRAP_RECEIPT_PATH.to_string();
        let mut stored = self.read_record::<Receipt>(&path).await?;
        let mut visited = BTreeSet::new();
        while let Some(current) = &stored {
            if !visited.insert(current.record.id.clone()) {
                return Err(refusal("bootstrap_receipt_chain_invalid"));
            }
            let next = successor_path(&current.record.id)?;
            let Some(successor) = self.read_record::<Receipt>(&next).await? else {
                break;
            };
            if current.record.phase != Phase::Committed
                || !matches!(&successor.record.mode, Mode::Replace { previous, principal, .. }
                    if previous == &current.record.id && principal == &current.record.spec.principal)
            {
                return Err(refusal("bootstrap_receipt_chain_invalid"));
            }
            path = next;
            stored = Some(successor);
        }
        Ok((path, stored))
    }

    async fn run_bootstrap(
        &self,
        path: &str,
        stored: Option<Stored<Receipt>>,
        run: BootstrapRun<'_>,
    ) -> Result<BootstrapReport> {
        let BootstrapRun {
            activation,
            spec,
            operator,
            mode,
            bind,
        } = run;
        if stored
            .as_ref()
            .is_none_or(|stored| stored.record.phase != Phase::Committed)
        {
            self.require_bootstrap_format(&run).await?;
        }
        self.require_replacement_evidence(&run).await?;
        let mut stored = if let Some(stored) = stored {
            self.check_receipt(&stored.record, activation, mode, spec, operator)?;
            if stored.record.bound != bind {
                return Err(refusal("bootstrap_receipt_binding_mismatch"));
            }
            stored
        } else {
            let identity = self.bootstrap_identity(spec).await?;
            let (before, next) = self.bootstrap_view(false).await?;
            require_fresh_ledger(&run, next)?;
            identity.admit(&before, spec)?;
            let id = match mode {
                Mode::Orphan { recovery } => recovery.clone(),
                _ => Ulid::new().to_string(),
            };
            let attempt = self
                .start_audit(
                    &id,
                    operator,
                    mode.audit_reason(),
                    "bootstrap",
                    before.ledger_watermark.as_deref(),
                )
                .await?;
            let (state, next) = self.bootstrap_view(true).await?;
            require_fresh_ledger(&run, next)?;
            identity.admit(&state, spec)?;
            let batch = self.plan_bootstrap(&state, next, &identity, &run)?;
            let receipt = Receipt {
                version: 1,
                scope: BoundScope::from_authority_scope(self.storage.scope())?,
                activation_id: activation.activation_id.clone(),
                deployment_id: activation.deployment_id.clone(),
                id,
                mode: mode.clone(),
                spec: spec.clone(),
                operator: operator.into(),
                attempt: attempt.id().into(),
                phase: Phase::Prepared,
                bound: bind,
                batch,
            };
            self.create_record(path, &receipt).await?
        };

        self.check_receipt(&stored.record, activation, mode, spec, operator)?;
        let attempt = self
            .resume_audit(
                &stored.record.attempt,
                &stored.record.id,
                operator,
                mode.audit_reason(),
                "bootstrap",
            )
            .await?;
        let audited = self.audit_was_completed(&attempt).await?;
        if (audited && stored.record.phase == Phase::Prepared)
            || (!audited && stored.record.phase == Phase::Committed)
        {
            return Err(CatalogError::AuditUnavailable);
        }
        if stored.record.phase == Phase::Prepared {
            self.resume_batch(path, &mut stored, &run).await?;
            stored.record.phase = Phase::EventsCommitted;
            self.save_record(path, &mut stored).await?;
        }
        self.finish_bootstrap(path, &mut stored, &run, &attempt, audited)
            .await?;
        stored.record.report()
    }

    async fn finish_bootstrap(
        &self,
        path: &str,
        stored: &mut Stored<Receipt>,
        run: &BootstrapRun<'_>,
        attempt: &DecisionAuditRecord,
        audited: bool,
    ) -> Result<()> {
        if stored.record.phase == Phase::EventsCommitted && !audited {
            self.require_orphan_batch_authority(run, path).await?;
            self.recover_slots().await?;
        } else if self
            .inspect_head()
            .await?
            .slots
            .iter()
            .any(|slot| slot.state == super::MetastoreLedgerSlotState::Unresolved)
        {
            return Err(super::slots::ledger_reservation_unresolved());
        }
        self.verify_bootstrap(&stored.record, run.bind).await?;
        if stored.record.phase == Phase::EventsCommitted {
            if audited {
                load_published_storage_governance(&self.storage).await?;
            } else {
                self.publish_bootstrap_projection().await?;
                self.complete_audit(attempt).await?;
            }
            stored.record.phase = Phase::Committed;
            self.save_record(path, stored).await?;
        }
        Ok(())
    }

    fn check_receipt(
        &self,
        receipt: &Receipt,
        activation: &LedgerProtocolActivationV1,
        mode: &Mode,
        spec: &BootstrapSpec,
        operator: &str,
    ) -> Result<()> {
        if receipt.spec.principal != spec.principal {
            return Err(refusal("bootstrap_principal_mismatch"));
        }
        if receipt.version != 1
            || !receipt.scope.is(self.storage.scope())
            || receipt.activation_id != activation.activation_id
            || receipt.deployment_id != activation.deployment_id
            || &receipt.spec != spec
            || &receipt.mode != mode
            || receipt.operator != operator
        {
            return Err(refusal("bootstrap_receipt_mismatch"));
        }
        Ok(())
    }

    async fn bootstrap_identity(&self, spec: &BootstrapSpec) -> Result<Identity> {
        match (self.storage.scope().root(), &spec.identity_cut) {
            (AuthorityRoot::Workspace { .. }, None) => Ok(Identity::Pilot),
            (AuthorityRoot::Metastore { .. }, Some(cut)) => {
                let storage =
                    IdentityStorage::new(self.storage.backend().clone(), self.storage.tenant_id())?;
                let reader = PrincipalIdentityStore::new(storage)?;
                let token = reader
                    .current_token()
                    .await
                    .map_err(|_| refusal("identity_authority_required"))?;
                if token.logical_sequence() == 0 {
                    return Err(refusal("identity_authority_required"));
                }
                let named_token = reader
                    .named_token(&token, &cut.manifest_id, cut.sequence)
                    .await?
                    .ok_or_else(|| refusal("bootstrap_identity_cut_not_found"))?;
                let current = reader.replay_at(token.clone()).await?;
                let named = if named_token == token {
                    current.clone()
                } else {
                    reader.replay_at(named_token).await?
                };
                Ok(Identity::Tenant {
                    named,
                    current,
                    cut: cut.clone(),
                })
            }
            _ => Err(refusal("identity_authority_required")),
        }
    }

    // Replay the selected prefix by exact reservation, not by a LIST that can omit a lifecycle change.
    async fn bootstrap_view(&self, settle: bool) -> Result<(MetastoreState, u64)> {
        let head = if settle {
            self.recover_slots().await?
        } else {
            self.read_latest_watermark_marker()
                .await?
                .map(|marker| marker.watermark)
        };
        let mut state = MetastoreState::empty();
        let sequence = head.as_ref().map_or(0, |head| head.sequence);
        for slot in 1..=sequence {
            let Some(id) = self.read_reservation(slot).await? else {
                return Err(refusal("bootstrap_ledger_reservation_missing"));
            };
            let bytes = self.storage.get_raw(&event_path(&id)).await?;
            let event: MetastoreEvent = decode(&bytes)?;
            self.validate_event_scope(&event)?;
            if event.sequence != slot
                || event.event_id != id
                || !matches!(self.read_intent(slot).await?, Ok(intent) if intent.as_ref().is_none_or(|i| i.event_json.as_bytes() == bytes.as_ref()))
            {
                return Err(refusal("bootstrap_ledger_prefix_mismatch"));
            }
            state.apply_event(&event);
        }
        if state.ledger_watermark.as_deref() != head.as_ref().map(|head| head.event_id.as_str()) {
            return Err(refusal("bootstrap_watermark_mismatch"));
        }
        Ok((
            state,
            sequence
                .checked_add(1)
                .ok_or_else(|| refusal("ledger_sequence_exhausted"))?,
        ))
    }

    fn metastore_id(&self) -> &str {
        self.storage
            .scope()
            .metastore_id()
            .unwrap_or_else(|| self.storage.workspace_id())
    }

    fn has_admin_grant(&self, state: &MetastoreState, id: &str, privilege: Privilege) -> bool {
        state.grants.values().any(|grant| {
            grant.lifecycle_state == LifecycleState::Active
                && grant.principal_id == id
                && grant.object_id == self.metastore_id()
                && grant.object_type.eq_ignore_ascii_case("metastore")
                && grant.privilege.parse::<Privilege>().ok() == Some(privilege)
        })
    }

    fn plan_bootstrap(
        &self,
        state: &MetastoreState,
        next: u64,
        identity: &Identity,
        run: &BootstrapRun<'_>,
    ) -> Result<Batch> {
        let now = Utc::now().timestamp_millis();
        let mut mutations = Vec::new();
        let spec = run.spec;
        for id in spec.principals() {
            if matches!(identity, Identity::Pilot) && !state.principals.contains_key(id) {
                mutations.push(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                    principal_id: id.into(),
                    name: id.into(),
                    principal_kind: PrincipalKind::User,
                    owner: run.operator.into(),
                    lifecycle_state: LifecycleState::Active,
                    updated_at_ms: now,
                    properties: BTreeMap::new(),
                }));
            }
        }
        for id in spec.admins() {
            if run.bind {
                let binding = spec
                    .binding
                    .as_ref()
                    .ok_or_else(|| refusal("missing identity configuration"))?;
                // A bound principal may be another person under a new issuer or
                // claim, so no bootstrap or recovery moves an existing binding.
                if state
                    .principal_bindings
                    .get(id)
                    .is_some_and(|existing| existing != binding)
                {
                    return Err(refusal("bootstrap_principal_already_bound"));
                }
                mutations.push(MetastoreMutation::PrincipalIdentityBound {
                    principal_id: id.into(),
                    binding: binding.clone(),
                });
            }
            for privilege in ADMIN_PRIVILEGES {
                mutations.push(self.bootstrap_grant(
                    identity,
                    run,
                    id,
                    self.metastore_id(),
                    "METASTORE",
                    privilege.as_str(),
                    now,
                )?);
            }
        }
        for starter in &spec.starter_grants {
            mutations.push(self.bootstrap_grant(
                identity,
                run,
                &starter.principal,
                &starter.object_id,
                starter.target_type()?,
                &starter.privilege,
                now,
            )?);
        }
        self.plan_batch(next, mutations)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "grant construction binds the freshly checked identity cut and exact securable"
    )]
    fn bootstrap_grant(
        &self,
        identity: &Identity,
        run: &BootstrapRun<'_>,
        id: &str,
        object_id: &str,
        object_type: &str,
        privilege: &str,
        now: i64,
    ) -> Result<MetastoreMutation> {
        let grant_id = format!(
            "bootstrap-{}",
            deterministic_hash(&(object_type, object_id, id, privilege))?
        );
        Ok(MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id,
            object_id: object_id.into(),
            object_type: object_type.into(),
            principal_id: id.into(),
            privilege: privilege.into(),
            owner: run.operator.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: now,
            properties: BTreeMap::new(),
            identity_cut: identity.evidence(self.storage.tenant_id(), id)?,
        }))
    }

    fn plan_batch(&self, mut next: u64, mutations: Vec<MetastoreMutation>) -> Result<Batch> {
        let scope = ControlPlaneScope::new(
            self.storage.tenant_id(),
            self.storage.workspace_id(),
            self.metastore_id(),
        )?;
        let mut events = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            events.push(event_json(&MetastoreEvent::new_scoped(
                &scope,
                Ulid::new().to_string(),
                next,
                mutation,
            ))?);
            next = next
                .checked_add(1)
                .ok_or_else(|| refusal("ledger_sequence_exhausted"))?;
        }
        Ok(Batch { events, applied: 0 })
    }

    async fn resume_batch<T: Serialize + BatchReceipt>(
        &self,
        path: &str,
        stored: &mut Stored<T>,
        run: &BootstrapRun<'_>,
    ) -> Result<()> {
        self.verify_batch(stored.record.batch(), false).await?;
        let mut replans = 0;
        while let Some(json) = stored
            .record
            .batch()
            .events
            .get(stored.record.batch().applied)
        {
            let event: MetastoreEvent = decode(json.as_bytes())?;
            self.validate_event_scope(&event)?;
            if event_json(&event)? != *json {
                return Err(refusal("bootstrap_event_bytes_mismatch"));
            }
            let identity = self.bootstrap_identity(run.spec).await?;
            self.require_same_activation(run.activation).await?;
            self.require_bootstrap_format(run).await?;
            let evidence = self.require_replacement_evidence(run).await?;
            self.require_orphan_batch_authority(run, path).await?;
            let (state, _) = self.bootstrap_view(false).await?;
            identity.admit(&state, run.spec)?;
            if let (Mode::Replace { principal, .. }, Some(evidence)) = (run.mode, evidence) {
                self.ensure_replacement_allowed(
                    &identity,
                    &state,
                    &evidence.binding,
                    principal,
                    run.bind,
                )?;
            }
            if matches!(run.mode, Mode::Orphan { .. }) {
                let head = self.inspect_head().await?;
                if head.watermark.as_ref().map_or(0, |head| head.sequence) > event.sequence
                    || head.slots.iter().any(|slot| {
                        slot.sequence != event.sequence || slot.event_id != event.event_id
                    })
                {
                    return Err(refusal("orphan_recovery_unexpected_ledger_effect"));
                }
            }
            Self::verify_prefix_state(stored.record.batch(), &state)?;
            let landed = self.exact_event(&event, json).await?;
            if !landed
                && let MetastoreMutation::PrincipalUpserted(record) = &event.mutation
                && (state.principals.contains_key(&record.principal_id)
                    || state.principal_id_by_name(&record.name).is_some())
            {
                return Err(refusal("bootstrap_principal_mismatch"));
            }
            // Recovery can adopt a previously acknowledged intent, but never skip an unresolved slot.
            match self.owned_append(&event).await {
                Ok(()) => stored.record.batch_mut().applied += 1,
                Err(OwnedFailure::Collision { .. })
                    if replans < 8 && !matches!(run.mode, Mode::Orphan { .. }) =>
                {
                    let (_, next) = self.bootstrap_view(true).await?;
                    if next <= event.sequence
                        || self.exact_event(&event, json).await?
                        || self.read_reservation(event.sequence).await?.as_deref()
                            == Some(&event.event_id)
                    {
                        return Err(refusal("bootstrap_collision_not_replannable"));
                    }
                    replans += 1;
                    let batch = stored.record.batch_mut();
                    for (offset, json) in batch.events.iter_mut().skip(batch.applied).enumerate() {
                        let mut event: MetastoreEvent = decode(json.as_bytes())?;
                        event.sequence = next
                            .checked_add(offset as u64)
                            .ok_or_else(|| refusal("ledger_sequence_exhausted"))?;
                        *json = event_json(&event)?;
                    }
                }
                Err(error) => return Err(error.into_error()),
            }
            self.save_record(path, stored).await?;
        }
        self.verify_batch(stored.record.batch(), true).await
    }

    fn verify_prefix_state(batch: &Batch, state: &MetastoreState) -> Result<()> {
        for json in batch.events.iter().take(batch.applied) {
            let event: MetastoreEvent = decode(json.as_bytes())?;
            let current = match event.mutation {
                MetastoreMutation::GrantUpserted(grant) => {
                    state.grants.get(&grant.grant_id) == Some(&grant)
                }
                MetastoreMutation::PrincipalIdentityBound {
                    principal_id,
                    binding,
                } => state.principal_bindings.get(&principal_id) == Some(&binding),
                _ => true,
            };
            if !current {
                return Err(refusal("bootstrap_committed_prefix_no_longer_eligible"));
            }
        }
        Ok(())
    }

    async fn exact_event(&self, event: &MetastoreEvent, json: &str) -> Result<bool> {
        let Some(bytes) = self.read_event_object(&event_path(&event.event_id)).await? else {
            return Ok(false);
        };
        if bytes.as_ref() != json.as_bytes()
            || self.read_reservation(event.sequence).await?.as_deref()
                != Some(event.event_id.as_str())
            || !matches!(self.read_intent(event.sequence).await?, Ok(Some(intent)) if intent.event_json == json)
        {
            return Err(refusal("bootstrap_event_bytes_mismatch"));
        }
        Ok(true)
    }

    async fn verify_batch(&self, batch: &Batch, complete: bool) -> Result<()> {
        if batch.applied > batch.events.len() || (complete && batch.applied != batch.events.len()) {
            return Err(refusal("bootstrap_batch_checkpoint_invalid"));
        }
        let watermark = self.read_latest_watermark_marker().await?;
        let mut previous = 0;
        for (index, json) in batch.events.iter().enumerate() {
            let event: MetastoreEvent = decode(json.as_bytes())?;
            self.validate_event_scope(&event)?;
            if event.sequence <= previous || event_json(&event)? != *json {
                return Err(refusal("bootstrap_event_bytes_mismatch"));
            }
            if index < batch.applied
                && (!self.exact_event(&event, json).await?
                    || watermark
                        .as_ref()
                        .is_none_or(|mark| mark.watermark.sequence < event.sequence))
            {
                return Err(refusal("bootstrap_committed_prefix_missing"));
            }
            previous = event.sequence;
        }
        Ok(())
    }

    async fn verify_bootstrap(&self, receipt: &Receipt, bind: bool) -> Result<()> {
        self.verify_batch(&receipt.batch, true).await?;
        let (state, _) = self.bootstrap_view(false).await?;
        let identity = self.bootstrap_identity(&receipt.spec).await?;
        if !receipt
            .spec
            .principals()
            .all(|id| identity.active(&state, id))
        {
            return Err(refusal("bootstrap_principal_ineligible"));
        }
        if receipt.phase != Phase::Committed {
            Self::verify_prefix_state(&receipt.batch, &state)?;
        }
        identity.admit(&state, &receipt.spec)?;
        for id in receipt.spec.admins() {
            if !identity.active(&state, id)
                || ADMIN_PRIVILEGES
                    .into_iter()
                    .any(|p| !self.has_admin_grant(&state, id, p))
                || (bind && state.principal_bindings.get(id) != receipt.spec.binding.as_ref())
            {
                return Err(refusal("bootstrap_principal_ineligible"));
            }
        }
        Ok(())
    }

    async fn publish_bootstrap_projection(&self) -> Result<()> {
        publish_storage_governance_projection(&self.storage).await?;
        load_published_storage_governance(&self.storage).await?;
        Ok(())
    }

    async fn require_bootstrap_format(&self, run: &BootstrapRun<'_>) -> Result<()> {
        let gate = load_format_gate(&self.storage, FormatAccess::Write).await?;
        if !matches!(run.mode, Mode::Orphan { .. }) && gate.is_active() != run.bind {
            return Err(refusal("bootstrap_receipt_format_changed"));
        }
        Ok(())
    }

    async fn require_replacement_evidence(
        &self,
        run: &BootstrapRun<'_>,
    ) -> Result<Option<BootstrapScopeEvidence>> {
        let Mode::Replace { evidence_id, .. } = run.mode else {
            return Ok(None);
        };
        let evidence = self
            .require_bootstrap_scope_evidence(run.activation, run.spec)
            .await?;
        if evidence.privileged_apis_closed || &evidence.evidence_id != evidence_id {
            return Err(refusal("bootstrap_scope_evidence_mismatch"));
        }
        Ok(Some(evidence))
    }

    async fn require_same_activation(&self, expected: &LedgerProtocolActivationV1) -> Result<()> {
        if require_ledger_protocol(&self.storage).await? != *expected {
            return Err(refusal("bootstrap_activation_changed"));
        }
        load_format_gate(&self.storage, FormatAccess::Write).await?;
        Ok(())
    }

    fn audit_sink(&self) -> DurableAuditSink {
        DurableAuditSink::new(self.storage.backend().clone())
    }

    async fn start_audit(
        &self,
        id: &str,
        operator: &str,
        reason: &str,
        operation: &str,
        watermark: Option<&str>,
    ) -> Result<DecisionAuditRecord> {
        let attempt = DecisionAuditRecord::new(
            DecisionAuditKind::Attempt,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(self.storage.scope()),
                request_id: id.into(),
                principal: operator.into(),
                securable: "metastore".into(),
                privilege: "MANAGE".into(),
                reason: reason.into(),
                allow_via: None,
                watermark: watermark.unwrap_or("empty").into(),
                identity_cut: None,
                operation: operation.into(),
            },
        );
        if attempt.fields().principal != operator {
            return Err(refusal("invalid bootstrap operator audit label"));
        }
        if self
            .audit_sink()
            .submit(DecisionAuditClass::A, &attempt)
            .await?
            != DecisionAuditSubmission::Accepted
        {
            return Err(CatalogError::AuditUnavailable);
        }
        Ok(attempt)
    }

    async fn resume_audit(
        &self,
        attempt: &str,
        id: &str,
        operator: &str,
        reason: &str,
        operation: &str,
    ) -> Result<DecisionAuditRecord> {
        let attempt = self
            .audit_sink()
            .load_attempt(&DecisionAuditScope::new(self.storage.scope()), attempt)
            .await
            .map_err(|_| CatalogError::AuditUnavailable)?;
        let fields = attempt.fields();
        if fields.request_id != id
            || fields.principal != operator
            || fields.reason != reason
            || fields.operation != operation
        {
            return Err(CatalogError::AuditUnavailable);
        }
        Ok(attempt)
    }

    async fn audit_was_completed(&self, attempt: &DecisionAuditRecord) -> Result<bool> {
        match self.audit_sink().attempt_outcome(attempt).await {
            Ok(None) => Ok(false),
            Ok(Some(DecisionAuditOutcome::Committed)) => Ok(true),
            _ => Err(CatalogError::AuditUnavailable),
        }
    }

    async fn complete_audit(&self, attempt: &DecisionAuditRecord) -> Result<()> {
        self.audit_sink()
            .record_outcome(attempt, DecisionAuditOutcome::Committed)
            .await
            .map_err(|_| CatalogError::AuditUnavailable)?;
        Ok(())
    }

    async fn read_record<T: DeserializeOwned>(&self, path: &str) -> Result<Option<Stored<T>>> {
        let Some(before) = self.storage.head_raw(path).await? else {
            return Ok(None);
        };
        let bytes = self.storage.get_raw(path).await?;
        if self
            .storage
            .head_raw(path)
            .await?
            .is_none_or(|after| after.version != before.version)
        {
            return Err(refusal("bootstrap_receipt_changed_retry"));
        }
        Ok(Some(Stored {
            record: decode(&bytes)?,
            version: before.version,
        }))
    }

    async fn create_record<T: Serialize + DeserializeOwned + Sync>(
        &self,
        path: &str,
        record: &T,
    ) -> Result<Stored<T>> {
        let bytes = encode(record)?;
        match self.put_exact(path, &bytes).await? {
            ExactPut::Created => {}
            ExactPut::Occupied(existing) if existing == bytes => {}
            ExactPut::Occupied(_) => return Err(refusal("bootstrap_receipt_exists_retry")),
        }
        self.read_record(path)
            .await?
            .ok_or_else(|| refusal("bootstrap_receipt_missing"))
    }

    async fn save_record<T: Serialize>(&self, path: &str, stored: &mut Stored<T>) -> Result<()> {
        let bytes = encode(&stored.record)?;
        let precondition = WritePrecondition::MatchesVersion(stored.version.clone());
        match self.storage.put_raw(path, bytes, precondition).await? {
            WriteResult::Success { version } => {
                stored.version = version;
                Ok(())
            }
            WriteResult::PreconditionFailed { .. } => {
                Err(refusal("bootstrap_receipt_changed_retry"))
            }
        }
    }
}

#[derive(Clone, Copy)]
struct BootstrapRun<'a> {
    activation: &'a LedgerProtocolActivationV1,
    spec: &'a BootstrapSpec,
    operator: &'a str,
    mode: &'a Mode,
    bind: bool,
}

/// A first bootstrap that binds identities must start the ledger. Otherwise it
/// could bind a principal that another writer created.
fn require_fresh_ledger(run: &BootstrapRun<'_>, next_sequence: u64) -> Result<()> {
    if run.bind && matches!(run.mode, Mode::Initial) && next_sequence != 1 {
        return Err(refusal("bound_bootstrap_requires_empty_ledger"));
    }
    Ok(())
}

trait BatchReceipt {
    fn batch(&self) -> &Batch;
    fn batch_mut(&mut self) -> &mut Batch;
}

impl BatchReceipt for Receipt {
    fn batch(&self) -> &Batch {
        &self.batch
    }
    fn batch_mut(&mut self) -> &mut Batch {
        &mut self.batch
    }
}

fn successor_path(id: &str) -> Result<String> {
    id.parse::<Ulid>()
        .map_err(|_| refusal("invalid bootstrap receipt ID"))?;
    Ok(format!("{SUCCESSORS}{id}.json"))
}

fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 256
        && label == label.trim()
        && !label.chars().any(char::is_control)
}

fn refusal(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: message.into(),
    }
}

fn encode(value: &impl Serialize) -> Result<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| CatalogError::Serialization {
            message: error.to_string(),
        })
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|error| CatalogError::Serialization {
        message: error.to_string(),
    })
}

fn event_json(event: &MetastoreEvent) -> Result<String> {
    serde_json::to_string_pretty(event).map_err(|error| CatalogError::Serialization {
        message: error.to_string(),
    })
}
