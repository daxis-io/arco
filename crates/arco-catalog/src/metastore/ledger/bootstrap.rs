//! Offline metastore administration under ADR-045, sections 5.1–5.5.

#[cfg(feature = "experimental-indexed-capture")]
mod indexed;
mod orphan;

use std::collections::{BTreeMap, BTreeSet};

use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission, DurableAuditSink,
};
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{AuthorityRoot, BoundScope, ControlPlaneScope, Error, IdentityStorage};
use bytes::Bytes;
use chrono::Utc;
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use ulid::Ulid;

use crate::authz::decision::IdentityBinding;
use crate::authz::formats::{FormatAccess, load_format_gate};
use crate::authz::privileges::Privilege;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{
    GrantIdentityCut, GrantRecord, LifecycleState, MetastoreEvent, MetastoreEventScope,
    MetastoreMutation, PrincipalKind, PrincipalRecord, deterministic_hash,
};
use crate::metastore::publish::{load_published_storage_governance, publish_governance_of};
use crate::metastore::replay::MetastoreState;
use crate::state_store::principal_authority::{IdentityState, PrincipalIdentityStore};

use super::permission_state::MAX_CHECKPOINT_BYTES;
use super::protocol::{LedgerLegacyBoundary, LedgerProtocolActivationV1, require_ledger_protocol};
use super::slots::{ExactPut, OwnedFailure};
use super::{EVENT_READ_CONCURRENCY, MetastoreLedger, MetastoreLedgerWatermark, event_path};

pub use orphan::{
    BOOTSTRAP_SCOPE_EVIDENCE_PATH, BootstrapScopeEvidence, ORPHAN_RECOVERY_RECEIPT_PATH,
    OrphanRecovery, OrphanRecoveryReport,
};

/// The scope's only bootstrap receipt.
pub const BOOTSTRAP_RECEIPT_PATH: &str = "admin/metastore-bootstrap/initial.json";
const MAX_BOOTSTRAP_EVENTS: usize = 64;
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
    /// Administrator ID.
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
    Orphan { recovery: String },
}

impl Mode {
    fn audit_reason(&self) -> &'static str {
        match self {
            Self::Initial => "offline_bootstrap",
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
    // Legacy bytes are unchanged. A v2 bootstrap can never be replayed as
    // v1 even when an older decoder omits support for this field.
    #[cfg(feature = "experimental-indexed-capture")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    indexed_identity: Option<indexed::Registration>,
}

impl Receipt {
    fn valid_version(&self) -> bool {
        #[cfg(feature = "experimental-indexed-capture")]
        if self.indexed_identity.is_some() {
            return self.version == 2
                && self.mode == Mode::Initial
                && self.bound
                && self.spec.identity_cut.is_none();
        }
        self.version == 1
    }

    /// Refuses a receipt that names no identity configuration. Older commands
    /// could write one. It proves nothing about who the administrator is.
    fn require_identity(&self) -> Result<()> {
        if self.spec.binding.is_none() {
            return Err(refusal(
                "bootstrap_receipt_without_identity: create a new root and bootstrap it",
            ));
        }
        Ok(())
    }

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

/// Inspect the authority even in binaries built without indexed support.
#[derive(Deserialize)]
struct BootstrapProgress {
    version: u32,
    phase: Phase,
    #[serde(default)]
    indexed_identity: Option<serde::de::IgnoredAny>,
}

impl BootstrapProgress {
    fn require_legacy(&self) -> Result<()> {
        if self.version != 1 || self.indexed_identity.is_some() {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        Ok(())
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
    /// Runs or resumes one audited offline bootstrap.
    ///
    /// The first receipt fixes the principals and their identity. `recover`
    /// only resumes that receipt with the same inputs: it never starts a run,
    /// and nothing here replaces an administrator.
    ///
    /// Every run names the identity configuration its administrators authenticate with. In a
    /// scope that already has its format marker, the first bootstrap needs an empty ledger and
    /// binds each administrator in the same batch as its grants. In a scope without a marker the
    /// identity is recorded in the receipt only: the ADR-045 cutover binds it later, and until
    /// then enforcing authorization refuses the administrator.
    ///
    /// # Errors
    /// Refuses an indexed metastore unless the caller publishes the entries, in every phase.
    /// Refuses a missing identity configuration, inactive protocols, changed receipts, inactive
    /// principals, any other principal or identity than the receipt's, another writer's event in a
    /// binding run, unresolved slots, and unacknowledged audit or storage effects.
    pub async fn bootstrap_metastore(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        recover: bool,
    ) -> Result<BootstrapReport> {
        self.bootstrap_legacy(
            spec,
            operator,
            recover,
            #[cfg(feature = "experimental-indexed-capture")]
            None,
        )
        .await
    }

    async fn bootstrap_legacy(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        recover: bool,
        #[cfg(feature = "experimental-indexed-capture")] pairing: Option<indexed::Pairing<'_>>,
    ) -> Result<BootstrapReport> {
        let (activation, stored, bind) = self.begin_bootstrap(spec, operator, recover).await?;
        #[cfg(feature = "experimental-indexed-capture")]
        if self.published_by_caller && stored.is_none() {
            self.require_unregistered(pairing).await?;
        }
        self.run_bootstrap(
            BOOTSTRAP_RECEIPT_PATH,
            stored,
            BootstrapRun {
                activation: &activation,
                spec,
                operator,
                mode: &Mode::Initial,
                bind,
                #[cfg(feature = "experimental-indexed-capture")]
                indexed: None,
            },
        )
        .await
    }

    async fn begin_bootstrap(
        &self,
        spec: &BootstrapSpec,
        operator: &str,
        recover: bool,
    ) -> Result<(LedgerProtocolActivationV1, Option<Stored<Receipt>>, bool)> {
        self.require_publication().await?;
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
        let stored = self.read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH).await?;
        if recover && stored.is_none() {
            return Err(refusal("bootstrap_recovery_requires_a_receipt"));
        }
        // A receipt fixes whether its run binds; only a new run follows the marker.
        let bind = stored
            .as_ref()
            .map_or_else(|| gate.is_active(), |stored| stored.record.bound);
        Ok((activation, stored, bind))
    }

    /// Replays the ledger up to `head` for enforcing authorization.
    ///
    /// Grants of an unfinished bootstrap must give no access, so this first
    /// needs the committed receipt. It then proves the whole prefix: each slot
    /// must hold the exact event its reservation and intent name, for exactly
    /// this tenant, workspace and metastore. A missing or changed event, such
    /// as a revoke, refuses instead of being skipped. Only slots inside the
    /// legacy boundary that the protocol activation recorded may lack an intent.
    ///
    /// # Errors
    /// Refuses an inactive ledger protocol, a missing, unfinished or
    /// identity-free bootstrap receipt, and a prefix that cannot be proven.
    /// Only a failed storage request returns [`CatalogError::Storage`].
    pub async fn enforcing_state(&self, head: &MetastoreLedgerWatermark) -> Result<MetastoreState> {
        let (activation, registration) = self.enforcing_bootstrap(head, usize::MAX).await?;
        if registration.is_some() && self.expected_tenant_identity.is_none() {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        let scope = MetastoreEventScope::from_control_plane_scope(&self.exact_scope()?);
        let exact = ExactPrefix {
            scope: &scope,
            boundary: activation.legacy_boundary.as_ref(),
        };
        self.verified_prefix(Some(head), Some(exact)).await
    }

    async fn enforcing_bootstrap(
        &self,
        head: &MetastoreLedgerWatermark,
        max_events: usize,
    ) -> Result<(LedgerProtocolActivationV1, Option<uuid::Uuid>)> {
        let activation = require_ledger_protocol(&self.storage).await?;
        let receipt = self
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await?
            .ok_or_else(|| refusal("bootstrap_required"))?
            .record;
        if !receipt.valid_version() || !receipt.scope.is(self.storage.scope()) {
            return Err(refusal("bootstrap_receipt_mismatch"));
        }
        #[cfg(feature = "experimental-indexed-capture")]
        let (setup, operation) = receipt
            .indexed_identity
            .as_ref()
            .map_or((None, None), |bound| {
                (Some(bound.setup_key), Some(bound.metastore_operation))
            });
        #[cfg(not(feature = "experimental-indexed-capture"))]
        let (setup, operation) = (None, None);
        if ((!self.published_by_caller || self.expected_tenant_identity.is_some())
            && setup != self.expected_tenant_identity)
            || (setup.is_some()
                && (receipt.activation_id != activation.activation_id
                    || receipt.deployment_id != activation.deployment_id))
        {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        if receipt.batch.events.len() > max_events {
            return Err(refusal("bootstrap_batch_exceeds_indexed_limit"));
        }
        receipt.require_identity()?;
        if receipt.phase != Phase::Committed || self.orphan_recovery_pending().await? {
            return Err(refusal("bootstrap_not_committed"));
        }
        self.verify_batch_at(&receipt.batch, true, head.sequence)
            .await?;
        if activation
            .legacy_boundary
            .as_ref()
            .is_some_and(|boundary| boundary.sequence() > head.sequence)
        {
            return Err(refusal("ledger_watermark_mismatch"));
        }
        Ok((activation, operation))
    }

    /// Fold exact slots in order with bounded read-ahead. The first slot of
    /// a checkpointed interval is re-proven but already reflected in the state.
    /// Only administrative publication can request a long interval.
    pub(super) async fn fold_permissions(
        &self,
        base: Option<(&MetastoreLedgerWatermark, MetastoreState)>,
        head: &MetastoreLedgerWatermark,
        previous: Option<&MetastoreLedgerWatermark>,
        allocation: uuid::Uuid,
        certifying: bool,
    ) -> Result<MetastoreState> {
        use super::permission_state::{check_size, compact};

        let (anchor, mut state) = match base {
            Some((position, state)) => (Some(position), state),
            None => (None, MetastoreState::empty()),
        };
        let first = anchor.map_or(1, |position| position.sequence);
        if first > head.sequence
            || previous.is_some_and(|p| !(first..=head.sequence).contains(&p.sequence))
        {
            return Err(refusal("ledger_position_moved_back"));
        }
        let (activation, registered) = self
            .enforcing_bootstrap(anchor.unwrap_or(head), MAX_BOOTSTRAP_EVENTS)
            .await?;
        if registered.is_some_and(|id| id != allocation) {
            return Err(refusal("bootstrap_registration_mismatch"));
        }
        // A handle that can publish permissions is not necessarily an
        // identity-aware reader. Only administrative certification may
        // fold the bound ledger without a serving setup key.
        if registered.is_some() && !certifying && self.expected_tenant_identity.is_none() {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        let scope = MetastoreEventScope::from_control_plane_scope(&self.exact_scope()?);
        let exact = ExactPrefix {
            scope: &scope,
            boundary: activation.legacy_boundary.as_ref(),
        };
        let mut events = stream::iter(first..=head.sequence)
            .map(|slot| self.verified_slot(slot, Some(exact)))
            .buffered(EVENT_READ_CONCURRENCY);
        while let Some(event) = events.try_next().await? {
            if [anchor, previous, Some(head)]
                .into_iter()
                .flatten()
                .any(|p| p.sequence == event.sequence && p.event_id != event.event_id)
            {
                return Err(refusal("ledger_position_mismatch"));
            }
            if anchor.is_none() || event.sequence != first {
                state.apply_event(&event);
                // Bound transient history (including event_scopes) even during
                // the initial administrative backfill.
                if (event.sequence - first + 1).is_multiple_of(64) {
                    compact(&mut state);
                    super::permission_state::check_backfill_size(&state)?;
                }
            }
        }
        compact(&mut state);
        check_size(&state)?;
        Ok(state)
    }

    /// Proves the prefix up to `head` from an earlier prefix that was proven,
    /// and returns the entries after it.
    ///
    /// The slots from `known` on get every check of [`Self::enforcing_state`], so
    /// this also proves that the entry of `known` is still there, if `head` is the
    /// same position. The receipt was committed for `known`, which is final, and
    /// all these slots are newer than the protocol, because the bootstrap is.
    ///
    /// # Errors
    /// Refuses a `head` before `known` or with another entry in its place, and
    /// entries that cannot be proven. Only a failed storage request returns
    /// [`CatalogError::Storage`].
    pub async fn enforcing_successor(
        &self,
        known: &MetastoreLedgerWatermark,
        head: &MetastoreLedgerWatermark,
    ) -> Result<Vec<MetastoreEvent>> {
        if head.sequence < known.sequence {
            return Err(refusal("ledger_position_moved_back"));
        }
        let scope = MetastoreEventScope::from_control_plane_scope(&self.exact_scope()?);
        let exact = ExactPrefix {
            scope: &scope,
            boundary: None,
        };
        let mut events: Vec<_> = stream::iter(known.sequence..=head.sequence)
            .map(|slot| self.verified_slot(slot, Some(exact)))
            .buffered(EVENT_READ_CONCURRENCY)
            .try_collect()
            .await?;
        let is = |event: Option<&MetastoreEvent>, position: &MetastoreLedgerWatermark| {
            event.is_some_and(|event| event.event_id == position.event_id)
        };
        if !is(events.first(), known) {
            return Err(refusal("ledger_position_mismatch"));
        }
        if !is(events.last(), head) {
            return Err(refusal("ledger_watermark_mismatch"));
        }
        events.remove(0);
        Ok(events)
    }

    /// Whether a bootstrap or orphan recovery has started and not finished.
    ///
    /// Its grants land one event at a time, so until then the ledger holds only
    /// part of what the operator approved. The receipt is created before the
    /// first event: without one, no event read earlier came from a bootstrap.
    ///
    /// # Errors
    /// Returns an error when a receipt cannot be read.
    pub async fn bootstrap_unfinished(&self) -> Result<bool> {
        self.check_bootstrap_progress(false).await
    }

    /// Check progress for a legacy permission replay, refusing tenant-bound
    /// receipts even before their first ledger event or after commitment.
    ///
    /// # Errors
    /// Refuses an unreadable receipt or one requiring a pinned identity.
    pub async fn legacy_bootstrap_unfinished(&self) -> Result<bool> {
        self.check_bootstrap_progress(true).await
    }

    async fn check_bootstrap_progress(&self, legacy: bool) -> Result<bool> {
        let Some(receipt) = self
            .read_record::<BootstrapProgress>(BOOTSTRAP_RECEIPT_PATH)
            .await?
        else {
            return Ok(false);
        };
        if legacy {
            receipt.record.require_legacy()?;
        }
        Ok(receipt.record.phase != Phase::Committed || self.orphan_recovery_pending().await?)
    }

    /// Guard a legacy route or cached view that has no tenant identity pin.
    /// A receipt may appear without advancing the permission watermark.
    /// This check only selects the authority. It grants no privileges.
    ///
    /// # Errors
    /// Refuses unreadable, tenant-bound or unknown receipts.
    pub async fn require_legacy_bootstrap(&self) -> Result<()> {
        // Only the contents of one snapshot matter here, not its CAS token.
        match self.storage.get_raw(BOOTSTRAP_RECEIPT_PATH).await {
            Ok(bytes) => decode::<BootstrapProgress>(&bytes)?.require_legacy(),
            Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => Ok(()),
            Err(error) => Err(unreadable_record(BOOTSTRAP_RECEIPT_PATH, error)),
        }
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
            ..
        } = run;
        if stored
            .as_ref()
            .is_none_or(|stored| stored.record.phase != Phase::Committed)
        {
            self.require_bootstrap_format(&run).await?;
        }
        let mut stored = if let Some(stored) = stored {
            stored
        } else {
            let identity = self.bootstrap_identity(spec).await?;
            let (before, next) = self.bootstrap_view(false).await?;
            require_fresh_ledger(&run, next)?;
            identity.admit(&before, spec)?;
            let id = match mode {
                Mode::Orphan { recovery } => recovery.clone(),
                Mode::Initial => Ulid::new().to_string(),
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
            #[cfg(feature = "experimental-indexed-capture")]
            let version = if run.indexed.is_some() { 2 } else { 1 };
            #[cfg(not(feature = "experimental-indexed-capture"))]
            let version = 1;
            let receipt = Receipt {
                version,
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
                #[cfg(feature = "experimental-indexed-capture")]
                indexed_identity: run.indexed.map(|i| i.registration.clone()),
            };
            self.create_record(path, &receipt).await?
        };

        self.check_receipt(&stored.record, activation, mode, spec, operator)?;
        #[cfg(feature = "experimental-indexed-capture")]
        if stored.record.indexed_identity.as_ref() != run.indexed.map(|i| &i.registration) {
            return Err(refusal("bootstrap_tenant_identity_mismatch"));
        }
        if stored.record.bound != bind {
            return Err(refusal("bootstrap_receipt_binding_mismatch"));
        }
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
        self.verify_bootstrap(&stored.record, run).await?;
        if stored.record.phase == Phase::EventsCommitted {
            if audited {
                load_published_storage_governance(&self.storage).await?;
            } else {
                self.publish_bootstrap_projection().await?;
                self.complete_audit(attempt).await?;
            }
        }
        // This fresh pin is after registration and after all projection
        // and audit work. Only the final receipt CAS enables publication.
        #[cfg(feature = "experimental-indexed-capture")]
        if let Some(indexed) = run.indexed {
            indexed.recheck(self.metastore_id(), run.spec).await?;
        }
        if stored.record.phase == Phase::EventsCommitted {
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
        receipt.require_identity()?;
        if receipt.spec.principal != spec.principal {
            return Err(refusal("bootstrap_principal_mismatch"));
        }
        if !receipt.valid_version()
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
        // Slots from before the protocol was activated have no intent.
        let state = self.verified_prefix(head.as_ref(), None).await?;
        let next = head
            .map_or(0, |head| head.sequence)
            .checked_add(1)
            .ok_or_else(|| refusal("ledger_sequence_exhausted"))?;
        Ok((state, next))
    }

    /// Replays slots `1..=head` by exact key. An intent, where there is one,
    /// must have the event's exact bytes. `exact` adds the enforcing checks.
    async fn verified_prefix(
        &self,
        head: Option<&MetastoreLedgerWatermark>,
        exact: Option<ExactPrefix<'_>>,
    ) -> Result<MetastoreState> {
        let mut state = MetastoreState::empty();
        let mut events = stream::iter(1..=head.map_or(0, |head| head.sequence))
            .map(|slot| self.verified_slot(slot, exact))
            .buffered(EVENT_READ_CONCURRENCY);
        while let Some(event) = events.try_next().await? {
            state.apply_event(&event);
        }
        if state.ledger_watermark.as_deref() != head.map(|head| head.event_id.as_str()) {
            return Err(refusal("ledger_watermark_mismatch"));
        }
        Ok(state)
    }

    async fn verified_slot(
        &self,
        slot: u64,
        exact: Option<ExactPrefix<'_>>,
    ) -> Result<MetastoreEvent> {
        let id = self
            .read_reservation(slot)
            .await?
            .ok_or_else(|| refusal("ledger_reservation_missing"))?;
        let bytes = match self
            .evidence_bytes(&event_path(&id), MAX_CHECKPOINT_BYTES)
            .await
        {
            Ok(bytes) => bytes,
            Err(Error::NotFound(_)) => return Err(refusal("ledger_event_missing")),
            Err(error) => return Err(error.into()),
        };
        let event: MetastoreEvent = decode(&bytes)?;
        self.validate_event_scope(&event)?;
        if exact.is_some_and(|exact| event.scope.as_ref() != Some(exact.scope)) {
            return Err(refusal("ledger_event_scope_mismatch"));
        }
        let intent_matches = match self.read_intent(slot).await? {
            Ok(Some(intent)) => intent.event_json.as_bytes() == bytes.as_ref(),
            Ok(None) => exact.is_none_or(|exact| exact.is_legacy(slot, &id)),
            Err(_) => false,
        };
        if event.sequence != slot || event.event_id != id || !intent_matches {
            return Err(refusal("ledger_prefix_mismatch"));
        }
        Ok(event)
    }

    /// The one scope this ledger's own events carry.
    pub(super) fn exact_scope(&self) -> Result<ControlPlaneScope> {
        Ok(ControlPlaneScope::new(
            self.storage.tenant_id(),
            self.storage.workspace_id(),
            self.metastore_id(),
        )?)
    }

    pub(super) fn metastore_id(&self) -> &str {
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
                #[cfg(feature = "experimental-indexed-capture")]
                let principal_kind = run
                    .indexed
                    .map(|i| i.kind(id))
                    .transpose()?
                    .unwrap_or(PrincipalKind::User);
                #[cfg(not(feature = "experimental-indexed-capture"))]
                let principal_kind = PrincipalKind::User;
                mutations.push(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                    principal_id: id.into(),
                    name: id.into(),
                    principal_kind,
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
        let scope = self.exact_scope()?;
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
            // On a retry this comes before the checks on ledger state, which
            // the other writer may have changed.
            if run.bind
                && self
                    .read_reservation(event.sequence)
                    .await?
                    .is_some_and(|owner| owner != event.event_id)
            {
                return Err(interrupted());
            }
            let identity = self.bootstrap_identity(run.spec).await?;
            self.require_same_activation(run.activation).await?;
            self.require_bootstrap_format(run).await?;
            self.require_orphan_batch_authority(run, path).await?;
            let (state, _) = self.bootstrap_view(false).await?;
            identity.admit(&state, run.spec)?;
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
                // A binding run starts the ledger, so each event must directly
                // follow the previous one. Another writer's event may have
                // changed who the administrator is: stop, never step over it.
                Err(OwnedFailure::Collision { .. }) if run.bind => {
                    return Err(interrupted());
                }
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
        let path = event_path(&event.event_id);
        let bytes = if self.bounded_evidence {
            match self.evidence_bytes(&path, MAX_CHECKPOINT_BYTES).await {
                Ok(bytes) => bytes,
                Err(Error::NotFound(_)) => return Ok(false),
                Err(error) => return Err(error.into()),
            }
        } else if let Some(bytes) = self.read_event_object(&path).await? {
            bytes
        } else {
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

    /// Verifies a batch against the live watermark, for a running bootstrap.
    async fn verify_batch(&self, batch: &Batch, complete: bool) -> Result<()> {
        let latest = self.read_latest_watermark_marker().await?;
        let settled = latest.map_or(0, |marker| marker.watermark.sequence);
        self.verify_batch_at(batch, complete, settled).await
    }

    /// Verifies that the prefix up to slot `settled` has the applied events.
    async fn verify_batch_at(&self, batch: &Batch, complete: bool, settled: u64) -> Result<()> {
        if batch.applied > batch.events.len() || (complete && batch.applied != batch.events.len()) {
            return Err(refusal("bootstrap_batch_checkpoint_invalid"));
        }
        let mut previous = 0;
        for (index, json) in batch.events.iter().enumerate() {
            let event: MetastoreEvent = decode(json.as_bytes())?;
            self.validate_event_scope(&event)?;
            if event.sequence <= previous || event_json(&event)? != *json {
                return Err(refusal("bootstrap_event_bytes_mismatch"));
            }
            if index < batch.applied
                && (settled < event.sequence || !self.exact_event(&event, json).await?)
            {
                return Err(refusal("bootstrap_committed_prefix_missing"));
            }
            previous = event.sequence;
        }
        Ok(())
    }

    async fn verify_bootstrap(&self, receipt: &Receipt, run: &BootstrapRun<'_>) -> Result<()> {
        let bind = run.bind;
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
        #[cfg(feature = "experimental-indexed-capture")]
        if let Some(indexed) = run.indexed {
            indexed.check_kinds(&state)?;
        }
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
        publish_governance_of(self).await?;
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

    pub(super) async fn start_audit(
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
        self.finish_audit(attempt, DecisionAuditOutcome::Committed)
            .await
    }

    pub(super) async fn finish_audit(
        &self,
        attempt: &DecisionAuditRecord,
        outcome: DecisionAuditOutcome,
    ) -> Result<()> {
        self.audit_sink()
            .record_outcome(attempt, outcome)
            .await
            .map_err(|_| CatalogError::AuditUnavailable)?;
        Ok(())
    }

    async fn read_record<T: DeserializeOwned>(&self, path: &str) -> Result<Option<Stored<T>>> {
        if self.bounded_evidence {
            // The version and body are from the same snapshot, so neither a
            // separate size probe nor a post-read version probe is needed.
            return match self
                .storage
                .get_bounded_with_meta(path, MAX_CHECKPOINT_BYTES)
                .await
            {
                Ok((bytes, meta))
                    if bytes.len() <= MAX_CHECKPOINT_BYTES && bytes.len() as u64 == meta.size =>
                {
                    Ok(Some(Stored {
                        record: decode(&bytes)?,
                        version: meta.version,
                    }))
                }
                Ok(_) => Err(refusal("bootstrap_receipt_size_mismatch")),
                Err(Error::NotFound(_)) => Ok(None),
                Err(error) => Err(unreadable_record(path, error)),
            };
        }
        let before = match self.storage.head_raw(path).await {
            Ok(Some(before)) => before,
            Ok(None) => return Ok(None),
            Err(error) => return Err(unreadable_record(path, error)),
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
    #[cfg(feature = "experimental-indexed-capture")]
    indexed: Option<&'a indexed::Preparation>,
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

fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 256
        && label == label.trim()
        && !label.chars().any(char::is_control)
}

/// The enforcing checks on a ledger prefix.
#[derive(Clone, Copy)]
struct ExactPrefix<'a> {
    scope: &'a MetastoreEventScope,
    boundary: Option<&'a LedgerLegacyBoundary>,
}

impl ExactPrefix<'_> {
    /// Whether the slot was settled before the protocol was activated, and so
    /// may lack an intent. The boundary slot must still hold the recorded event.
    fn is_legacy(&self, slot: u64, owner: &str) -> bool {
        match self.boundary {
            Some(LedgerLegacyBoundary::Settled { sequence, event_id }) => {
                slot < *sequence || (slot == *sequence && owner == event_id)
            }
            Some(LedgerLegacyBoundary::Empty) | None => false,
        }
    }
}

/// Names a cause that is easy to miss: on S3, a missing key looks like a denied
/// one to a role that may not list it.
fn unreadable_record(path: &str, error: Error) -> CatalogError {
    match CatalogError::from(error) {
        CatalogError::Storage { message } => CatalogError::Storage {
            message: format!(
                "cannot check {path}: {message}. If access was denied, this role needs read access \
                 to this exact key. On S3 it also needs s3:ListBucket for the key: without it, a \
                 missing key returns 403 instead of 404"
            ),
        },
        error => error,
    }
}

fn interrupted() -> CatalogError {
    refusal(
        "bootstrap_interrupted_by_another_writer: another writer added an event to this ledger \
         during the bootstrap. Running the command again cannot finish it. Stop that writer, \
         then create a new root and bootstrap it",
    )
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
