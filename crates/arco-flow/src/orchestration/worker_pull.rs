//! Flow worker pulls for one fresh, exclusively operated workspace.
//!
//! The selected manifest is the acceptance log and projection for this profile.
//! The existing versioned pointer selects callback facts and their permit updates
//! together. A raw ledger append, unselected snapshot or push callback carries
//! no authority here.

mod advance;
mod callbacks;
#[cfg(test)]
mod history_budget;
mod http;
mod native_delta;
mod selected_terminal;
mod snapshot_read;
#[cfg(test)]
mod terminal_replay;
#[cfg(test)]
mod tests;
mod wake_delivery;

pub use native_delta::{
    DeltaLogIdentity, NativeDeltaClaim, NativeDeltaIntent, NativeDeltaReceipt, NativeDeltaStage,
};

pub use snapshot_read::{ManagedSnapshotRead, SnapshotReadRequest};

pub use wake_delivery::{AcceptedWake, WakeActivation, WakeDelivery, WakeRepairPlan};

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use arco_core::managed_delta_snapshot::{ManagedDeltaSnapshotBinding, SnapshotWorkspaceScope};
use arco_core::{
    DistributedLock, Redacted, ScopedStorage, StorageBackend,
    lock::{DEFAULT_LOCK_TTL, LockGuard},
};
use arco_worker_contract::WorkerDispatchEnvelope;
use chrono::{DateTime, TimeDelta, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::time::Instant as TokioInstant;
use ulid::Ulid;

use super::fold_capabilities::WORKER_PULL_IMMEDIATE_WAKE_V1;
use super::{
    accepted_plan::{
        ACCEPTED_PLAN_SHA256_LABEL, AcceptedRunPlan, NativeDeltaTarget, RETRY_POLICY_LABEL,
        RIVERS_RETRY_PROFILE, accepted_delta_snapshot, load_accepted_run_plan,
        populate_accepted_payload,
    },
    compactor::{
        DispatchOutboxRow, DispatchStatus, FoldState, MicroCompactor, OrchestrationManifest,
        TaskRow, TaskState,
        pointer::claim::{ClaimedPointer, prepare_lock_floor},
        protection::WorkspaceMode,
        service::{DeltaTombstoneMode, refuse_durable_push_journal},
    },
    events::{OrchestrationEvent, OrchestrationEventData, TaskOutcome},
    state::{CancelRunDisposition, CancelRunOutcome, CancelRunRequest, run_detail_from_state},
    worker_contract::{DispatchEnvelopeSpec, dispatch_envelope_for_attempt},
};
use crate::{error::Error, orchestration_compaction_lock_path};

const MAX_TASKS: usize = 128;
const TASK_BUDGET_EXHAUSTED: &str = "local workspace task budget exhausted";
const MAX_PERMITS: usize = 8;
const MAX_RECEIPTS: usize = 1024;
const MAX_ADVANCE_ITEMS: usize = 8;
const DEDUP_HORIZON: TimeDelta = TimeDelta::hours(24);
const CALLBACK_TOKEN_TTL: TimeDelta = TimeDelta::hours(24);
const START_LEASE: TimeDelta = TimeDelta::seconds(15);
const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
const LOCK_RELEASE_RESERVE: Duration = Duration::from_millis(500);
pub(crate) const PULL_RECHECK: &str = "worker-pull proposal must be re-evaluated";

type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;
type CheckSnapshotHold = Arc<
    dyn for<'a> Fn(
            &'a ScopedStorage,
            &'a str,
            &'a ManagedDeltaSnapshotBinding,
            DateTime<Utc>,
        ) -> futures::future::BoxFuture<'a, PullResult<Option<DateTime<Utc>>>>
        + Send
        + Sync,
>;
type PullResult<T> = Result<T, PullError>;

/// Configuration for an explicitly scoped, operator-owned pull host.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerPullConfig {
    /// Maximum simultaneous execution authorizations.
    pub permits: usize,
    /// Base URL for the host's existing worker callback paths.
    pub callback_base_url: Redacted<String>,
    /// Stable secret used to derive claim capabilities across host restarts.
    pub claim_key: Redacted<[u8; 32]>,
    /// Bearer credential for manual control invocations.
    pub control_token: Redacted<String>,
    /// Worker session IDs and their distinct bearer credentials.
    pub sessions: BTreeMap<String, Redacted<String>>,
}

/// Outcome of a scoped pull operation.
#[derive(Debug, thiserror::Error)]
pub enum PullError {
    /// An input was outside the local profile.
    #[error("{0}")]
    Invalid(&'static str),
    /// A session or capability failed authentication.
    #[error("invalid worker-pull credential")]
    Unauthorized,
    /// The requested run is absent from the selected projection.
    #[error("run not found")]
    RunNotFound,
    /// Request identity or current claim prevents the transition.
    #[error("{0}")]
    Conflict(&'static str),
    /// Work may safely be retried.
    #[error("{0}")]
    Retryable(&'static str),
    /// The selected authority could not be read or updated.
    #[error(transparent)]
    Authority(#[from] Error),
}

impl PullError {
    /// Whether the selected workspace has too little retained task capacity.
    #[must_use]
    pub fn task_budget_exhausted(&self) -> bool {
        matches!(self, Self::Conflict(TASK_BUDGET_EXHAUSTED))
    }

    /// Returns the refusal of a workspace that stays refused until an operator acts.
    #[must_use]
    pub fn workspace_refusal_message(&self) -> Option<String> {
        match self {
            Self::Authority(error) => error.workspace_refusal_message(),
            _ => None,
        }
    }

    /// The code of a 409 answer with this error.
    #[must_use]
    pub fn workspace_conflict_code(&self) -> &'static str {
        match self {
            Self::Authority(error) => error.workspace_conflict_code(),
            _ => "CONFLICT",
        }
    }

    /// Returns the pointer-loss diagnostic when selected authority is missing.
    #[must_use]
    pub fn missing_manifest_pointer_message(&self) -> Option<String> {
        match self {
            Self::Authority(error) => error.missing_manifest_pointer_message(),
            _ => None,
        }
    }
}

impl From<arco_core::Error> for PullError {
    fn from(error: arco_core::Error) -> Self {
        Self::Authority(error.into())
    }
}

/// Exact grant read from the selected Flow manifest.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimGrant {
    /// Monotone authorization generation within the workspace.
    pub generation: u64,
    /// Assigned permit slot.
    pub permit: usize,
    /// Original start lease deadline.
    pub start_before: DateTime<Utc>,
    /// Current lease expiry read from the selected receipt.
    pub lease_expires_at: DateTime<Utc>,
    /// Unmodified worker dispatch wire format.
    pub envelope: WorkerDispatchEnvelope,
}

/// The result of a one-task pull or its replay.
#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ClaimReply {
    /// This request owns the selected claim.
    Granted {
        /// Original grant for this request.
        grant: Box<ClaimGrant>,
    },
    /// A pre-start or running authorization expired.
    Expired,
    /// A later generation owns the same dispatch.
    Superseded,
    /// Completion was recorded and the permit was released.
    Completed {
        /// Generation whose completion was accepted.
        generation: u64,
        /// Accepted worker outcome.
        final_state: String,
        /// Server time persisted with the accepted completion.
        accepted_at: DateTime<Utc>,
    },
    /// Visible run cancellation ended the claim.
    Cancelled,
    /// All permits are assigned. This observation does not consume the request ID.
    Busy,
    /// No eligible work exists. This observation does not consume the request ID.
    Empty,
}

/// Result of one bounded control invocation.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdvanceReply {
    /// Revision read back from the visible orchestration pointer.
    pub observed_revision: String,
    /// Expirations, releases and dispatches performed in this invocation.
    pub advanced: usize,
    /// Another step can make progress now.
    pub immediate_work: bool,
    /// Earliest outstanding lease or retry deadline.
    pub next_deadline: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Phase {
    Active,
    Expired,
    Superseded,
    Completed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Completion {
    digest: String,
    state: String,
    accepted_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Receipt {
    dispatch: DispatchOutboxRow,
    session: String,
    generation: u64,
    permit: usize,
    granted_at: DateTime<Utc>,
    start_before: DateTime<Utc>,
    deadline: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_deadline: Option<DateTime<Utc>>,
    completion: Option<Completion>,
    ended_at: Option<DateTime<Utc>>,
    phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_delta_intent: Option<NativeDeltaIntent>,
    #[serde(
        default,
        rename = "native_delta_receipt",
        skip_serializing_if = "Option::is_none"
    )]
    native_publication: Option<NativeDeltaReceipt>,
}

impl Receipt {
    fn publishing_native_delta(&self) -> bool {
        self.native_delta_intent.is_some() && self.native_publication.is_none()
    }

    fn task<'a>(&self, fold: &'a FoldState) -> Option<&'a TaskRow> {
        let row = &self.dispatch;
        fold.tasks.get(&(row.run_id.clone(), row.task_key.clone()))
    }

    fn matches_task(&self, task: &TaskRow) -> bool {
        task.attempt == self.dispatch.attempt
            && task.attempt_id.as_deref() == Some(&self.dispatch.attempt_id)
    }
}

// A single numeric discriminator in the existing identity, absent in legacy wire state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
enum SelectedTerminal {
    Succeeded = 1,
    Failed = 2,
    Cancelled = 3,
}

impl TryFrom<u8> for SelectedTerminal {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Succeeded),
            2 => Ok(Self::Failed),
            3 => Ok(Self::Cancelled),
            _ => Err("invalid selected terminal state"),
        }
    }
}

impl From<SelectedTerminal> for u8 {
    fn from(value: SelectedTerminal) -> Self {
        value as Self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct AcceptedIdentity {
    plan_id: String,
    sha256: String,
    key: String,
    tasks: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_bound: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_delta: Option<NativeDeltaTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    terminal: Option<SelectedTerminal>,
    // Marks an acceptance made under the draft immediate-wake mode. A marked entry
    // without its binding is incomplete evidence and fails closed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    wake_marked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wake: Option<ImmediateWake>,
}

/// Immediate-wake obligation kept on the accepted-run entry. The entry keeps these
/// values across successor revisions. Only a wake delivery changes them, once, when it
/// clears `pending` and records its acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ImmediateWake {
    generation: u64,
    delivery_id: String,
    // The trigger event ID that accepted the run. The shared validator checks it
    // against the persisted accepted plan bytes, not only against this entry.
    acceptance_event_id: String,
    // The fenced revision that first selected this acceptance. The publication
    // that selects it stamps this field after assigning its revision, inside the
    // same candidate, so no successor revision rewrites it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acceptance_revision: Option<String>,
    // Hex HMAC over the entry and the stamped revision, keyed by the host's claim key.
    // Only the publication that mints the stamp can produce it, so a revision that is
    // not this acceptance's own fails verification in O(1), with no history walk.
    // It is minted before the pointer CAS, so it does not prove that the revision was
    // selected; `PullState::wake_selections` carries that proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding_mac: Option<String>,
    pending: bool,
    // Absent until a delivery is selected, so a pending entry keeps its earlier bytes. A
    // build without this field refuses an acknowledged entry instead of dropping the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acknowledgement: Option<WakeAcknowledgement>,
}

/// Durable result of the one delivery that consumed a wake. It repeats the generation and
/// acceptance revision it fenced on, and the validator requires both to match the entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WakeAcknowledgement {
    generation: u64,
    acceptance_revision: String,
    dispatched: Vec<String>,
    acknowledged_at: DateTime<Utc>,
}

/// The only wake generation a draft acceptance can carry.
const DRAFT_WAKE_GENERATION: u64 = 1;

/// Domain separator for the acceptance-revision binding. It is distinct from the receipt
/// and capability labels that share the claim key.
const WAKE_BINDING_LABEL: &str = "arco/flow/worker-pull/immediate-wake-binding/v1";

/// Domain separator for the proof a publication mints before its pointer CAS. It binds the
/// stamped revision to the manifest ID of the candidate that stamped it, so it holds only
/// while the pointer selects that exact candidate.
const WAKE_CANDIDATE_LABEL: &str = "arco/flow/worker-pull/immediate-wake-candidate/v1";

/// Domain separator for the proof a successor mints after it reads, through the pointer,
/// the candidate that stamped the revision. A pointer read that names the candidate is the
/// evidence that its revision crossed the CAS.
const WAKE_SELECTED_LABEL: &str = "arco/flow/worker-pull/immediate-wake-selected/v1";

fn wake_delivery_id(run_id: &str, generation: u64) -> String {
    format!("wake:{run_id}:{generation}")
}

/// Keys the acceptance revision to the entry it stamps. Each field is length-prefixed,
/// so no two distinct entries and revisions share an input.
fn wake_binding_mac(
    key: &[u8; 32],
    run_id: &str,
    identity: &AcceptedIdentity,
    wake: &ImmediateWake,
    revision: &str,
) -> Hmac<Sha256> {
    wake_mac(
        key,
        WAKE_BINDING_LABEL,
        run_id,
        identity,
        wake,
        revision,
        None,
    )
}

/// Keys the proof that the stamped revision crossed the pointer CAS. A candidate proof names
/// the manifest ID of the candidate that stamped the revision; a selected proof names none.
fn wake_selection_mac(
    key: &[u8; 32],
    run_id: &str,
    identity: &AcceptedIdentity,
    wake: &ImmediateWake,
    revision: &str,
    candidate: Option<&str>,
) -> Hmac<Sha256> {
    let label = if candidate.is_some() {
        WAKE_CANDIDATE_LABEL
    } else {
        WAKE_SELECTED_LABEL
    };
    wake_mac(key, label, run_id, identity, wake, revision, candidate)
}

fn wake_mac(
    key: &[u8; 32],
    label: &str,
    run_id: &str,
    identity: &AcceptedIdentity,
    wake: &ImmediateWake,
    revision: &str,
    candidate: Option<&str>,
) -> Hmac<Sha256> {
    let fields = [
        label,
        run_id,
        identity.plan_id.as_str(),
        identity.sha256.as_str(),
        wake.acceptance_event_id.as_str(),
        wake.delivery_id.as_str(),
        revision,
    ];
    let mut mac = hmac(key);
    for field in fields.into_iter().chain(candidate) {
        mac.update(&u64::try_from(field.len()).unwrap_or(u64::MAX).to_be_bytes());
        mac.update(field.as_bytes());
    }
    mac.update(&wake.generation.to_be_bytes());
    mac
}

fn verifies(mac: Hmac<Sha256>, hex_mac: Option<&str>) -> bool {
    hex::decode(hex_mac.unwrap_or_default()).is_ok_and(|bytes| mac.verify_slice(&bytes).is_ok())
}

/// Binds the draft wake capability to the run and plan events, as the
/// dependency-release binding does, so the publication enables it atomically.
fn bind_immediate_wake(events: &mut [OrchestrationEvent]) {
    for event in events {
        if matches!(
            event.data,
            OrchestrationEventData::RunTriggered { .. }
                | OrchestrationEventData::PlanCreated { .. }
        ) {
            event
                .fold_capabilities
                .insert(WORKER_PULL_IMMEDIATE_WAKE_V1.into());
        }
    }
}

/// Returns the capabilities that the published copy of a frozen plan event carries.
/// A wake-marked acceptance adds the wake to the publication, so folded rows differ
/// from the frozen plan by exactly that capability.
fn publication_fold_capabilities(
    identity: &AcceptedIdentity,
    frozen: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut capabilities = frozen.clone();
    if identity.wake_marked {
        capabilities.insert(WORKER_PULL_IMMEDIATE_WAKE_V1.into());
    }
    capabilities
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PullState {
    config_id: String,
    permits: Vec<Option<u64>>,
    last_generation: u64,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    fixture_pending_admissions: BTreeMap<String, tests::pending_admission::PendingAdmission>,
    accepted_runs: BTreeMap<String, AcceptedIdentity>,
    receipts: BTreeMap<String, Receipt>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    native_delta_admission_closed: bool,
    // Per stamped wake acceptance, the hex proof that its acceptance revision crossed the
    // pointer CAS. It lives outside the entry, so the entry stays byte-identical across
    // successors while a successor upgrades a candidate proof to a selected proof.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    wake_selections: BTreeMap<String, String>,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fixture_terminal_wave: Option<terminal_replay::TerminalRef>,
    #[cfg(test)]
    #[serde(skip)]
    fixture_terminal_runs: BTreeMap<String, terminal_replay::TerminalRun>,
    // Exact events accepted by this immutable successor.
    pub(crate) events: Vec<OrchestrationEvent>,
}

impl PullState {
    fn admitted_tasks(&self) -> usize {
        self.accepted_runs
            .values()
            .fold(0, |total, run| total.saturating_add(run.tasks))
    }

    pub(crate) fn uses_rivers_retry(&self, run_id: &str) -> bool {
        self.accepted_runs
            .get(run_id)
            .is_some_and(|plan| plan.retry_policy.as_deref() == Some(RIVERS_RETRY_PROFILE))
    }

    fn accepted_identity(
        &self,
        run: &crate::orchestration::compactor::fold::RunRow,
    ) -> PullResult<&AcceptedIdentity> {
        self.accepted_runs
            .get(&run.run_id)
            .filter(|plan| {
                plan.plan_id == run.plan_id
                    && run.labels.get(ACCEPTED_PLAN_SHA256_LABEL) == Some(&plan.sha256)
            })
            .ok_or(PullError::Retryable(
                "selected worker-pull accepted identity is missing or changed",
            ))
    }

    /// Stamps every unstamped draft acceptance with the revision this publication
    /// assigns. Only the publication that first selects an acceptance calls this, so
    /// successor revisions keep the original stamp.
    ///
    /// `candidate` is the manifest ID this publication proposes, and `selected` is the
    /// manifest ID the pointer selected as its base. A new stamp gets a candidate proof,
    /// which holds only while the pointer selects this candidate. A carried stamp whose
    /// candidate proof names `selected` is upgraded to a selected proof: the pointer read
    /// that named its candidate shows that the revision crossed the CAS. Any other carried
    /// proof is kept unchanged, so a stamp from an abandoned candidate never gains one.
    pub(crate) fn stamp_acceptance_revision(
        &mut self,
        revision: &str,
        candidate: &str,
        selected: Option<&str>,
        key: &[u8; 32],
    ) {
        let carried = std::mem::take(&mut self.wake_selections);
        for (run_id, identity) in &mut self.accepted_runs {
            let Some(wake) = identity.wake.as_ref() else {
                continue;
            };
            let Some(stamped) = wake.acceptance_revision.as_deref() else {
                let mac = wake_binding_mac(key, run_id, identity, wake, revision);
                let binding = hex::encode(mac.finalize().into_bytes());
                let mac =
                    wake_selection_mac(key, run_id, identity, wake, revision, Some(candidate));
                let proof = hex::encode(mac.finalize().into_bytes());
                if let Some(wake) = identity.wake.as_mut() {
                    wake.acceptance_revision = Some(revision.to_owned());
                    wake.binding_mac = Some(binding);
                }
                self.wake_selections.insert(run_id.clone(), proof);
                continue;
            };
            let Some(proof) = carried.get(run_id) else {
                continue;
            };
            let upgrade = selected.is_some_and(|selected| {
                let mac = wake_selection_mac(key, run_id, identity, wake, stamped, Some(selected));
                verifies(mac, Some(proof))
            });
            let proof = if upgrade {
                let mac = wake_selection_mac(key, run_id, identity, wake, stamped, None);
                hex::encode(mac.finalize().into_bytes())
            } else {
                proof.clone()
            };
            self.wake_selections.insert(run_id.clone(), proof);
        }
    }

    /// Validates the draft wake bindings in the selected authority.
    ///
    /// The selected revision sets the requirement: once it carries the wake
    /// capability, every accepted entry must be a marked wake acceptance with a
    /// complete binding. The trigger ID is checked against the persisted accepted
    /// plan. Any gap fails closed as a conflict; nothing here re-accepts a run.
    ///
    /// The stamped revision must also carry proof that it crossed the pointer CAS: a
    /// candidate proof for the manifest ID the pointer selects now, or a selected proof a
    /// successor minted after reading that candidate through the pointer. Both checks are
    /// two HMACs per accepted run, with no storage read and no history walk.
    async fn validate_wakes(
        &self,
        storage: &ScopedStorage,
        manifest: &OrchestrationManifest,
        key: &[u8; 32],
    ) -> PullResult<()> {
        let capable = crate::orchestration::compactor::manifest_supports(
            manifest,
            WORKER_PULL_IMMEDIATE_WAKE_V1,
        );
        if !capable && !self.wake_selections.is_empty() {
            return Err(PullError::Conflict(
                "selected worker-pull wake capability is absent",
            ));
        }
        for (run_id, identity) in &self.accepted_runs {
            if !capable {
                if identity.wake_marked || identity.wake.is_some() {
                    return Err(PullError::Conflict(
                        "selected worker-pull wake capability is absent",
                    ));
                }
                continue;
            }
            if !identity.wake_marked {
                return Err(PullError::Conflict(
                    "selected worker-pull acceptance lacks its wake marker",
                ));
            }
            let Some(wake) = identity.wake.as_ref() else {
                return Err(PullError::Conflict(
                    "marked worker-pull acceptance lacks its wake binding",
                ));
            };
            if wake.generation != DRAFT_WAKE_GENERATION
                || !wake.acknowledgement_matches()
                || wake.delivery_id != wake_delivery_id(run_id, wake.generation)
            {
                return Err(PullError::Conflict(
                    "selected worker-pull wake binding does not match its acceptance",
                ));
            }
            if wake.acceptance_event_id.is_empty()
                || wake
                    .acceptance_revision
                    .as_deref()
                    .is_none_or(str::is_empty)
            {
                return Err(PullError::Conflict(
                    "selected worker-pull wake binding is unstamped",
                ));
            }
            let plan = load_accepted_run_plan(storage, run_id, &identity.plan_id, &identity.sha256)
                .await?;
            if plan.events.first().map(|event| event.event_id.as_str())
                != Some(wake.acceptance_event_id.as_str())
            {
                return Err(PullError::Conflict(
                    "selected worker-pull wake binding does not match the accepted plan",
                ));
            }
            // Checked after the plan, so a wrong trigger keeps its own message. This is the
            // constant-cost check that rejects a stamp the publication did not mint.
            let revision = wake.acceptance_revision.as_deref().unwrap_or_default();
            let mac = wake_binding_mac(key, run_id, identity, wake, revision);
            let bound = hex::decode(wake.binding_mac.as_deref().unwrap_or_default())
                .is_ok_and(|bytes| mac.verify_slice(&bytes).is_ok());
            if !bound {
                return Err(PullError::Conflict(
                    "selected worker-pull wake revision is not bound to its acceptance",
                ));
            }
            // Checked after the binding, so a stamp the publication did not mint keeps its own
            // message. The binding is minted before the pointer CAS, so an abandoned candidate
            // carries a valid one; only this proof shows that the stamped revision was selected.
            // The pointer read that loaded `manifest` checked its manifest ID.
            let proof = self.wake_selections.get(run_id).map(String::as_str);
            let candidate = wake_selection_mac(
                key,
                run_id,
                identity,
                wake,
                revision,
                Some(manifest.manifest_id.as_str()),
            );
            let selected = wake_selection_mac(key, run_id, identity, wake, revision, None);
            if !verifies(candidate, proof) && !verifies(selected, proof) {
                return Err(PullError::Conflict(
                    "selected worker-pull wake revision was never selected",
                ));
            }
        }
        Ok(())
    }

    fn validate(&self, fold: &FoldState) -> PullResult<()> {
        let mut assigned = BTreeSet::new();
        for receipt in self
            .receipts
            .values()
            .filter(|receipt| receipt.phase == Phase::Active)
        {
            let task = receipt.task(fold);
            let run = fold.runs.get(&receipt.dispatch.run_id);
            let matches_task = task.is_some_and(|task| {
                receipt.matches_task(task)
                    && if receipt.started_at.is_some() {
                        task.state == TaskState::Running
                    } else {
                        task.state == TaskState::Dispatched
                            || (task.state == TaskState::Cancelled
                                && run.is_some_and(|run| run.cancel_requested))
                    }
            });
            if run.is_none()
                || receipt
                    .snapshot_deadline
                    .is_some_and(|until| receipt.deadline > until)
                || !matches_task
                || !assigned.insert(receipt.generation)
                || receipt.generation > self.last_generation
                || self.permits.get(receipt.permit) != Some(&Some(receipt.generation))
            {
                return Err(PullError::Retryable(
                    "selected claim, permit and attempt diverged",
                ));
            }
        }
        if assigned.len() != self.permits.iter().flatten().count() {
            return Err(PullError::Retryable(
                "selected permit has no matching claim",
            ));
        }
        if fold.tasks.values().any(|task| {
            task.state == TaskState::RetryWait
                && task.retry_not_before.is_none()
                && self.uses_rivers_retry(&task.run_id)
        }) {
            return Err(PullError::Retryable(
                "selected Rivers retry has no deadline",
            ));
        }
        Ok(())
    }

    fn release(&mut self, request: &str, phase: Phase, now: DateTime<Utc>) -> PullResult<()> {
        let receipt = self
            .receipts
            .get_mut(request)
            .ok_or(PullError::Retryable("missing claim receipt"))?;
        let slot = self
            .permits
            .get_mut(receipt.permit)
            .filter(|slot| {
                **slot == Some(receipt.generation)
                    && receipt.phase == Phase::Active
                    && !receipt.publishing_native_delta()
            })
            .ok_or(PullError::Retryable("claim and execution permit diverged"))?;
        *slot = None;
        receipt.phase = phase;
        receipt.ended_at = Some(now);
        Ok(())
    }
}

pub(crate) struct PullUpdate<'a> {
    pub(crate) state: PullState,
    pub(crate) events: Vec<OrchestrationEvent>,
    pub(crate) expected_revision: Option<String>,
    pub(crate) preloaded_projection: Option<(&'a OrchestrationManifest, &'a FoldState)>,
    pub(crate) valid_before: Option<DateTime<Utc>>,
    pub(crate) clock: Clock,
    pub(super) pointer_claim: Option<&'a ClaimedPointer<'a>>,
    // Keys the acceptance-revision binding that the publication stamps.
    pub(crate) binding_key: Redacted<[u8; 32]>,
    pub(crate) selected_terminal_replay: bool,
    // Fold capability that this publication enables with its facts.
    pub(crate) capability: Option<&'static str>,
}

impl PullUpdate<'_> {
    fn verify_callback_receipt(
        &self,
        selected: &OrchestrationManifest,
        request: &str,
    ) -> PullResult<()> {
        let expected = self
            .state
            .receipts
            .get(request)
            .ok_or(PullError::Retryable(
                "worker-pull callback decision has no receipt",
            ))?;
        let actual = selected
            .worker_pull
            .as_ref()
            .and_then(|authority| authority.receipts.get(request));
        if actual != Some(expected) {
            return Err(PullError::Retryable(
                "worker-pull selected callback receipt differs from the decision",
            ));
        }
        Ok(())
    }
}

enum Readback {
    Projection,
    CallbackReceipt(String),
    CompactedProjection,
}

struct Decision<T> {
    value: T,
    events: Vec<OrchestrationEvent>,
    changed: bool,
    valid_before: Option<DateTime<Utc>>,
    readback: Readback,
    capability: Option<&'static str>,
    #[cfg(test)]
    fixture_terminal_cut: Option<terminal_replay::TerminalRef>,
}

impl<T> Decision<T> {
    fn unchanged(value: T) -> Self {
        Self {
            value,
            events: Vec::new(),
            changed: false,
            valid_before: None,
            readback: Readback::Projection,
            capability: None,
            #[cfg(test)]
            fixture_terminal_cut: None,
        }
    }

    fn changed(
        value: T,
        events: Vec<OrchestrationEvent>,
        valid_before: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            value,
            events,
            changed: true,
            valid_before,
            readback: Readback::Projection,
            capability: None,
            #[cfg(test)]
            fixture_terminal_cut: None,
        }
    }

    fn map_value<U>(self, map: impl FnOnce(T) -> U) -> Decision<U> {
        Decision {
            value: map(self.value),
            events: self.events,
            changed: self.changed,
            valid_before: self.valid_before,
            readback: self.readback,
            capability: self.capability,
            #[cfg(test)]
            fixture_terminal_cut: self.fixture_terminal_cut,
        }
    }

    fn with_callback_receipt(mut self, request: String) -> Self {
        self.readback = Readback::CallbackReceipt(request);
        self
    }

    fn with_capability(mut self, capability: &'static str) -> Self {
        self.capability = Some(capability);
        self
    }

    fn with_compacted_projection(mut self) -> Self {
        self.readback = Readback::CompactedProjection;
        self
    }
}

struct SelectedPull<T> {
    value: T,
    manifest: OrchestrationManifest,
    projection: Option<FoldState>,
}

impl<T> SelectedPull<T> {
    fn into_projection(self) -> PullResult<(T, OrchestrationManifest, FoldState)> {
        let projection = self.projection.ok_or(PullError::Retryable(
            "worker-pull selected projection was not loaded",
        ))?;
        Ok((self.value, self.manifest, projection))
    }
}

/// Local Flow authority and host for one tenant/workspace.
#[cfg_attr(test, allow(clippy::struct_excessive_bools))] // Independent production and fixture switches.
#[derive(Clone)]
pub struct WorkerPull {
    storage: ScopedStorage,
    compactor: MicroCompactor,
    config: Arc<WorkerPullConfig>,
    config_id: String,
    clock: Clock,
    pointer_claim_enabled: bool,
    native_delta_table: Option<String>,
    snapshot_hold: Option<(SnapshotWorkspaceScope, CheckSnapshotHold)>,
    durable_wake_draft: bool,
    #[cfg(test)]
    fixture_split_history: bool,
    #[cfg(test)]
    fixture_terminal_replay: bool,
    selected_terminal_replay: bool,
}

impl WorkerPull {
    /// Creates a host for a fresh scope or reopens the same configured pull authority.
    ///
    /// # Errors
    ///
    /// Rejects invalid permit, credential or callback configuration.
    pub fn new(storage: ScopedStorage, config: WorkerPullConfig) -> PullResult<Self> {
        let uri = config
            .callback_base_url
            .expose_str()
            .parse::<axum::http::Uri>()
            .ok();
        let endpoint = uri.as_ref().is_some_and(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https"))
                && uri.authority().is_some()
                && uri.query().is_none()
        });
        let credentials = config
            .sessions
            .values()
            .chain([&config.control_token])
            .map(Redacted::expose_str);
        let mut unique_tokens = BTreeSet::new();
        if !(1..=MAX_PERMITS).contains(&config.permits)
            || storage.scope().workspace_id().is_none()
            || !endpoint
            || config.sessions.is_empty()
            || config.sessions.keys().any(|session| !valid_id(session))
            || credentials
                .into_iter()
                .any(|token| token.len() < 32 || !valid_id(token) || !unique_tokens.insert(token))
        {
            return Err(PullError::Invalid("invalid worker-pull host configuration"));
        }
        let mut mac = hmac(config.claim_key.expose());
        mac.update(b"arco/flow/worker-pull/config/v1");
        mac.update(&config.permits.to_be_bytes());
        mac.update(config.callback_base_url.expose_str().as_bytes());
        Ok(Self {
            compactor: MicroCompactor::new(storage.clone())
                .with_delta_tombstones(DeltaTombstoneMode::Emit),
            storage,
            config: Arc::new(config),
            config_id: hex::encode(mac.finalize().into_bytes()),
            clock: Arc::new(Utc::now),
            pointer_claim_enabled: false,
            native_delta_table: None,
            snapshot_hold: None,
            durable_wake_draft: false,
            #[cfg(test)]
            fixture_split_history: false,
            #[cfg(test)]
            fixture_terminal_replay: false,
            selected_terminal_replay: false,
        })
    }

    /// Opts this workspace into the draft immediate-wake binding on keyed acceptance.
    /// The mode is part of the configuration identity, so a restart without it fails closed.
    ///
    /// The draft also enables [`Self::with_pointer_takeover_fence`], with the same backend
    /// and writer requirements, and no builder turns it off. A wake's candidate proof names
    /// the candidate's manifest ID, which comes from the lock fence. Without the pointer
    /// claim floor, a lost or rolled-back lock record can reissue the fence of an abandoned
    /// candidate, and its proof would then verify under the reused ID.
    #[must_use]
    pub fn with_durable_wake_draft(mut self) -> Self {
        let mut mac = hmac(self.config.claim_key.expose());
        mac.update(b"arco/flow/worker-pull/durable-wake-draft/v1");
        mac.update(self.config_id.as_bytes());
        self.config_id = hex::encode(mac.finalize().into_bytes());
        self.durable_wake_draft = true;
        self.with_pointer_takeover_fence()
    }

    /// Enables native publication to one operator-configured table in a fresh workspace.
    #[must_use]
    pub fn with_native_delta_table(mut self, table_id: String) -> Self {
        let mut mac = hmac(self.config.claim_key.expose());
        mac.update(b"arco/flow/worker-pull/native-delta/v1");
        mac.update(self.config_id.as_bytes());
        mac.update(table_id.as_bytes());
        self.config_id = hex::encode(mac.finalize().into_bytes());
        self.native_delta_table = Some(table_id);
        self
    }

    /// Installs the data owner's hold check for an accepted managed Delta input.
    /// Return `Ok(None)` only for a definitively ended hold. Unavailable or
    /// uncertain evidence must return an error. This check grants no data access.
    #[must_use]
    pub fn with_snapshot_hold_check(
        mut self,
        workspace: SnapshotWorkspaceScope,
        check: impl for<'a> Fn(
            &'a ScopedStorage,
            &'a str,
            &'a ManagedDeltaSnapshotBinding,
            DateTime<Utc>,
        )
            -> futures::future::BoxFuture<'a, PullResult<Option<DateTime<Utc>>>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.snapshot_hold = Some((workspace, Arc::new(check)));
        self
    }

    fn initial_state(&self) -> PullState {
        PullState {
            config_id: self.config_id.clone(),
            permits: vec![None; self.config.permits],
            last_generation: 0,
            #[cfg(test)]
            fixture_pending_admissions: BTreeMap::new(),
            accepted_runs: BTreeMap::new(),
            receipts: BTreeMap::new(),
            native_delta_admission_closed: false,
            wake_selections: BTreeMap::new(),
            #[cfg(test)]
            fixture_terminal_wave: None,
            #[cfg(test)]
            fixture_terminal_runs: BTreeMap::new(),
            events: Vec::new(),
        }
    }

    /// Checks the pointer and remaining task budget before staging a *fresh* run.
    ///
    /// Existing reservations must use their frozen plan, even at capacity. This
    /// read reserves nothing. Two contenders can both fit this observation, so
    /// [`Self::accept_plan`] still checks their selected predecessor under the fence.
    ///
    /// # Errors
    ///
    /// Refuses a missing or incompatible authority and a visibly exhausted budget.
    /// If this key became selected during planning, retry through reservation lookup.
    pub async fn preflight_new_run(&self, run_key: &str, tasks: usize) -> PullResult<()> {
        self.compactor.require_unprotected_mode("worker pull")?;
        if !(1..=MAX_TASKS).contains(&tasks) {
            return Err(PullError::Invalid(
                "invalid local Flow plan or native output requirement",
            ));
        }
        let manifest = Self::before(Self::invocation_deadline(), async {
            if self.pointer_claim_enabled {
                refuse_durable_push_journal(&self.storage).await?;
                self.compactor.load_current_manifest_only().await
            } else {
                self.compactor
                    .load_current_manifest_for_legacy_effects()
                    .await
            }
        })
        .await??;
        let Some(state) = manifest.worker_pull else {
            return Ok(());
        };
        if state.config_id != self.config_id {
            return Err(PullError::Conflict(
                "worker-pull host configuration changed",
            ));
        }
        if state.admitted_tasks().saturating_add(tasks) > MAX_TASKS {
            if state
                .accepted_runs
                .values()
                .any(|run| run.key.strip_prefix("run:") == Some(run_key))
            {
                return Err(PullError::Retryable("run key selected during planning"));
            }
            return Err(PullError::Conflict(TASK_BUDGET_EXHAUSTED));
        }
        Ok(())
    }

    /// Validates a plan's worker-pull shape before a caller reserves its run key.
    ///
    /// # Errors
    /// Rejects unsupported retry bindings, task definitions and event identities.
    pub fn validate_plan(plan: &AcceptedRunPlan) -> PullResult<()> {
        validate_pull_plan(plan).map(|_| ())
    }

    /// Admits the exact Flow plan before any worker can claim a dispatch.
    ///
    /// # Errors
    ///
    /// Rejects conflicting identities and plans outside the local workspace budget.
    /// Returns retryable errors for uncertain selection or storage failure.
    #[allow(clippy::too_many_lines)]
    pub async fn accept_plan(&self, plan: &AcceptedRunPlan) -> PullResult<String> {
        // The plan is stored before the transaction, so the refusal comes first.
        self.compactor.require_unprotected_mode("worker pull")?;
        let deadline = Self::invocation_deadline();
        let PullPlan {
            run_id,
            plan_id,
            key,
            task_count,
            retry_policy,
        } = validate_pull_plan(plan)?;
        if let Some(target) = &plan.native_delta
            && self.native_delta_table.as_deref() != Some(target.table_id.as_str())
        {
            return Err(PullError::Invalid(
                "native Delta table is outside this pilot",
            ));
        }
        let mut snapshot_bound = false;
        for payload in plan.task_payloads.values() {
            if let Some(input) = accepted_delta_snapshot(payload)? {
                if !self
                    .snapshot_hold
                    .as_ref()
                    .is_some_and(|(scope, _)| scope == &input.key.workspace)
                {
                    return Err(PullError::Invalid(
                        "managed Delta reader hold workspace mapping unavailable",
                    ));
                }
                snapshot_bound = true;
            }
        }
        let hash = Self::before(deadline, plan.persist(&self.storage, run_id, plan_id)).await??;
        Self::before(
            deadline,
            load_accepted_run_plan(&self.storage, run_id, plan_id, &hash),
        )
        .await??;
        let durable_wake = self.durable_wake_draft;
        let mut events = plan.publication_events(&hash);
        let acceptance_event_id = events
            .first()
            .map(|event| event.event_id.clone())
            .unwrap_or_default();
        if durable_wake {
            if acceptance_event_id.is_empty() {
                return Err(PullError::Invalid("accepted plan lacks a trigger event"));
            }
            bind_immediate_wake(&mut events);
        }
        let selected = self
            .transact(deadline, false, None, |fold, state, _, _| {
                #[cfg(test)]
                if state.fixture_terminal_replay(run_id, plan_id, &hash, key)? {
                    return Ok(Decision::unchanged(()));
                }
                if let Some(existing) = state.accepted_runs.get(run_id) {
                    if existing.plan_id == plan_id && existing.sha256 == hash && existing.key == key
                    {
                        // A same-key retry must name the same accepting event as its wake.
                        if existing
                            .wake
                            .as_ref()
                            .is_some_and(|wake| wake.acceptance_event_id != acceptance_event_id)
                        {
                            return Err(PullError::Conflict(
                                "run has a different accepted wake binding",
                            ));
                        }
                        return Ok(Decision::unchanged(()));
                    }
                    return Err(PullError::Conflict("run has a different accepted plan"));
                }
                if plan.native_delta.is_some() {
                    state.require_native_delta_admission()?;
                }
                if state.accepted_runs.values().any(|run| run.key == key)
                    || events
                        .iter()
                        .any(|event| fold.idempotency_keys.contains_key(&event.idempotency_key))
                {
                    return Err(PullError::Conflict("run key has a different accepted plan"));
                }
                let admitted = state.admitted_tasks();
                #[cfg(test)]
                let admitted = admitted + state.promote_pending_admission(key, plan)?;
                #[cfg(test)]
                let enforce_existing_budget = !self.fixture_split_history;
                #[cfg(not(test))]
                let enforce_existing_budget = true;
                if enforce_existing_budget && admitted.saturating_add(task_count) > MAX_TASKS {
                    return Err(PullError::Conflict(TASK_BUDGET_EXHAUSTED));
                }
                state.accepted_runs.insert(
                    run_id.to_owned(),
                    AcceptedIdentity {
                        plan_id: plan_id.to_owned(),
                        sha256: hash.clone(),
                        key: key.to_owned(),
                        tasks: task_count,
                        retry_policy: retry_policy.map(str::to_owned),
                        snapshot_bound: Some(snapshot_bound),
                        native_delta: plan.native_delta.clone(),
                        terminal: None,
                        wake_marked: durable_wake,
                        wake: durable_wake.then(|| ImmediateWake {
                            generation: DRAFT_WAKE_GENERATION,
                            delivery_id: wake_delivery_id(run_id, DRAFT_WAKE_GENERATION),
                            acceptance_event_id: acceptance_event_id.clone(),
                            acceptance_revision: None,
                            binding_mac: None,
                            pending: true,
                            acknowledgement: None,
                        }),
                    },
                );
                Ok(Decision::changed((), events.clone(), None))
            })
            .await?;
        Ok(selected.manifest.revision_ulid)
    }

    /// Records Flow cancellation in the same order as claims and callbacks.
    ///
    /// # Errors
    ///
    /// Rejects missing runs or runs completed without cancellation, and may require
    /// a retry after an uncertain publication.
    pub async fn cancel_run(&self, request: CancelRunRequest) -> PullResult<CancelRunOutcome> {
        let CancelRunRequest {
            run_id,
            reason,
            requested_by,
        } = request;
        let (disposition, _, projection) = self
            .transact(
                Self::invocation_deadline(),
                true,
                None,
                |fold, state, now, _| {
                    let run = fold.runs.get(&run_id).ok_or(PullError::RunNotFound)?;
                    if run.cancel_requested {
                        return Ok(Decision::unchanged(CancelRunDisposition::AlreadyRequested));
                    }
                    if run.state.is_terminal() {
                        return Err(PullError::Conflict("run is already terminal"));
                    }
                    let cancelled: Vec<_> = state
                        .receipts
                        .iter()
                        .filter(|(_, receipt)| {
                            receipt.phase == Phase::Active
                                && receipt.started_at.is_none()
                                && receipt.dispatch.run_id == run_id
                        })
                        .map(|(request, _)| request.clone())
                        .collect();
                    for request in cancelled {
                        state.release(&request, Phase::Cancelled, now)?;
                    }
                    Ok(Decision::changed(
                        CancelRunDisposition::Requested,
                        vec![self.event(
                            OrchestrationEventData::RunCancelRequested {
                                run_id: run_id.clone(),
                                reason: reason.clone(),
                                requested_by: requested_by.clone(),
                            },
                            now,
                        )],
                        None,
                    )
                    .with_compacted_projection())
                },
            )
            .await?
            .into_projection()?;
        let run = run_detail_from_state(&projection, &run_id)
            .ok_or(PullError::Retryable("selected run is missing"))?;
        Ok(CancelRunOutcome {
            run_id,
            state: run.state,
            disposition,
        })
    }

    /// Claims one task for an already authenticated worker session.
    ///
    /// Accepted request IDs remain bound for the claim lifetime and 24 hours
    /// after release. Busy and empty are observations and may be retried with
    /// the same ID.
    ///
    /// # Errors
    ///
    /// Rejects conflicting request identities. Storage or recovery failures are retryable.
    pub async fn claim(&self, session: &str, request: &str) -> PullResult<ClaimReply> {
        let deadline = Self::invocation_deadline();
        if !self.config.sessions.contains_key(session) {
            return Err(PullError::Unauthorized);
        }
        if !valid_id(request) {
            return Err(PullError::Invalid("invalid pull request ID"));
        }
        let mut recover = true;
        let (busy, selected, fold) = loop {
            let (claim, selected, fold) = self
                .transact(deadline, true, None, |fold, state, now, fence| {
                    if recover {
                        let recovery = self.prepare_advance(fold, state, now)?;
                        if recovery.changed {
                            return Ok(recovery.map_value(|_| None));
                        }
                    }
                    Self::prepare_claim(fold, state, now, fence, session, request)
                        .map(|claim| claim.map_value(Some))
                })
                .await?
                .into_projection()?;
            if let Some(busy) = claim {
                break (busy, selected, fold);
            }
            // The selected recovery used this fence's single publication.
            recover = false;
        };
        let authority = selected.worker_pull.as_ref().ok_or(PullError::Retryable(
            "worker-pull authority did not become visible",
        ))?;
        if let Some(receipt) = authority.receipts.get(request) {
            if let Some(reply) =
                Self::before(deadline, self.read_grant(authority, receipt, &fold)).await??
            {
                return Ok(reply);
            }
            return Box::pin(self.settle_ended_snapshot_claim(deadline, request, receipt)).await;
        }
        Ok(if busy {
            ClaimReply::Busy
        } else {
            ClaimReply::Empty
        })
    }

    fn prepare_claim(
        fold: &FoldState,
        state: &mut PullState,
        now: DateTime<Utc>,
        fence: u64,
        session: &str,
        request: &str,
    ) -> PullResult<Decision<bool>> {
        if let Some(receipt) = state.receipts.get(request) {
            if receipt.session != session {
                return Err(PullError::Conflict(
                    "pull request ID belongs to another session",
                ));
            }
            return Ok(Decision::unchanged(false));
        }
        if state.receipts.len() >= MAX_RECEIPTS {
            return Err(PullError::Retryable("worker-pull request history is full"));
        }
        let Some((permit, slot)) = state
            .permits
            .iter_mut()
            .enumerate()
            .find(|(_, slot)| slot.is_none())
        else {
            if Self::has_due_release(fold, state, now) {
                return Err(PullError::Retryable("execution permit recovery is pending"));
            }
            return Ok(Decision::unchanged(true));
        };
        let candidate = Self::available_dispatches(fold, &state.receipts)
            .min_by(|a, b| (&a.created_at, &a.dispatch_id).cmp(&(&b.created_at, &b.dispatch_id)));
        let Some(dispatch) = candidate else {
            if Self::dispatch_due(fold, now).next().is_some() {
                return Err(PullError::Retryable(
                    "worker-pull dispatch recovery is pending",
                ));
            }
            return Ok(Decision::unchanged(false));
        };
        if fence <= state.last_generation {
            return Err(PullError::Retryable("claim generation did not advance"));
        }
        // A prepared proposal can never share a generation with a later winner.
        let generation = fence;
        state.last_generation = generation;
        let start_before = now + START_LEASE;
        for receipt in state.receipts.values_mut() {
            if receipt.phase == Phase::Expired
                && receipt.dispatch.dispatch_id == dispatch.dispatch_id
            {
                receipt.phase = Phase::Superseded;
            }
        }
        *slot = Some(generation);
        state.receipts.insert(
            request.into(),
            Receipt {
                dispatch: dispatch.clone(),
                session: session.into(),
                generation,
                permit,
                granted_at: now,
                start_before,
                deadline: start_before,
                started_at: None,
                snapshot_deadline: None,
                completion: None,
                ended_at: None,
                phase: Phase::Active,
                native_delta_intent: None,
                native_publication: None,
            },
        );
        Ok(Decision::changed(false, Vec::new(), Some(start_before)))
    }

    // Demand hints and new claims must agree on eligible, unassigned dispatches.
    fn available_dispatches<'a>(
        fold: &'a FoldState,
        receipts: &BTreeMap<String, Receipt>,
    ) -> impl Iterator<Item = &'a DispatchOutboxRow> {
        let assigned: BTreeSet<_> = receipts
            .values()
            .filter(|receipt| receipt.phase == Phase::Active)
            .map(|receipt| &receipt.dispatch.dispatch_id)
            .collect();
        fold.dispatch_outbox
            .values()
            .filter(move |row| !assigned.contains(&row.dispatch_id) && Self::eligible(fold, row))
    }

    fn eligible(fold: &FoldState, row: &DispatchOutboxRow) -> bool {
        row.status == DispatchStatus::Pending
            && !row.attempt_id.is_empty()
            && fold
                .runs
                .get(&row.run_id)
                .is_some_and(|run| !run.cancel_requested && !run.state.is_terminal())
            && fold
                .tasks
                .get(&(row.run_id.clone(), row.task_key.clone()))
                .is_some_and(|task| {
                    task.state == TaskState::Dispatched
                        && task.attempt == row.attempt
                        && task.attempt_id.as_deref() == Some(&row.attempt_id)
                })
    }

    fn settled_claim_reply(receipt: &Receipt) -> PullResult<Option<ClaimReply>> {
        Ok(Some(match receipt.phase {
            Phase::Expired => ClaimReply::Expired,
            Phase::Superseded => ClaimReply::Superseded,
            Phase::Completed => {
                let completion = receipt.completion.as_ref().ok_or(PullError::Retryable(
                    "selected completion receipt is missing",
                ))?;
                ClaimReply::Completed {
                    generation: receipt.generation,
                    final_state: completion.state.clone(),
                    accepted_at: completion.accepted_at,
                }
            }
            Phase::Cancelled => ClaimReply::Cancelled,
            Phase::Active => return Ok(None),
        }))
    }

    // None identifies an ended reader hold that needs a selected Flow transition.
    async fn read_grant(
        &self,
        state: &PullState,
        receipt: &Receipt,
        fold: &FoldState,
    ) -> PullResult<Option<ClaimReply>> {
        if let Some(reply) = Self::settled_claim_reply(receipt)? {
            return Ok(Some(reply));
        }
        if receipt.deadline <= (self.clock)() {
            return Ok(Some(ClaimReply::Expired));
        }
        if state.permits.get(receipt.permit) != Some(&Some(receipt.generation)) {
            return Err(PullError::Retryable(
                "selected receipt has no execution permit",
            ));
        }
        let row = &receipt.dispatch;
        let task = receipt
            .task(fold)
            .filter(|task| receipt.matches_task(task))
            .ok_or(PullError::Retryable(
                "selected receipt has no matching task attempt",
            ))?;
        let run = fold
            .runs
            .get(&row.run_id)
            .ok_or(PullError::Retryable("selected run is missing"))?;
        if run.cancel_requested {
            return Ok(Some(ClaimReply::Cancelled));
        }
        state.accepted_identity(run)?;
        let token_expires_at = receipt.granted_at + CALLBACK_TOKEN_TTL;
        let mut envelope = dispatch_envelope_for_attempt(
            DispatchEnvelopeSpec {
                tenant_id: self.storage.tenant_id().into(),
                workspace_id: self.storage.workspace_id().into(),
                run_id: row.run_id.clone(),
                task_key: row.task_key.clone(),
                attempt: row.attempt,
                attempt_id: row.attempt_id.clone(),
                dispatch_id: row.dispatch_id.clone(),
                worker_queue: row.worker_queue.clone(),
                callback_base_url: self.config.callback_base_url.expose().clone(),
                task_token: self.capability(receipt),
                token_expires_at,
            },
            Some(task),
        );
        populate_accepted_payload(&self.storage, run, &mut envelope).await?;
        let mut deadline = receipt.deadline;
        let mut start_before = receipt.start_before;
        if let Some(snapshot) = accepted_delta_snapshot(&envelope.payload)? {
            let Some(until) = self.snapshot_hold_deadline(&run.plan_id, &snapshot).await? else {
                return Ok(None);
            };
            deadline = deadline.min(until);
            start_before = start_before.min(until);
            if until <= (self.clock)() {
                return Ok(None);
            }
        }
        if deadline <= (self.clock)() {
            return Ok(Some(ClaimReply::Expired));
        }
        Ok(Some(ClaimReply::Granted {
            grant: Box::new(ClaimGrant {
                generation: receipt.generation,
                permit: receipt.permit,
                start_before,
                lease_expires_at: deadline,
                envelope,
            }),
        }))
    }

    async fn snapshot_hold_deadline(
        &self,
        plan_id: &str,
        snapshot: &ManagedDeltaSnapshotBinding,
    ) -> PullResult<Option<DateTime<Utc>>> {
        let (scope, check) = self.snapshot_hold.as_ref().ok_or(PullError::Retryable(
            "managed Delta reader hold owner unavailable",
        ))?;
        if scope != &snapshot.key.workspace {
            return Err(PullError::Conflict(
                "managed Delta reader hold workspace mapping changed",
            ));
        }
        check(&self.storage, plan_id, snapshot, (self.clock)()).await
    }

    async fn settle_ended_snapshot_claim(
        &self,
        deadline: TokioInstant,
        request: &str,
        observed: &Receipt,
    ) -> PullResult<ClaimReply> {
        self.transact(deadline, true, None, |fold, state, now, _| {
            let receipt = state
                .receipts
                .get(request)
                .ok_or(PullError::Retryable("selected claim disappeared"))?;
            if receipt.session != observed.session || receipt.generation != observed.generation {
                return Err(PullError::Conflict("selected claim ownership changed"));
            }
            if let Some(reply) = Self::settled_claim_reply(receipt)? {
                return Ok(Decision::unchanged(reply));
            }
            let (phase, events) = self.ended_snapshot_facts(fold, receipt, now)?;
            let reply = if phase == Phase::Cancelled {
                ClaimReply::Cancelled
            } else {
                ClaimReply::Expired
            };
            state.release(request, phase, now)?;
            Ok(Decision::changed(reply, events, None).with_callback_receipt(request.into()))
        })
        .await
        .map(|selected| selected.value)
    }

    fn ended_snapshot_facts(
        &self,
        fold: &FoldState,
        receipt: &Receipt,
        now: DateTime<Utc>,
    ) -> PullResult<(Phase, Vec<OrchestrationEvent>)> {
        const REASON: &str = "managed Delta reader hold ended";
        let run_id = &receipt.dispatch.run_id;
        let run = fold.runs.get(run_id).ok_or(PullError::RunNotFound)?;
        let mut events = Vec::new();
        if !run.cancel_requested && !run.state.is_terminal() {
            events.push(self.event(
                OrchestrationEventData::RunCancelRequested {
                    run_id: run_id.clone(),
                    reason: Some(REASON.into()),
                    requested_by: "flow/managed-delta-reader-hold".into(),
                },
                now,
            ));
        }
        if receipt.started_at.is_some() {
            let task = receipt
                .task(fold)
                .ok_or(PullError::Retryable("selected attempt is missing"))?;
            let mut finish = Self::finish_fact(fold, task, receipt, TaskOutcome::Cancelled, None)?;
            if let OrchestrationEventData::TaskCompletionRecorded { error_message, .. } =
                &mut finish
            {
                *error_message = Some(REASON.into());
            }
            events.push(self.event(finish, now));
        }
        let phase = if run.cancel_requested {
            Phase::Cancelled
        } else {
            Phase::Expired
        };
        Ok((phase, events))
    }

    fn capability_mac(&self, receipt: &Receipt) -> Hmac<Sha256> {
        let mut mac = hmac(self.config.claim_key.expose());
        mac.update(b"arco/flow/worker-pull/capability/v1");
        mac.update(&receipt.generation.to_be_bytes());
        mac.update(&receipt.dispatch.attempt.to_be_bytes());
        for value in [
            self.storage.tenant_id(),
            self.storage.workspace_id(),
            &receipt.session,
            &receipt.dispatch.dispatch_id,
            &receipt.dispatch.run_id,
            &receipt.dispatch.task_key,
            &receipt.dispatch.attempt_id,
        ] {
            mac.update(&value.len().to_be_bytes());
            mac.update(value.as_bytes());
        }
        mac
    }

    fn capability(&self, receipt: &Receipt) -> String {
        format!(
            "{}.{}",
            receipt.generation,
            hex::encode(self.capability_mac(receipt).finalize().into_bytes())
        )
    }

    /// Opts an isolated worker-pull host into claiming its workspace pointer on lock acquisition.
    ///
    /// All writers for the scope must support claimed pointers and this host needs a
    /// backend with body-bound CAS reads for the pointer and lock. An ambiguous lock acquisition can leave the
    /// lock held until TTL, since the host cannot assume it won.
    #[must_use]
    pub fn with_pointer_takeover_fence(mut self) -> Self {
        self.pointer_claim_enabled = true;
        self
    }

    /// Reports whether this host takes the workspace pointer claim in each transaction.
    #[doc(hidden)]
    #[must_use]
    pub fn pointer_claims_enabled(&self) -> bool {
        self.pointer_claim_enabled
    }

    fn invocation_deadline() -> TokioInstant {
        TokioInstant::now() + OPERATION_TIMEOUT
    }

    async fn before<T>(deadline: TokioInstant, future: impl Future<Output = T>) -> PullResult<T> {
        if TokioInstant::now() >= deadline {
            return Err(PullError::Retryable("worker-pull invocation timed out"));
        }
        tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| PullError::Retryable("worker-pull invocation timed out"))
    }

    fn event(&self, data: OrchestrationEventData, now: DateTime<Utc>) -> OrchestrationEvent {
        OrchestrationEvent::new_with_timestamp(
            self.storage.tenant_id(),
            self.storage.workspace_id(),
            data,
            now,
        )
    }

    async fn transact<T>(
        &self,
        deadline: TokioInstant,
        sequence: bool,
        mut preloaded: Option<(OrchestrationManifest, FoldState)>,
        mut decide: impl FnMut(
            &FoldState,
            &mut PullState,
            DateTime<Utc>,
            u64,
        ) -> PullResult<Decision<T>>,
    ) -> PullResult<SelectedPull<T>> {
        // Recovering the lock floor and claiming the pointer both write.
        self.compactor.require_unprotected_mode("worker pull")?;
        let lock = DistributedLock::new(
            self.storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id());
        let work_deadline = deadline - LOCK_RELEASE_RESERVE;
        let lock = if self.pointer_claim_enabled {
            lock.with_acquisition_identity()
        } else {
            lock
        };
        for _ in 0..3 {
            let guard = Self::before(work_deadline, async {
                if self.pointer_claim_enabled
                    && let Some(floor) = prepare_lock_floor(&self.storage).await?
                {
                    return lock
                        .try_acquire_after(DEFAULT_LOCK_TTL, floor)
                        .await?
                        .ok_or(PullError::Retryable(
                            "orchestration lock changed after floor recovery",
                        ));
                }
                Ok(lock.acquire(DEFAULT_LOCK_TTL, 8).await?)
            })
            .await??;
            let result = Self::before(
                work_deadline,
                Box::pin(async {
                    let claim = if self.pointer_claim_enabled {
                        Some(self.claim_pointer(&guard).await?)
                    } else {
                        None
                    };
                    self.transact_locked(
                        sequence,
                        guard.fencing_token().sequence(),
                        claim,
                        preloaded.take(),
                        &mut decide,
                    )
                    .await
                }),
            )
            .await;
            // Keep the guard outside the canceled work so one-shot hosts can await release.
            Self::before(deadline, guard.release()).await??;
            let result = result?;
            if !self.pointer_claim_enabled
                && matches!(&result, Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message }))) if message == PULL_RECHECK)
            {
                continue;
            }
            return result;
        }
        Err(PullError::Retryable(
            "worker-pull publication kept changing",
        ))
    }

    /// Claims the selected pointer, and returns the manifest that it selects.
    ///
    /// The manifest is read before the claim is written, so a workspace that this
    /// build refuses keeps its pointer. The claim changes no logical byte, so the
    /// caller uses this manifest instead of reading it again.
    async fn claim_pointer<'a>(
        &self,
        guard: &'a LockGuard<dyn StorageBackend>,
    ) -> crate::error::Result<(ClaimedPointer<'a>, OrchestrationManifest)> {
        refuse_durable_push_journal(&self.storage).await?;
        let mut selected = None;
        // Worker pull refused protected mode before it took the lock.
        let ordinary = WorkspaceMode::UNPROTECTED;
        let claim =
            ClaimedPointer::acquire_checked(&self.storage, ordinary, guard, async |pointer| {
                selected = Some(
                    self.compactor
                        .manifest_for_pointer(&pointer.logical)
                        .await?,
                );
                Ok(())
            })
            .await?;
        let manifest = selected
            .ok_or_else(|| Error::configuration("pointer claim did not read its manifest"))?;
        Ok((claim, manifest))
    }

    fn validate_authority(&self, fold: &FoldState, authority: &PullState) -> PullResult<()> {
        if authority.config_id != self.config_id || authority.permits.len() != self.config.permits {
            return Err(PullError::Conflict(
                "worker-pull host configuration changed",
            ));
        }
        let history_scan_budget = MAX_TASKS;
        #[cfg(test)]
        let history_scan_budget = if self.fixture_split_history {
            history_budget::FIXTURE_HISTORY_TASKS
        } else {
            history_scan_budget
        };
        if fold.tasks.len() > history_scan_budget
            || authority.receipts.len() > MAX_RECEIPTS
            || authority.accepted_runs.len() > history_scan_budget
            || fold.dispatch_outbox.len() > history_scan_budget
        {
            return Err(PullError::Retryable(
                "worker-pull authority exceeded its scan budget",
            ));
        }
        authority.validate(fold)
    }

    async fn load_locked_projection(
        &self,
        preloaded: Option<(OrchestrationManifest, FoldState)>,
        claimed: Option<(&ClaimedPointer<'_>, OrchestrationManifest)>,
    ) -> crate::error::Result<(OrchestrationManifest, FoldState)> {
        if let Some((claim, manifest)) = claimed {
            let fold = self.compactor.load_manifest_projection(&manifest).await?;
            claim.verify(&self.storage, &claim.version).await?;
            return Ok((manifest, fold));
        }
        if let Some((prior, fold)) = preloaded
            && let Some(current) = self.compactor.selected_worker_pull_manifest().await?
        {
            let fold = if current.manifest_id == prior.manifest_id
                && current.revision_ulid == prior.revision_ulid
                && current.shares_projection(&prior)
            {
                fold
            } else {
                self.compactor.load_manifest_projection(&current).await?
            };
            Ok((current, fold))
        } else {
            self.compactor.load_state_for_legacy_effects().await
        }
    }

    async fn transact_locked<T>(
        &self,
        sequence: bool,
        fence: u64,
        claimed: Option<(ClaimedPointer<'_>, OrchestrationManifest)>,
        preloaded: Option<(OrchestrationManifest, FoldState)>,
        decide: &mut impl FnMut(
            &FoldState,
            &mut PullState,
            DateTime<Utc>,
            u64,
        ) -> PullResult<Decision<T>>,
    ) -> PullResult<SelectedPull<T>> {
        let (claim, claimed_manifest) = claimed.unzip();
        let claim = claim.as_ref();
        let (manifest, fold) =
            Box::pin(self.load_locked_projection(preloaded, claim.zip(claimed_manifest))).await?;
        let mut authority = manifest
            .worker_pull
            .clone()
            .unwrap_or_else(|| self.initial_state());
        self.validate_authority(&fold, &authority)?;
        // Fail closed on a marked acceptance whose selected wake binding is incomplete.
        authority
            .validate_wakes(&self.storage, &manifest, self.config.claim_key.expose())
            .await?;
        #[cfg(test)]
        self.load_fixture_terminal_runs(&fold, &mut authority)
            .await?;
        let now = (self.clock)();
        let mut decision = decide(&fold, &mut authority, now, fence)?;
        authority.require_acknowledgement_capability(&manifest)?;
        #[cfg(test)]
        self.check_fixture_update(&manifest, &fold, &mut authority, &mut decision)
            .await?;
        set_heartbeat_version(&manifest, &mut decision.events);
        if !decision.changed && manifest.uses_worker_pull() {
            if let Some(claim) = claim {
                claim.verify(&self.storage, &claim.version).await?;
            }
            return Ok(SelectedPull {
                value: decision.value,
                manifest,
                projection: Some(fold),
            });
        }
        if sequence {
            sequence_events(&mut decision.events, &manifest, now)?;
        }
        let preloaded_projection = manifest.uses_worker_pull().then_some((&manifest, &fold));
        let reuse_after_publish = decision.events.is_empty() && preloaded_projection.is_some();
        let update = PullUpdate {
            state: authority,
            events: decision.events,
            expected_revision: manifest
                .uses_worker_pull()
                .then(|| manifest.revision_ulid.clone()),
            preloaded_projection,
            valid_before: decision.valid_before,
            clock: self.clock.clone(),
            pointer_claim: claim,
            binding_key: self.config.claim_key.clone(),
            selected_terminal_replay: self.selected_terminal_replay,
            capability: decision.capability,
        };
        let (published, compacted_projection) = self
            .compactor
            .compact_worker_pull(
                &update,
                fence,
                matches!(decision.readback, Readback::CompactedProjection),
            )
            .await?;
        let selected = self
            .compactor
            .read_worker_pull_manifest(&published, claim)
            .await?
            .ok_or(PullError::Retryable(
                "worker-pull revision needs visible readback",
            ))?;
        let projection = match decision.readback {
            Readback::CallbackReceipt(request) => {
                update.verify_callback_receipt(&selected, &request)?;
                None
            }
            Readback::CompactedProjection => {
                let (_, fold) = compacted_projection
                    .filter(|(proposal, _)| {
                        selected.epoch == proposal.epoch && selected.shares_projection(proposal)
                    })
                    .ok_or(PullError::Retryable(
                        "worker-pull selected projection differs from the proposal",
                    ))?;
                Some(fold)
            }
            Readback::Projection
                if reuse_after_publish && selected.shares_projection(&manifest) =>
            {
                Some(fold)
            }
            Readback::Projection => Some(self.compactor.load_manifest_projection(&selected).await?),
        };
        if let Some(claim) = claim {
            claim
                .verify(&self.storage, &published.pointer_version)
                .await?;
        }
        Ok(SelectedPull {
            value: decision.value,
            manifest: selected,
            projection,
        })
    }
}

struct PullPlan<'a> {
    run_id: &'a str,
    plan_id: &'a str,
    key: &'a str,
    task_count: usize,
    retry_policy: Option<&'static str>,
}

fn validate_pull_plan(plan: &AcceptedRunPlan) -> PullResult<PullPlan<'_>> {
    let [
        run_event @ OrchestrationEvent {
            data:
                OrchestrationEventData::RunTriggered {
                    run_id,
                    plan_id,
                    labels,
                    ..
                },
            ..
        },
        plan_event @ OrchestrationEvent {
            data: OrchestrationEventData::PlanCreated { tasks, .. },
            ..
        },
    ] = plan.events.as_slice()
    else {
        return Err(PullError::Invalid(
            "expected a frozen Flow run and task plan",
        ));
    };
    let retry_policy = pull_retry_policy(plan.version, labels)?;
    if !valid_id(run_id)
        || tasks.is_empty()
        || tasks.len() > MAX_TASKS
        || tasks.iter().any(|task| task.heartbeat_timeout_sec == 0)
        || run_event.event_id >= plan_event.event_id
        || plan.events.iter().any(|event| {
            event.event_id.parse::<Ulid>().is_err()
                || event.idempotency_key != event.data.idempotency_key()
        })
    {
        return Err(PullError::Invalid(
            "invalid local Flow plan or native output requirement",
        ));
    }
    let native_valid = plan.native_delta.as_ref().map_or_else(
        || tasks.iter().all(|task| !task.requires_visible_output),
        |target| {
            tasks
                .iter()
                .filter(|task| task.requires_visible_output)
                .count()
                == 1
                && valid_id(&target.table_id)
                && !target.principal.is_empty()
                && ScopedStorage::validate_path(&target.table_root).is_ok()
                && !target.table_root.is_empty()
                && target
                    .analytical_location
                    .as_ref()
                    .map(Redacted::expose_str)
                    .is_none_or(|location| location.len() <= 1024 && location.starts_with("s3://"))
        },
    );
    if !native_valid {
        return Err(PullError::Invalid("invalid native Delta output plan"));
    }
    let mut keys = BTreeSet::new();
    for task in tasks {
        if task.key.is_empty()
            || task.key.len() > 256
            || task.key.chars().any(char::is_control)
            || !keys.insert(task.key.as_str())
        {
            return Err(PullError::Invalid("invalid or duplicate task key"));
        }
    }
    Ok(PullPlan {
        run_id,
        plan_id,
        key: &run_event.idempotency_key,
        task_count: tasks.len(),
        retry_policy,
    })
}

fn pull_retry_policy(
    version: u32,
    labels: &std::collections::HashMap<String, String>,
) -> PullResult<Option<&'static str>> {
    if labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL) {
        return Err(PullError::Invalid(
            "worker-pull plan supplied its own checksum",
        ));
    }
    match (version, labels.get(RETRY_POLICY_LABEL).map(String::as_str)) {
        (1, None) => Ok(None),
        (2, Some(RIVERS_RETRY_PROFILE)) => Ok(Some(RIVERS_RETRY_PROFILE)),
        _ => Err(PullError::Invalid("unsupported worker-pull retry policy")),
    }
}

fn set_heartbeat_version(manifest: &OrchestrationManifest, events: &mut [OrchestrationEvent]) {
    if crate::orchestration::compactor::manifest_supports(
        manifest,
        crate::orchestration::compactor::LEASE_EXPIRY_V1,
    ) {
        for event in events {
            if matches!(event.data, OrchestrationEventData::TaskHeartbeat { .. }) {
                event.server_heartbeat_version = Some(2);
            }
        }
    }
}

fn sequence_events(
    events: &mut [OrchestrationEvent],
    manifest: &OrchestrationManifest,
    now: DateTime<Utc>,
) -> PullResult<()> {
    let millis = u64::try_from(now.timestamp_millis())
        .map_err(|_| PullError::Retryable("invalid server time"))?;
    let mut last = manifest
        .watermarks
        .last_committed_event_id
        .as_ref()
        .map_or_else(|| Ok(Ulid::nil()), |value| value.parse::<Ulid>())
        .map_err(|_| PullError::Retryable("invalid selected event ID"))?;
    for event in events {
        last = if last.timestamp_ms() < millis {
            Ulid::from_parts(millis, 0)
        } else {
            last.increment()
                .ok_or(PullError::Retryable("selected event ID exhausted"))?
        };
        event.event_id = last.to_string();
    }
    Ok(())
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[allow(clippy::expect_used)]
fn hmac(key: &[u8; 32]) -> Hmac<Sha256> {
    Hmac::new_from_slice(key).expect("HMAC accepts a 32-byte key")
}
