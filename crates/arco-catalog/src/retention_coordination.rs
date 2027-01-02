//! Durable exclusion between retained-root publication and mutating GC runs.

mod bounded;
#[cfg(test)]
mod epoch_tests;
pub(crate) mod hold_intent;
mod restore_intent;
pub(crate) use bounded::{BoundedMutation, RetainedPointerSend};
pub(crate) use restore_intent::ArmedRestorePublicationIntent;

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use arco_core::lock::{DistributedLock, LockGuard};
use arco_core::managed_delta_snapshot::is_snapshot_digest;
use arco_core::{
    AuthorityRoot, AuthorityScope, RootStorage, ScopedStorage, StorageBackend, WritePrecondition,
    WriteResult,
};

use self::hold_intent::ArmedHoldPublicationIntent;
use crate::error::{CatalogError, Result};
use crate::managed_delta_holds::load::require_witness_after_enrollment;
use crate::managed_delta_holds::{
    ENROLLMENT_PATH, ENROLLMENT_VERSION, HOLD_SET_VERSION, MAX_INTEGER, has_portable_integers,
    is_ulid, require,
};
use crate::workspace_io_budget::WorkspaceIoBudget;
use crate::workspace_snapshot::{
    RETENTION_GC_LOCK_MAX_RETRIES, RETENTION_GC_LOCK_PATH, RETENTION_GC_LOCK_TTL,
};

const RECORD_TYPE: &str = "arco.retention_mutation_epoch";
const VERSION: u32 = 1;
const ARMED_RESTORE_VERSION: u32 = 2;
// Version 3 belongs to draft #675 and is never accepted.
const WITNESS_VERSION: u32 = 4;
/// The one workspace-scoped durable exclusion record.
pub const RETENTION_MUTATION_EPOCH_PATH: &str = "retention/coordination/mutation-epoch.json";

/// How long a generation-fenced control GC epoch must be in flight before a later lease
/// holder may adopt (settle) it without an operator decision.
///
/// Generous relative to the 30s retention lease: a live pass renews nothing
/// after its claim, so this is not a liveness signal on its own -- adoption
/// additionally requires the adopting caller to hold the durable retention
/// lease, which proves the recorded holder does not.
pub const STALE_RECLAMATION_EPOCH_MIN_AGE_SECS: i64 = 600;

/// Identity of a stale in-flight epoch that a recovery path settled.
///
/// Returned so the caller can surface an audit trail: recovery always
/// discards another operation's exclusion record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredRetentionEpoch {
    /// The durable epoch number that was settled.
    pub epoch: u64,
    /// Lock holder that claimed the epoch and never settled it.
    pub holder_id: String,
    /// Operation class the dead holder was running.
    pub operation_kind: RetentionMutationKind,
    /// Operation identity the dead holder recorded.
    pub operation_id: String,
    /// When the dead holder claimed the epoch.
    pub started_at: DateTime<Utc>,
    /// How long the record had been in flight when it was settled.
    pub in_flight_for_secs: i64,
    /// True when an operator forced recovery rather than automated adoption.
    pub operator_override: bool,
}

/// The bounded set of operations allowed to mutate retention-visible state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetentionMutationKind {
    /// Publication of a catalog checkpoint retained root.
    CatalogCheckpointPublish,
    /// First publication of a workspace snapshot's retained root.
    WorkspaceSnapshotFinalize,
    /// Retry of a workspace snapshot publication.
    WorkspaceSnapshotRetry,
    /// First publication of a workspace export's retained root.
    WorkspaceExportFinalize,
    /// Retry of a workspace export publication.
    WorkspaceExportRetry,
    /// Application of a workspace restore plan.
    WorkspaceRestoreApply,
    /// Legacy catalog garbage collection; delayed deletes require operator recovery.
    CatalogGc,
    /// Control authority GC with a generation fence and exact-version revalidation.
    ControlGc,
    /// Immutable reference publication in a tenant identity root.
    IdentityReferencePublish,
    /// Activation of a descriptor-identified internal maintenance retention root.
    MaintenanceRootPublish,
    /// Selects or releases a bounded managed Delta reader hold.
    ManagedDeltaReaderHold,
    /// One publication of the managed Delta hold set. It may write the set only after it
    /// armed its exact intent, so an unarmed claim proves that nothing was sent.
    ManagedDeltaHoldPublish,
    /// Explicit, version-fenced reader hold metadata reclamation in memory.
    ManagedDeltaReaderHoldReclamation,
    /// A reconciler repair pass deleting orphaned or superseded artifacts
    /// (reclamation only).
    CatalogRepair,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RetentionMutationState {
    InFlight,
    Idle,
}

const ARMED_EPOCH_LIMIT: usize = 256 * 1024;
const RETAINED_POINTER_LIMIT: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RetainedPointerIntentPrecondition {
    DoesNotExist {},
    MatchesVersion { version: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArmedRetainedPointerIntent {
    pub(crate) intent_type: String,
    pub(crate) version: u32,
    pub(crate) domain: String,
    pub(crate) pointer_path: String,
    pub(crate) reference_key_hex: String,
    pub(crate) expected_pointer_json: String,
    pub(crate) expected_pointer_raw_sha256: String,
    pub(crate) precondition: RetainedPointerIntentPrecondition,
}

impl ArmedRetainedPointerIntent {
    fn validate(&self) -> Result<()> {
        if self.intent_type != "arco.retained-source.pointer-intent" || self.version != 1 {
            return Err(validation("unsupported retained pointer intent envelope"));
        }
        crate::state_store::StateScope::new("tenant", "workspace", &self.domain).validate()?;
        if self.pointer_path
            != format!(
                "control/v1/domains/{}/retained/v1/current.json",
                self.domain
            )
        {
            return Err(validation(
                "retained pointer intent names a different selector",
            ));
        }
        if self.reference_key_hex.len() != 64
            || !self
                .reference_key_hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(validation(
                "retained pointer intent has an invalid reference key",
            ));
        }
        if self.expected_pointer_json.is_empty()
            || self.expected_pointer_json.len() > RETAINED_POINTER_LIMIT
        {
            return Err(validation(
                "retained pointer intent exceeds its pointer size limit",
            ));
        }
        if hex::encode(Sha256::digest(self.expected_pointer_json.as_bytes()))
            != self.expected_pointer_raw_sha256
        {
            return Err(validation("retained pointer intent checksum mismatch"));
        }
        if let RetainedPointerIntentPrecondition::MatchesVersion { version } = &self.precondition
            && (version.is_empty() || version.len() > 4096 || version.chars().any(char::is_control))
        {
            return Err(validation(
                "retained pointer intent requires a bounded nonempty version",
            ));
        }
        Ok(())
    }
}

/// The identity of the last settled hold set of an enrolled workspace.
///
/// Every path copies it. Only enrollment and the settlement of a hold publication,
/// which do not exist yet, may set another one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldSetWitness {
    pub(crate) allocation_id: uuid::Uuid,
    pub(crate) generation: u64,
    pub(crate) publication_id: String,
    pub(crate) root_sha256: String,
}

impl HoldSetWitness {
    fn validate(&self) -> Result<()> {
        require(
            !self.allocation_id.is_nil()
                && (1..=MAX_INTEGER).contains(&self.generation)
                && is_ulid(&self.publication_id)
                && is_snapshot_digest(&self.root_sha256),
            "invalid hold set witness in the retention mutation epoch",
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionMutationEpochRecord {
    record_type: String,
    version: u32,
    epoch: u64,
    state: RetentionMutationState,
    holder_id: String,
    operation_kind: RetentionMutationKind,
    operation_id: String,
    started_at: DateTime<Utc>,
    completed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    armed_retained_pointer: Option<ArmedRetainedPointerIntent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    armed_restore_publication: Option<Box<ArmedRestorePublicationIntent>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold_set_witness: Option<HoldSetWitness>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    armed_hold_publication: Option<Box<ArmedHoldPublicationIntent>>,
}

impl RetentionMutationEpochRecord {
    const fn has_armed_intent(&self) -> bool {
        self.armed_retained_pointer.is_some()
            || self.armed_restore_publication.is_some()
            || self.armed_hold_publication.is_some()
    }

    fn in_flight(
        epoch: u64,
        holder_id: impl Into<String>,
        operation_kind: RetentionMutationKind,
        operation_id: impl Into<String>,
        hold_set_witness: Option<HoldSetWitness>,
    ) -> Result<Self> {
        let record = Self {
            record_type: RECORD_TYPE.to_string(),
            version: VERSION,
            epoch,
            state: RetentionMutationState::InFlight,
            holder_id: holder_id.into(),
            operation_kind,
            operation_id: operation_id.into(),
            started_at: wall_clock(),
            completed_at: None,
            armed_retained_pointer: None,
            armed_restore_publication: None,
            hold_set_witness,
            armed_hold_publication: None,
        }
        .with_derived_version();
        record.validate()?;
        Ok(record)
    }

    /// Every version has the same limit in a workspace, but only these records have it in every
    /// root. See [`decode_scoped_record`].
    const fn is_bounded(&self) -> bool {
        self.has_armed_intent() || self.hold_set_witness.is_some()
    }

    /// The one rule for the version. No path assigns it in another way.
    const fn derived_version(&self) -> u32 {
        if self.hold_set_witness.is_some() {
            WITNESS_VERSION
        } else if self.armed_restore_publication.is_some() {
            ARMED_RESTORE_VERSION
        } else {
            VERSION
        }
    }

    /// Call this after every change of an armed intent.
    fn with_derived_version(mut self) -> Self {
        self.version = self.derived_version();
        self
    }

    /// Call this before every write that replaces a record which this invocation did not claim.
    async fn require_after_enrollment(
        &self,
        storage: &RootStorage,
        budget: &mut WorkspaceIoBudget,
    ) -> Result<()> {
        let (Some(witness), Some(storage)) = (&self.hold_set_witness, storage.as_legacy_scoped())
        else {
            return Ok(());
        };
        let in_flight = self.state == RetentionMutationState::InFlight;
        require_witness_after_enrollment(storage, witness, self.epoch, in_flight, budget).await
    }

    fn completed(&self) -> Result<Self> {
        if self.has_armed_intent() {
            return Err(validation(
                "armed publication requires exact publication reconciliation",
            ));
        }
        let completed_at = wall_clock().max(self.started_at);
        let record = Self {
            state: RetentionMutationState::Idle,
            completed_at: Some(completed_at),
            ..self.clone()
        };
        record.validate()?;
        Ok(record)
    }

    fn validate(&self) -> Result<()> {
        if self.record_type != RECORD_TYPE || self.version != self.derived_version() {
            return Err(validation("unsupported retention mutation epoch envelope"));
        }
        if self.epoch == 0 {
            return Err(validation("retention mutation epoch must be positive"));
        }
        if let Some(witness) = &self.hold_set_witness {
            witness.validate()?;
        }
        if let Some(intent) = &self.armed_restore_publication {
            if self.state != RetentionMutationState::InFlight
                || self.operation_kind != RetentionMutationKind::WorkspaceRestoreApply
                || self.armed_retained_pointer.is_some()
            {
                return Err(validation(
                    "restore publication intent requires an exclusive in-flight restore epoch",
                ));
            }
            intent.validate()?;
        }
        if let Some(intent) = &self.armed_retained_pointer {
            if self.state != RetentionMutationState::InFlight
                || !matches!(
                    self.operation_kind,
                    RetentionMutationKind::WorkspaceSnapshotFinalize
                        | RetentionMutationKind::WorkspaceSnapshotRetry
                )
            {
                return Err(validation(
                    "retained pointer intent requires an in-flight snapshot epoch",
                ));
            }
            intent.validate()?;
        }
        if let Some(intent) = &self.armed_hold_publication {
            require(
                self.hold_set_witness.is_some()
                    && self.state == RetentionMutationState::InFlight
                    && self.operation_kind == RetentionMutationKind::ManagedDeltaHoldPublish
                    && self.armed_retained_pointer.is_none()
                    && self.armed_restore_publication.is_none(),
                "hold publication intent requires an exclusive in-flight hold epoch with a witness",
            )?;
            intent.validate()?;
        }
        validate_identity(&self.holder_id, "holder_id")?;
        validate_identity(&self.operation_id, "operation_id")?;
        // The operation ID becomes the batch ID of the hold set and of its barrier.
        require(
            self.operation_kind != RetentionMutationKind::ManagedDeltaHoldPublish
                || is_ulid(&self.operation_id),
            "hold publication needs a canonical ULID as its operation ID",
        )?;
        match (self.state, self.completed_at) {
            (RetentionMutationState::InFlight, None) => {}
            (RetentionMutationState::Idle, Some(completed_at))
                if completed_at >= self.started_at => {}
            (RetentionMutationState::InFlight, Some(_)) => {
                return Err(validation(
                    "in-flight retention mutation epoch cannot be completed",
                ));
            }
            (RetentionMutationState::Idle, None) => {
                return Err(validation(
                    "idle retention mutation epoch requires completion evidence",
                ));
            }
            (RetentionMutationState::Idle, Some(_)) => {
                return Err(validation(
                    "retention mutation epoch completion precedes its claim",
                ));
            }
        }
        Ok(())
    }
}

/// An invocation-local capability for mutations covered by one durable epoch.
pub struct RetentionMutationEpoch {
    storage: RootStorage,
    record: RetentionMutationEpochRecord,
    claimed_version: String,
    uncertain_mutation: bool,
}

impl RetentionMutationEpoch {
    pub(crate) const fn epoch(&self) -> u64 {
        self.record.epoch
    }
}

impl RetentionMutationEpoch {
    /// Claims the exact durable epoch while the caller owns the distributed lock.
    ///
    /// The lock is re-proved once after the claim. From that point until
    /// settlement, the durable in-flight record is the exclusion boundary; a
    /// later lease holder must observe it and abort without product mutation.
    ///
    /// One narrow exception keeps a dead holder from wedging the workspace
    /// forever: an aged in-flight `ControlGc` epoch whose holder provably no
    /// longer owns the retention lease is adopted and settled first (see
    /// `adopt_stale_reclamation_epoch`). Every other in-flight record still
    /// fails closed and requires `recover_stale_retention_epoch`.
    pub(crate) async fn claim(
        storage: RootStorage,
        guard: &mut LockGuard<RootStorage>,
        operation_kind: RetentionMutationKind,
        operation_id: impl Into<String>,
    ) -> Result<Self> {
        Self::claim_inner(
            storage,
            guard,
            operation_kind,
            operation_id.into(),
            false,
            None,
        )
        .await
    }

    pub(crate) async fn claim_workspace(
        storage: ScopedStorage,
        guard: &mut LockGuard<ScopedStorage>,
        operation_kind: RetentionMutationKind,
        operation_id: impl Into<String>,
    ) -> Result<Self> {
        Self::claim_inner(
            storage.into(),
            guard,
            operation_kind,
            operation_id.into(),
            false,
            None,
        )
        .await
    }

    /// Replays only an independently authenticated, immutable maintenance-root
    /// operation. Replacing the epoch fences the old holder's delayed settlement;
    /// every delayed root PUT still has identical bytes and an immutable condition.
    pub(crate) async fn claim_maintenance_root(
        storage: RootStorage,
        guard: &mut LockGuard<RootStorage>,
        job_id: &str,
        execution_admission: Option<(DateTime<Utc>, DateTime<Utc>)>,
    ) -> Result<Self> {
        Self::claim_inner(
            storage,
            guard,
            RetentionMutationKind::MaintenanceRootPublish,
            job_id.into(),
            true,
            execution_admission,
        )
        .await
    }

    async fn claim_inner<S: StorageBackend + ?Sized>(
        storage: RootStorage,
        guard: &mut LockGuard<S>,
        operation_kind: RetentionMutationKind,
        operation_id: String,
        replay_maintenance_root: bool,
        execution_admission: Option<(DateTime<Utc>, DateTime<Utc>)>,
    ) -> Result<Self> {
        let mut original_submission = None;
        let mut witness = None;
        let (epoch, precondition) = match storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await? {
            None => (1, WritePrecondition::DoesNotExist),
            Some(meta) => {
                let previous_bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?;
                let previous = decode_scoped_record(&previous_bytes, storage.scope())?;
                previous
                    .require_after_enrollment(&storage, &mut WorkspaceIoBudget::new())
                    .await?;
                witness.clone_from(&previous.hold_set_witness);
                let mut observed_version = meta.version;
                let identical_root = replay_maintenance_root
                    && operation_kind == RetentionMutationKind::MaintenanceRootPublish
                    && previous.operation_kind == operation_kind
                    && previous.operation_id == operation_id;
                if identical_root && previous.state == RetentionMutationState::InFlight {
                    original_submission = Some(previous.started_at);
                }
                if previous.state == RetentionMutationState::InFlight && !identical_root {
                    match adopt_stale_reclamation_epoch(
                        &storage,
                        guard,
                        &previous,
                        &observed_version,
                        wall_clock(),
                    )
                    .await?
                    {
                        Some(settled_version) => observed_version = settled_version,
                        None => {
                            return Err(CatalogError::PreconditionFailed {
                                message: "a retention mutation epoch is already in flight"
                                    .to_string(),
                            });
                        }
                    }
                }
                let epoch =
                    previous
                        .epoch
                        .checked_add(1)
                        .ok_or_else(|| CatalogError::CasFailed {
                            message: "durable retention mutation epoch is exhausted".to_string(),
                        })?;
                (epoch, WritePrecondition::MatchesVersion(observed_version))
            }
        };
        if witness.is_none() && has_hold_set(storage.scope()) {
            require_no_enrollment(storage.head_raw(ENROLLMENT_PATH).await?.as_ref())?;
        }
        let mut record = RetentionMutationEpochRecord::in_flight(
            epoch,
            guard.holder_id(),
            operation_kind,
            operation_id,
            witness,
        )?;
        // New maintenance claims use the same effective clock as worker admission.
        // Repeated exact repair retains proof of the original submission.
        let admission =
            execution_admission.map(|(now, deadline)| (now.max(record.started_at), deadline));
        if let Some(started_at) = original_submission.or_else(|| admission.map(|(now, _)| now)) {
            record.started_at = started_at;
        }
        let bytes = encode_record(&record)?;
        if admission.is_some_and(|(now, deadline)| now.max(wall_clock()) >= deadline) {
            return Err(CatalogError::PreconditionFailed {
                message: "maintenance execution expired before root submission".into(),
            });
        }

        let claimed_version = match storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                Bytes::from(bytes),
                precondition,
            )
            .await?
        {
            WriteResult::Success { version } => version,
            WriteResult::PreconditionFailed { .. } => {
                return Err(CatalogError::CasFailed {
                    message: "retention mutation epoch claim lost CAS".to_string(),
                });
            }
        };

        guard.extend(RETENTION_GC_LOCK_TTL).await.map_err(|error| {
            CatalogError::PreconditionFailed {
                message: format!(
                    "retention coordination lease was lost after durable epoch claim: {error}"
                ),
            }
        })?;

        Ok(Self {
            storage,
            record,
            claimed_version,
            uncertain_mutation: false,
        })
    }

    /// Creates an immutable publication object, reconciling only exact bytes.
    /// A cancelled request or an unresolved transport error keeps the epoch in
    /// flight. A later exact write never clears an earlier uncertain mutation.
    pub(crate) async fn put_immutable_reconciled(
        &mut self,
        path: &str,
        bytes: Bytes,
    ) -> Result<()> {
        let previously_uncertain = self.uncertain_mutation;
        self.uncertain_mutation = true;
        match self
            .storage
            .put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await
        {
            Ok(WriteResult::Success { .. }) => {
                self.uncertain_mutation = previously_uncertain;
                Ok(())
            }
            Ok(WriteResult::PreconditionFailed { .. }) => {
                // The failed precondition is terminal, but cancellation of its
                // readback must still leave the invocation unresolved.
                let readback = self.storage.get_raw(path).await;
                self.uncertain_mutation = previously_uncertain;
                if readback? == bytes {
                    Ok(())
                } else {
                    Err(CatalogError::PreconditionFailed {
                        message: format!("immutable object conflict at {path}"),
                    })
                }
            }
            Err(error) => {
                if self
                    .storage
                    .get_raw(path)
                    .await
                    .is_ok_and(|visible| visible == bytes)
                {
                    self.uncertain_mutation = previously_uncertain;
                    Ok(())
                } else {
                    Err(error.into())
                }
            }
        }
    }

    /// Awaits an implementation-owned mutation whose storage calls cannot be
    /// individually wrapped at this module boundary.
    ///
    /// An error is conservatively treated as an uncertain mutation outcome.
    pub(crate) async fn run_external_mutation<T, F>(&mut self, mutation: F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        match mutation.await {
            Ok(value) => Ok(value),
            Err(error) => {
                self.uncertain_mutation = true;
                Err(error)
            }
        }
    }

    /// Conservatively keeps this epoch in flight when exact reconciliation cannot
    /// prove whether an implementation-owned mutation became visible.
    pub(crate) fn mark_uncertain(&mut self) {
        self.uncertain_mutation = true;
    }

    /// Performs a stable, read-only check for the exact uncertain epoch that a
    /// workflow has independently proven terminal.
    pub(crate) async fn terminal_match_is_in_flight(
        storage: &RootStorage,
        operation_kind: RetentionMutationKind,
        terminal_operation_ids: &BTreeSet<String>,
    ) -> Result<bool> {
        if terminal_operation_ids.is_empty() {
            return Ok(false);
        }
        for _ in 0..4 {
            let Some(before) = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await? else {
                return Ok(false);
            };
            let bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?;
            let Some(after) = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await? else {
                return Err(CatalogError::CasFailed {
                    message: "retention mutation epoch disappeared during terminal precheck"
                        .to_string(),
                });
            };
            if before.version != after.version {
                continue;
            }
            let record = decode_scoped_record(&bytes, storage.scope())?;
            return Ok(record.state == RetentionMutationState::InFlight
                && record.operation_kind == operation_kind
                && terminal_operation_ids.contains(&record.operation_id));
        }
        Err(CatalogError::CasFailed {
            message: "retention mutation epoch was unstable during terminal precheck".to_string(),
        })
    }

    /// Authenticates the original activation submission before permitting exact
    /// repair after expiry. Call while holding retention coordination.
    pub(crate) async fn maintenance_root_submitted_before(
        storage: &RootStorage,
        job_id: &str,
        created_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool> {
        let Some(before) = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await? else {
            return Ok(false);
        };
        let bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?;
        let after = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await?;
        if after.as_ref().map(|meta| &meta.version) != Some(&before.version) {
            return Err(CatalogError::CasFailed {
                message: "retention epoch changed during maintenance submission authentication"
                    .into(),
            });
        }
        let record = decode_scoped_record(&bytes, storage.scope())?;
        Ok(record.state == RetentionMutationState::InFlight
            && record.operation_kind == RetentionMutationKind::MaintenanceRootPublish
            && record.operation_id == job_id
            && record.started_at >= created_at
            && record.started_at < expires_at)
    }

    /// Settles a previously uncertain epoch only after its owning workflow has
    /// supplied exact terminal operation identities while holding the shared
    /// retention lock.
    ///
    /// This is intentionally not an adoption path: an in-flight epoch for any
    /// other operation remains in flight and fails closed. The caller must prove
    /// the supplied identities terminal before invoking this method.
    #[cfg(test)]
    pub(crate) async fn settle_terminal_matching(
        storage: RootStorage,
        guard: &mut LockGuard<RootStorage>,
        operation_kind: RetentionMutationKind,
        terminal_operation_ids: &BTreeSet<String>,
    ) -> Result<bool> {
        Self::settle_terminal_matching_inner(storage, guard, operation_kind, terminal_operation_ids)
            .await
    }

    pub(crate) async fn settle_terminal_matching_workspace(
        storage: ScopedStorage,
        guard: &mut LockGuard<ScopedStorage>,
        operation_kind: RetentionMutationKind,
        terminal_operation_ids: &BTreeSet<String>,
    ) -> Result<bool> {
        Self::settle_terminal_matching_inner(
            storage.into(),
            guard,
            operation_kind,
            terminal_operation_ids,
        )
        .await
    }

    async fn settle_terminal_matching_inner<S: StorageBackend + ?Sized>(
        storage: RootStorage,
        guard: &mut LockGuard<S>,
        operation_kind: RetentionMutationKind,
        terminal_operation_ids: &BTreeSet<String>,
    ) -> Result<bool> {
        if terminal_operation_ids.is_empty() {
            return Ok(false);
        }
        let Some(before) = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await? else {
            return Ok(false);
        };
        let bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?;
        let after = storage
            .head_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await?
            .ok_or_else(|| CatalogError::CasFailed {
                message: "retention mutation epoch disappeared during reconciliation".to_string(),
            })?;
        if before.version != after.version {
            return Err(CatalogError::CasFailed {
                message: "retention mutation epoch changed during reconciliation".to_string(),
            });
        }
        let record = decode_scoped_record(&bytes, storage.scope())?;
        if record.state == RetentionMutationState::Idle {
            return Ok(false);
        }
        if record.operation_kind != operation_kind
            || !terminal_operation_ids.contains(&record.operation_id)
        {
            // A foreign in-flight operation remains the global fail-closed
            // boundary. This recovery helper does not adopt or rewrite it.
            return Ok(false);
        }
        record
            .require_after_enrollment(&storage, &mut WorkspaceIoBudget::new())
            .await?;

        guard.extend(RETENTION_GC_LOCK_TTL).await.map_err(|error| {
            CatalogError::PreconditionFailed {
                message: format!(
                    "retention coordination lease was lost before terminal settlement: {error}"
                ),
            }
        })?;
        let completed = record.completed()?;
        let completed_bytes = Bytes::from(encode_record(&completed)?);
        let write = storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                completed_bytes,
                WritePrecondition::MatchesVersion(after.version),
            )
            .await;
        match write {
            Ok(WriteResult::Success { .. }) => Ok(true),
            Ok(WriteResult::PreconditionFailed { .. }) | Err(_) => {
                let selected = decode_scoped_record(
                    &storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?,
                    storage.scope(),
                )?;
                if selected.epoch == record.epoch
                    && selected.state == RetentionMutationState::Idle
                    && selected.operation_kind == record.operation_kind
                    && selected.operation_id == record.operation_id
                    && selected.holder_id == record.holder_id
                    && selected.started_at == record.started_at
                    && selected.hold_set_witness == record.hold_set_witness
                {
                    Ok(true)
                } else {
                    Err(CatalogError::CasFailed {
                        message: "terminal retention mutation epoch settlement is uncertain"
                            .to_string(),
                    })
                }
            }
        }
    }

    /// Executes one exact delete while retaining uncertainty on transport failure.
    pub(crate) async fn delete(&mut self, path: &str) -> Result<()> {
        let previously_uncertain = self.uncertain_mutation;
        self.uncertain_mutation = true;
        match self.storage.delete(path).await {
            Ok(()) => {
                self.uncertain_mutation = previously_uncertain;
                Ok(())
            }
            Err(error) => {
                self.uncertain_mutation = true;
                Err(CatalogError::CasFailed {
                    message: format!(
                        "retention mutation delete outcome is uncertain for {path}: {error}"
                    ),
                })
            }
        }
    }

    /// Deletes a control object after generation fencing and exact-version
    /// revalidation. The fence prevents any later retained root from reviving
    /// the candidate, so an ambiguous DELETE can safely outlive this epoch.
    /// Legacy objects have no such fence and must use `delete` instead.
    #[allow(clippy::needless_pass_by_ref_mut)]
    pub(crate) async fn delete_reclaimable(&mut self, path: &str) -> Result<()> {
        if self.record.operation_kind != RetentionMutationKind::ControlGc {
            return Err(CatalogError::Validation {
                message: "untracked deletion requires a generation-fenced control GC epoch".into(),
            });
        }
        self.storage
            .delete(path)
            .await
            .map_err(|error| CatalogError::Storage {
                message: format!("failed to delete reclaimable object {path}: {error}"),
            })
    }

    /// Marks a quiescent epoch idle after every coordinated mutation returned.
    ///
    /// An uncertain mutation result is never cleared automatically. Cancellation
    /// also skips this method and therefore leaves the record in flight.
    pub(crate) async fn settle(mut self) -> Result<()> {
        if self.uncertain_mutation {
            return Err(CatalogError::Storage {
                message: "retention mutation outcome is uncertain; durable epoch remains in flight"
                    .to_string(),
            });
        }
        let completed = self.record.completed()?;
        let bytes = encode_record(&completed)?;
        match self
            .storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                Bytes::from(bytes),
                WritePrecondition::MatchesVersion(self.claimed_version.clone()),
            )
            .await?
        {
            WriteResult::Success { version } => {
                self.record = completed;
                self.claimed_version = version;
                Ok(())
            }
            WriteResult::PreconditionFailed { .. } => Err(CatalogError::CasFailed {
                message: "retention mutation epoch settlement lost CAS".to_string(),
            }),
        }
    }
}

/// Settles a stale in-flight retention mutation epoch after an operator has
/// verified that its holder is dead and resolved all of its remote mutations.
///
/// Every pending request must have completed or been definitively
/// cancelled at the backend before clearing a publication or legacy reclamation epoch. Lease expiry,
/// process death, and absent readback do not prove that a remote PUT or DELETE is terminal.
///
/// This is the documented recovery path for the failure mode where a process
/// crashes (or a mutation outcome stays uncertain) between claiming the durable
/// epoch and settling it. Until the record is settled nothing may claim it:
/// GC, reconciler repair, snapshot/export publication, and restore all fail
/// closed with "a retention mutation epoch is already in flight".
///
/// Liveness is keyed on the distributed lock, not on a timeout: this function
/// acquires the workspace retention lease first, so it can only settle a record
/// whose holder no longer owns that lease. The settlement is recorded as a loud
/// audit event (`arco_retention_epoch_recovered_total`) carrying the discarded
/// holder identity and the operator's reason.
///
/// Only generation-fenced `ControlGc` records can be adopted automatically.
/// Publication and legacy `CatalogGc` / `CatalogRepair` records require this
/// override after every remote mutation has been resolved.
///
/// An armed hold publication is refused. Its root write may still arrive, so only hold
/// recovery can settle it. In an enrolled workspace an epoch that is not later than the
/// enrollment is refused too, because settling it would make it look valid.
///
/// # Errors
///
/// Returns an error for an identity root, an armed hold publication, an epoch over 256 KiB or an
/// epoch that does not follow its enrollment, when `reason` is not a
/// safe audit string, when the retention lease cannot be acquired (a live holder is still
/// running), or when the record cannot be read or settled exactly.
pub async fn recover_stale_retention_epoch(
    storage: &RootStorage,
    reason: &str,
) -> Result<Option<RecoveredRetentionEpoch>> {
    if matches!(storage.scope().root(), AuthorityRoot::TenantIdentity) {
        return Err(validation(
            "identity recovery is not admitted in production",
        ));
    }
    recover_stale_epoch(storage, reason).await
}

async fn recover_stale_epoch(
    storage: &RootStorage,
    reason: &str,
) -> Result<Option<RecoveredRetentionEpoch>> {
    validate_override_reason(reason)?;
    let guard = DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)
        .acquire_with_operation(
            RETENTION_GC_LOCK_TTL,
            RETENTION_GC_LOCK_MAX_RETRIES,
            Some("retention-epoch-recovery".to_string()),
        )
        .await
        .map_err(CatalogError::from)?;
    let recovery = recover_stale_epoch_while_locked(storage, &guard, reason).await;
    let release = guard.release().await.map_err(CatalogError::from);
    match (recovery, release) {
        (Ok(recovered), Ok(())) => Ok(recovered),
        (Err(error), _) | (Ok(_), Err(error)) => Err(error),
    }
}

/// Test-only identity-root recovery after an operator has proven every remote
/// request in the in-flight epoch terminal. A missing object alone is not proof.
#[cfg(feature = "test-utils")]
pub(crate) async fn recover_stale_identity_epoch(
    storage: &RootStorage,
    reason: &str,
) -> Result<Option<RecoveredRetentionEpoch>> {
    if !matches!(storage, RootStorage::Identity(_)) {
        return Err(validation("identity recovery requires an identity root"));
    }
    recover_stale_epoch(storage, reason).await
}

async fn recover_stale_epoch_while_locked(
    storage: &RootStorage,
    guard: &LockGuard<RootStorage>,
    reason: &str,
) -> Result<Option<RecoveredRetentionEpoch>> {
    let Some(meta) = storage.head_raw(RETENTION_MUTATION_EPOCH_PATH).await? else {
        return Ok(None);
    };
    let record = decode_scoped_record(
        &storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?,
        storage.scope(),
    )?;
    if record.state == RetentionMutationState::Idle {
        return Ok(None);
    }
    // A delayed write of the armed hold set can still succeed. Only a barrier excludes it.
    require(
        record.armed_hold_publication.is_none(),
        "an armed hold publication requires hold recovery, not the operator override",
    )?;
    record
        .require_after_enrollment(storage, &mut WorkspaceIoBudget::new())
        .await?;
    if !holds_live_retention_lease(storage, guard).await? {
        return Err(CatalogError::PreconditionFailed {
            message: "retention lease was lost before stale epoch recovery".to_string(),
        });
    }

    // This explicit operator override requires all remote requests to be
    // independently terminal. Generic and automatic settlement cannot clear it.
    let terminal = RetentionMutationEpochRecord {
        armed_retained_pointer: None,
        armed_restore_publication: None,
        ..record.clone()
    }
    .with_derived_version();
    settle_stale_record(storage, &terminal, &meta.version).await?;
    let recovered = RecoveredRetentionEpoch {
        epoch: record.epoch,
        holder_id: record.holder_id.clone(),
        operation_kind: record.operation_kind,
        operation_id: record.operation_id.clone(),
        started_at: record.started_at,
        in_flight_for_secs: wall_clock()
            .signed_duration_since(record.started_at)
            .num_seconds(),
        operator_override: true,
    };
    tracing::warn!(
        epoch = recovered.epoch,
        dead_holder_id = %recovered.holder_id,
        operation_kind = ?recovered.operation_kind,
        operation_id = %recovered.operation_id,
        started_at = %recovered.started_at,
        in_flight_for_secs = recovered.in_flight_for_secs,
        recovered_by = %guard.holder_id(),
        reason,
        metric = "arco_retention_epoch_recovered_total",
        "operator override settled a stale retention mutation epoch"
    );
    Ok(Some(recovered))
}

/// Adopts an aged in-flight reclamation epoch whose holder provably lost the
/// retention lease, returning the settled record's new object version.
///
/// Only `ControlGc` is eligible: its generation fence prevents a retained root
/// from reviving any deletion-authorized candidate. Legacy `CatalogGc` and
/// `CatalogRepair` have no such fence; a DELETE can still apply after lease
/// expiry and race a new retained reference. Old records are never inferred to
/// represent fenced control GC. Publication and legacy reclamation remain
/// excluded until exact terminal reconciliation or explicit operator recovery.
///
/// Both guards must hold: the record has been in flight for at least
/// `STALE_RECLAMATION_EPOCH_MIN_AGE_SECS`, and the adopting caller currently
/// owns the durable retention lease (so the recorded holder does not).
async fn adopt_stale_reclamation_epoch<S: StorageBackend + ?Sized>(
    storage: &RootStorage,
    guard: &LockGuard<S>,
    previous: &RetentionMutationEpochRecord,
    observed_version: &str,
    now: DateTime<Utc>,
) -> Result<Option<String>> {
    if !matches!(previous.operation_kind, RetentionMutationKind::ControlGc) {
        return Ok(None);
    }
    let in_flight_for = now.signed_duration_since(previous.started_at);
    if in_flight_for < Duration::seconds(STALE_RECLAMATION_EPOCH_MIN_AGE_SECS) {
        return Ok(None);
    }
    // A record claimed by this very lease is this caller's own re-entrancy, not
    // a dead holder.
    if previous.holder_id == guard.holder_id() {
        return Ok(None);
    }
    if !holds_live_retention_lease(storage, guard).await? {
        return Ok(None);
    }

    let settled_version = settle_stale_record(storage, previous, observed_version).await?;
    tracing::warn!(
        epoch = previous.epoch,
        dead_holder_id = %previous.holder_id,
        operation_kind = ?previous.operation_kind,
        operation_id = %previous.operation_id,
        started_at = %previous.started_at,
        in_flight_for_secs = in_flight_for.num_seconds(),
        adopted_by = %guard.holder_id(),
        metric = "arco_retention_epoch_recovered_total",
        "adopted a stale reclamation retention mutation epoch whose holder lost the retention lease"
    );
    Ok(Some(settled_version))
}

/// Proves that `guard` still owns the durable retention lease record.
///
/// This is the liveness key for recovery: the lease is single-holder, so a
/// caller that owns it has proven the epoch's recorded holder does not.
async fn holds_live_retention_lease<S: StorageBackend + ?Sized>(
    storage: &RootStorage,
    guard: &LockGuard<S>,
) -> Result<bool> {
    let Some(info) = DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)
        .read_lock_info()
        .await
        .map_err(CatalogError::from)?
    else {
        return Ok(false);
    };
    Ok(!info.is_expired() && info.holder_id == guard.holder_id())
}

/// Rewrites one exact in-flight record to idle under CAS on its observed
/// version, preserving the dead holder's identity in the settled record.
async fn settle_stale_record(
    storage: &RootStorage,
    record: &RetentionMutationEpochRecord,
    observed_version: &str,
) -> Result<String> {
    let completed = record.completed()?;
    let bytes = encode_record(&completed)?;
    match storage
        .put_raw(
            RETENTION_MUTATION_EPOCH_PATH,
            Bytes::from(bytes),
            WritePrecondition::MatchesVersion(observed_version.to_string()),
        )
        .await?
    {
        WriteResult::Success { version } => Ok(version),
        WriteResult::PreconditionFailed { .. } => Err(CatalogError::CasFailed {
            message: "stale retention mutation epoch recovery lost CAS".to_string(),
        }),
    }
}

fn validate_override_reason(reason: &str) -> Result<()> {
    let trimmed = reason.trim();
    if trimmed.is_empty() || trimmed.len() > 256 || trimmed.chars().any(char::is_control) {
        return Err(validation(
            "retention epoch recovery requires a non-empty single-line reason",
        ));
    }
    Ok(())
}

pub(crate) async fn settled_epoch_version(
    storage: &ScopedStorage,
    budget: &mut WorkspaceIoBudget,
) -> Result<String> {
    let (bytes, version) = budget
        .read_exact_stable_record(storage, RETENTION_MUTATION_EPOCH_PATH, ARMED_EPOCH_LIMIT)
        .await?;
    if decode_scoped_record(&bytes, storage.scope())?.state != RetentionMutationState::Idle {
        return Err(validation("retention mutation epoch is unsettled"));
    }
    Ok(version)
}

/// What the hold set loader needs to know about the epoch. It grants no claim.
pub struct HoldSetEpoch {
    pub(crate) version: String,
    pub(crate) number: u64,
    pub(crate) in_flight: bool,
    pub(crate) witness: Option<HoldSetWitness>,
    pub(crate) armed: Option<Box<ArmedHoldPublicationIntent>>,
}

/// Accepts a plain epoch in any layout up to the limit, as the unbounded claims do.
pub(crate) async fn read_hold_set_epoch(
    storage: &ScopedStorage,
    budget: &mut WorkspaceIoBudget,
) -> Result<Option<HoldSetEpoch>> {
    let Some((bytes, version)) = budget
        .read_optional_exact_record(storage, RETENTION_MUTATION_EPOCH_PATH, ARMED_EPOCH_LIMIT)
        .await?
    else {
        return Ok(None);
    };
    let record = decode_scoped_record(&bytes, storage.scope())?;
    Ok(Some(HoldSetEpoch {
        version,
        number: record.epoch,
        in_flight: record.state == RetentionMutationState::InFlight,
        witness: record.hold_set_witness,
        armed: record.armed_hold_publication,
    }))
}

fn encode_record(record: &RetentionMutationEpochRecord) -> Result<Vec<u8>> {
    record.validate()?;
    if record.hold_set_witness.is_some() {
        let tree = serde_json::to_value(record).map_err(|error| CatalogError::Serialization {
            message: format!("failed to serialize retention mutation epoch: {error}"),
        })?;
        require(
            has_portable_integers(&tree),
            "retention mutation epoch has a number outside 0 to 2^53 - 1",
        )?;
    }
    let bytes = serde_jcs::to_vec(record).map_err(|error| CatalogError::Serialization {
        message: format!("failed to serialize retention mutation epoch: {error}"),
    })?;
    if record.is_bounded() && bytes.len() > ARMED_EPOCH_LIMIT {
        return Err(validation("bounded retention epoch exceeds 256 KiB"));
    }
    Ok(bytes)
}

/// Logs the newest version of each hold record that this build reads.
///
/// Every binary that deletes or coordinates retention calls this at start. An operator compares
/// the lines before an enrollment, because an older binary must not run beside a hold set.
pub fn log_readable_versions() {
    tracing::info!(
        retention_epoch = WITNESS_VERSION,
        hold_enrollment = ENROLLMENT_VERSION,
        hold_set = HOLD_SET_VERSION,
        hold_intent = hold_intent::VERSION,
        "readable retention record versions"
    );
}

fn decode_record(bytes: &[u8]) -> Result<RetentionMutationEpochRecord> {
    let record: RetentionMutationEpochRecord =
        serde_json::from_slice(bytes).map_err(|error| CatalogError::Serialization {
            message: format!("failed to deserialize retention mutation epoch: {error}"),
        })?;
    record.validate()?;
    if record.is_bounded() && bytes.len() > ARMED_EPOCH_LIMIT {
        return Err(validation("bounded retention epoch exceeds 256 KiB"));
    }
    // Released binaries accepted versions 1 and 2 in any layout.
    if record.hold_set_witness.is_some() && encode_record(&record)? != bytes {
        return Err(validation("retention mutation epoch is not canonical"));
    }
    Ok(record)
}

/// Decodes a record and checks that its version and size are legal for this root.
///
/// Every claim, adoption, recovery and settlement reads the epoch through this function before
/// it writes a small record. Without the size check, that write would hide an epoch which the
/// hold set loader refuses.
fn decode_scoped_record(
    bytes: &[u8],
    scope: &AuthorityScope,
) -> Result<RetentionMutationEpochRecord> {
    require(
        bytes.len() <= ARMED_EPOCH_LIMIT || !has_hold_set(scope),
        "workspace retention epoch exceeds 256 KiB",
    )?;
    let record = decode_record(bytes)?;
    require_epoch_scope(&record, scope)?;
    Ok(record)
}

/// Only a workspace has a hold set. Identity and metastore roots never do.
fn has_hold_set(scope: &AuthorityScope) -> bool {
    scope.workspace_id().is_some()
}

fn require_epoch_scope(
    record: &RetentionMutationEpochRecord,
    scope: &AuthorityScope,
) -> Result<()> {
    require(
        record.hold_set_witness.is_none() || has_hold_set(scope),
        "only a workspace epoch can carry a hold set witness",
    )
}

/// An enrolled workspace whose epoch has no witness lost evidence or is not finished.
///
/// This is not a lost race, so callers must not defer on it.
fn require_no_enrollment(enrollment: Option<&arco_core::ObjectMeta>) -> Result<()> {
    if enrollment.is_none() {
        return Ok(());
    }
    Err(CatalogError::InvariantViolation {
        message: "workspace is enrolled for managed Delta holds, but its retention mutation epoch has no hold set witness".into(),
    })
}

fn validate_identity(value: &str, field: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(validation(format!(
            "retention mutation {field} is not a safe identifier"
        )));
    }
    Ok(())
}

fn validation(message: impl Into<String>) -> CatalogError {
    CatalogError::Validation {
        message: message.into(),
    }
}

/// Real UTC time, which a `FixedInputs` scope can pin in `test-utils` builds only.
#[inline]
pub(crate) fn wall_clock() -> DateTime<Utc> {
    #[cfg(feature = "test-utils")]
    {
        arco_core::test_inputs::now()
    }
    #[cfg(not(feature = "test-utils"))]
    {
        Utc::now()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::Value;

    use arco_core::lock::DistributedLock;
    use arco_core::{MemoryBackend, RootStorage, ScopedStorage, WritePrecondition};

    use super::*;
    use crate::workspace_snapshot::RETENTION_GC_LOCK_PATH;

    #[test]
    fn armed_restore_intent_survives_decode_and_blocks_generic_settlement() {
        let record = RetentionMutationEpochRecord::in_flight(
            1,
            "holder",
            RetentionMutationKind::WorkspaceRestoreApply,
            "restore",
            None,
        )
        .expect("record");
        let plain = encode_record(&record).expect("plain record");
        let mut value: Value = serde_json::from_slice(&plain).expect("JSON");
        assert!(value.get("armed_restore_publication").is_none());
        value["armed_restore_publication"] = serde_json::json!({
            "intent_type": "arco.restore.publication-intent", "version": 1,
            "domain": "catalog", "plan_sha256": "11".repeat(32),
            "owner_generation": 1, "candidate_id": "22".repeat(32),
            "prepared_path": format!("control/v1/domains/catalog/restore/v7/{}/prepared.json", "22".repeat(32)),
            "prepared_sha256": "33".repeat(32),
            "precondition": {"kind": "does_not_exist"}
        });
        value["version"] = ARMED_RESTORE_VERSION.into();
        let bytes = serde_jcs::to_vec(&value).expect("armed JSON");
        let armed = decode_record(&bytes).expect("valid restore intent");
        assert_eq!(
            encode_record(&armed).expect("roundtrip"),
            bytes,
            "restore publication intent must not disappear on decode"
        );
        assert!(
            armed.completed().is_err(),
            "generic settlement cannot clear intent"
        );
        assert_eq!(
            encode_record(&decode_record(&plain).unwrap()).unwrap(),
            plain
        );
        for (field, replacement) in [
            ("domain", Value::from("../catalog")),
            ("plan_sha256", Value::from("AA".repeat(32))),
            ("owner_generation", Value::from(0)),
            ("candidate_id", Value::from("../candidate")),
            (
                "prepared_path",
                Value::from("control/v1/domains/catalog/head/current.json"),
            ),
            ("prepared_sha256", Value::from("")),
            (
                "precondition",
                serde_json::json!({"kind":"matches_version","version":""}),
            ),
            (
                "precondition",
                serde_json::json!({"kind":"does_not_exist","extra":true}),
            ),
        ] {
            let mut changed = value.clone();
            changed["armed_restore_publication"][field] = replacement;
            assert!(
                decode_record(&serde_jcs::to_vec(&changed).unwrap()).is_err(),
                "accepted {field}"
            );
        }
        for kind in ["workspace_snapshot_finalize", "control_gc"] {
            let mut changed = value.clone();
            changed["operation_kind"] = Value::from(kind);
            assert!(decode_record(&serde_jcs::to_vec(&changed).unwrap()).is_err());
        }
    }

    #[test]
    fn armed_retained_pointer_survives_decode_and_blocks_generic_settlement() {
        let record = RetentionMutationEpochRecord::in_flight(
            1,
            "holder",
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            "snapshot",
            None,
        )
        .expect("record");
        let plain = encode_record(&record).expect("plain record");
        let mut value: Value = serde_json::from_slice(&plain).expect("JSON");
        assert!(
            value.get("armed_retained_pointer").is_none(),
            "V1 bytes omit absent intent"
        );
        value["armed_retained_pointer"] = serde_json::json!({
            "intent_type": "arco.retained-source.pointer-intent", "version": 1,
            "domain": "catalog", "pointer_path": "control/v1/domains/catalog/retained/v1/current.json",
            "reference_key_hex": "11".repeat(32), "expected_pointer_json": "{}",
            "expected_pointer_raw_sha256": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
            "precondition": {"kind": "does_not_exist"}
        });
        let armed_bytes = serde_jcs::to_vec(&value).expect("armed JSON");
        let armed = decode_record(&armed_bytes).expect("valid coordination envelope");
        assert_eq!(
            encode_record(&armed).expect("round trip"),
            armed_bytes,
            "a possibly sent pointer intent must never be silently discarded"
        );
        assert!(
            armed.completed().is_err(),
            "generic settlement must preserve armed intent"
        );
        assert_eq!(
            encode_record(&decode_record(&plain).expect("V1 decode")).expect("V1 encode"),
            plain
        );
        for bad in [
            serde_json::json!({"operation_kind":"control_gc"}),
            serde_json::json!({"armed_retained_pointer": null, "state":"IDLE", "completed_at":null}),
        ] {
            let mut changed = value.clone();
            for (key, replacement) in bad.as_object().expect("patch") {
                changed[key] = replacement.clone();
            }
            assert!(decode_record(&serde_jcs::to_vec(&changed).expect("bad envelope")).is_err());
        }
        for (field, replacement) in [
            ("domain", Value::from("../catalog")),
            (
                "pointer_path",
                Value::from("control/v1/domains/catalog/head/current.json"),
            ),
            ("reference_key_hex", Value::from("AA".repeat(32))),
            ("expected_pointer_raw_sha256", Value::from("00".repeat(32))),
            (
                "expected_pointer_json",
                Value::from("x".repeat(64 * 1024 + 1)),
            ),
            (
                "precondition",
                serde_json::json!({"kind":"matches_version","version":""}),
            ),
            (
                "precondition",
                serde_json::json!({"kind":"matches_version","version":"v\n"}),
            ),
            (
                "precondition",
                serde_json::json!({"kind":"does_not_exist","extra":true}),
            ),
        ] {
            let mut changed = value.clone();
            changed["armed_retained_pointer"][field] = replacement;
            assert!(
                decode_record(&serde_jcs::to_vec(&changed).expect("bad intent")).is_err(),
                "accepted invalid {field}"
            );
        }
    }

    #[tokio::test]
    async fn armed_epoch_is_preserved_by_both_generic_settlement_paths() {
        let storage = storage();
        let mut guard = acquire(&storage).await;
        let mut epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        .expect("claim");
        epoch.record.armed_retained_pointer = Some(ArmedRetainedPointerIntent {
            intent_type: "arco.retained-source.pointer-intent".into(),
            version: 1,
            domain: "catalog".into(),
            pointer_path: "control/v1/domains/catalog/retained/v1/current.json".into(),
            reference_key_hex: "11".repeat(32),
            expected_pointer_json: "{}".into(),
            expected_pointer_raw_sha256:
                "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a".into(),
            precondition: RetainedPointerIntentPrecondition::DoesNotExist {},
        });
        let armed = Bytes::from(encode_record(&epoch.record).expect("armed record"));
        let WriteResult::Success { version } = storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                armed.clone(),
                WritePrecondition::MatchesVersion(epoch.claimed_version.clone()),
            )
            .await
            .expect("arm fixture")
        else {
            panic!("fixture lost epoch CAS");
        };
        epoch.claimed_version = version;
        assert!(epoch.settle().await.is_err());
        assert_eq!(
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("selected"),
            armed
        );
        assert!(
            RetentionMutationEpoch::settle_terminal_matching(
                storage.clone(),
                &mut guard,
                RetentionMutationKind::WorkspaceSnapshotFinalize,
                &BTreeSet::from([SNAPSHOT_ID.to_string()])
            )
            .await
            .is_err()
        );
        assert_eq!(
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("selected"),
            armed
        );
        guard.release().await.expect("release");
        // The existing explicit operator path assumes independent proof that
        // all remote requests are terminal; it remains the manual escape hatch.
        let recovered =
            recover_stale_retention_epoch(&storage, "all remote requests independently terminal")
                .await
                .expect("operator recovery")
                .expect("recovered epoch");
        assert!(recovered.operator_override);
        let selected = read_epoch(&storage).await;
        assert_eq!(selected["state"], "IDLE");
        assert!(selected.get("armed_retained_pointer").is_none());
    }

    const SNAPSHOT_ID: &str = "snap_01ARZ3NDEKTSV4RRFFQ69G5FAV";

    fn storage() -> RootStorage {
        RootStorage::from(
            ScopedStorage::new(Arc::new(MemoryBackend::default()), "tenant", "workspace")
                .expect("scoped storage"),
        )
    }

    async fn acquire(storage: &RootStorage) -> LockGuard<RootStorage> {
        DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)
            .acquire(RETENTION_GC_LOCK_TTL, 1)
            .await
            .expect("retention lock")
    }

    async fn read_epoch(storage: &RootStorage) -> Value {
        serde_json::from_slice(
            &storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("epoch bytes"),
        )
        .expect("epoch JSON")
    }

    #[derive(Debug, Default)]
    struct PausedReadbackBackend {
        inner: MemoryBackend,
        reached: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl StorageBackend for PausedReadbackBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            if path.ends_with("retention/exact.json") {
                self.reached.notify_one();
                return std::future::pending().await;
            }
            self.inner.get(path).await
        }
        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }
        async fn put(
            &self,
            path: &str,
            bytes: Bytes,
            condition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, bytes, condition).await
        }
        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            if path.ends_with("snapshots/catalog/v1/paused-delete") {
                self.reached.notify_one();
                return std::future::pending().await;
            }
            self.inner.delete(path).await
        }
        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<arco_core::ObjectMeta>> {
            self.inner.list(prefix).await
        }
        async fn head(&self, path: &str) -> arco_core::Result<Option<arco_core::ObjectMeta>> {
            self.inner.head(path).await
        }
        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn cancelling_a_borrowed_legacy_delete_prevents_settlement_after_later_success() {
        let backend = Arc::new(PausedReadbackBackend::default());
        let storage =
            RootStorage::from(ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap());
        let mut guard = acquire(&storage).await;
        let mut epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::CatalogRepair,
            "cancel-delete",
        )
        .await
        .unwrap();
        let mut deletion = Box::pin(epoch.delete("snapshots/catalog/v1/paused-delete"));
        tokio::select! {
            result = &mut deletion => panic!("delete must pause: {result:?}"),
            () = backend.reached.notified() => {},
        }
        drop(deletion);
        epoch.delete("snapshots/catalog/v1/absent").await.unwrap();
        assert!(
            epoch.settle().await.is_err(),
            "later success cannot clear prior DELETE uncertainty"
        );
        assert_eq!(read_epoch(&storage).await["state"], "IN_FLIGHT");
        guard.release().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_immutable_precondition_readback_cannot_settle_the_epoch() {
        let backend = Arc::new(PausedReadbackBackend::default());
        let storage =
            RootStorage::from(ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap());
        storage
            .put_raw(
                "retention/exact.json",
                Bytes::from_static(b"exact"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let mut guard = acquire(&storage).await;
        let mut epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotRetry,
            SNAPSHOT_ID,
        )
        .await
        .unwrap();
        let mut publication = Box::pin(
            epoch.put_immutable_reconciled("retention/exact.json", Bytes::from_static(b"exact")),
        );
        tokio::select! {
            result = &mut publication => panic!("readback must pause: {result:?}"),
            () = backend.reached.notified() => {},
        }
        drop(publication);
        assert!(
            epoch.settle().await.is_err(),
            "cancelling reconciliation must retain uncertainty"
        );
        assert_eq!(read_epoch(&storage).await["state"], "IN_FLIGHT");
        guard.release().await.unwrap();
    }

    #[tokio::test]
    async fn exact_immutable_success_never_clears_an_earlier_uncertain_mutation() {
        let storage = storage();
        let mut guard = acquire(&storage).await;
        let mut epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        .unwrap();
        epoch.mark_uncertain();
        for _ in 0..2 {
            epoch
                .put_immutable_reconciled("retention/exact.json", Bytes::from_static(b"exact"))
                .await
                .unwrap();
        }
        assert!(epoch.settle().await.is_err());
        assert_eq!(read_epoch(&storage).await["state"], "IN_FLIGHT");
        guard.release().await.unwrap();
    }

    #[tokio::test]
    async fn settlement_is_exact_cas_and_the_next_claim_is_monotonic() {
        let storage = storage();
        let mut first_guard = acquire(&storage).await;
        let first_epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut first_guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        .expect("first claim");
        let first = read_epoch(&storage).await;
        assert_eq!(first["state"], Value::from("IN_FLIGHT"));
        first_epoch.settle().await.expect("first settlement");
        let settled = read_epoch(&storage).await;
        assert_eq!(settled["state"], Value::from("IDLE"));
        first_guard.release().await.expect("first release");

        let mut second_guard = acquire(&storage).await;
        let second_epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut second_guard,
            RetentionMutationKind::WorkspaceSnapshotRetry,
            SNAPSHOT_ID,
        )
        .await
        .expect("second claim");
        let second = read_epoch(&storage).await;
        assert!(
            second["epoch"].as_u64().expect("second epoch")
                > first["epoch"].as_u64().expect("first epoch")
        );
        second_epoch.settle().await.expect("second settlement");
        second_guard.release().await.expect("second release");
    }

    #[tokio::test]
    async fn durable_epoch_and_fencing_sequence_advance_after_force_break() {
        let storage = storage();
        let mut first_guard = acquire(&storage).await;
        assert_eq!(first_guard.fencing_token().sequence(), 1);
        let first_epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut first_guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        .expect("first claim");
        assert_eq!(read_epoch(&storage).await["epoch"], Value::from(1_u64));
        first_epoch.settle().await.expect("first settlement");
        first_guard.release().await.expect("first release");

        DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)
            .force_break()
            .await
            .expect("force-break stale released lock record");
        let mut recreated_guard = acquire(&storage).await;
        assert_eq!(
            recreated_guard.fencing_token().sequence(),
            2,
            "force-break must preserve the lock record so fencing tokens never regress"
        );
        let second_epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut recreated_guard,
            RetentionMutationKind::WorkspaceSnapshotRetry,
            SNAPSHOT_ID,
        )
        .await
        .expect("durable second claim");
        let second = read_epoch(&storage).await;
        assert_eq!(second["epoch"], Value::from(2_u64));
        assert_eq!(second["state"], Value::from("IN_FLIGHT"));
        second_epoch.settle().await.expect("second settlement");
        let settled = read_epoch(&storage).await;
        assert_eq!(settled["epoch"], Value::from(2_u64));
        assert_eq!(settled["state"], Value::from("IDLE"));
        recreated_guard.release().await.expect("second release");
    }

    #[tokio::test]
    async fn exhausted_durable_epoch_fails_closed_without_rewriting_the_record() {
        let storage = storage();
        let exhausted = RetentionMutationEpochRecord::in_flight(
            u64::MAX,
            "previous-holder",
            RetentionMutationKind::CatalogGc,
            "previous-operation",
            None,
        )
        .expect("max in-flight record")
        .completed()
        .expect("max idle record");
        let exhausted_bytes = Bytes::from(encode_record(&exhausted).expect("encode max epoch"));
        storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                exhausted_bytes.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed max epoch");
        let mut guard = acquire(&storage).await;

        let Err(error) = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        else {
            panic!("durable epoch overflow must fail closed");
        };
        assert!(matches!(
            error,
            CatalogError::CasFailed { message }
                if message.contains("durable retention mutation epoch is exhausted")
        ));
        assert_eq!(
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("max epoch remains"),
            exhausted_bytes
        );
        guard.release().await.expect("release lease");
    }

    #[tokio::test]
    async fn a_new_lease_holder_never_rewrites_a_foreign_inflight_epoch() {
        let storage = storage();
        let mut first_guard = acquire(&storage).await;
        let _first_epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut first_guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        .expect("first claim");
        let before = storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .expect("in-flight bytes");
        first_guard.release().await.expect("release first lease");

        let mut second_guard = acquire(&storage).await;
        let second_operation_id = second_guard.holder_id().to_string();
        assert!(
            RetentionMutationEpoch::claim(
                storage.clone(),
                &mut second_guard,
                RetentionMutationKind::CatalogGc,
                second_operation_id,
            )
            .await
            .is_err()
        );
        let after = storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .expect("unchanged in-flight bytes");
        assert_eq!(after, before);
        second_guard.release().await.expect("release second lease");
    }

    #[tokio::test]
    async fn terminal_reconciliation_requires_the_exact_operation_identity() {
        let storage = storage();
        let mut first_guard = acquire(&storage).await;
        let _uncertain = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut first_guard,
            RetentionMutationKind::WorkspaceRestoreApply,
            "restore-apply-exact-plan-digest",
        )
        .await
        .expect("restore claim");
        let before = storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .expect("in-flight bytes");
        first_guard.release().await.expect("release first lease");

        let mut recovery_guard = acquire(&storage).await;
        assert!(
            !RetentionMutationEpoch::settle_terminal_matching(
                storage.clone(),
                &mut recovery_guard,
                RetentionMutationKind::WorkspaceRestoreApply,
                &BTreeSet::from(["restore-apply-wrong-plan-digest".to_string()]),
            )
            .await
            .expect("mismatched terminal proof is a no-op")
        );
        assert_eq!(
            before,
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("in-flight bytes remain")
        );
        assert!(
            RetentionMutationEpoch::claim(
                storage.clone(),
                &mut recovery_guard,
                RetentionMutationKind::CatalogGc,
                "blocked-gc",
            )
            .await
            .is_err(),
            "a mismatched terminal proof must leave GC fail closed"
        );

        assert!(
            RetentionMutationEpoch::settle_terminal_matching(
                storage.clone(),
                &mut recovery_guard,
                RetentionMutationKind::WorkspaceRestoreApply,
                &BTreeSet::from(["restore-apply-exact-plan-digest".to_string()]),
            )
            .await
            .expect("exact terminal proof settles")
        );
        assert_eq!("IDLE", read_epoch(&storage).await["state"]);
        recovery_guard
            .release()
            .await
            .expect("release recovery lease");
    }

    /// Seeds one in-flight record from a holder that is no longer running.
    async fn seed_dead_holder_epoch(
        storage: &RootStorage,
        operation_kind: RetentionMutationKind,
        in_flight_for: Duration,
    ) {
        let stale = RetentionMutationEpochRecord {
            record_type: RECORD_TYPE.to_string(),
            version: VERSION,
            epoch: 7,
            state: RetentionMutationState::InFlight,
            holder_id: "dead-holder-01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
            operation_kind,
            operation_id: "dead-operation".to_string(),
            started_at: Utc::now() - in_flight_for,
            completed_at: None,
            armed_retained_pointer: None,
            armed_restore_publication: None,
            hold_set_witness: None,
            armed_hold_publication: None,
        };
        let result = storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                Bytes::from(encode_record(&stale).expect("encode stale record")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed stale epoch");
        assert!(
            matches!(result, WriteResult::Success { .. }),
            "stale epoch must be created"
        );
    }

    /// Only generation-fenced control GC permits automatic stale adoption.
    #[tokio::test]
    async fn an_aged_stale_reclamation_epoch_is_adopted_by_the_next_lease_holder() {
        let storage = storage();
        seed_dead_holder_epoch(
            &storage,
            RetentionMutationKind::ControlGc,
            Duration::seconds(STALE_RECLAMATION_EPOCH_MIN_AGE_SECS + 60),
        )
        .await;

        let mut guard = acquire(&storage).await;
        let adopted = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::CatalogGc,
            "recovered-gc",
        )
        .await
        .expect("an aged reclamation epoch must be adoptable");
        assert_eq!(read_epoch(&storage).await["epoch"], Value::from(8_u64));
        adopted.settle().await.expect("settle adopted epoch");
        assert_eq!(read_epoch(&storage).await["state"], Value::from("IDLE"));
        guard.release().await.expect("release lease");
    }

    #[tokio::test]
    async fn legacy_epochs_are_never_adopted_and_cannot_use_fenced_deletion() {
        for kind in [
            RetentionMutationKind::CatalogGc,
            RetentionMutationKind::CatalogRepair,
        ] {
            let storage = storage();
            let candidate = "snapshots/catalog/v1/legacy.bin";
            storage
                .put_raw(
                    candidate,
                    Bytes::from_static(b"legacy"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .expect("seed candidate");
            let mut guard = acquire(&storage).await;
            let mut epoch =
                RetentionMutationEpoch::claim(storage.clone(), &mut guard, kind, "legacy-delete")
                    .await
                    .expect("claim");
            epoch
                .delete_reclaimable(candidate)
                .await
                .expect_err("legacy epoch cannot use fenced delete");
            assert!(storage.head_raw(candidate).await.expect("head").is_some());
            epoch.settle().await.expect("no mutation was issued");
            guard.release().await.expect("release");
            let storage = self::storage();
            seed_dead_holder_epoch(
                &storage,
                kind,
                Duration::seconds(STALE_RECLAMATION_EPOCH_MIN_AGE_SECS * 10),
            )
            .await;
            let before = storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("before");
            let mut guard = acquire(&storage).await;
            assert!(
                RetentionMutationEpoch::claim(
                    storage.clone(),
                    &mut guard,
                    RetentionMutationKind::ControlGc,
                    "blocked-control-gc",
                )
                .await
                .is_err(),
                "even an old legacy record is not evidence of fenced deletion"
            );
            assert_eq!(
                before,
                storage
                    .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                    .await
                    .expect("after")
            );
            guard.release().await.expect("release");
        }
    }

    /// Adoption is keyed on evidence, not convenience: a reclamation epoch that
    /// has not aged out, and any publication epoch (whose partial mutations an
    /// operator must assess), still fail closed.
    #[tokio::test]
    async fn adoption_never_covers_recent_reclamation_or_publication_epochs() {
        let recent = storage();
        seed_dead_holder_epoch(
            &recent,
            RetentionMutationKind::ControlGc,
            Duration::seconds(5),
        )
        .await;
        let before = recent
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .expect("recent bytes");
        let mut guard = acquire(&recent).await;
        assert!(
            RetentionMutationEpoch::claim(
                recent.clone(),
                &mut guard,
                RetentionMutationKind::CatalogGc,
                "blocked-gc",
            )
            .await
            .is_err(),
            "a recent reclamation epoch may still be a running pass"
        );
        assert_eq!(
            before,
            recent
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("recent bytes remain")
        );
        guard.release().await.expect("release lease");

        let publication = storage();
        seed_dead_holder_epoch(
            &publication,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            Duration::seconds(STALE_RECLAMATION_EPOCH_MIN_AGE_SECS * 10),
        )
        .await;
        let before = publication
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .expect("publication bytes");
        let mut guard = acquire(&publication).await;
        assert!(
            RetentionMutationEpoch::claim(
                publication.clone(),
                &mut guard,
                RetentionMutationKind::CatalogGc,
                "blocked-gc",
            )
            .await
            .is_err(),
            "an aged publication epoch is never adopted automatically"
        );
        assert_eq!(
            before,
            publication
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("publication bytes remain")
        );
        guard.release().await.expect("release lease");
    }

    /// The operator override is the documented last resort for the kinds
    /// automated adoption refuses. It settles the record and unblocks every
    /// coordinated operation.
    #[tokio::test]
    async fn the_operator_override_settles_a_stale_publication_epoch() {
        let storage = storage();
        seed_dead_holder_epoch(
            &storage,
            RetentionMutationKind::WorkspaceRestoreApply,
            Duration::seconds(30),
        )
        .await;

        let recovered = recover_stale_retention_epoch(
            &storage,
            "holder dead; no remote publication requests remain pending",
        )
        .await
        .expect("recovery")
        .expect("a stale in-flight epoch must be reported");
        assert_eq!(recovered.epoch, 7);
        assert_eq!(
            recovered.operation_kind,
            RetentionMutationKind::WorkspaceRestoreApply
        );
        assert_eq!(recovered.operation_id, "dead-operation");
        assert!(recovered.operator_override);
        assert_eq!(read_epoch(&storage).await["state"], Value::from("IDLE"));

        let mut guard = acquire(&storage).await;
        let epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::CatalogGc,
            "gc-after-recovery",
        )
        .await
        .expect("GC must claim once the stale epoch is settled");
        epoch.settle().await.expect("settle");
        guard.release().await.expect("release lease");

        assert!(
            recover_stale_retention_epoch(&storage, "second pass")
                .await
                .expect("idle recovery")
                .is_none(),
            "recovery is a no-op once the record is idle"
        );
    }

    #[tokio::test]
    async fn the_operator_override_requires_an_auditable_reason() {
        let storage = storage();
        seed_dead_holder_epoch(
            &storage,
            RetentionMutationKind::WorkspaceExportFinalize,
            Duration::seconds(30),
        )
        .await;
        let before = storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .expect("in-flight bytes");

        for reason in ["", "   ", "line one\nline two"] {
            assert!(
                recover_stale_retention_epoch(&storage, reason)
                    .await
                    .is_err(),
                "recovery must refuse the unauditable reason {reason:?}"
            );
        }
        assert_eq!(
            before,
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("in-flight bytes remain")
        );
    }

    #[tokio::test]
    async fn settlement_cas_loss_preserves_the_competing_epoch_bytes() {
        let storage = storage();
        let mut guard = acquire(&storage).await;
        let epoch = RetentionMutationEpoch::claim(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            SNAPSHOT_ID,
        )
        .await
        .expect("claim");
        let mut competing = read_epoch(&storage).await;
        competing["additive_v1_field"] = Value::from("preserved");
        let competing_bytes = Bytes::from(serde_json::to_vec(&competing).expect("competing JSON"));
        storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                competing_bytes.clone(),
                WritePrecondition::None,
            )
            .await
            .expect("replace epoch version");

        assert!(epoch.settle().await.is_err());
        assert_eq!(
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("competing bytes remain"),
            competing_bytes
        );
        guard.release().await.expect("release lease");
    }
}
