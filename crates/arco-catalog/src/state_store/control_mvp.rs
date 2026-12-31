//! Object-store-backed control-state MVP.
//!
//! # Replay model (format version 9)
//!
//! Every manifest anchors replay on an ordered set of checksummed, non-overlapping
//! immutable Arrow IPC L1 segments and carries only the transaction suffix
//! committed since that anchor. Point and prefix reads consult segment indexes
//! before fetching Arrow data. Production commits request asynchronous layout
//! maintenance at 16 reachable L0 segments and fail closed at 32; the worker
//! renders L1 shards at half the hard segment capacity without advancing the
//! logical sequence. Explicit non-production checkpoint intervals may render
//! anchors inline for deterministic restore tests. Checkpoints materialize (or
//! reuse) the same segment set so `read_checkpoint` never replays history.
//! Segments and their indexes are bound by raw-byte checksums in every
//! reference; corrupt or substituted data fails closed.
//!
//! # Writer fencing
//!
//! Publication uses the strategy's two-condition protocol: the current-pointer
//! CAS must succeed **and** the writer's fencing epoch must be **exactly** the
//! epoch recorded in the current pointer. Only [the CAS-protected
//! claim][`ControlMvpStateStore::claim_writer_authority`] advances the epoch,
//! so an arbitrary future epoch supplied from outside can never publish and
//! can never drag the pointer epoch forward without a claim. A writer whose
//! epoch has been superseded fails closed with
//! [`CatalogError::StaleWriterEpoch`]; a writer holding an unclaimed future
//! epoch fails closed with [`CatalogError::PreconditionFailed`]. Both happen
//! before any state becomes visible. Store-maintenance writers that must
//! survive epoch claims (rather than fence competitors) adopt the published
//! epoch via [`ControlMvpStateStore::at_current_writer_epoch`].
//!
//! [`u64::MAX`] is never an acceptable epoch: accepting it (or saturating an
//! out-of-range input down to it) would make the next claim's increment
//! overflow and wedge the domain permanently, so it is rejected at every
//! entry point instead.
//!
//! Rejecting it on *input* is not enough, because a cooperative writer does
//! not supply an epoch at all — it copies the published one — and so does
//! restore-candidate generation. A pointer that already carries `u64::MAX`
//! (which no claim, publication, or restore can produce, so only corruption or
//! forgery can install one) is therefore rejected while the pointer is
//! *validated*, which is the single choke point every one of those paths goes
//! through: `at_current_writer_epoch`, `begin_control_txn`, publication,
//! `claim_writer_authority`, current-state reads, and stable restore-base
//! resolution.
//!
//! ## Repair policy for an already-published terminal epoch
//!
//! Such a domain is terminal *in place*, deliberately: nothing rewrites the
//! pointer, because a repair that silently lowered the published epoch would
//! un-fence writers the pointer says are fenced. The retained history stays
//! fully readable, because checkpoint and [`StateToken`] reads resolve through
//! manifest identity and never consult the pointer. Recovery is therefore to
//! read the retained authority through a checkpoint or state token and restore
//! it into a fresh domain scope, which begins at epoch 0 with an intact claim
//! protocol.
//!
//! # Format versioning
//!
//! Format version 9 is the only supported on-disk format and is rooted beneath
//! `control/v1/` on fresh roots. It is format 7 plus the wall-clock
//! `committed_at_ms` stamp on manifests and transactions (format 8 is the
//! test-only bounded-directory authority). There is deliberately no migration
//! path from version 7 without stamps, version 6 without integrity roots,
//! version 5 without authenticated blocks, unfenced version 4, or older
//! JSON-anchor formats: unknown and old `format_version` values fail closed.
//!
//! Before active GC deletes a candidate page, it advances HEAD's checked
//! reclamation generation by exact-version CAS under retention coordination.
//! Publishers pinned before that fence lose CAS and must regenerate artifacts.
//! Candidate identities include staging generation; transactions also bind the
//! exact observed HEAD version. A GC-only fence preserves the selected manifest,
//! logical sequence, writer epoch, and physical layout.
//!
//! Restore *plans* are versioned separately from on-disk state artifacts,
//! because an in-flight restore attempt written by an older revision must
//! still be readable by the recovery path that has to supersede it. Plan
//! versions 1 through 7 are therefore decoded as legacy plans
//! that can be inspected and superseded but can never be applied. See
//! [`ControlMvpRestorePlan`].

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::Cursor;
use std::num::NonZeroU64;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arco_core::lock::DistributedLock;
use arco_core::storage::WriteResult;
use arco_core::{
    AuthorityRoot, AuthorityWritePrecondition, RootStorage, ScopedAuthorityStore, ScopedStorage,
};
use arrow::array::{
    Array, BinaryArray, BinaryBuilder, BooleanArray, BooleanBuilder, Int64Array, Int64Builder,
    UInt8Array, UInt8Builder, UInt64Array, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::MetadataVersion;
use arrow::ipc::reader::FileReaderBuilder;
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flatbuffers::VerifierOptions;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use ulid::Ulid;

#[cfg(test)]
use super::scan_all_entries_bounded;
use super::{
    ArcoStateAdmin, ArcoStateReader, ArcoStateStore, ArcoStateTxn, CheckpointOptions,
    CheckpointToken, CommitOutcome, KeyRange, KvPair, LayoutMaintenanceIntentV1,
    LayoutMaintenanceReason, PersistedAuthorityAdapter, PersistedAuthorityKind,
    PersistedAuthorityReference, PersistedRestoreParticipantPlan, PredicateInputSet,
    ProjectionIntentV1, RestoreAttemptIdentity, RestoreParticipantInspection,
    RestoredAuthorityEvidence, ScanPage, ScanRequest, StateRestoreParticipant, StateScope,
    StateStoreBindingIdentity, StateStoreCapabilities, StateToken, TxnOptions, VersionedValue,
    build_scan_page, build_scan_page_with_backend_boundary, expiry_hint_is_valid,
};
use crate::error::{CatalogError, Result};
use crate::gc::reachability::RetainedAuthorityRoots;
use crate::retention_coordination::{RetentionMutationEpoch, RetentionMutationKind};
use crate::workspace_snapshot::{
    RETENTION_GC_LOCK_MAX_RETRIES, RETENTION_GC_LOCK_PATH, RETENTION_GC_LOCK_TTL,
};

const IMPLEMENTATION: &str = "arco-state-control-mvp";
pub(crate) mod cost;
#[cfg(all(test, not(feature = "test-utils")))]
use cost::BoundedWork;
#[cfg(feature = "test-utils")]
pub use cost::BoundedWork;
#[allow(
    dead_code,
    reason = "Directory integration with authority publication is the next capacity slice"
)]
pub(crate) mod directory;
#[cfg(feature = "test-utils")]
mod eager_reference;
mod integrity;
#[allow(dead_code, reason = "V2 codecs await bounded authority integration")]
mod logical_v2;
pub use logical_v2::ProjectionIntentV2;
#[allow(dead_code, reason = "authority-8 integration in progress")]
mod bounded;
mod lazy;
mod object_memo;
#[allow(
    dead_code,
    reason = "physical descriptors await authority-8 integration"
)]
mod physical;
mod restore_key_policy;
mod retained;
#[cfg(feature = "test-utils")]
pub use bounded::SyntheticKvEntry;
#[cfg(feature = "test-utils")]
pub use bounded::marking::{GcMarkAdvance, GcMarkCursor, GcMarkVerifier, GcMarkedPlan};
pub use bounded::restore::{ControlMvpRestoreFenceWitness, ControlMvpRestorePlanV7};
pub use bounded::{CandidateRecoveryV2, ProjectionContinuationV2, ProjectionPageV2};
pub use restore_key_policy::RestoreKeyPolicy;
pub(crate) use retained::{RetainedSourcePublication, VerifiedRetainedPointer};
#[cfg(all(test, feature = "test-utils"))]
mod authority8_tests;
mod read_cache;
mod read_evidence;
mod replay_checksum;
pub use read_cache::{
    ControlMvpReadCache, ControlMvpReadCacheConfig, ControlMvpReadCachePoolStatistics,
    ControlMvpReadCacheStatistics,
};
use read_evidence::{ControlReadInput, ControlReadLayout};
pub(crate) mod maintenance;
use integrity::{
    AgeAnchorV1, AnchorParent, CheckpointValidation, HistoryAnchor, HistoryLink, PinnedSequenceV1,
    PurgedCountsV1, PurgedRow, RetentionHorizonV1, RewriteEquivalence, age_anchor_for_child,
    purged_rows_digest, validate_horizon_inputs,
};
use lazy::{TransactionBase, TransactionReads};
pub use maintenance::{
    DurableAuthorityBinding, DurableMaintenanceWorker, MaintenanceJobId, MaintenanceKind,
    MaintenanceProgress, MaintenanceStatus, PreparedMaintenance, PurgedCounts,
};
const RESTORE_PLAN_RECORD_TYPE: &str = "control_mvp_restore_plan";
const RESTORE_PLAN_VERSION: u32 = RESTORE_PLAN_VERSION_V8;
/// Restore plan 8 binds the digest of the restore key policy its candidate
/// was rendered under (`restore_key_policy_sha256`).
const RESTORE_PLAN_VERSION_V8: u32 = 8;
/// Restore plan 7 is the last shape written before restore key policies. It
/// pins `committed_at_ms` but not the key policy its candidate was rendered
/// under, so it cannot say which keys the candidate excluded and is
/// supersession-only.
///
/// Unrelated to the bounded authority-8 plan `ControlMvpRestorePlanV7`
/// (`PersistedRestoreParticipantPlan::ControlMvpV7`), a separate plan family.
const RESTORE_PLAN_VERSION_V7: u32 = 7;
/// Restore plan 6 is the last shape written on authority format 7. It predates
/// the `committed_at_ms` stamp plan 7 pins, so it can never reproduce format-9
/// candidate bytes and is supersession-only.
const RESTORE_PLAN_VERSION_V6: u32 = 6;
const RESTORE_PLAN_VERSION_V5: u32 = 5;
const RESTORE_PLAN_VERSION_V4: u32 = 4;
const RESTORE_PLAN_VERSION_V3: u32 = 3;
/// Restore-plan versions that predate the `control/v1/` authority layout.
/// They remain decodable only so recovery can safely supersede them without
/// dereferencing paths from the retired layout.
const RESTORE_PLAN_VERSION_V1: u32 = 1;
const RESTORE_PLAN_VERSION_V2: u32 = 2;
const ANCESTRY_COUNT_BUDGET: &str = "authenticated ancestry resolution budget exhausted";
const ANCESTRY_BYTE_BUDGET: &str = "authenticated ancestry metadata budget exhausted";
const ANCESTRY_STAMP_REGRESSION: &str =
    "invalid authenticated ancestry transition: timestamp regressed";

const CONTROL_MVP_FORMAT_VERSION: u32 = 9;
const SEGMENT_FORMAT_VERSION: u32 = 2;
const BLOCK_TARGET_BYTES: usize = 64 * 1024;
const MAX_BLOCK_BYTES: usize = 256 * 1024;
const MAX_SEGMENT_BLOCKS: usize = 4096;
const MAX_BLOOM_BYTES: usize = 128 * 1024;
const MAX_SEGMENT_BYTES: usize = 64 * 1024 * 1024;
const MAX_SCAN_ARROW_BYTES: usize = MAX_SEGMENT_BYTES;
const MAX_SEGMENT_INDEX_BYTES: usize = 512 * 1024;
const MAX_SEGMENT_ROWS: usize = 1_000_000;
const MAX_SEGMENT_FOOTER_TABLES: usize = 64;
const MAX_SEGMENT_FOOTER_DEPTH: usize = 16;
const MAX_SEGMENT_FOOTER_APPARENT_BYTES: usize = 1024 * 1024;
const MAX_HEAD_JSON_BYTES: usize = 64 * 1024;
const MAX_CONTROL_JSON_BYTES: usize = 1024 * 1024;
const MAX_CONTROL_JSON_PROBE_BYTES: u64 = MAX_CONTROL_JSON_BYTES as u64 + 1;
const MAX_TRANSACTION_JSON_BYTES: usize = 4 * 1024 * 1024;
const MAX_PROJECTION_INTENT_AGGREGATE_BYTES: usize = 4 * 1024 * 1024;
const L0_MAINTENANCE_INTENT_THRESHOLD: usize = 16;
const L0_MAINTENANCE_BACKPRESSURE_THRESHOLD: usize = 32;
const EMPTY_CURRENT_BASE_MARKER: &[u8] =
    br#"{"record_type":"control_mvp_empty_current_base","version":1}"#;

#[derive(Debug, Clone, Copy)]
struct SegmentLimits {
    block_target: usize,
    bytes: usize,
    index_bytes: usize,
    rows: usize,
}

const PRODUCTION_SEGMENT_LIMITS: SegmentLimits = SegmentLimits {
    block_target: BLOCK_TARGET_BYTES,
    bytes: MAX_SEGMENT_BYTES,
    index_bytes: MAX_SEGMENT_INDEX_BYTES,
    rows: MAX_SEGMENT_ROWS,
};

/// Object-store-backed state-store MVP for validating control-manifest authority.
#[derive(Clone)]
pub struct ControlMvpStateStore {
    storage: ScopedAuthorityStore,
    retention: RootStorage,
    binding_identity: StateStoreBindingIdentity,
    scope: StateScope,
    paths: ControlMvpPaths,
    authority_format: u32,
    checkpoint_interval: u64,
    writer_epoch: u64,
    segment_limits: SegmentLimits,
    l1_test_rows: Option<usize>,
    read_cache: Option<ControlMvpReadCache>,
    transaction_versions: Option<Arc<std::sync::Mutex<read_cache::TransactionVersions>>>,
    cache_namespace: Option<DurableAuthorityBinding>,
    durable_authority_binding: Option<Arc<DurableAuthorityBinding>>,
    absent_restore_fence: Option<Arc<ControlMvpRestoreFenceWitness>>,
    #[cfg(feature = "test-utils")]
    pub(crate) inline_fixture_ids: bool,
    bounded_recovery_bytes: Option<Arc<std::sync::Mutex<usize>>>,
}

impl ControlMvpStateStore {
    fn capture_config(&self) -> super::WorkspaceCaptureConfig {
        super::WorkspaceCaptureConfig {
            scope: self.scope.clone(),
            backend: self.binding_identity.clone(),
            authority_format: self.authority_format,
            durable_binding: self.durable_authority_binding.as_deref().copied(),
        }
    }

    fn reject_bounded_v1(&self, operation: &str) -> Result<()> {
        if self.authority_format == 8 {
            return Err(CatalogError::UnsupportedAuthorityFormat {
                message: format!("authority-8 does not support {operation}"),
            });
        }
        Ok(())
    }

    fn durable_authority8_binding(&self) -> Result<DurableAuthorityBinding> {
        self.durable_authority_binding
            .as_deref()
            .copied()
            .ok_or_else(|| {
                validation_failed(
                    "authority-8 retained sources require a durable authority binding",
                )
            })
    }

    async fn resolve_bounded_persisted_reference(
        &self,
        reference: &PersistedAuthorityReference,
    ) -> Result<ControlMvpRetainedReader> {
        retained::resolve(self, reference).await
    }

    async fn preflight_bounded_persisted_reference(
        &self,
        reference: &PersistedAuthorityReference,
        now: DateTime<Utc>,
        io: &mut crate::workspace_io_budget::WorkspaceCaptureIo<'_>,
    ) -> Result<()> {
        reference.validate()?;
        if reference.implementation() != IMPLEMENTATION {
            return Err(validation_failed(
                "persisted authority implementation does not match control MVP",
            ));
        }
        if reference.scope() != &self.scope {
            return Err(validation_failed(
                "persisted authority scope does not match control MVP store",
            ));
        }
        if reference.retention_deadline() <= now {
            return Err(validation_failed(
                "persisted authority reference is expired",
            ));
        }
        if reference.manifest_path() != self.paths.manifest_object(reference.manifest_id()) {
            return Err(validation_failed(
                "persisted authority manifest path is not canonical for this store",
            ));
        }
        if self.authority_format == 8 {
            return retained::preflight_with_workspace_io(self, reference, io).await;
        }
        self.preflight_bounded_checkpoint_reference(reference, now, io.workspace_budget())
            .await
    }

    async fn preflight_bounded_checkpoint_reference(
        &self,
        reference: &PersistedAuthorityReference,
        now: DateTime<Utc>,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<()> {
        if reference.reference_kind() != PersistedAuthorityKind::Checkpoint
            || reference.checkpoint_path().is_none()
            || reference.checkpoint_sha256().is_none()
        {
            return Err(validation_failed(
                "bounded workspace preflight requires checkpoint authority evidence",
            ));
        }
        let checkpoint_path = reference
            .checkpoint_path()
            .ok_or_else(|| validation_failed("checkpoint path is missing"))?;
        let prefix = format!("{}/checkpoints/", self.paths.base_prefix());
        let checkpoint_id = checkpoint_path
            .strip_prefix(&prefix)
            .and_then(|path| path.strip_suffix(".json"))
            .filter(|id| !id.is_empty() && !id.contains('/'))
            .ok_or_else(|| {
                validation_failed("persisted checkpoint path is not canonical for this store")
            })?;
        if self.paths.checkpoint_object(checkpoint_id) != checkpoint_path {
            return Err(validation_failed(
                "persisted checkpoint path is not canonical for this store",
            ));
        }
        let checkpoint_bytes = budget
            .read_immutable(
                &self.retention,
                checkpoint_path,
                None,
                reference.checkpoint_sha256().unwrap_or_default(),
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
            &checkpoint_bytes,
            "control-mvp-checkpoint",
            MAX_CONTROL_JSON_BYTES,
            "control MVP checkpoint",
        )?;
        checkpoint.validate(&self.scope, checkpoint_id)?;
        let meta = budget
            .head(&self.retention, checkpoint_path)
            .await?
            .ok_or_else(|| validation_failed("checkpoint protection is missing"))?;
        let created = meta
            .last_modified
            .ok_or_else(|| validation_failed("checkpoint protection has no creation timestamp"))?;
        let floor = u64::try_from(CONTROL_MVP_TOKEN_RETENTION_DAYS * 24 * 60 * 60)
            .map_err(|_| invariant_violation("invalid checkpoint retention floor"))?;
        let seconds = i64::try_from(checkpoint.min_retention_seconds.unwrap_or(floor).max(floor))
            .map_err(|_| validation_failed("checkpoint retention interval overflow"))?;
        if created
            .checked_add_signed(ChronoDuration::seconds(seconds))
            .ok_or_else(|| validation_failed("checkpoint retention deadline overflow"))?
            <= now
        {
            return Err(validation_failed("bounded checkpoint protection expired"));
        }
        let manifest_path = self.paths.manifest_object(reference.manifest_id());
        let manifest_bytes = budget
            .read_immutable(
                &self.retention,
                &manifest_path,
                None,
                reference.manifest_sha256(),
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &manifest_bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, reference.manifest_id())?;
        if manifest.logical_sequence != reference.logical_sequence() {
            return Err(invariant_violation(
                "persisted authority sequence does not match manifest",
            ));
        }
        checkpoint.validate_source(&manifest)?;
        if checkpoint.manifest_checksum_sha256 != sha256_hex(&manifest_bytes) {
            return Err(invariant_violation(
                "persisted checkpoint does not match authority manifest",
            ));
        }
        let mut state = self
            .load_bounded_checkpoint_states(&checkpoint.states, budget)
            .await?;
        checkpoint.validate_state(&mut state)
    }

    async fn persist_bounded_state_reference(
        &self,
        token: &StateToken,
        retention_deadline: DateTime<Utc>,
    ) -> Result<PersistedAuthorityReference> {
        self.durable_authority8_binding()?;
        let current = self
            .pin_bounded_base()
            .await?
            .token(self)
            .ok_or_else(|| validation_failed("authority-8 source requires a published HEAD"))?;
        if current.authority_manifest_id() != token.authority_manifest_id()
            || current.logical_sequence() != token.logical_sequence()
            || current.manifest_witness()? != token.manifest_witness()?
        {
            return Err(validation_failed(
                "authority-8 source token is not the authenticated current HEAD",
            ));
        }
        self.read_bounded_token(token).await?;
        let manifest_path = self.paths.manifest_object(token.authority_manifest_id());
        let manifest_bytes = self
            .get_json(&manifest_path, MAX_CONTROL_JSON_BYTES)
            .await?;
        validate_raw_checksum(
            &manifest_bytes,
            Some(token.manifest_witness()?),
            "authority-8 persisted state token witness",
        )?;
        let reference = PersistedAuthorityReference::new(
            IMPLEMENTATION,
            self.scope.clone(),
            PersistedAuthorityKind::StateToken,
            token.authority_manifest_id(),
            token.logical_sequence(),
            manifest_path,
            prefixed_sha256(&manifest_bytes),
            None,
            None,
            retention_deadline,
        )?;
        Ok(reference)
    }

    async fn require_legacy_lifecycle(&self, operation: &str) -> Result<()> {
        self.legacy_retention()?;
        self.require_physical_lifecycle(operation).await
    }

    async fn require_physical_lifecycle(&self, operation: &str) -> Result<()> {
        self.reject_bounded_v1(operation)?;
        self.load_pinned_pointer().await?;
        Ok(())
    }

    fn legacy_retention(&self) -> Result<&ScopedStorage> {
        self.retention
            .as_legacy_scoped()
            .ok_or_else(|| validation_failed("identity root lifecycle is not admitted"))
    }

    async fn authenticated_token_layout(&self, token: &StateToken) -> Result<ControlReadLayout> {
        let input = ControlReadInput::bind(self, token)?;
        let (token, witness) = input.for_store(self)?;
        let bytes = self
            .get_json(
                &self.paths.manifest_object(token.authority_manifest_id()),
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        validate_raw_checksum_for(
            self.scope.domain(),
            &bytes,
            Some(witness),
            "retained manifest format witness",
        )?;
        ControlReadLayout::decode(&bytes)
    }

    async fn scan_bounded_base(
        &self,
        base: &bounded::Base,
        request: ScanRequest,
    ) -> Result<ScanPage> {
        request.validate_for_scope(&self.scope)?;
        let end = lazy::prefix_end(request.prefix());
        let rows = base
            .range(
                self,
                request
                    .effective_start_after()
                    .unwrap_or_else(|| request.prefix()),
                end.as_deref(),
            )
            .await?;
        build_scan_page(
            &self.scope,
            request,
            base.token(self),
            rows.into_iter().filter_map(|(key, value)| {
                (!value.tombstone).then(|| {
                    KvPair::new(
                        key,
                        VersionedValue::new(value.bytes, Some(value.generation)),
                    )
                })
            }),
        )
    }

    async fn get_json(&self, path: &str, limit: usize) -> Result<Bytes> {
        let end = (limit as u64)
            .checked_add(1)
            .ok_or_else(|| invariant_violation("JSON probe overflow"))?;
        // Reserve before I/O. An error or cancellation conservatively retains
        // the reservation; successful reads refund the unused probe capacity.
        if let Some(budget) = &self.bounded_recovery_bytes {
            let mut remaining = budget
                .lock()
                .map_err(|_| invariant_violation("recovery evidence budget lock poisoned"))?;
            let probe = usize::try_from(end)
                .map_err(|_| invariant_violation("recovery JSON probe does not fit usize"))?;
            *remaining = remaining.checked_sub(probe).ok_or_else(|| {
                CatalogError::AmbiguousAuthorityOutcome {
                    message: "bounded recovery evidence byte budget exhausted before read".into(),
                }
            })?;
        }
        let bytes = self.storage.get_range(path, 0..end).await?;
        if let Some(budget) = &self.bounded_recovery_bytes {
            let unused = usize::try_from(end)
                .ok()
                .and_then(|probe| probe.checked_sub(bytes.len()))
                .ok_or_else(|| invariant_violation("recovery JSON read exceeded reserved probe"))?;
            let mut remaining = budget
                .lock()
                .map_err(|_| invariant_violation("recovery evidence budget lock poisoned"))?;
            *remaining = remaining
                .checked_add(unused)
                .ok_or_else(|| invariant_violation("recovery evidence budget refund overflow"))?;
        }
        if bytes.len() > limit {
            return Err(invariant_violation(format!(
                "authority JSON {} exceeds {limit} byte bound",
                path.to_ascii_lowercase()
            )));
        }
        Ok(bytes)
    }
    /// Stable implementation identifier for this MVP backend.
    pub const IMPLEMENTATION: &'static str = IMPLEMENTATION;

    /// Default number of committed transactions between automatic replay anchors.
    pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 32;

    /// Creates a control-state MVP store over workspace- or metastore-rooted storage.
    ///
    /// # Errors
    ///
    /// Returns validation errors for an invalid scope, an unsupported root family,
    /// a mismatch between the storage scope and state scope, a domain that cannot
    /// be represented as a safe object path, or default cache administration that
    /// cannot fit within its byte capacity.
    pub fn new(storage: impl Into<RootStorage>, scope: StateScope) -> Result<Self> {
        if matches!(scope.root(), AuthorityRoot::TenantIdentity) {
            return Err(validation_failed(
                "identity root lifecycle is not admitted in production",
            ));
        }

        Self::new_root(storage.into(), scope)
    }

    #[cfg(feature = "test-utils")]
    pub(super) fn new_identity_synthetic(storage: arco_core::IdentityStorage) -> Result<Self> {
        let scope = StateScope::tenant_identity(storage.tenant_id(), "identity");
        Self::new_root(RootStorage::Identity(storage), scope)
    }

    pub(super) fn new_identity_principals(storage: arco_core::IdentityStorage) -> Result<Self> {
        let scope = StateScope::tenant_identity(storage.tenant_id(), "principals");
        Self::new_root(RootStorage::Identity(storage), scope)
    }

    pub(super) async fn migration_principal_head(&self) -> Result<Option<(StateToken, String)>> {
        let Some((pointer, version, _)) = self.load_pinned_pointer().await? else {
            return Ok(None);
        };
        self.load_manifest_for_pointer(&pointer).await?;
        Ok(Some((
            self.token(pointer.manifest_id, pointer.logical_sequence)
                .with_manifest_witness(pointer.manifest_checksum_sha256),
            version,
        )))
    }

    /// Select a named identity revision only from checksum-linked current ancestry.
    pub(super) async fn named_principal_token(
        &self,
        current: &StateToken,
        manifest_id: &str,
        sequence: u64,
    ) -> Result<Option<StateToken>> {
        if sequence == 0 || sequence > current.logical_sequence() {
            return Ok(None);
        }
        if current.authority_manifest_id() == manifest_id && current.logical_sequence() == sequence
        {
            return Ok(Some(current.clone()));
        }
        self.resolve_ancestor(
            current.authority_manifest_id(),
            current.manifest_witness()?,
            |manifest, digest| {
                (manifest.manifest_id == manifest_id && manifest.logical_sequence == sequence).then(
                    || {
                        self.token(manifest.manifest_id.clone(), sequence)
                            .with_manifest_witness(digest.into())
                    },
                )
            },
        )
        .await
    }

    /// Reads the principal authority head in exactly one storage request.
    ///
    /// Unlike [`Self::load_pinned_pointer`] this has no multi-request fallback:
    /// a backend that cannot bind bytes to their version is refused.
    pub(super) async fn principal_head(&self) -> Result<PrincipalHead> {
        let (bytes, meta) = self
            .storage
            .get_bounded_with_meta(&self.paths.current_pointer(), MAX_HEAD_JSON_BYTES)
            .await?;
        if meta.version.is_empty() || meta.size != bytes.len() as u64 {
            return Err(invariant_violation("invalid native HEAD metadata or size"));
        }
        self.decode_pinned_pointer(&bytes).map(PrincipalHead)
    }

    /// Reads the value that the newest commit under `head` wrote for `key`.
    ///
    /// Four storage requests at most: manifest, transaction, segment directory
    /// and one block of at most `max_block_bytes`. Every principal commit
    /// rewrites its event log, so a newest commit without the key is invalid.
    /// So is a manifest without commits: identity maintenance is not admitted.
    pub(super) async fn newest_principal_value(
        &self,
        head: &PrincipalHead,
        key: &[u8],
        max_block_bytes: u64,
    ) -> Result<Bytes> {
        let missing = || invariant_violation("newest principal commit has no event log");
        let manifest = self.load_manifest_for_pointer(&head.0).await?;
        let newest = manifest.tx_refs.last().ok_or_else(missing)?;
        let segment = self.load_tx_metadata_direct(newest).await?.l0_segment;
        let (_, index) = self.load_segment_index_direct(&segment).await?;
        for block in &index.blocks {
            if block.record_kind == Some(SEGMENT_RECORD_KV)
                && block_key_bounds(block)?
                    .is_some_and(|(min, max)| key >= min.as_slice() && key <= max.as_slice())
            {
                if block.length > max_block_bytes {
                    return Err(invariant_violation("principal event log exceeds its bound"));
                }
                return self
                    .load_block_direct(&segment, block)
                    .await?
                    .into_iter()
                    .find(|row| row.key == key)
                    .and_then(|row| row.value)
                    .map(Bytes::from)
                    .ok_or_else(missing);
            }
        }
        Err(missing())
    }

    #[cfg(feature = "test-utils")]
    pub(super) fn identity_lifecycle(&self) -> (&RootStorage, &StateScope) {
        (&self.retention, &self.scope)
    }

    fn new_root(storage: RootStorage, scope: StateScope) -> Result<Self> {
        scope.validate()?;
        if storage.tenant_id() != scope.tenant_id() || storage.scope().root() != scope.root() {
            return Err(validation_failed(
                "control MVP storage scope does not match StateScope",
            ));
        }

        let paths = ControlMvpPaths::new(scope.domain());
        RootStorage::validate_path(&paths.current_pointer())?;
        let retention = storage.clone();
        let binding_identity = StateStoreBindingIdentity::from_root_storage(&storage);

        let store = Self {
            storage: ScopedAuthorityStore::new(storage),
            retention,
            binding_identity,
            scope,
            paths,
            authority_format: CONTROL_MVP_FORMAT_VERSION,
            checkpoint_interval: Self::DEFAULT_CHECKPOINT_INTERVAL,
            writer_epoch: 0,
            segment_limits: PRODUCTION_SEGMENT_LIMITS,
            l1_test_rows: None,
            read_cache: None,
            transaction_versions: None,
            cache_namespace: None,
            durable_authority_binding: None,
            absent_restore_fence: None,
            #[cfg(feature = "test-utils")]
            inline_fixture_ids: false,
            bounded_recovery_bytes: None,
        };
        store.with_read_cache_config(ControlMvpReadCacheConfig::default())
    }

    /// Creates an explicit synthetic authority-8 store.
    ///
    /// # Errors
    /// Returns the same scope and cache validation errors as `new`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_synthetic_bounded(
        storage: impl Into<RootStorage>,
        scope: StateScope,
    ) -> Result<Self> {
        let mut store = Self::new(storage, scope)?;
        store.authority_format = 8;
        Ok(store)
    }

    /// Supplies the trusted durable-location binding required by authority-8.
    #[must_use]
    pub fn with_durable_authority_binding(mut self, binding: DurableAuthorityBinding) -> Self {
        self.durable_authority_binding = Some(Arc::new(binding));
        self
    }

    /// Supplies an externally pinned fence witness for absent authority-8 restore.
    /// The caller must obtain this pin from trusted composition, never restore records.
    #[must_use]
    pub fn with_absent_restore_fence(mut self, witness: ControlMvpRestoreFenceWitness) -> Self {
        self.absent_restore_fence = Some(Arc::new(witness));
        self
    }

    /// Sets the automatic replay-anchor interval in committed transactions.
    #[must_use]
    pub const fn with_checkpoint_interval(mut self, interval: NonZeroU64) -> Self {
        self.checkpoint_interval = interval.get();
        self
    }

    #[cfg(test)]
    const fn with_segment_limits(mut self, limits: SegmentLimits) -> Self {
        self.segment_limits = limits;
        self
    }

    /// Resolves an authenticated outbox intent for isolated local cost measurement.
    ///
    /// # Errors
    /// Returns the normal provenance, integrity, and reconciliation errors.
    #[cfg(feature = "test-utils")]
    pub async fn resolve_test_projection_source(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
    ) -> Result<StateToken> {
        let intent = decode_json(record.payload(), "test projection intent")?;
        self.resolve_projection_source(record, &intent).await
    }

    /// Returns and resets thread-local SHA-256 helper calls and input bytes.
    /// Bloom probe hashing is excluded; this is local test instrumentation.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn take_test_authentication_work() -> (u64, u64) {
        TEST_SHA256_WORK.with(|work| work.replace((0, 0)))
    }

    /// Returns and resets canonical hash, rendered-state and rendered-transaction
    /// validation counts and input bytes, in that order. Local instrumentation only.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn take_test_integrity_work() -> [u64; 6] {
        TEST_INTEGRITY_WORK.with(|work| work.replace([0; 6]))
    }

    /// Sets bounded writer sizing for deterministic local scaling tests.
    ///
    /// # Errors
    /// Returns validation errors for values outside production reader caps.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_test_segment_sizing(mut self, l1_rows: usize, block_target: usize) -> Result<Self> {
        if l1_rows == 0
            || l1_rows > MAX_SEGMENT_ROWS / 2
            || !(8 * 1024..=MAX_BLOCK_BYTES).contains(&block_target)
        {
            return Err(validation_failed("invalid test writer sizing"));
        }
        self.l1_test_rows = Some(l1_rows);
        self.segment_limits.block_target = block_target;
        Ok(self)
    }

    /// Pins the writer fencing epoch this store publishes with.
    ///
    /// The epoch is *not* an authority grant: publication additionally
    /// requires it to equal the epoch recorded in the published pointer, so a
    /// pinned future epoch fails closed instead of advancing the pointer
    /// without a [`Self::claim_writer_authority`] call.
    ///
    /// # Errors
    ///
    /// Returns a validation error for [`u64::MAX`], which is never an
    /// acceptable epoch: publishing it would make the next claim's increment
    /// overflow and wedge the domain permanently. Out-of-range input is
    /// rejected rather than saturated, because saturating `u64::MAX` to
    /// `u64::MAX - 1` publishes the one epoch after which exactly one further
    /// claim is possible, which is the same wedge one step later.
    pub fn with_writer_epoch(mut self, writer_epoch: u64) -> Result<Self> {
        if writer_epoch == u64::MAX {
            return Err(unclaimable_writer_epoch());
        }
        self.writer_epoch = writer_epoch;
        Ok(self)
    }

    /// Returns this store bound to the writer epoch currently recorded in the
    /// published pointer (cooperative fencing), or unchanged when the domain
    /// has no published state yet.
    ///
    /// Store-maintenance writers (for example the projection outbox worker)
    /// use this to keep functioning after another writer advanced the epoch
    /// through [`Self::claim_writer_authority`]: they adopt the published
    /// epoch instead of failing [`CatalogError::StaleWriterEpoch`] forever.
    /// The adopted epoch equals the published one, so cooperative writers can
    /// never regress fencing nor fence other writers out.
    ///
    /// # Errors
    ///
    /// Returns storage or corrupt-pointer errors other than a missing pointer.
    pub async fn at_current_writer_epoch(mut self) -> Result<Self> {
        match self.load_pointer().await {
            Ok(pointer) => {
                self.writer_epoch = pointer.writer_epoch;
                Ok(self)
            }
            Err(CatalogError::NotFound { .. }) => Ok(self),
            Err(error) => Err(error),
        }
    }

    /// Returns the writer fencing epoch this store publishes with.
    #[must_use]
    pub const fn writer_epoch(&self) -> u64 {
        self.writer_epoch
    }

    /// Claims the next writer fencing epoch and returns a store bound to it.
    ///
    /// The claim is durably published through the current-pointer CAS, so
    /// every writer holding an older epoch fails closed on its next begin or
    /// publish attempt. This is the **only** operation that advances the
    /// published epoch: ordinary publication requires exact equality with it.
    ///
    /// # Errors
    ///
    /// Returns a validation error before any state exists (there is no
    /// authority to fence yet), a validation error when the claim would
    /// publish [`u64::MAX`] (which no later claim could supersede), and a CAS
    /// error when another writer moved the pointer concurrently.
    pub async fn claim_writer_authority(mut self) -> Result<Self> {
        let (pointer, pointer_version) = if self.authority_format == 8 {
            let base = self.pin_bounded_base().await?;
            let bytes = base.pointer_bytes().ok_or_else(|| {
                validation_failed("cannot claim a control MVP writer epoch before the first commit")
            })?;
            let version = base.pointer_version().ok_or_else(|| {
                invariant_violation("bounded writer claim has no pinned HEAD version")
            })?;
            (
                decode_json(bytes, "bounded writer claim HEAD")?,
                version.to_owned(),
            )
        } else {
            let pointer_meta = self.storage.head(&self.paths.current_pointer()).await?;
            let Some(pointer_meta) = pointer_meta else {
                return Err(validation_failed(
                    "cannot claim a control MVP writer epoch before the first commit",
                ));
            };
            (self.load_pointer().await?, pointer_meta.version)
        };
        let claimed_epoch = pointer
            .writer_epoch
            .checked_add(1)
            .ok_or_else(|| validation_failed("control MVP writer epoch overflow during claim"))?;
        if claimed_epoch == u64::MAX {
            return Err(unclaimable_writer_epoch());
        }
        // A fresh claim id makes this head byte-distinct from any concurrent
        // claim of the same epoch, so readback after a storage failure proves
        // only *this* write landed.
        let claimed = ControlMvpPointer {
            writer_epoch: claimed_epoch,
            claim_id: Some(format!(
                "claim-{}",
                cost::nonce().to_string().to_ascii_lowercase()
            )),
            ..pointer
        };
        let claimed_bytes = encode_json_limited(
            &claimed,
            MAX_HEAD_JSON_BYTES,
            "control MVP epoch-claim head",
        )?;
        let pointer_write = self
            .storage
            .put(
                &self.paths.current_pointer(),
                claimed_bytes.clone(),
                AuthorityWritePrecondition::MatchesVersion(pointer_version),
            )
            .await;
        match pointer_write {
            Ok(WriteResult::Success { .. }) => {
                self.writer_epoch = claimed_epoch;
                Ok(self)
            }
            Ok(WriteResult::PreconditionFailed { .. }) => Err(CatalogError::CasFailed {
                message: "control MVP writer epoch claim lost a pointer race".to_string(),
            }),
            Err(error) => {
                let committed = if self.authority_format == 8 {
                    self.load_pinned_pointer().await.is_ok_and(|current| {
                        current.is_some_and(|(_, _, bytes)| bytes == claimed_bytes)
                    })
                } else {
                    self.get_json(&self.paths.current_pointer(), MAX_HEAD_JSON_BYTES)
                        .await
                        .is_ok_and(|current| current == claimed_bytes)
                };
                if committed {
                    self.writer_epoch = claimed_epoch;
                    Ok(self)
                } else {
                    Err(ambiguous_authority_outcome_for(
                        self.scope.domain(),
                        format!(
                            "control MVP writer epoch claim could not be reconciled after storage failure: {error}"
                        ),
                    ))
                }
            }
        }
    }

    /// Returns the scope-relative paths used by this store.
    #[must_use]
    pub fn paths(&self) -> ControlMvpPaths {
        self.paths.clone()
    }

    /// Pins a concrete control-MVP transaction without reconstructing data.
    ///
    /// Reads authenticate selected immutable evidence on demand. The pin does
    /// not renew retention. Format-9 preparation may reuse a bounded set of
    /// immutable version observations across keys while the authority version
    /// remains unchanged. A new lookup checks that version before reusing them.
    /// Commit discards those observations and freshly validates the complete
    /// pinned state and every required anchor before publishing candidate artifacts.
    ///
    /// # Errors
    ///
    /// Returns an error when the requested transaction scope does not match or
    /// the current pointer-selected manifest cannot be loaded.
    pub async fn begin_control_txn(&self, opts: TxnOptions) -> Result<ControlMvpTxn> {
        opts.validate()?;
        if let Some(scope) = opts.scope()
            && scope != &self.scope
        {
            return Err(validation_failed(
                "transaction scope does not match control MVP store",
            ));
        }

        let base = self.pin_transaction_base().await?;
        validate_publication_epoch(self.writer_epoch, base.writer_epoch())?;
        let next_sequence = next_logical_sequence(
            base.logical_sequence(),
            "beginning a control MVP transaction",
        )?;
        let request_id = opts.request_id().map(ToOwned::to_owned);
        let suffix = opts.operation_id().map_or_else(
            || cost::nonce().to_string().to_ascii_lowercase(),
            ToOwned::to_owned,
        );
        let head_identity = sha256_hex(base.pointer_version().unwrap_or("").as_bytes());
        let suffix = format!(
            "{suffix}-head-{head_identity}-rg-{:020}",
            base.reclamation_generation()
        );
        let tx_id = request_id.clone().map_or_else(
            || format!("tx-{next_sequence:020}-{suffix}"),
            |request_id| format!("tx-{next_sequence:020}-{request_id}-{suffix}"),
        );
        let manifest_id = format!("manifest-{next_sequence:020}-{suffix}");

        // The loopback renderer may race stock prewrites or another render of the same key.
        #[cfg(feature = "test-utils")]
        let (tx_id, manifest_id) = if self.inline_fixture_ids {
            let nonce = Ulid::new();
            (
                format!("inline-{nonce}-{tx_id}"),
                format!("inline-{nonce}-{manifest_id}"),
            )
        } else {
            (tx_id, manifest_id)
        };

        let mut store = self.clone();
        store.transaction_versions = self.can_reuse_versions().then(Arc::default);
        Ok(ControlMvpTxn {
            store,
            base,
            reads: TransactionReads::default(),
            logical_operation: None,
            bounded_trims: Vec::new(),
            nonce: cost::nonce().0,
            #[cfg(any(test, feature = "test-utils"))]
            eager_base: None,
            request_id,
            tx_id,
            manifest_id,
            preconditions: Vec::new(),
            writes: BTreeMap::new(),
            outbox: Vec::new(),
            outbox_trim: Vec::new(),
            projection_intents: Vec::new(),
            checked_versions: Arc::default(),
            objects: Arc::default(),
        })
    }

    /// Reads projection outbox records selected by the current visible manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when visible artifacts are corrupt or unavailable.
    pub async fn current_projection_outbox(&self) -> Result<Vec<ControlMvpProjectionOutboxRecord>> {
        self.require_legacy_lifecycle("V1 outbox reads").await?;
        let token = self.current_state_token().await;
        match token {
            Ok(token) => self.projection_outbox_at(token).await,
            Err(error)
                if self
                    .storage
                    .head(&self.paths.current_pointer())
                    .await?
                    .is_none() =>
            {
                let _ = error;
                Ok(Vec::new())
            }
            Err(error) => Err(error),
        }
    }

    /// Reads projection outbox records selected by the manifest named by a token.
    ///
    /// # Errors
    ///
    /// Returns an error when the token scope mismatches or retained artifacts are
    /// corrupt or unavailable.
    pub async fn projection_outbox_at(
        &self,
        token: StateToken,
    ) -> Result<Vec<ControlMvpProjectionOutboxRecord>> {
        let mut records = self.load_state_at_token(&token).await?.outbox;
        for record in &mut records {
            record.observed_root = Some(token.clone());
        }
        Ok(records)
    }

    pub(crate) async fn resolve_projection_source(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
        intent: &ProjectionIntentV1,
    ) -> Result<StateToken> {
        let observed = record.observed_root.as_ref().ok_or_else(|| {
            invariant_violation("projection record has no authenticated observed root")
        })?;
        let decoded: ProjectionIntentV1 = decode_json(record.payload(), "projection provenance")?;
        if decoded != *intent
            || encode_json(intent, "projection provenance")? != *record.payload()
            || intent.source_scope() != &self.scope
            || observed.scope() != &self.scope
            || record.record_id() != intent.intent_id()
            || record.origin_sequence() != Some(intent.source_logical_sequence())
            || intent.source_logical_sequence() > observed.logical_sequence()
        {
            return Err(invariant_violation(
                "projection provenance does not match authenticated outbox record",
            ));
        }
        self.resolve_ancestor(
            observed.authority_manifest_id(),
            observed.manifest_witness()?,
            |manifest, digest| {
                (manifest.manifest_id == intent.source_authority_manifest_id()).then(|| {
                    self.token(manifest.manifest_id.clone(), manifest.logical_sequence)
                        .with_manifest_witness(digest.to_string())
                })
            },
        )
        .await?
        .filter(|token| token.logical_sequence() == intent.source_logical_sequence())
        .ok_or_else(|| {
            invariant_violation("projection source is absent from authenticated lineage")
        })
    }

    /// Recognises a restore notice in this domain's projection outbox and
    /// authenticates it against the restore commit it announces.
    ///
    /// Returns `Ok(None)` without any read when the record id does not start
    /// with `restore:`: the record does not claim to be a restore notice.
    /// Every record whose id starts with `restore:` claims to be one, and it
    /// is returned resolved only when all of these hold:
    ///
    /// 1. its payload decodes as a restore notice with exactly the five
    ///    notice fields and is byte-for-byte the canonical encoding the
    ///    restore writes;
    /// 2. its id is `restore:{restore_id}:{participant_attempt}:{domain}` of
    ///    that payload, and those name a valid restore attempt identity;
    /// 3. the payload's domain is this store's domain;
    /// 4. the record committed at the payload's result sequence;
    /// 5. walking authenticated ancestry from the root the record was read at
    ///    (not newer than it) finds the commit manifest at the result
    ///    sequence, skipping any maintenance or retention-horizon rewrite
    ///    published at that sequence since;
    /// 6. that commit is a restore: its manifest id and the id of its
    ///    transaction at that sequence are restore-rendered for that
    ///    sequence, and that transaction's request id is the record id.
    ///
    /// Only the manifests on that path and the commit's transaction metadata
    /// are read, never state. The returned token reads the restored state at
    /// the restore's own manifest.
    ///
    /// # Errors
    ///
    /// The refusals raised by checks 1 to 6, and the missing-transaction
    /// outcome, name the record id in their message.
    ///
    /// - [`CatalogError::Validation`] when the record itself is not a
    ///   well-formed notice of this domain: checks 1 to 4 (an uncommitted
    ///   record fails check 4).
    /// - [`CatalogError::InvariantViolation`] when the record is well formed
    ///   but the authenticated lineage refutes it: it carries no
    ///   authenticated observed root (it was not read from a committed
    ///   outbox), its root is of another scope or older than the result
    ///   sequence, checks 5 and 6 fail, or an object on the path fails its
    ///   checksum. A notice-shaped record committed by a plain transaction
    ///   fails here.
    /// - [`CatalogError::AmbiguousAuthorityOutcome`] when a manifest on the
    ///   ancestry path cannot be read (missing or failing), the ancestry
    ///   budget is exhausted, or the restore commit's transaction object is
    ///   missing; [`CatalogError::Storage`] when the transaction read fails
    ///   in transport. Both are retryable: the lineage may become readable.
    /// - Any other error (for example a transaction object that does not
    ///   decode) is passed through and is not retryable.
    pub async fn resolve_restore_notice_source(
        &self,
        record: &ControlMvpProjectionOutboxRecord,
    ) -> Result<Option<ControlMvpResolvedRestoreNotice>> {
        if !record.claims_restore_notice() {
            return Ok(None);
        }
        let id = record.record_id();
        let notice = decode_restore_notice_record(record, self.scope.domain())?;
        let sequence = notice.result_logical_sequence;
        let observed = record.observed_root.as_ref().ok_or_else(|| {
            restore_notice_invariant(id, "the record has no authenticated observed root")
        })?;
        if observed.scope() != &self.scope {
            return Err(restore_notice_invariant(
                id,
                "the observed root belongs to another scope",
            ));
        }
        if observed.logical_sequence() < sequence {
            return Err(restore_notice_invariant(
                id,
                "the result is newer than the authenticated root it was read at",
            ));
        }
        let commit = self
            .resolve_ancestor(
                observed.authority_manifest_id(),
                observed.manifest_witness()?,
                |manifest, digest| {
                    if manifest.logical_sequence < sequence {
                        return Some(None);
                    }
                    (manifest.logical_sequence == sequence
                        && manifest.equivalence.is_none()
                        && manifest.retention_horizon.is_none())
                    .then(|| {
                        Some(RestoreNoticeCommit {
                            manifest_id: manifest.manifest_id.clone(),
                            manifest_digest: digest.to_string(),
                            committed_at_ms: manifest.committed_at_ms,
                            tx_ref: manifest
                                .tx_refs
                                .iter()
                                .find(|tx_ref| tx_ref.sequence == sequence)
                                .cloned(),
                        })
                    })
                },
            )
            .await?
            .flatten()
            .ok_or_else(|| {
                restore_notice_invariant(id, "the result is absent from authenticated lineage")
            })?;
        let tx_ref = commit
            .tx_ref
            .as_ref()
            .filter(|tx_ref| {
                tx_ref
                    .tx_id
                    .starts_with(&restore_transaction_id_prefix(sequence))
                    && commit
                        .manifest_id
                        .starts_with(&restore_manifest_id_prefix(sequence))
            })
            .ok_or_else(|| restore_notice_invariant(id, "it was not committed by a restore"))?;
        // The manifest walk reports unreadable lineage as an ambiguous
        // outcome; a missing transaction object is retried the same way.
        let tx = self
            .load_tx_metadata(tx_ref)
            .await
            .map_err(|error| match error {
                CatalogError::NotFound { .. } => ambiguous_authority_outcome_for(
                    self.scope.domain(),
                    format!("restore notice {id}: the restore transaction is unavailable: {error}"),
                ),
                error => error,
            })?;
        if tx.request_id.as_deref() != Some(id) {
            return Err(restore_notice_invariant(
                id,
                "it was not committed by a restore that carries it",
            ));
        }
        Ok(Some(ControlMvpResolvedRestoreNotice {
            notice,
            token: self
                .token(commit.manifest_id, sequence)
                .with_manifest_witness(commit.manifest_digest),
            committed_at_ms: commit.committed_at_ms,
        }))
    }

    async fn load_current_base_state(&self) -> Result<ControlMvpBase> {
        self.pin_transaction_base()
            .await?
            .materialize(self, None)
            .await
    }

    async fn load_state_at_token(&self, token: &StateToken) -> Result<ReplayState> {
        if token.scope() != &self.scope {
            return Err(validation_failed(
                "StateToken scope does not match control MVP store",
            ));
        }
        let manifest = self
            .load_manifest_with_expected_checksum(
                token.authority_manifest_id(),
                Some(token.manifest_witness()?),
            )
            .await?;
        if manifest.logical_sequence != token.logical_sequence() {
            return Err(invariant_violation(
                "StateToken logical sequence does not match manifest",
            ));
        }
        self.replay_manifest(&manifest).await
    }

    async fn load_pointer(&self) -> Result<ControlMvpPointer> {
        self.load_pinned_pointer()
            .await?
            .map(|(pointer, _, _)| pointer)
            .ok_or_else(|| CatalogError::NotFound {
                entity: "control MVP HEAD".into(),
                name: self.paths.current_pointer(),
            })
    }

    async fn load_pinned_pointer(&self) -> Result<Option<(ControlMvpPointer, String, Bytes)>> {
        Ok(self
            .load_pinned_pointer_with_binding()
            .await?
            .map(|(pointer, version, bytes, _)| (pointer, version, bytes)))
    }

    async fn load_pinned_pointer_with_binding(
        &self,
    ) -> Result<Option<(ControlMvpPointer, String, Bytes, bool)>> {
        let path = self.paths.current_pointer();
        // Recovery retains its existing pre-I/O byte reservation and retry accounting.
        if self.bounded_recovery_bytes.is_none() {
            match self
                .storage
                .get_bounded_with_meta(&path, MAX_HEAD_JSON_BYTES)
                .await
            {
                Ok((bytes, meta)) => {
                    if meta.version.is_empty()
                        || meta.size != bytes.len() as u64
                        || bytes.len() > MAX_HEAD_JSON_BYTES
                    {
                        return Err(invariant_violation("invalid native HEAD metadata or size"));
                    }
                    let pointer = self.decode_pinned_pointer(&bytes)?;
                    return Ok(Some((pointer, meta.version, bytes, true)));
                }
                Err(arco_core::Error::UnsupportedOperation {
                    operation: "get_bounded_with_meta",
                }) => {}
                Err(arco_core::Error::NotFound(_)) => return Ok(None),
                Err(arco_core::Error::Storage {
                    message,
                    source: None,
                }) if message == "object exceeds bounded read limit" => {
                    return Err(invariant_violation(format!(
                        "control MVP mutable head exceeds {MAX_HEAD_JSON_BYTES} bytes"
                    )));
                }
                Err(error) => return Err(error.into()),
            }
        }
        for attempt in 0..3 {
            let Some(before) = self.storage.head(&path).await? else {
                if attempt == 0 {
                    return Ok(None);
                }
                return Err(invariant_violation(
                    "selected HEAD disappeared while pinning",
                ));
            };
            if before.version.is_empty() {
                return Err(invariant_violation("invalid HEAD version"));
            }
            if before.size > MAX_HEAD_JSON_BYTES as u64 {
                return Err(invariant_violation(format!(
                    "control MVP mutable head exceeds {MAX_HEAD_JSON_BYTES} bytes"
                )));
            }
            let bytes = self
                .get_json(&path, MAX_HEAD_JSON_BYTES)
                .await
                .map_err(|error| {
                    if matches!(error, CatalogError::NotFound { .. }) {
                        invariant_violation("selected HEAD bytes disappeared while pinning")
                    } else {
                        error
                    }
                })?;
            let after =
                self.storage.head(&path).await?.ok_or_else(|| {
                    invariant_violation("selected HEAD disappeared while pinning")
                })?;
            if after.version.is_empty() {
                return Err(invariant_violation("empty HEAD version after pointer read"));
            }
            if before.version != after.version {
                continue;
            }
            if before.size != after.size || after.size != bytes.len() as u64 {
                return Err(invariant_violation("HEAD size differs from pinned bytes"));
            }
            let pointer = self.decode_pinned_pointer(&bytes)?;
            return Ok(Some((pointer, before.version, bytes, false)));
        }
        if self.authority_format == CONTROL_MVP_FORMAT_VERSION {
            // Preserve the current-format restore preflight conflict classification.
            return Err(CatalogError::CasFailed {
                message: "HEAD pin retry budget exhausted".into(),
            });
        }
        Err(CatalogError::AmbiguousAuthorityOutcome {
            message: "HEAD pin retry budget exhausted".into(),
        })
    }

    fn decode_pinned_pointer(&self, bytes: &[u8]) -> Result<ControlMvpPointer> {
        validate_version_header(bytes, self.authority_format, "control MVP HEAD")?;
        let pointer: ControlMvpPointer =
            decode_json_limited(bytes, MAX_HEAD_JSON_BYTES, "control MVP mutable head")?;
        pointer.validate_versioned(&self.scope, self.authority_format)?;
        Ok(pointer)
    }

    async fn load_manifest_for_pointer(
        &self,
        pointer: &ControlMvpPointer,
    ) -> Result<ControlMvpManifest> {
        let manifest = self
            .load_manifest_with_expected_checksum(
                &pointer.manifest_id,
                Some(&pointer.manifest_checksum_sha256),
            )
            .await?;
        if manifest.logical_sequence != pointer.logical_sequence {
            return Err(invariant_violation(
                "HEAD logical sequence differs from authenticated manifest",
            ));
        }
        if pointer.writer_epoch < manifest.writer_epoch
            || pointer.reclamation_generation < manifest.reclamation_generation
        {
            return Err(invariant_violation(
                "HEAD fences precede authenticated manifest",
            ));
        }
        Ok(manifest)
    }

    #[cfg(test)]
    async fn load_manifest(&self, manifest_id: &str) -> Result<ControlMvpManifest> {
        self.load_manifest_with_expected_checksum(manifest_id, None)
            .await
    }

    async fn load_manifest_with_expected_checksum(
        &self,
        manifest_id: &str,
        expected_checksum: Option<&str>,
    ) -> Result<ControlMvpManifest> {
        let bytes = self
            .storage
            .get_range(
                &self.paths.manifest_object(manifest_id),
                0..MAX_CONTROL_JSON_PROBE_BYTES,
            )
            .await?;
        validate_raw_checksum_for(
            self.scope.domain(),
            &bytes,
            expected_checksum,
            "control MVP manifest reference checksum",
        )?;
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, manifest_id)?;
        Ok(manifest)
    }

    async fn replay_manifest(&self, manifest: &ControlMvpManifest) -> Result<ReplayState> {
        self.replay_manifest_with_directories(manifest, None).await
    }

    async fn replay_manifest_with_directories(
        &self,
        manifest: &ControlMvpManifest,
        directories: Option<&mut Vec<read_cache::CommitDirectory>>,
    ) -> Result<ReplayState> {
        let started = std::time::Instant::now();
        let replayed = self.replay_manifest_inner(manifest, directories).await;
        let declared_bytes = manifest
            .base_states
            .iter()
            .map(|state| {
                state
                    .segment_size_bytes
                    .saturating_add(state.index_size_bytes)
            })
            .chain(manifest.tx_refs.iter().map(|tx_ref| tx_ref.size_bytes))
            .fold(0_u64, u64::saturating_add);
        crate::metrics::record_state_store_replay(
            self.scope.domain(),
            started.elapsed().as_secs_f64(),
            declared_bytes,
        );
        replayed
    }

    async fn replay_manifest_inner(
        &self,
        manifest: &ControlMvpManifest,
        mut directories: Option<&mut Vec<read_cache::CommitDirectory>>,
    ) -> Result<ReplayState> {
        let mut state = self.load_state_snapshots(&manifest.base_states).await?;
        state.history_root.clone_from(&manifest.history_anchor.root);
        if let Some(render) = manifest
            .equivalence
            .as_ref()
            .and_then(|e| e.render_source.as_ref())
            && (state.logical_sequence != render.logical_sequence
                || state.checksum()? != render.state_checksum_sha256)
        {
            return Err(invariant_violation(
                "materialized rewrite differs from its render cut",
            ));
        }
        for tx_ref in &manifest.tx_refs {
            let tx = self
                .load_tx_for_replay(tx_ref, directories.as_deref_mut())
                .await?;
            state.apply_tx(&tx)?;
        }

        let checksum = state.checksum()?;
        if checksum != manifest.state_checksum_sha256 || state.history_root != manifest.history_root
        {
            return Err(invariant_violation(
                "control MVP manifest state checksum does not match replay",
            ));
        }
        Ok(state)
    }

    async fn verify_materialized_state(
        &self,
        references: &[ControlMvpStateRef],
        expected: &ReplayState,
    ) -> Result<()> {
        let mut actual = self.load_state_snapshots(references).await?;
        actual.history_root.clone_from(&expected.history_root);
        if actual != *expected || actual.checksum()? != expected.checksum()? {
            return Err(invariant_violation(
                "materialized successor base differs from parent state",
            ));
        }
        Ok(())
    }

    async fn replay_for_successor(&self, manifest: &ControlMvpManifest) -> Result<ReplayState> {
        self.replay_for_successor_with_directories(manifest, None)
            .await
    }

    async fn replay_for_successor_with_directories(
        &self,
        manifest: &ControlMvpManifest,
        directories: Option<&mut Vec<read_cache::CommitDirectory>>,
    ) -> Result<ReplayState> {
        let state = self
            .replay_manifest_with_directories(manifest, directories)
            .await?;
        if !manifest.anchor_states.is_empty() {
            self.verify_materialized_state(&manifest.anchor_states, &state)
                .await?;
        }
        Ok(state)
    }

    async fn load_state_snapshots(&self, references: &[ControlMvpStateRef]) -> Result<ReplayState> {
        let Some(first) = references.first() else {
            return Ok(ReplayState::default());
        };
        let mut combined = ReplayState {
            logical_sequence: first.logical_sequence,
            ..ReplayState::default()
        };
        let indexes = self.load_l1_indexes(references).await?;
        for (reference, (index_bytes, index)) in references.iter().zip(indexes) {
            let shard = self
                .load_state_snapshot_from_index(reference, &index_bytes, &index)
                .await?;
            combined.append_snapshot(shard)?;
        }
        Ok(combined)
    }

    async fn load_state_snapshot_from_index(
        &self,
        reference: &ControlMvpStateRef,
        index_bytes: &[u8],
        index: &ControlMvpSegmentIndex,
    ) -> Result<ControlMvpStateObject> {
        let segment_reference = state_segment_reference(reference);
        let rows = if self.read_cache.is_some() {
            Box::pin(self.cached_complete_rows(&segment_reference, index_bytes, index, None))
                .await?
        } else {
            let bytes = self.load_complete_segment(&segment_reference).await?;
            decode_segment_rows(&bytes, index_bytes, &segment_reference, &self.scope)?
        };
        let snapshot = state_object_from_segment_rows(reference, rows, &self.scope)?;
        snapshot.validate(&self.scope, reference)?;
        Ok(snapshot)
    }

    async fn load_segment_index(
        &self,
        reference: &ControlMvpSegmentRef,
    ) -> Result<(Bytes, ControlMvpSegmentIndex)> {
        if self.read_cache.is_none() {
            return self.load_segment_index_direct(reference).await;
        }
        cost::selection_read(
            "maintenance-source-metadata",
            Box::pin(self.cached_directory(reference)),
        )
        .await
    }
    async fn load_block(
        &self,
        reference: &ControlMvpSegmentRef,
        block: &ControlMvpBlock,
    ) -> Result<Vec<ControlMvpSegmentRow>> {
        if self.read_cache.is_none() {
            return self.load_block_direct(reference, block).await;
        }
        cost::selection_read(
            "maintenance-selected-data-reads",
            Box::pin(self.cached_block(reference, block)),
        )
        .await
    }
    /// Index read keyed by an exact version the caller re-checks after use.
    async fn load_segment_index_at_version(
        &self,
        reference: &ControlMvpSegmentRef,
        version: &str,
    ) -> Result<(Bytes, ControlMvpSegmentIndex)> {
        if self.read_cache.is_none() {
            return self.load_segment_index_direct(reference).await;
        }
        cost::selection_read(
            "maintenance-source-metadata",
            Box::pin(self.cached_directory_with(reference, Some(version))),
        )
        .await
    }
    /// Block read keyed by an exact version the caller re-checks after use.
    async fn load_block_at_version(
        &self,
        reference: &ControlMvpSegmentRef,
        block: &ControlMvpBlock,
        version: &str,
    ) -> Result<Vec<ControlMvpSegmentRow>> {
        if self.read_cache.is_none() {
            return self.load_block_direct(reference, block).await;
        }
        cost::selection_read(
            "maintenance-selected-data-reads",
            Box::pin(self.cached_block_with(reference, block, Some(version))),
        )
        .await
    }
    async fn load_tx_metadata(&self, reference: &ControlMvpTxRef) -> Result<ControlMvpTxObject> {
        if self.read_cache.is_none() {
            return self.load_tx_metadata_direct(reference).await;
        }
        Box::pin(self.cached_transaction(reference)).await
    }

    async fn load_segment_index_direct(
        &self,
        reference: &ControlMvpSegmentRef,
    ) -> Result<(Bytes, ControlMvpSegmentIndex)> {
        cost::selection_read("maintenance-source-metadata", async {
            if reference.index_size_bytes == 0
                || reference.index_size_bytes > MAX_SEGMENT_INDEX_BYTES as u64
            {
                return Err(invariant_violation("invalid declared directory length"));
            }
            let probe_end = reference
                .index_size_bytes
                .checked_add(1)
                .ok_or_else(|| invariant_violation("index probe overflow"))?;
            let index_bytes = self
                .storage
                .get_range(
                    &self.paths.segment_index(&reference.segment_id),
                    0..probe_end,
                )
                .await?;
            let index = self.decode_segment_index(reference, &index_bytes)?;
            Ok((index_bytes, index))
        })
        .await
    }

    fn decode_segment_index(
        &self,
        reference: &ControlMvpSegmentRef,
        index_bytes: &[u8],
    ) -> Result<ControlMvpSegmentIndex> {
        if index_bytes.len() as u64 != reference.index_size_bytes {
            return Err(invariant_violation(
                "directory length differs from owning reference",
            ));
        }
        validate_raw_checksum_for(
            self.scope.domain(),
            index_bytes,
            Some(&reference.index_checksum_sha256),
            "control MVP segment index reference checksum",
        )?;
        validate_version_header(index_bytes, SEGMENT_FORMAT_VERSION, "segment directory")?;
        let index: ControlMvpSegmentIndex = decode_json(index_bytes, "control MVP segment index")?;
        validate_segment_index_identity(&index, reference, &self.scope)?;
        validate_segment_index_key_metadata(&index)?;
        Ok(index)
    }

    async fn load_l1_indexes(
        &self,
        references: &[ControlMvpStateRef],
    ) -> Result<Vec<(Bytes, ControlMvpSegmentIndex)>> {
        let mut indexes = Vec::with_capacity(references.len());
        let mut prior_max_key: Option<Vec<u8>> = None;
        let mut saw_keyless_segment = false;
        let mut segment_ids = BTreeSet::new();
        for reference in references {
            if !segment_ids.insert(reference.state_id.as_str()) {
                return Err(invariant_violation(
                    "control MVP L1 segment set repeats a segment id",
                ));
            }
            let loaded = self
                .load_segment_index(&state_segment_reference(reference))
                .await?;
            if index_key_bounds(&loaded.1)? != state_reference_key_bounds(reference)? {
                return Err(invariant_violation(
                    "L1 directory bounds differ from owning reference",
                ));
            }
            match index_key_bounds(&loaded.1)? {
                Some((min_key, max_key)) => {
                    if saw_keyless_segment
                        || prior_max_key
                            .as_ref()
                            .is_some_and(|prior| prior.as_slice() >= min_key.as_slice())
                    {
                        return Err(invariant_violation(
                            "control MVP L1 segment key bounds overlap or are out of order",
                        ));
                    }
                    prior_max_key = Some(max_key);
                }
                None => saw_keyless_segment = true,
            }
            indexes.push(loaded);
        }
        Ok(indexes)
    }

    async fn load_block_direct(
        &self,
        reference: &ControlMvpSegmentRef,
        block: &ControlMvpBlock,
    ) -> Result<Vec<ControlMvpSegmentRow>> {
        cost::selection_read("maintenance-selected-data-reads", async {
            let path = match reference.level {
                ControlMvpSegmentLevel::L0 => self.paths.l0_segment_object(&reference.segment_id),
                ControlMvpSegmentLevel::L1 => self.paths.state_object(&reference.segment_id),
            };
            let end = block
                .offset
                .checked_add(block.length)
                .ok_or_else(|| invariant_violation("block range overflow"))?;
            let bytes = self.storage.get_range(&path, block.offset..end).await?;
            let rows = decode_block_rows(&bytes, block, self.scope.domain())?;
            for row in &rows {
                if row.logical_sequence != reference.logical_sequence {
                    return Err(invariant_violation("block sequence mismatch"));
                }
                if row.record_kind == SEGMENT_RECORD_KV
                    && (row.generation == 0
                        || row.generation > reference.logical_sequence
                        || (reference.level == ControlMvpSegmentLevel::L0
                            && row.generation != reference.logical_sequence)
                        || row.tombstone != row.value.is_none()
                        || row.origin_sequence.is_some())
                {
                    return Err(invariant_violation("invalid selected KV row"));
                }
            }
            Ok(rows)
        })
        .await
    }

    async fn indexed_point(
        &self,
        reference: &ControlMvpSegmentRef,
        index: &ControlMvpSegmentIndex,
        key: &[u8],
    ) -> Result<Option<StoredValue>> {
        if !segment_index_might_contain_key(index, key)? {
            return Ok(None);
        }
        for block in &index.blocks {
            if block.record_kind == Some(SEGMENT_RECORD_KV)
                && block_key_bounds(block)?
                    .is_some_and(|(min, max)| key >= min.as_slice() && key <= max.as_slice())
            {
                return Ok(self
                    .load_block(reference, block)
                    .await?
                    .into_iter()
                    .find(|row| row.key == key)
                    .map(stored_row_value));
            }
        }
        Ok(None)
    }

    async fn load_state_value_from_index(
        &self,
        reference: &ControlMvpStateRef,
        index_bytes: &[u8],
        index: &ControlMvpSegmentIndex,
        key: &[u8],
    ) -> Result<Option<StoredValue>> {
        let _ = index_bytes;
        self.indexed_point(&state_segment_reference(reference), index, key)
            .await
    }

    async fn write_rendered_state_snapshots(
        &self,
        rendered: &[RenderedControlMvpStateSegment],
    ) -> Result<()> {
        for segment in rendered {
            put_immutable_matching(
                &self.storage,
                &self.paths.state_object(&segment.reference.state_id),
                segment.bytes.clone(),
                "control MVP L1 segment already exists with different bytes",
            )
            .await?;
            put_immutable_matching(
                &self.storage,
                &self.paths.segment_index(&segment.reference.state_id),
                segment.index_bytes.clone(),
                "control MVP L1 segment index already exists with different bytes",
            )
            .await?;
        }
        Ok(())
    }

    fn render_state_snapshots(
        &self,
        state: &ReplayState,
        manifest_id: &str,
    ) -> Result<Vec<RenderedControlMvpStateSegment>> {
        let snapshot = ControlMvpStateObject::from_replay(
            state,
            state_segment_id_for_manifest(manifest_id, 0),
            &self.scope,
        );
        let rows = segment_rows_for_state(&snapshot);
        let mut target_limits = half_segment_limits(self.segment_limits);
        if let Some(rows) = self.l1_test_rows {
            target_limits.rows = target_limits.rows.min(rows);
        }
        let row_shards = partition_state_rows(
            &rows,
            state.logical_sequence,
            manifest_id,
            &self.scope,
            target_limits,
        )?;
        let rendered = row_shards
            .into_iter()
            .enumerate()
            .map(|(ordinal, rows)| {
                let state_id = state_segment_id_for_manifest(manifest_id, ordinal);
                let (bytes, index_bytes, segment_reference) = encode_segment(
                    &state_id,
                    ControlMvpSegmentLevel::L1,
                    state.logical_sequence,
                    &self.scope,
                    &rows,
                    target_limits,
                )?;
                let (min_key_hex, max_key_hex) = segment_row_key_bounds_hex(&rows);
                Ok(RenderedControlMvpStateSegment {
                    reference: ControlMvpStateRef {
                        segment_size_bytes: segment_reference.segment_size_bytes,
                        index_size_bytes: segment_reference.index_size_bytes,
                        state_id,
                        logical_sequence: state.logical_sequence,
                        checksum_sha256: segment_reference.checksum_sha256,
                        index_checksum_sha256: segment_reference.index_checksum_sha256,
                        min_key_hex,
                        max_key_hex,
                    },
                    bytes,
                    index_bytes,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.validate_rendered_state(state, &rendered)?;
        Ok(rendered)
    }

    fn validate_rendered_state(
        &self,
        expected: &ReplayState,
        rendered: &[RenderedControlMvpStateSegment],
    ) -> Result<()> {
        #[cfg(feature = "test-utils")]
        record_integrity_work(
            1,
            rendered
                .iter()
                .map(|segment| segment.bytes.len() + segment.index_bytes.len())
                .sum(),
        );
        let mut actual = ReplayState {
            logical_sequence: expected.logical_sequence,
            history_root: expected.history_root.clone(),
            ..ReplayState::default()
        };
        for segment in rendered {
            let reference = state_segment_reference(&segment.reference);
            let rows = decode_segment_rows(
                &segment.bytes,
                &segment.index_bytes,
                &reference,
                &self.scope,
            )?;
            if segment_row_key_bounds_hex(&rows)
                != (
                    segment.reference.min_key_hex.clone(),
                    segment.reference.max_key_hex.clone(),
                )
            {
                return Err(invariant_violation(
                    "rendered L1 bounds differ from owning reference",
                ));
            }
            actual.append_snapshot(state_object_from_segment_rows(
                &segment.reference,
                rows,
                &self.scope,
            )?)?;
        }
        if actual != *expected || actual.checksum()? != expected.checksum()? {
            return Err(invariant_violation(
                "rendered rewrite is not equivalent to expected state",
            ));
        }
        Ok(())
    }

    fn validate_rendered_transaction(
        &self,
        tx: &ControlMvpTxObject,
        bytes: &[u8],
        index: &[u8],
    ) -> Result<()> {
        #[cfg(feature = "test-utils")]
        record_integrity_work(2, bytes.len() + index.len());
        let rows = decode_segment_rows(bytes, index, &tx.l0_segment, &self.scope)?;
        let mut decoded = tx.clone();
        decoded.hydrate_from_segment_rows(rows)?;
        if integrity::mutation_digest(&decoded)? != tx.history.mutation_sha256 {
            return Err(invariant_violation(
                "rendered transaction differs from expected mutation",
            ));
        }
        Ok(())
    }

    async fn load_l0_segment_rows(
        &self,
        reference: &ControlMvpSegmentRef,
        directories: Option<&mut Vec<read_cache::CommitDirectory>>,
    ) -> Result<Vec<ControlMvpSegmentRow>> {
        if let Some(directories) = directories {
            // The commit already accounts for replay and its metadata reads.
            let (index_bytes, index, observation) =
                Box::pin(self.cached_commit_directory(reference)).await?;
            let rows = Box::pin(self.cached_complete_rows(
                reference,
                &index_bytes,
                &index,
                Some(observation.version()),
            ))
            .await?;
            directories.push(observation);
            return Ok(rows);
        }
        if self.read_cache.is_some() {
            let (index_bytes, index) = self.load_segment_index(reference).await?;
            return Box::pin(self.cached_complete_rows(reference, &index_bytes, &index, None))
                .await;
        }
        let bytes = self.load_complete_segment(reference).await?;
        let (index_bytes, _) = self.load_segment_index(reference).await?;
        decode_segment_rows(&bytes, &index_bytes, reference, &self.scope)
    }

    async fn classify_commit_directory_error(
        &self,
        base: &TransactionBase,
        error: CatalogError,
    ) -> CatalogError {
        let CatalogError::NotFound { entity, name } = &error else {
            return error;
        };
        if entity != read_cache::CommitDirectory::ENTITY {
            return error;
        }
        let missing = invariant_violation("selected L0 replay directory is missing");
        let Some(pinned_version) = base.pointer_version() else {
            return missing;
        };
        // GC fences the HEAD before deleting. Prove that the new cut no longer
        // selects this key before letting the caller retry against that authority.
        let (pointer, version, _) = match self.load_pinned_pointer().await {
            Ok(Some(pinned)) => pinned,
            Ok(None) => return missing,
            Err(error) => return error,
        };
        if version == pinned_version
            || pointer.reclamation_generation <= base.reclamation_generation()
        {
            return missing;
        }
        let manifest = match self.load_manifest_for_pointer(&pointer).await {
            Ok(manifest) => manifest,
            Err(error) => return error,
        };
        if manifest
            .tx_refs
            .iter()
            .any(|tx| self.paths.segment_index(&tx.tx_id) == *name)
            || manifest
                .owning_states()
                .any(|state| self.paths.segment_index(&state.state_id) == *name)
        {
            return missing;
        }
        if pointer.writer_epoch > self.writer_epoch {
            return stale_writer_epoch(self.writer_epoch, pointer.writer_epoch);
        }
        CatalogError::CasFailed {
            message: "control MVP HEAD advanced and retired the replay directory".into(),
        }
    }

    async fn load_complete_segment(&self, reference: &ControlMvpSegmentRef) -> Result<Bytes> {
        if reference.segment_size_bytes == 0
            || reference.segment_size_bytes > MAX_SEGMENT_BYTES as u64
        {
            return Err(invariant_violation("invalid declared segment length"));
        }
        let end = reference
            .segment_size_bytes
            .checked_add(1)
            .ok_or_else(|| invariant_violation("segment probe overflow"))?;
        let path = match reference.level {
            ControlMvpSegmentLevel::L0 => self.paths.l0_segment_object(&reference.segment_id),
            ControlMvpSegmentLevel::L1 => self.paths.state_object(&reference.segment_id),
        };
        let bytes = self.storage.get_range(&path, 0..end).await?;
        if bytes.len() as u64 != reference.segment_size_bytes {
            return Err(invariant_violation(
                "segment length differs from owning reference",
            ));
        }
        Ok(bytes)
    }

    async fn load_tx(&self, tx_ref: &ControlMvpTxRef) -> Result<ControlMvpTxObject> {
        self.load_tx_for_replay(tx_ref, None).await
    }

    async fn load_tx_for_replay(
        &self,
        tx_ref: &ControlMvpTxRef,
        directories: Option<&mut Vec<read_cache::CommitDirectory>>,
    ) -> Result<ControlMvpTxObject> {
        let mut tx = self.load_tx_metadata(tx_ref).await?;
        let rows = self
            .load_l0_segment_rows(&tx.l0_segment, directories)
            .await?;
        tx.hydrate_from_segment_rows(rows)?;
        Ok(tx)
    }

    async fn load_tx_metadata_direct(
        &self,
        tx_ref: &ControlMvpTxRef,
    ) -> Result<ControlMvpTxObject> {
        if tx_ref.size_bytes == 0 || tx_ref.size_bytes > MAX_TRANSACTION_JSON_BYTES as u64 {
            return Err(invariant_violation("invalid transaction reference length"));
        }
        let bytes = self
            .get_json(
                &self.paths.tx_object(&tx_ref.tx_id),
                usize::try_from(tx_ref.size_bytes)
                    .map_err(|_| invariant_violation("transaction metadata length overflow"))?,
            )
            .await?;
        if bytes.len() as u64 != tx_ref.size_bytes {
            return Err(invariant_violation(
                "transaction length differs from owning reference",
            ));
        }
        validate_raw_checksum_for(
            self.scope.domain(),
            &bytes,
            Some(&tx_ref.checksum_sha256),
            "control MVP transaction reference checksum",
        )?;
        let tx: ControlMvpTxObject = decode_envelope_limited(
            &bytes,
            "control-mvp-tx",
            MAX_TRANSACTION_JSON_BYTES,
            "control MVP transaction",
        )?;
        tx.validate(&self.scope, tx_ref)?;
        Ok(tx)
    }

    async fn load_tx_write_if_indexed(
        &self,
        tx_ref: &ControlMvpTxRef,
        key: &[u8],
    ) -> Result<Option<ControlMvpWriteEntry>> {
        let tx = self.load_tx_metadata(tx_ref).await?;
        let (_, index) = self.load_segment_index(&tx.l0_segment).await?;
        Ok(self
            .indexed_point(&tx.l0_segment, &index, key)
            .await?
            .map(|value| ControlMvpWriteEntry {
                key: key.to_vec(),
                generation: value.generation,
                value: (!value.tombstone).then(|| value.bytes.to_vec()),
                expires_at_ms: value.expires_at_ms,
            }))
    }

    async fn get_from_manifest(
        &self,
        manifest: &ControlMvpManifest,
        key: &[u8],
    ) -> Result<Option<Bytes>> {
        Ok(self
            .get_versioned_from_manifest(manifest, key)
            .await?
            .filter(|value| !value.tombstone)
            .map(|value| value.bytes))
    }

    async fn get_versioned_from_manifest(
        &self,
        manifest: &ControlMvpManifest,
        key: &[u8],
    ) -> Result<Option<StoredValue>> {
        let mut selected = None;
        for reference in &manifest.base_states {
            let bounds = state_reference_key_bounds(reference)?;
            if !bounds
                .as_ref()
                .is_some_and(|(min, max)| key >= min.as_slice() && key <= max.as_slice())
            {
                continue;
            }
            let (index_bytes, index) = self
                .load_segment_index(&state_segment_reference(reference))
                .await?;
            if index_key_bounds(&index)? != bounds {
                return Err(invariant_violation(
                    "manifest and directory key bounds differ",
                ));
            }
            selected = self
                .load_state_value_from_index(reference, &index_bytes, &index, key)
                .await?;
        }
        for tx_ref in &manifest.tx_refs {
            if let Some(write) = self.load_tx_write_if_indexed(tx_ref, key).await? {
                selected = Some(StoredValue {
                    bytes: Bytes::from(write.value.clone().unwrap_or_default()),
                    generation: write.generation,
                    tombstone: write.value.is_none(),
                    expires_at_ms: write.expires_at_ms,
                });
            }
        }
        Ok(selected)
    }

    fn validate_manifest_read_metadata(&self, manifest: &ControlMvpManifest) -> Result<()> {
        manifest.validate(&self.scope, &manifest.manifest_id)
    }

    async fn scan_manifest_page(
        &self,
        manifest: &ControlMvpManifest,
        request: ScanRequest,
        observed_token: StateToken,
    ) -> Result<ScanPage> {
        self.scan_manifest_page_with_arrow_budget(
            manifest,
            request,
            observed_token,
            MAX_SCAN_ARROW_BYTES,
        )
        .await
    }

    #[allow(clippy::too_many_lines)]
    async fn scan_manifest_page_with_arrow_budget(
        &self,
        manifest: &ControlMvpManifest,
        request: ScanRequest,
        observed_token: StateToken,
        raw_arrow_budget: usize,
    ) -> Result<ScanPage> {
        request.validate_for_scope(&self.scope)?;
        let prefix = request.prefix();
        let start_after = request.effective_start_after();
        let mut stream =
            lazy::ResolvedRows::new(self, Some(manifest), prefix, start_after, None).await?;
        let mut budget = BlockScanBudget {
            blocks: 64,
            segments: request.max_segments(),
            bytes: raw_arrow_budget,
        };
        let mut entries = Vec::new();
        let mut logical_bytes = 0_usize;
        let mut boundary = None;
        let mut has_more = false;
        loop {
            let ready = stream.fill(self, &mut budget).await?;
            if !ready {
                if boundary.is_none() {
                    return Err(CatalogError::MaintenanceBackpressure {
                        message:
                            "scan overlay prevents safe progress within block/segment/byte budget"
                                .to_string(),
                    });
                }
                has_more = true;
                break;
            }
            let Some(key) = stream.key().map(<[u8]>::to_vec) else {
                break;
            };
            let row = stream
                .take(&key)
                .ok_or_else(|| invariant_violation("scan merge lost selected row"))?;
            if !row.tombstone {
                let value = row.bytes;
                let size = key
                    .len()
                    .checked_add(value.len())
                    .ok_or_else(|| invariant_violation("scan byte count overflow"))?;
                if logical_bytes.saturating_add(size) > request.max_bytes() && boundary.is_some() {
                    has_more = true;
                    break;
                }
                logical_bytes = logical_bytes.saturating_add(size);
                entries.push(KvPair::new(
                    key.clone(),
                    VersionedValue::new(value, Some(row.generation)),
                ));
            }
            boundary = Some(key);
            if entries.len() >= request.max_rows() || logical_bytes >= request.max_bytes() {
                has_more = stream.may_have_more();
                break;
            }
        }
        build_scan_page_with_backend_boundary(
            &self.scope,
            request,
            Some(observed_token),
            entries,
            if has_more { boundary } else { None },
        )
    }

    async fn load_bounded_checkpoint_pointer(
        &self,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<ControlMvpPointer> {
        let (bytes, _) = budget
            .read_stable(
                &self.retention,
                &self.paths.current_pointer(),
                MAX_HEAD_JSON_BYTES,
            )
            .await?
            .ok_or_else(|| CatalogError::NotFound {
                entity: "control MVP HEAD".into(),
                name: self.paths.current_pointer(),
            })?;
        validate_version_header(&bytes, CONTROL_MVP_FORMAT_VERSION, "control MVP HEAD")?;
        let pointer: ControlMvpPointer =
            decode_json_limited(&bytes, MAX_HEAD_JSON_BYTES, "control MVP mutable head")?;
        pointer.validate_versioned(&self.scope, CONTROL_MVP_FORMAT_VERSION)?;
        Ok(pointer)
    }

    async fn load_bounded_checkpoint_manifest(
        &self,
        pointer: &ControlMvpPointer,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<ControlMvpManifest> {
        let bytes = budget
            .read_immutable(
                &self.retention,
                &self.paths.manifest_object(&pointer.manifest_id),
                None,
                &pointer.manifest_checksum_sha256,
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, &pointer.manifest_id)?;
        if manifest.logical_sequence != pointer.logical_sequence
            || pointer.writer_epoch < manifest.writer_epoch
            || pointer.reclamation_generation < manifest.reclamation_generation
        {
            return Err(invariant_violation(
                "bounded checkpoint HEAD and authenticated manifest differ",
            ));
        }
        Ok(manifest)
    }

    async fn load_bounded_checkpoint_index(
        &self,
        reference: &ControlMvpSegmentRef,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<(Bytes, ControlMvpSegmentIndex)> {
        if reference.index_size_bytes == 0
            || reference.index_size_bytes > MAX_SEGMENT_INDEX_BYTES as u64
        {
            return Err(invariant_violation("invalid declared directory length"));
        }
        let index_bytes = budget
            .read_immutable(
                &self.retention,
                &self.paths.segment_index(&reference.segment_id),
                Some(
                    usize::try_from(reference.index_size_bytes)
                        .map_err(|_| invariant_violation("index length overflows usize"))?,
                ),
                &reference.index_checksum_sha256,
                MAX_SEGMENT_INDEX_BYTES,
            )
            .await?;
        validate_version_header(&index_bytes, SEGMENT_FORMAT_VERSION, "segment directory")?;
        let index: ControlMvpSegmentIndex = decode_json(&index_bytes, "control MVP segment index")?;
        validate_segment_index_identity(&index, reference, &self.scope)?;
        validate_segment_index_key_metadata(&index)?;
        Ok((index_bytes, index))
    }

    async fn load_bounded_checkpoint_segment(
        &self,
        reference: &ControlMvpSegmentRef,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<Bytes> {
        if reference.segment_size_bytes == 0
            || reference.segment_size_bytes > MAX_SEGMENT_BYTES as u64
        {
            return Err(invariant_violation("invalid declared segment length"));
        }
        let path = match reference.level {
            ControlMvpSegmentLevel::L0 => self.paths.l0_segment_object(&reference.segment_id),
            ControlMvpSegmentLevel::L1 => self.paths.state_object(&reference.segment_id),
        };
        budget
            .read_immutable(
                &self.retention,
                &path,
                Some(
                    usize::try_from(reference.segment_size_bytes)
                        .map_err(|_| invariant_violation("segment length overflows usize"))?,
                ),
                &reference.checksum_sha256,
                MAX_SEGMENT_BYTES,
            )
            .await
    }

    async fn load_bounded_checkpoint_states(
        &self,
        references: &[ControlMvpStateRef],
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<ReplayState> {
        let Some(first) = references.first() else {
            return Ok(ReplayState::default());
        };
        let mut state = ReplayState {
            logical_sequence: first.logical_sequence,
            ..ReplayState::default()
        };
        let mut previous_max = None;
        let mut saw_keyless = false;
        let mut ids = BTreeSet::new();
        for reference in references {
            if !ids.insert(reference.state_id.as_str()) {
                return Err(invariant_violation(
                    "control MVP L1 segment set repeats a segment id",
                ));
            }
            let segment = state_segment_reference(reference);
            let (index_bytes, index) = self.load_bounded_checkpoint_index(&segment, budget).await?;
            if index_key_bounds(&index)? != state_reference_key_bounds(reference)? {
                return Err(invariant_violation(
                    "L1 directory bounds differ from owning reference",
                ));
            }
            match index_key_bounds(&index)? {
                Some((minimum, maximum)) => {
                    if saw_keyless
                        || previous_max
                            .as_ref()
                            .is_some_and(|prior: &Vec<u8>| prior.as_slice() >= minimum.as_slice())
                    {
                        return Err(invariant_violation(
                            "control MVP L1 segment key bounds overlap or are out of order",
                        ));
                    }
                    previous_max = Some(maximum);
                }
                None => saw_keyless = true,
            }
            let bytes = self
                .load_bounded_checkpoint_segment(&segment, budget)
                .await?;
            let rows = decode_segment_rows(&bytes, &index_bytes, &segment, &self.scope)?;
            state.append_snapshot(state_object_from_segment_rows(
                reference,
                rows,
                &self.scope,
            )?)?;
        }
        Ok(state)
    }

    async fn load_bounded_checkpoint_tx(
        &self,
        reference: &ControlMvpTxRef,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<ControlMvpTxObject> {
        if reference.size_bytes == 0 || reference.size_bytes > MAX_TRANSACTION_JSON_BYTES as u64 {
            return Err(invariant_violation("invalid transaction reference length"));
        }
        let bytes = budget
            .read_immutable(
                &self.retention,
                &self.paths.tx_object(&reference.tx_id),
                Some(
                    usize::try_from(reference.size_bytes)
                        .map_err(|_| invariant_violation("transaction length overflows usize"))?,
                ),
                &reference.checksum_sha256,
                MAX_TRANSACTION_JSON_BYTES,
            )
            .await?;
        let mut tx: ControlMvpTxObject = decode_envelope_limited(
            &bytes,
            "control-mvp-tx",
            MAX_TRANSACTION_JSON_BYTES,
            "control MVP transaction",
        )?;
        tx.validate(&self.scope, reference)?;
        let segment_bytes = self
            .load_bounded_checkpoint_segment(&tx.l0_segment, budget)
            .await?;
        let (index_bytes, _) = self
            .load_bounded_checkpoint_index(&tx.l0_segment, budget)
            .await?;
        tx.hydrate_from_segment_rows(decode_segment_rows(
            &segment_bytes,
            &index_bytes,
            &tx.l0_segment,
            &self.scope,
        )?)?;
        Ok(tx)
    }

    async fn replay_bounded_checkpoint_manifest(
        &self,
        manifest: &ControlMvpManifest,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<ReplayState> {
        let mut state = self
            .load_bounded_checkpoint_states(&manifest.base_states, budget)
            .await?;
        state.history_root.clone_from(&manifest.history_anchor.root);
        if let Some(render) = manifest
            .equivalence
            .as_ref()
            .and_then(|equivalence| equivalence.render_source.as_ref())
            && (state.logical_sequence != render.logical_sequence
                || state.checksum()? != render.state_checksum_sha256)
        {
            return Err(invariant_violation(
                "materialized rewrite differs from its render cut",
            ));
        }
        for reference in &manifest.tx_refs {
            state.apply_tx(&self.load_bounded_checkpoint_tx(reference, budget).await?)?;
        }
        if state.checksum()? != manifest.state_checksum_sha256
            || state.history_root != manifest.history_root
        {
            return Err(invariant_violation(
                "control MVP manifest state checksum does not match replay",
            ));
        }
        Ok(state)
    }

    async fn prepare_bounded_checkpoint(
        &self,
        options: &CheckpointOptions,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<(ControlMvpCheckpoint, Vec<RenderedControlMvpStateSegment>)> {
        if options.scope().is_some_and(|scope| scope != &self.scope) {
            return Err(validation_failed(
                "checkpoint scope does not match control MVP store",
            ));
        }
        let pointer = self.load_bounded_checkpoint_pointer(budget).await?;
        let manifest = self
            .load_bounded_checkpoint_manifest(&pointer, budget)
            .await?;
        let expected = self
            .replay_bounded_checkpoint_manifest(&manifest, budget)
            .await?;
        let checkpoint_id = format!(
            "checkpoint-{:020}-rg-{:020}-{}",
            pointer.logical_sequence,
            pointer.reclamation_generation,
            cost::nonce().to_string().to_ascii_lowercase()
        );
        let (states, rendered) = if !manifest.anchor_states.is_empty() {
            (manifest.anchor_states.clone(), Vec::new())
        } else if manifest.tx_refs.is_empty() && !manifest.base_states.is_empty() {
            (manifest.base_states.clone(), Vec::new())
        } else {
            let rendered = self.render_state_snapshots(&expected, &checkpoint_id)?;
            let states = rendered
                .iter()
                .map(|segment| segment.reference.clone())
                .collect();
            (states, rendered)
        };
        if rendered.is_empty() {
            let mut state = self.load_bounded_checkpoint_states(&states, budget).await?;
            state.history_root.clone_from(&manifest.history_root);
            if state != expected || state.checksum()? != manifest.state_checksum_sha256 {
                return Err(invariant_violation(
                    "checkpoint reused state differs from authority manifest",
                ));
            }
        }
        let checkpoint = ControlMvpCheckpoint {
            validation: CheckpointValidation {
                encoding_version: 1,
                source_manifest_sha256: pointer.manifest_checksum_sha256.clone(),
                source_history_root: manifest.history_root.clone(),
                source_physical_root: manifest.physical_root.clone(),
                state_checksum_sha256: manifest.state_checksum_sha256.clone(),
                checkpoint_physical_root: integrity::checkpoint_physical_digest(
                    &self.scope.clone(),
                    &states,
                )?,
            },
            reclamation_generation: pointer.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.scope.clone(),
            checkpoint_id: checkpoint_id.clone(),
            manifest_id: pointer.manifest_id,
            logical_sequence: pointer.logical_sequence,
            manifest_checksum_sha256: pointer.manifest_checksum_sha256,
            states,
            min_retention_seconds: options.min_retention_seconds(),
            retention_horizon: manifest.retention_horizon.clone(),
        };
        checkpoint.validate(&self.scope, &checkpoint.checkpoint_id)?;
        checkpoint.validate_source(&manifest)?;
        encode_envelope_limited(
            "control-mvp-checkpoint",
            &checkpoint,
            MAX_CONTROL_JSON_BYTES,
            "control MVP checkpoint",
        )?;
        Ok((checkpoint, rendered))
    }

    async fn write_bounded_checkpoint_artifacts(
        &self,
        rendered: &[RenderedControlMvpStateSegment],
        checkpoint: &ControlMvpCheckpoint,
        context: &mut super::RetainedSourceCaptureContext<'_>,
    ) -> Result<CheckpointToken> {
        let (epoch, budget) = context.publication_io();
        for segment in rendered {
            epoch
                .put_immutable_bounded_with_limit(
                    &self.paths.state_object(&segment.reference.state_id),
                    segment.bytes.clone(),
                    MAX_SEGMENT_BYTES,
                    budget,
                )
                .await?;
            epoch
                .put_immutable_bounded_with_limit(
                    &self.paths.segment_index(&segment.reference.state_id),
                    segment.index_bytes.clone(),
                    MAX_SEGMENT_INDEX_BYTES,
                    budget,
                )
                .await?;
        }
        let bytes = encode_envelope_limited(
            "control-mvp-checkpoint",
            checkpoint,
            MAX_CONTROL_JSON_BYTES,
            "checkpoint",
        )?;
        let witness = sha256_hex(&bytes);
        epoch
            .put_immutable_bounded(
                &self.paths.checkpoint_object(&checkpoint.checkpoint_id),
                bytes,
                budget,
            )
            .await?;
        Ok(self
            .checkpoint_token(checkpoint.checkpoint_id.clone())
            .with_checkpoint_witness(witness))
    }

    async fn persist_bounded_checkpoint_reference(
        &self,
        token: &CheckpointToken,
        retention_deadline: DateTime<Utc>,
        context: &mut super::RetainedSourceCaptureContext<'_>,
    ) -> Result<PersistedAuthorityReference> {
        let now = cost::now();
        if retention_deadline <= now || token.scope() != &self.scope {
            return Err(validation_failed(
                "bounded checkpoint reference scope or retention deadline differs",
            ));
        }
        let checkpoint_path = self.paths.checkpoint_object(token.checkpoint_id());
        let budget = context.io();
        let checkpoint_bytes = budget
            .read_immutable(
                &self.retention,
                &checkpoint_path,
                None,
                token.checkpoint_witness()?,
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
            &checkpoint_bytes,
            "control-mvp-checkpoint",
            MAX_CONTROL_JSON_BYTES,
            "control MVP checkpoint",
        )?;
        checkpoint.validate(&self.scope, token.checkpoint_id())?;
        let meta = budget
            .head(&self.retention, &checkpoint_path)
            .await?
            .ok_or_else(|| validation_failed("checkpoint protection is missing"))?;
        let created = meta
            .last_modified
            .ok_or_else(|| validation_failed("checkpoint protection has no creation timestamp"))?;
        let floor = u64::try_from(CONTROL_MVP_TOKEN_RETENTION_DAYS * 24 * 60 * 60)
            .map_err(|_| invariant_violation("invalid checkpoint retention floor"))?;
        let seconds = i64::try_from(checkpoint.min_retention_seconds.unwrap_or(floor).max(floor))
            .map_err(|_| validation_failed("checkpoint retention interval overflow"))?;
        if created
            .checked_add_signed(ChronoDuration::seconds(seconds))
            .ok_or_else(|| validation_failed("checkpoint retention deadline overflow"))?
            <= now
        {
            return Err(validation_failed("bounded checkpoint protection expired"));
        }
        let manifest_path = self.paths.manifest_object(&checkpoint.manifest_id);
        let manifest_bytes = budget
            .read_immutable(
                &self.retention,
                &manifest_path,
                None,
                &checkpoint.manifest_checksum_sha256,
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &manifest_bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, &checkpoint.manifest_id)?;
        checkpoint.validate_source(&manifest)?;
        let mut state = self
            .load_bounded_checkpoint_states(&checkpoint.states, budget)
            .await?;
        checkpoint.validate_state(&mut state)?;
        PersistedAuthorityReference::new(
            IMPLEMENTATION,
            self.scope.clone(),
            PersistedAuthorityKind::Checkpoint,
            checkpoint.manifest_id,
            checkpoint.logical_sequence,
            manifest_path,
            prefixed_sha256(&manifest_bytes),
            Some(checkpoint_path),
            Some(prefixed_sha256(&checkpoint_bytes)),
            retention_deadline,
        )
    }

    async fn prepare_bounded_checkpoint_source(
        &self,
        context: &mut super::RetainedSourceCaptureContext<'_>,
        retention_deadline: DateTime<Utc>,
    ) -> Result<super::PreparedRetainedSource> {
        let now = cost::now();
        let seconds = u64::try_from(retention_deadline.signed_duration_since(now).num_seconds())
            .map_err(|_| {
                validation_failed("checkpoint retention deadline must be in the future")
            })?;
        let options = CheckpointOptions::new(Some(self.scope.clone()))
            .with_min_retention_seconds(seconds)
            .with_external_retention_coordination();
        let (checkpoint, rendered) = self
            .prepare_bounded_checkpoint(&options, context.io())
            .await?;
        let token = self
            .write_bounded_checkpoint_artifacts(&rendered, &checkpoint, context)
            .await?;
        let reference = self
            .persist_bounded_checkpoint_reference(&token, retention_deadline, context)
            .await?;
        Ok(super::PreparedRetainedSource::checkpoint(reference))
    }

    async fn write_checkpoint(
        &self,
        checkpoint: &ControlMvpCheckpoint,
        bytes: Bytes,
    ) -> Result<()> {
        let path = self.paths.checkpoint_object(&checkpoint.checkpoint_id);
        match self
            .storage
            .put(
                &path,
                bytes.clone(),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await
        {
            Ok(WriteResult::Success { .. }) => Ok(()),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(precondition_failed(
                "control MVP checkpoint object already exists",
            )),
            Err(error) => {
                // An exact immutable record proves publication, even if its PUT
                // response was lost. Absence cannot prove a remote PUT is terminal.
                if self
                    .get_json(&path, MAX_CONTROL_JSON_BYTES)
                    .await
                    .is_ok_and(|visible| visible == bytes)
                {
                    Ok(())
                } else {
                    Err(ambiguous_authority_outcome_for(
                        self.scope.domain(),
                        format!(
                            "control MVP checkpoint publication could not be reconciled: {error}"
                        ),
                    ))
                }
            }
        }
    }

    /// Publishes immutable checkpoint artifacts without acquiring retention
    /// coordination. The caller must already own a durable retention epoch and
    /// must treat any returned error as an uncertain external mutation.
    async fn publish_checkpoint_under_retention(
        &self,
        opts: &CheckpointOptions,
    ) -> Result<CheckpointToken> {
        let (checkpoint, rendered) = self.prepare_checkpoint(opts).await?;
        self.write_rendered_state_snapshots(&rendered).await?;
        let bytes = encode_envelope_limited(
            "control-mvp-checkpoint",
            &checkpoint,
            MAX_CONTROL_JSON_BYTES,
            "checkpoint",
        )?;
        let witness = sha256_hex(&bytes);
        self.write_checkpoint(&checkpoint, bytes).await?;
        Ok(self
            .checkpoint_token(checkpoint.checkpoint_id)
            .with_checkpoint_witness(witness))
    }

    async fn prepare_checkpoint(
        &self,
        opts: &CheckpointOptions,
    ) -> Result<(ControlMvpCheckpoint, Vec<RenderedControlMvpStateSegment>)> {
        let pointer = self.load_pointer().await?;
        let manifest = self.load_manifest_for_pointer(&pointer).await?;
        let expected_state = self.replay_manifest(&manifest).await?;
        let checkpoint_id = format!(
            "checkpoint-{:020}-rg-{:020}-{}",
            pointer.logical_sequence,
            pointer.reclamation_generation,
            cost::nonce().to_string().to_ascii_lowercase()
        );
        // Reuse the manifest's own anchored snapshot when it has one;
        // otherwise materialize the replay state as a new immutable snapshot
        // so checkpoint reads never replay history.
        let (state_refs, rendered) = if !manifest.anchor_states.is_empty() {
            (manifest.anchor_states.clone(), Vec::new())
        } else if manifest.tx_refs.is_empty() && !manifest.base_states.is_empty() {
            (manifest.base_states.clone(), Vec::new())
        } else {
            let rendered = self.render_state_snapshots(&expected_state, &checkpoint_id)?;
            let state_refs = rendered
                .iter()
                .map(|segment| segment.reference.clone())
                .collect();
            (state_refs, rendered)
        };
        if rendered.is_empty() {
            let mut state = self.load_state_snapshots(&state_refs).await?;
            state.history_root.clone_from(&manifest.history_root);
            if state != expected_state || state.checksum()? != manifest.state_checksum_sha256 {
                return Err(invariant_violation(
                    "checkpoint reused state differs from authority manifest",
                ));
            }
        }
        let checkpoint = ControlMvpCheckpoint {
            validation: CheckpointValidation {
                encoding_version: 1,
                source_manifest_sha256: pointer.manifest_checksum_sha256.clone(),
                source_history_root: manifest.history_root.clone(),
                source_physical_root: manifest.physical_root.clone(),
                state_checksum_sha256: manifest.state_checksum_sha256.clone(),
                checkpoint_physical_root: integrity::checkpoint_physical_digest(
                    &self.scope,
                    &state_refs,
                )?,
            },
            reclamation_generation: pointer.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.scope.clone(),
            checkpoint_id: checkpoint_id.clone(),
            manifest_id: pointer.manifest_id,
            logical_sequence: pointer.logical_sequence,
            manifest_checksum_sha256: pointer.manifest_checksum_sha256,
            states: state_refs,
            min_retention_seconds: opts.min_retention_seconds(),
            retention_horizon: manifest.retention_horizon.clone(),
        };
        checkpoint.validate(&self.scope, &checkpoint.checkpoint_id)?;
        checkpoint.validate_source(&manifest)?;
        encode_envelope_limited(
            "control-mvp-checkpoint",
            &checkpoint,
            MAX_CONTROL_JSON_BYTES,
            "control MVP checkpoint",
        )?;
        Ok((checkpoint, rendered))
    }

    async fn load_checkpoint(&self, token: &CheckpointToken) -> Result<ControlMvpCheckpoint> {
        let checkpoint_id = token.checkpoint_id();
        let bytes = self
            .get_json(
                &self.paths.checkpoint_object(checkpoint_id),
                MAX_CONTROL_JSON_BYTES,
            )
            .await?;
        validate_raw_checksum_for(
            self.scope.domain(),
            &bytes,
            Some(token.checkpoint_witness()?),
            "checkpoint token witness",
        )?;
        let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
            &bytes,
            "control-mvp-checkpoint",
            MAX_CONTROL_JSON_BYTES,
            "control MVP checkpoint",
        )?;
        checkpoint.validate(&self.scope, checkpoint_id)?;
        Ok(checkpoint)
    }

    async fn validate_checkpoint_protection(
        &self,
        checkpoint: &ControlMvpCheckpoint,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let meta = self
            .storage
            .head(&self.paths.checkpoint_object(&checkpoint.checkpoint_id))
            .await?
            .ok_or_else(|| validation_failed("checkpoint protection is missing"))?;
        let created = meta
            .last_modified
            .ok_or_else(|| validation_failed("checkpoint protection has no creation timestamp"))?;
        let floor = u64::try_from(CONTROL_MVP_TOKEN_RETENTION_DAYS * 24 * 60 * 60)
            .map_err(|_| invariant_violation("invalid checkpoint retention floor"))?;
        let seconds = i64::try_from(checkpoint.min_retention_seconds.unwrap_or(floor).max(floor))
            .map_err(|_| validation_failed("checkpoint retention interval overflow"))?;
        let deadline = created
            .checked_add_signed(ChronoDuration::seconds(seconds))
            .ok_or_else(|| validation_failed("checkpoint retention deadline overflow"))?;
        if deadline <= now {
            let checkpoint_path = self.paths.checkpoint_object(&checkpoint.checkpoint_id);
            let checksum = prefixed_sha256(
                &self
                    .get_json(&checkpoint_path, MAX_CONTROL_JSON_BYTES)
                    .await?,
            );
            if !self
                .externally_protected(now, |reference| {
                    reference.checkpoint_path() == Some(checkpoint_path.as_str())
                        && reference.checkpoint_sha256() == Some(checksum.as_str())
                        && reference.manifest_id() == checkpoint.manifest_id
                        && reference.logical_sequence() == checkpoint.logical_sequence
                        && reference.manifest_sha256()
                            == format!("sha256:{}", checkpoint.manifest_checksum_sha256)
                })
                .await?
            {
                return Err(validation_failed(
                    "checkpoint protection expired; object existence cannot renew it",
                ));
            }
        }
        Ok(())
    }

    // A caller can hold the identity of a staged manifest even when its CAS
    // never landed. Only published lineage supplies source-protection evidence.
    // The time floor keeps the historical manifest and all intervening links
    // protected while a coordinated retained-root publication validates them.
    async fn validate_state_token_protection(
        &self,
        token: &StateToken,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let pointer = self.load_pointer().await?;
        if pointer.manifest_id == token.authority_manifest_id() {
            if pointer.manifest_checksum_sha256 != token.manifest_witness()?
                || pointer.logical_sequence != token.logical_sequence()
            {
                return Err(invariant_violation(
                    "token differs from selected HEAD witness",
                ));
            }
            return Ok(());
        }
        let meta = self
            .storage
            .head(&self.paths.manifest_object(token.authority_manifest_id()))
            .await?
            .ok_or_else(|| validation_failed("state token protection is missing"))?;
        if meta.last_modified.is_none_or(|created| {
            created <= now - ChronoDuration::days(CONTROL_MVP_TOKEN_RETENTION_DAYS)
        }) {
            let checksum = prefixed_sha256(
                &self
                    .get_json(
                        &self.paths.manifest_object(token.authority_manifest_id()),
                        MAX_CONTROL_JSON_BYTES,
                    )
                    .await?,
            );
            let manifest_id = token.authority_manifest_id();
            if self
                .externally_protected(now, |reference| {
                    reference.manifest_id() == manifest_id
                        && reference.logical_sequence() == token.logical_sequence()
                        && reference.manifest_sha256() == checksum
                        && token
                            .control_manifest_witness()
                            .is_some_and(|witness| checksum == format!("sha256:{witness}"))
                })
                .await?
            {
                return Ok(());
            }
            return Err(validation_failed("state token protection expired"));
        }
        let witness = token.manifest_witness()?;
        let acknowledged = self
            .resolve_ancestor(
                &pointer.manifest_id,
                &pointer.manifest_checksum_sha256,
                |manifest, _digest| {
                    (manifest.manifest_id == token.authority_manifest_id())
                        .then_some(manifest.logical_sequence == token.logical_sequence())
                },
            )
            .await?;
        if acknowledged == Some(true) {
            self.load_manifest_with_expected_checksum(token.authority_manifest_id(), Some(witness))
                .await?;
            return Ok(());
        }
        Err(validation_failed(
            "state token has no acknowledged publication in authority lineage",
        ))
    }

    async fn externally_protected(
        &self,
        now: DateTime<Utc>,
        matches: impl Fn(&PersistedAuthorityReference) -> bool,
    ) -> Result<bool> {
        #[cfg(feature = "test-utils")]
        if matches!(self.retention, RootStorage::Identity(_)) {
            let mut roots = super::identity_probe::IdentityRetainedReferences::new(
                &self.retention,
                &self.scope,
                now,
            );
            while let Some(reference) = roots.next().await? {
                if matches(&reference) {
                    validate_control_mvp_authority_format(&self.paths, &reference)?;
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        self.legacy_retention()?;
        let mut roots = RetainedAuthorityRoots::new(&self.retention, now);
        while let Some(root) = roots.next().await? {
            for reference in root.authorities {
                if reference.scope() == &self.scope
                    && reference.implementation() == IMPLEMENTATION
                    && matches(&reference)
                {
                    validate_control_mvp_authority_format(&self.paths, &reference)?;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn token(&self, manifest_id: String, logical_sequence: u64) -> StateToken {
        StateToken {
            authority_evidence: None,
            scope: self.scope.clone(),
            logical_sequence,
            authority_manifest_id: manifest_id,
        }
    }

    fn checkpoint_token(&self, checkpoint_id: String) -> CheckpointToken {
        CheckpointToken {
            expected_checkpoint_sha256: None,
            scope: self.scope.clone(),
            checkpoint_id,
        }
    }

    /// Determines whether an exact transaction reference is part of the
    /// visible lineage, independent of how many replay anchors have been
    /// committed since it published.
    ///
    /// The bounded transaction suffix resets at every anchor, so a suffix-only
    /// scan would misreport an applied restore as absent (and therefore
    /// Superseded) once `checkpoint_interval` commits pass. This walk starts
    /// at the current suffix and follows the anchor chain backwards — each
    /// ordered `base_states` set names shards written by exactly one producing
    /// manifest, whose own `anchor_states` must byte-match the followed set
    /// (binding every shard's raw checksum) — until the
    /// referenced sequence is covered or genesis is reached. Every hop loads an
    /// envelope-checksummed manifest and the anchor sequence strictly
    /// decreases, so the walk is deterministic, fail-closed, and bounded by
    /// the number of anchors, not by history length.
    #[allow(clippy::option_if_let_else)]
    async fn tx_in_lineage(
        &self,
        parent: &ControlMvpBase,
        planned: &ControlMvpTxRef,
    ) -> Result<bool> {
        if planned.sequence > parent.state.logical_sequence {
            return Ok(false);
        }
        let Some(id) = &parent.manifest_id else {
            return Ok(false);
        };
        let digest = parent
            .manifest_checksum_sha256
            .as_deref()
            .ok_or_else(|| invariant_violation("missing lineage root witness"))?;
        let found = self
            .resolve_ancestor(id, digest, |manifest, _digest| {
                if let Some(found) = manifest
                    .tx_refs
                    .iter()
                    .find(|tx| tx.sequence == planned.sequence)
                {
                    Some(found == planned)
                } else if manifest.logical_sequence < planned.sequence {
                    Some(false)
                } else {
                    None
                }
            })
            .await?;
        Ok(found.unwrap_or(false))
    }

    async fn resolve_ancestor<T>(
        &self,
        id: &str,
        digest: &str,
        select: impl FnMut(&ControlMvpManifest, &str) -> Option<T>,
    ) -> Result<Option<T>> {
        self.resolve_ancestor_bounded(id, digest, select, 4096, 64 * 1024 * 1024)
            .await
    }

    /// Walks authenticated ancestry from `id`/`digest` toward genesis,
    /// validating every parent→child transition (kind, history, monotone
    /// stamp and the age-anchor render rule), until `select` answers,
    /// genesis is reached (`Ok(None)`), or a budget is exhausted (error).
    /// A parent object that no longer exists is an unavailable lineage.
    #[allow(clippy::too_many_lines)]
    async fn resolve_ancestor_bounded<T>(
        &self,
        id: &str,
        digest: &str,
        mut select: impl FnMut(&ControlMvpManifest, &str) -> Option<T>,
        max_manifests: usize,
        max_bytes: usize,
    ) -> Result<Option<T>> {
        let mut next = Some((id.to_string(), digest.to_string()));
        let mut visited = BTreeSet::new();
        let mut metadata_bytes = 0_usize;
        let mut child: Option<AncestorTransition> = None;
        while let Some((id, digest)) = next {
            if visited.len() >= max_manifests || metadata_bytes >= max_bytes {
                return Err(ambiguous_authority_outcome_for(
                    self.scope.domain(),
                    ANCESTRY_COUNT_BUDGET,
                ));
            }
            if !visited.insert(id.clone()) {
                return Err(invariant_violation("cyclic authority lineage"));
            }
            let remaining = max_bytes - metadata_bytes;
            let probe_end = MAX_CONTROL_JSON_PROBE_BYTES.min(remaining as u64);
            let bytes = self
                .storage
                .get_range(&self.paths.manifest_object(&id), 0..probe_end)
                .await
                .map_err(|error| {
                    ambiguous_authority_outcome_for(
                        self.scope.domain(),
                        format!("authenticated ancestry is unavailable: {error}"),
                    )
                })?;
            metadata_bytes = metadata_bytes
                .checked_add(bytes.len())
                .ok_or_else(|| invariant_violation("ancestry metadata byte overflow"))?;
            if metadata_bytes > max_bytes
                || (bytes.len() == remaining && sha256_hex(&bytes) != digest)
            {
                return Err(ambiguous_authority_outcome_for(
                    self.scope.domain(),
                    ANCESTRY_BYTE_BUDGET,
                ));
            }
            validate_raw_checksum_for(
                self.scope.domain(),
                &bytes,
                Some(&digest),
                "authenticated ancestry manifest",
            )?;
            let manifest: ControlMvpManifest = decode_envelope_limited(
                &bytes,
                "control-mvp-manifest",
                MAX_CONTROL_JSON_BYTES,
                "authenticated ancestor",
            )?;
            manifest.validate(&self.scope, &id)?;
            if let Some(child) = child {
                let successor_digest = sha256_hex(&encode_json(
                    &manifest.successor_anchor(),
                    "lineage successor",
                )?);
                let mutation = manifest.logical_sequence.checked_add(1) == Some(child.sequence)
                    && manifest.layout_generation == child.layout
                    && child.equivalence.is_none()
                    && child.retention_horizon.is_none()
                    && successor_digest == child.predecessor_digest;
                let source_physical_matches = child.equivalence.as_ref().is_some_and(|evidence| {
                    evidence.source_physical_root == manifest.physical_root
                });
                let maintenance = manifest.logical_sequence == child.sequence
                    && manifest.layout_generation.checked_add(1) == Some(child.layout)
                    && manifest.state_checksum_sha256 == child.checksum
                    && child.retention_horizon.is_none()
                    && source_physical_matches
                    && manifest
                        .maintenance_intent
                        .as_ref()
                        .is_some_and(|intent| intent.layout_generation() == child.layout);
                // A retention-horizon rewrite keeps the sequence, advances
                // the layout and changes the state checksum; its certificate
                // binds the parent's checksum instead. No maintenance intent
                // is required: the horizon runs on the worker's schedule.
                let horizon = manifest.logical_sequence == child.sequence
                    && manifest.layout_generation.checked_add(1) == Some(child.layout)
                    && child.retention_horizon.as_ref().is_some_and(|certificate| {
                        certificate.parent_state_checksum_sha256 == manifest.state_checksum_sha256
                    })
                    && source_physical_matches;
                let history_matches = child.parent_history_root == manifest.history_root;
                // Stamps never run backwards along ancestry, and the child
                // carries exactly the anchor the render rule derives from
                // this parent (recorded across a bucket, inherited within).
                let stamp_monotone = child.committed_at_ms >= manifest.committed_at_ms;
                let anchor_matches = child.age_anchor
                    == age_anchor_for_child(
                        child.committed_at_ms,
                        Some(AnchorParent {
                            manifest_id: &manifest.manifest_id,
                            manifest_sha256: &digest,
                            sequence: manifest.logical_sequence,
                            committed_at_ms: manifest.committed_at_ms,
                            age_anchor: &manifest.age_anchor,
                        }),
                    );
                if !stamp_monotone {
                    return Err(invariant_violation(ANCESTRY_STAMP_REGRESSION));
                }
                if (!mutation && !maintenance && !horizon) || !history_matches || !anchor_matches {
                    return Err(invariant_violation(
                        "invalid authenticated ancestry transition",
                    ));
                }
            }
            if let Some(found) = select(&manifest, &digest) {
                return Ok(Some(found));
            }
            let prefix = manifest
                .tx_refs
                .get(..manifest.tx_refs.len().saturating_sub(1))
                .unwrap_or_default();
            let predecessor_digest = sha256_hex(&encode_json(
                &(&manifest.base_states, prefix),
                "lineage predecessor",
            )?);
            child = Some(AncestorTransition {
                sequence: manifest.logical_sequence,
                layout: manifest.layout_generation,
                checksum: manifest.state_checksum_sha256,
                predecessor_digest,
                parent_history_root: manifest
                    .tx_refs
                    .last()
                    .filter(|_| manifest.equivalence.is_none())
                    .map_or_else(
                        || manifest.history_root.clone(),
                        |tx| tx.history.preceding_root.clone(),
                    ),
                committed_at_ms: manifest.committed_at_ms,
                equivalence: manifest.equivalence,
                retention_horizon: manifest.retention_horizon,
                age_anchor: manifest.age_anchor,
            });
            next = manifest
                .base_manifest_id
                .zip(manifest.parent_manifest_sha256);
        }
        Ok(None)
    }

    async fn load_restore_source_lineage(
        &self,
        source: &PersistedAuthorityReference,
    ) -> Result<ControlMvpBase> {
        self.validate_restore_authority_format(source)?;
        let manifest_bytes = self
            .get_json(source.manifest_path(), MAX_CONTROL_JSON_BYTES)
            .await?;
        if prefixed_sha256(&manifest_bytes) != source.manifest_sha256() {
            return Err(invariant_violation(
                "Control MVP restore source manifest checksum mismatch",
            ));
        }
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &manifest_bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "Control MVP restore source manifest",
        )?;
        manifest.validate(&self.scope, source.manifest_id())?;
        if manifest.logical_sequence != source.logical_sequence() {
            return Err(invariant_violation(
                "Control MVP restore source manifest sequence mismatch",
            ));
        }
        let state = self.replay_for_successor(&manifest).await?;
        let (base_states, tx_refs) = manifest.successor_anchor();
        Ok(ControlMvpBase {
            history_anchor: manifest.successor_history_anchor(),
            reclamation_generation: manifest.reclamation_generation,
            pointer_version: None,
            manifest_checksum_sha256: Some(sha256_hex(&manifest_bytes)),
            writer_epoch: 0,
            layout_generation: manifest.layout_generation,
            committed_at_ms: manifest.committed_at_ms,
            age_anchor: manifest.age_anchor,
            manifest_id: Some(manifest.manifest_id),
            state,
            base_states,
            tx_refs,
        })
    }

    async fn load_stable_restore_base(
        &self,
        source: &PersistedAuthorityReference,
    ) -> Result<StableRestoreBase> {
        for _ in 0..4 {
            let before = self.storage.head(&self.paths.current_pointer()).await?;
            let Some(before) = before else {
                if self
                    .storage
                    .head(&self.paths.current_pointer())
                    .await?
                    .is_some()
                {
                    continue;
                }
                let candidate_parent = self.load_restore_source_lineage(source).await?;
                return Ok(StableRestoreBase {
                    current: ControlMvpBase {
                        history_anchor: integrity::genesis(&self.scope)?,
                        reclamation_generation: 0,
                        pointer_version: None,
                        manifest_id: None,
                        manifest_checksum_sha256: None,
                        writer_epoch: 0,
                        layout_generation: 0,
                        committed_at_ms: 0,
                        age_anchor: None,
                        state: ReplayState::empty(&self.scope)?,
                        base_states: Vec::new(),
                        tx_refs: Vec::new(),
                    },
                    candidate_parent,
                    current_base_kind: ControlMvpRestoreCurrentBaseKind::Empty,
                    writer_epoch: 0,
                    pointer_bytes: Bytes::from_static(EMPTY_CURRENT_BASE_MARKER),
                });
            };
            let pointer_bytes = self
                .get_json(&self.paths.current_pointer(), MAX_HEAD_JSON_BYTES)
                .await?;
            let Some(after) = self.storage.head(&self.paths.current_pointer()).await? else {
                continue;
            };
            if before.version != after.version {
                continue;
            }
            let pointer: ControlMvpPointer =
                decode_json(&pointer_bytes, "Control MVP restore base pointer")?;
            pointer.validate(&self.scope)?;
            let manifest = self.load_manifest_for_pointer(&pointer).await?;
            if manifest.logical_sequence != pointer.logical_sequence {
                return Err(invariant_violation(
                    "Control MVP restore base pointer sequence mismatch",
                ));
            }
            let state = self.replay_for_successor(&manifest).await?;
            let (base_states, tx_refs) = manifest.successor_anchor();
            let current = ControlMvpBase {
                history_anchor: manifest.successor_history_anchor(),
                reclamation_generation: pointer.reclamation_generation,
                pointer_version: Some(before.version),
                manifest_id: Some(pointer.manifest_id),
                manifest_checksum_sha256: Some(pointer.manifest_checksum_sha256),
                writer_epoch: pointer.writer_epoch,
                layout_generation: manifest.layout_generation,
                committed_at_ms: manifest.committed_at_ms,
                age_anchor: manifest.age_anchor,
                state,
                base_states,
                tx_refs,
            };
            return Ok(StableRestoreBase {
                candidate_parent: current.clone(),
                current,
                current_base_kind: ControlMvpRestoreCurrentBaseKind::Pointer,
                writer_epoch: pointer.writer_epoch,
                pointer_bytes,
            });
        }
        Err(CatalogError::CasFailed {
            message: "Control MVP current pointer was unstable during restore planning".to_string(),
        })
    }

    async fn restore_source_values(
        &self,
        source: &PersistedAuthorityReference,
        policy: &RestoreKeyPolicy,
        now: DateTime<Utc>,
    ) -> Result<RestoreSourceScan> {
        self.validate_restore_authority_format(source)?;
        if source.reference_kind() != PersistedAuthorityKind::Checkpoint
            || source.checkpoint_path().is_none()
            || source.checkpoint_sha256().is_none()
        {
            return Err(validation_failed(
                "Control MVP restore requires checkpoint authority evidence",
            ));
        }
        let reader = self
            .resolve_persisted_retained_reader_at(source, now)
            .await?;
        Ok(RestoreSourceScan {
            rows: reader.live_entries_bounded(policy, MAX_SEGMENT_ROWS, MAX_SEGMENT_BYTES)?,
            policy: policy.clone(),
        })
    }

    fn validate_restore_authority_format(
        &self,
        source: &PersistedAuthorityReference,
    ) -> Result<()> {
        validate_control_mvp_authority_format(&self.paths, source)
    }

    /// Computes the restore writes, all staged at the restore sequence.
    ///
    /// Keys the scan's policy does not exclude are diffed between the source
    /// rows and `current`. Keys it excludes are never put, and every one live
    /// in `candidate_parent`, the lineage the writes land on, is deleted.
    fn restore_writes(
        source: &RestoreSourceScan,
        current: &ReplayState,
        candidate_parent: &ReplayState,
    ) -> BTreeMap<Vec<u8>, StagedWrite> {
        let policy = &source.policy;
        let mut writes = BTreeMap::new();
        for (key, current) in current
            .kv
            .iter()
            .filter(|(key, value)| !value.tombstone && !policy.excludes(key))
        {
            match source.rows.get(key) {
                // A row whose bytes and hint both match needs no rewrite; a
                // hint-only difference is still a difference the restore
                // must reproduce.
                Some(row) if row.matches(current) => {}
                Some(row) => {
                    writes.insert(key.clone(), row.staged());
                }
                None => {
                    writes.insert(key.clone(), StagedWrite::Delete);
                }
            }
        }
        for (key, row) in source.rows.iter().filter(|(key, _)| !policy.excludes(key)) {
            if current.kv.get(key).is_none_or(|current| current.tombstone) {
                writes.insert(key.clone(), row.staged());
            }
        }
        // Invariant: every excluded key live in `current` is live in
        // `candidate_parent`. With a pointer base the candidate parent is
        // `current`; with an empty base `current` is empty and the candidate
        // parent is the source lineage, whose excluded keys a source filter
        // alone would leave in place.
        debug_assert!(
            current.kv.is_empty() || current.history_root == candidate_parent.history_root,
            "restore writes land on the current state or, with an empty base, the source lineage"
        );
        for key in policy.live_excluded_keys(&candidate_parent.kv) {
            writes.insert(key.clone(), StagedWrite::Delete);
        }
        writes
    }

    #[allow(clippy::too_many_lines)]
    fn render_restore_candidate(
        &self,
        source: &PersistedAuthorityReference,
        source_values: &RestoreSourceScan,
        identity: &RestoreAttemptIdentity,
        stable: &StableRestoreBase,
        checkpoint_interval: u64,
        committed_at_ms: i64,
    ) -> Result<RenderedControlMvpRestore> {
        let base_manifest_id = stable
            .candidate_parent
            .manifest_id
            .as_deref()
            .ok_or_else(|| validation_failed("Control MVP restore lineage has no manifest"))?;
        if committed_at_ms < stable.candidate_parent.committed_at_ms {
            return Err(validation_failed(
                "Control MVP restore stamp precedes its candidate parent",
            ));
        }
        let result_sequence = stable
            .candidate_parent
            .state
            .logical_sequence
            .checked_add(1)
            .ok_or_else(|| validation_failed("Control MVP restore sequence overflow"))?;
        if stable.current_base_kind == ControlMvpRestoreCurrentBaseKind::Empty
            && result_sequence <= source.logical_sequence()
        {
            return Err(validation_failed(
                "Control MVP restore result must be newer than source authority",
            ));
        }

        let suffix = restore_identity_suffix(
            &self.scope,
            identity,
            source,
            stable.current_base_kind,
            base_manifest_id,
            stable.current.pointer_version.as_deref(),
            &prefixed_sha256(&stable.pointer_bytes),
            result_sequence,
            Some(checkpoint_interval),
        )?;
        let suffix = format!("{suffix}-rg-{:020}", stable.current.reclamation_generation);
        let transaction_id = format!("{}{suffix}", restore_transaction_id_prefix(result_sequence));
        let candidate_manifest_id =
            format!("{}{suffix}", restore_manifest_id_prefix(result_sequence));
        let outbox_record_id =
            restore_notice_record_id(identity.restore_id(), identity.attempt(), identity.domain());

        let writes = Self::restore_writes(
            source_values,
            &stable.current.state,
            &stable.candidate_parent.state,
        );
        let write_counts = RestoreWriteCounts::of(&writes, &source_values.policy);

        let notice = ControlMvpRestoreNotice {
            restore_id: identity.restore_id().to_string(),
            participant_attempt: identity.attempt(),
            domain: identity.domain().to_string(),
            source_logical_sequence: source.logical_sequence(),
            result_logical_sequence: result_sequence,
        };
        let mut tx = ControlMvpTxObject {
            history: HistoryLink::default(),
            reclamation_generation: stable.current.reclamation_generation,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.scope.clone(),
            tx_id: transaction_id.clone(),
            base_manifest_id: Some(base_manifest_id.to_string()),
            sequence: result_sequence,
            writer_epoch: stable.writer_epoch,
            committed_at_ms,
            request_id: Some(outbox_record_id.clone()),
            l0_segment: unwritten_l0_segment_ref(&transaction_id, result_sequence),
            writes: writes
                .into_iter()
                .map(|(key, write)| ControlMvpWriteEntry::from_staged(key, result_sequence, write))
                .collect(),
            outbox: vec![ControlMvpOutboxEntry {
                record_id: outbox_record_id.clone(),
                payload: encode_json_vec(&notice, "Control MVP restore notice")?,
            }],
            outbox_trim: Vec::new(),
        };
        tx.history = HistoryLink::new(&tx, &stable.candidate_parent.state.history_root)?;
        let l0_rows = segment_rows_for_tx(&tx);
        let (l0_segment_bytes, l0_index_bytes, l0_reference) = encode_segment(
            &transaction_id,
            ControlMvpSegmentLevel::L0,
            result_sequence,
            &self.scope,
            &l0_rows,
            self.segment_limits,
        )
        .map_err(|error| write_counts.l0_capacity_error(identity, error))?;
        tx.l0_segment = l0_reference;
        self.validate_rendered_transaction(&tx, &l0_segment_bytes, &l0_index_bytes)?;
        let transaction_bytes = encode_envelope_limited(
            "control-mvp-tx",
            &tx,
            MAX_TRANSACTION_JSON_BYTES,
            "Control MVP restore transaction",
        )?;
        let transaction_checksum = sha256_hex(&transaction_bytes);
        let transaction_ref = ControlMvpTxRef {
            size_bytes: transaction_bytes.len() as u64,
            history: tx.history.clone(),
            tx_id: transaction_id.clone(),
            sequence: result_sequence,
            checksum_sha256: transaction_checksum,
        };
        let mut candidate_state = stable.candidate_parent.state.clone();
        candidate_state.apply_tx(&tx)?;
        let mut tx_refs = stable.candidate_parent.tx_refs.clone();
        tx_refs.push(transaction_ref.clone());
        crate::metrics::record_state_store_l0_segments(
            self.scope.domain(),
            u64::try_from(tx_refs.len()).unwrap_or(u64::MAX),
        );
        let production_async_layout = checkpoint_interval == Self::DEFAULT_CHECKPOINT_INTERVAL;
        if production_async_layout && tx_refs.len() >= L0_MAINTENANCE_BACKPRESSURE_THRESHOLD {
            crate::metrics::record_state_store_backpressure(self.scope.domain());
            return Err(CatalogError::MaintenanceBackpressure {
                message: "control MVP reached 32 L0 segments before layout maintenance completed"
                    .to_string(),
            });
        }
        let rendered_l1 = if !production_async_layout
            && u64::try_from(tx_refs.len()).unwrap_or(u64::MAX) >= checkpoint_interval
        {
            self.render_state_snapshots(&candidate_state, &candidate_manifest_id)?
        } else {
            Vec::new()
        };
        let maintenance_intent = layout_maintenance_intent_for_manifest(
            &self.scope,
            &candidate_manifest_id,
            result_sequence,
            stable.candidate_parent.layout_generation,
            tx_refs.len(),
        )?;
        let mut manifest = ControlMvpManifest {
            history_anchor: stable.candidate_parent.history_anchor.clone(),
            history_root: candidate_state.history_root.clone(),
            physical_root: String::new(),
            equivalence: None,
            parent_manifest_sha256: stable.candidate_parent.manifest_checksum_sha256.clone(),
            reclamation_generation: stable.current.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.scope.clone(),
            manifest_id: candidate_manifest_id.clone(),
            logical_sequence: result_sequence,
            base_manifest_id: Some(base_manifest_id.to_string()),
            writer_epoch: stable.writer_epoch,
            layout_generation: stable.candidate_parent.layout_generation,
            committed_at_ms,
            base_states: stable.candidate_parent.base_states.clone(),
            anchor_states: rendered_l1
                .iter()
                .map(|segment| segment.reference.clone())
                .collect(),
            tx_refs,
            state_checksum_sha256: candidate_state.checksum()?,
            maintenance_intent,
            retention_horizon: None,
            age_anchor: age_anchor_for_child(
                committed_at_ms,
                stable.candidate_parent.anchor_parent(),
            ),
        };
        manifest.physical_root = manifest.physical_digest()?;
        manifest.validate(&self.scope, &manifest.manifest_id)?;
        let manifest_bytes = encode_envelope_limited(
            "control-mvp-manifest",
            &manifest,
            MAX_CONTROL_JSON_BYTES,
            "Control MVP restore manifest",
        )?;
        let manifest_checksum = sha256_hex(&manifest_bytes);

        let pointer = ControlMvpPointer {
            reclamation_generation: stable.current.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.scope.clone(),
            manifest_id: candidate_manifest_id.clone(),
            logical_sequence: result_sequence,
            manifest_checksum_sha256: manifest_checksum,
            writer_epoch: stable.writer_epoch,
            claim_id: None,
        };
        let pointer_bytes =
            encode_json_limited(&pointer, MAX_HEAD_JSON_BYTES, "Control MVP restore head")?;

        Ok(RenderedControlMvpRestore {
            transaction_ref,
            transaction_id,
            transaction_bytes,
            l0_segment_bytes,
            l0_index_bytes,
            l1_segments: rendered_l1,
            candidate_manifest_id,
            manifest_bytes,
            pointer_bytes,
            outbox_record_id,
            result_sequence,
        })
    }

    async fn build_restore_plan(
        &self,
        source: &PersistedAuthorityReference,
        identity: &RestoreAttemptIdentity,
        policy: &RestoreKeyPolicy,
        now: DateTime<Utc>,
    ) -> Result<ControlMvpRestorePlan> {
        if identity.domain() != self.scope.domain() {
            return Err(validation_failed("restore identity domain mismatch"));
        }
        let source_values = self.restore_source_values(source, policy, now).await?;
        let stable = self.load_stable_restore_base(source).await?;
        // Stamps are monotone along ancestry: never before the candidate parent.
        let committed_at_ms = stable
            .candidate_parent
            .child_stamp(restore_commit_stamp(now)?);
        let rendered = self.render_restore_candidate(
            source,
            &source_values,
            identity,
            &stable,
            self.checkpoint_interval,
            committed_at_ms,
        )?;
        let plan = ControlMvpRestorePlan {
            transaction_ref: Some(rendered.transaction_ref.clone()),
            record_type: RESTORE_PLAN_RECORD_TYPE.to_string(),
            version: RESTORE_PLAN_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.scope.clone(),
            identity: identity.clone(),
            source: source.clone(),
            current_base_kind: stable.current_base_kind,
            base_pointer_version: stable.current.pointer_version.clone(),
            observed_base_pointer_sha256: prefixed_sha256(&stable.pointer_bytes),
            observed_writer_epoch: stable.writer_epoch,
            observed_reclamation_generation: stable.current.reclamation_generation,
            checkpoint_interval: Some(self.checkpoint_interval),
            committed_at_ms: Some(committed_at_ms),
            restore_key_policy_sha256: Some(policy.sha256()),
            base_manifest_id: stable
                .candidate_parent
                .manifest_id
                .clone()
                .ok_or_else(|| validation_failed("restore lineage manifest missing"))?,
            base_logical_sequence: stable.candidate_parent.state.logical_sequence,
            transaction_id: rendered.transaction_id.clone(),
            transaction_path: self.paths.tx_object(&rendered.transaction_id),
            transaction_sha256: prefixed_sha256(&rendered.transaction_bytes),
            candidate_manifest_id: rendered.candidate_manifest_id.clone(),
            candidate_manifest_path: self.paths.manifest_object(&rendered.candidate_manifest_id),
            candidate_manifest_sha256: prefixed_sha256(&rendered.manifest_bytes),
            candidate_pointer_sha256: prefixed_sha256(&rendered.pointer_bytes),
            result_logical_sequence: rendered.result_sequence,
            restore_outbox_record_id: rendered.outbox_record_id,
        };
        plan.validate(self)?;
        let plan_bytes = encode_json(&plan, "Control MVP restore plan")?;
        validate_candidate_json_size(
            &plan_bytes,
            MAX_CONTROL_JSON_BYTES,
            "Control MVP restore plan",
        )?;
        Ok(plan)
    }
}

/// Path helper for the control-state MVP object layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMvpPaths {
    domain: String,
}

impl ControlMvpPaths {
    /// Creates path helpers for a state-store domain.
    #[must_use]
    pub fn new(domain: impl Into<String>) -> Self {
        Self {
            domain: domain.into(),
        }
    }

    /// Returns the version-one base prefix for all control-state artifacts.
    #[must_use]
    pub fn base_prefix(&self) -> String {
        format!("control/v1/domains/{}", self.domain)
    }

    /// Returns the immutable transaction object path.
    #[must_use]
    pub fn tx_object(&self, tx_id: &str) -> String {
        format!("{}/transactions/{tx_id}.json", self.base_prefix())
    }

    /// Returns the immutable manifest object path.
    #[must_use]
    pub fn manifest_object(&self, manifest_id: &str) -> String {
        format!("{}/manifests/{manifest_id}.json", self.base_prefix())
    }

    /// Returns the current pointer path.
    #[must_use]
    pub fn current_pointer(&self) -> String {
        format!("{}/head/current.json", self.base_prefix())
    }

    /// Returns the immutable checkpoint object path.
    #[must_use]
    pub fn checkpoint_object(&self, checkpoint_id: &str) -> String {
        format!("{}/checkpoints/{checkpoint_id}.json", self.base_prefix())
    }

    /// Returns the immutable consolidated L1 state-segment object path.
    #[must_use]
    pub fn state_object(&self, state_id: &str) -> String {
        format!("{}/segments/l1/{state_id}.arrow", self.base_prefix())
    }

    /// Returns the immutable level-zero transaction-segment object path.
    #[must_use]
    pub fn l0_segment_object(&self, segment_id: &str) -> String {
        format!("{}/segments/l0/{segment_id}.arrow", self.base_prefix())
    }

    /// Returns the immutable index sidecar path for any segment level.
    #[must_use]
    pub fn segment_index(&self, segment_id: &str) -> String {
        format!("{}/indexes/{segment_id}.idx", self.base_prefix())
    }
}

fn validate_control_mvp_authority_format(
    paths: &ControlMvpPaths,
    source: &PersistedAuthorityReference,
) -> Result<()> {
    let canonical_manifest = paths.manifest_object(source.manifest_id());
    let checkpoint_prefix = format!("{}/checkpoints/", paths.base_prefix());
    let canonical_checkpoint = source.checkpoint_path().is_none_or(|path| {
        path.strip_prefix(&checkpoint_prefix)
            .and_then(|suffix| suffix.strip_suffix(".json"))
            .is_some_and(|checkpoint_id| {
                super::validate_scope_component(checkpoint_id, "checkpoint_id").is_ok()
                    && paths.checkpoint_object(checkpoint_id) == path
            })
    });
    if source.manifest_path() == canonical_manifest && canonical_checkpoint {
        return Ok(());
    }
    Err(CatalogError::UnsupportedAuthorityFormat {
        message: format!(
            "the control/v1 hard cut rejects authority reference manifest {} checkpoint {:?}; old layouts are not migrated; recover from a retained control/v1 authority source",
            source.manifest_path(),
            source.checkpoint_path(),
        ),
    })
}

/// Returns whether `version` is a decodable but supersession-only plan version.
const fn legacy_restore_plan_version(version: u32) -> bool {
    matches!(
        version,
        RESTORE_PLAN_VERSION_V1
            | RESTORE_PLAN_VERSION_V2
            | RESTORE_PLAN_VERSION_V3
            | RESTORE_PLAN_VERSION_V4
            | RESTORE_PLAN_VERSION_V5
            | RESTORE_PLAN_VERSION_V6
            | RESTORE_PLAN_VERSION_V7
    )
}

/// Returns whether plans of `version` carry the plan-7 `committed_at_ms`
/// stamp: every version from 7 through the current one, including versions a
/// later bump makes supersession-only.
const fn stamped_restore_plan_version(version: u32) -> bool {
    matches!(version, RESTORE_PLAN_VERSION_V7..=RESTORE_PLAN_VERSION)
}

/// Returns whether plans of `version` carry the plan-8
/// `restore_key_policy_sha256` binding: every version from 8 through the
/// current one, including versions a later bump makes supersession-only.
const fn key_policy_bound_restore_plan_version(version: u32) -> bool {
    matches!(version, RESTORE_PLAN_VERSION_V8..=RESTORE_PLAN_VERSION)
}

/// Decodes the plan-7 `committed_at_ms` field per plan version: required and
/// positive on every version that carries it (7 through the current
/// version), forbidden on older supersession-only versions (no older writer
/// ever wrote it), and passed through for unknown versions, which plan
/// validation rejects.
fn restore_plan_committed_at_ms<E: serde::de::Error>(
    version: u32,
    stamp: Option<i64>,
) -> std::result::Result<Option<i64>, E> {
    if stamped_restore_plan_version(version) {
        return match stamp {
            Some(stamp) if stamp > 0 => Ok(Some(stamp)),
            Some(_) => Err(E::custom(
                "Control MVP restore plan committed_at_ms must be positive",
            )),
            None => Err(E::custom(
                "Control MVP restore plan is missing committed_at_ms",
            )),
        };
    }
    if legacy_restore_plan_version(version) && stamp.is_some() {
        return Err(E::custom(
            "legacy Control MVP restore plans must not carry committed_at_ms",
        ));
    }
    Ok(stamp)
}

/// Decodes the plan-8 `restore_key_policy_sha256` binding per plan version:
/// required on every version that carries it (8 through the current
/// version), forbidden on older supersession-only versions (no older writer
/// ever wrote it), and passed through for unknown versions, which plan
/// validation rejects. Its digest form is checked by validation.
fn restore_plan_key_policy_sha256<E: serde::de::Error>(
    version: u32,
    digest: Option<String>,
) -> std::result::Result<Option<String>, E> {
    if key_policy_bound_restore_plan_version(version) {
        return digest.map(Some).ok_or_else(|| {
            E::custom("Control MVP restore plan is missing restore_key_policy_sha256")
        });
    }
    if legacy_restore_plan_version(version) && digest.is_some() {
        return Err(E::custom(
            "legacy Control MVP restore plans must not carry restore_key_policy_sha256",
        ));
    }
    Ok(digest)
}

/// Returns the wall-clock stamp a restore plan pins for its candidate bytes.
fn restore_commit_stamp(now: DateTime<Utc>) -> Result<i64> {
    let stamp = now.timestamp_millis();
    if stamp <= 0 {
        return Err(validation_failed(
            "Control MVP restore clock precedes the Unix epoch",
        ));
    }
    Ok(stamp)
}

/// Returns the deterministic state-snapshot id anchored to a manifest.
fn state_id_for_manifest(manifest_id: &str) -> String {
    format!(
        "state-{}",
        manifest_id.strip_prefix("manifest-").unwrap_or(manifest_id)
    )
}

fn state_segment_id_for_manifest(manifest_id: &str, ordinal: usize) -> String {
    let state_id = state_id_for_manifest(manifest_id);
    if ordinal == 0 {
        state_id
    } else {
        format!("{state_id}-part-{ordinal:06}")
    }
}

/// The checkpoint retention rule GC and the retention horizon share: a
/// checkpoint is retained while its object age is within
/// `max(min_retention_seconds, token floor)`, and an object without a
/// timestamp is always retained.
fn checkpoint_retained_at(
    min_retention_seconds: Option<u64>,
    last_modified: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<bool> {
    let minimum_seconds =
        u64::try_from(ChronoDuration::days(CONTROL_MVP_TOKEN_RETENTION_DAYS).num_seconds())
            .map_err(|error| {
                invariant_violation(format!("convert checkpoint retention floor: {error}"))
            })?;
    let retention_seconds = min_retention_seconds.unwrap_or(0).max(minimum_seconds);
    let retention_seconds = i64::try_from(retention_seconds).unwrap_or(i64::MAX);
    Ok(last_modified.is_none_or(|last_modified| {
        last_modified
            .checked_add_signed(ChronoDuration::seconds(retention_seconds))
            .is_none_or(|deadline| deadline >= now)
    }))
}

fn layout_maintenance_intent_for_manifest(
    scope: &StateScope,
    manifest_id: &str,
    logical_sequence: u64,
    layout_generation: u64,
    l0_count: usize,
) -> Result<Option<LayoutMaintenanceIntentV1>> {
    if l0_count < L0_MAINTENANCE_INTENT_THRESHOLD {
        return Ok(None);
    }
    let next_generation = layout_generation.checked_add(1).ok_or_else(|| {
        invariant_violation("control MVP layout generation cannot advance beyond u64::MAX")
    })?;
    let token = StateToken {
        authority_evidence: None,
        scope: scope.clone(),
        logical_sequence,
        authority_manifest_id: manifest_id.to_string(),
    };
    LayoutMaintenanceIntentV1::new(
        format!("maintain-{manifest_id}"),
        &token,
        next_generation,
        LayoutMaintenanceReason::L0SegmentCount,
    )
    .map(Some)
}

/// Separately constructed capability for asynchronous physical-layout maintenance.
///
/// API request code receives [`ControlMvpStateStore`], not this type. Operators
/// construct the worker explicitly so consolidation has an independently
/// auditable identity and never becomes an implicit mutation fallback.
///
/// ```compile_fail
/// use arco_catalog::{ControlMvpMaintenanceWorker, DurableAuthorityBinding};
/// fn fixture(worker: &ControlMvpMaintenanceWorker) {
///     let _ = worker.test_consolidate_pending(DurableAuthorityBinding::new([17; 32]));
/// }
/// ```
pub struct ControlMvpMaintenanceWorker {
    store: ControlMvpStateStore,
    lifecycle: RootStorage,
}

const CONTROL_MVP_GC_PAGE_SIZE: usize = 256;
const CONTROL_MVP_ORPHAN_MIN_AGE_DAYS: i64 = 7;
pub(super) const CONTROL_MVP_TOKEN_RETENTION_DAYS: i64 = 30;
/// Clock-skew margin the retention horizon adds to the token-retention floor.
/// Token validity and GC judge age by backend object time; the horizon judges
/// it by writer stamps, and the two clocks can disagree by up to this much
/// without a still-valid token's manifest being treated as past the floor.
/// GC keeps manifest objects for the token retention plus this margin, so
/// an anchor it has collected is always at or below the floor by its record.
/// The same margin keeps an expiry hint from being purged by a worker clock
/// slightly ahead of the writer that set it.
const CONTROL_MVP_RETENTION_CLOCK_SKEW_MS: i64 = 60 * 60 * 1000;

/// One immutable `control/v1` artifact proven eligible for deletion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMvpGcCandidate {
    path: String,
    version: String,
    size: u64,
}

impl ControlMvpGcCandidate {
    /// Returns the scope-relative object path.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the size observed during the coordinated inventory.
    #[must_use]
    pub const fn size(&self) -> u64 {
        self.size
    }
}

/// Conservative dry-run plan for one `control/v1` garbage-collection pass.
#[derive(Debug, Clone)]
pub struct ControlMvpGcPlan {
    head_version: String,
    candidates: Vec<ControlMvpGcCandidate>,
    continuation: Option<String>,
}

impl ControlMvpGcPlan {
    /// Returns candidates in deterministic path order.
    #[must_use]
    pub fn candidates(&self) -> &[ControlMvpGcCandidate] {
        &self.candidates
    }

    /// Returns the total candidate bytes observed by the plan.
    #[must_use]
    pub fn candidate_bytes(&self) -> u64 {
        self.candidates.iter().fold(0_u64, |total, candidate| {
            total.saturating_add(candidate.size)
        })
    }

    /// Returns the exclusive inventory cursor for the next bounded pass.
    #[must_use]
    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }
}

/// Result of one coordinated active `control/v1` garbage-collection pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMvpGcOutcome {
    objects_deleted: u64,
    bytes_reclaimed: u64,
    continuation: Option<String>,
}

impl ControlMvpGcOutcome {
    /// Returns the number of immutable objects deleted.
    #[must_use]
    pub const fn objects_deleted(&self) -> u64 {
        self.objects_deleted
    }

    /// Returns the bytes represented by deleted inventory entries.
    #[must_use]
    pub const fn bytes_reclaimed(&self) -> u64 {
        self.bytes_reclaimed
    }

    /// Returns the exclusive inventory cursor for the next bounded pass.
    #[must_use]
    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }
}

/// Successful publication of a maintenance rewrite: a consolidation (state
/// unchanged) or a retention horizon (certified rows purged; logical sequence
/// unchanged).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMvpMaintenanceOutcome {
    source_token: StateToken,
    selected_token: StateToken,
    layout_generation: u64,
    kind: MaintenanceKind,
    purged_counts: Option<PurgedCounts>,
}

impl ControlMvpMaintenanceOutcome {
    /// Returns the exact logical authority cut the worker consolidated.
    #[must_use]
    pub const fn source_token(&self) -> &StateToken {
        &self.source_token
    }

    /// Returns the equivalent-state manifest selected by exact head CAS.
    #[must_use]
    pub const fn selected_token(&self) -> &StateToken {
        &self.selected_token
    }

    /// Returns the physical layout generation selected by this publication.
    #[must_use]
    pub const fn layout_generation(&self) -> u64 {
        self.layout_generation
    }

    /// Returns which physical rewrite this publication performed.
    #[must_use]
    pub const fn kind(&self) -> MaintenanceKind {
        self.kind
    }

    /// Returns the counts certified by a retention horizon publication, or
    /// `None` for a consolidation.
    #[must_use]
    pub const fn purged_counts(&self) -> Option<PurgedCounts> {
        self.purged_counts
    }
}

impl ControlMvpMaintenanceWorker {
    /// Configures deterministic local maintenance writer sizing.
    ///
    /// # Errors
    /// Returns validation errors for sizing outside production reader caps.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_test_segment_sizing(mut self, rows: usize, target: usize) -> Result<Self> {
        self.store = self.store.with_test_segment_sizing(rows, target)?;
        Ok(self)
    }

    /// Creates a maintenance capability over the exact scoped authority root.
    ///
    /// # Errors
    ///
    /// Returns validation errors when storage and state scope differ.
    pub fn new(storage: impl Into<RootStorage>, scope: StateScope) -> Result<Self> {
        let storage = storage.into();
        Ok(Self {
            store: ControlMvpStateStore::new(storage.clone(), scope)?.without_read_cache(),
            lifecycle: storage,
        })
    }

    #[cfg(feature = "test-utils")]
    pub(super) fn new_identity_synthetic(store: &ControlMvpStateStore) -> Self {
        Self {
            store: store.clone().without_read_cache(),
            lifecycle: store.retention.clone(),
        }
    }

    /// Constructs the synthetic worker for local authority-8 GC qualification.
    /// Authority-8 active deletion remains unsupported.
    #[cfg(any(test, feature = "test-utils"))]
    #[must_use]
    pub fn new_synthetic_bounded(store: &ControlMvpStateStore) -> Self {
        Self {
            store: store.clone().without_read_cache(),
            lifecycle: store.retention.clone(),
        }
    }

    /// Builds a bounded, read-only GC plan at the supplied clock cut.
    ///
    /// All manifests and checkpoints younger than 30 days are treated as
    /// retained token pins. The current head closure is retained regardless
    /// of age. Only immutable artifacts older than seven days are considered;
    /// missing object timestamps fail closed by retaining the object.
    ///
    /// Active snapshot/export roots are loaded through the retention capability.
    /// `additional_protected_paths` may conservatively protect extra operator
    /// paths; every path must be inside this exact authority domain.
    ///
    /// # Errors
    ///
    /// Returns storage, corruption, invalid-protection-path, or bounded-list
    /// capacity errors.
    pub async fn plan_gc_at(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
    ) -> Result<ControlMvpGcPlan> {
        self.plan_gc_page_at(now, additional_protected_paths, None)
            .await
    }

    /// Builds one bounded, resumable GC plan page.
    ///
    /// `continuation` is the exclusive cursor returned by the preceding page.
    /// The cursor is validated against this exact authority prefix. Each page
    /// inventories at most `CONTROL_MVP_GC_PAGE_SIZE` candidate objects while
    /// streaming all retained roots through a page-sized working set.
    ///
    /// # Errors
    ///
    /// Returns storage, corruption, or invalid-cursor errors.
    pub async fn plan_gc_page_at(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
        continuation: Option<&str>,
    ) -> Result<ControlMvpGcPlan> {
        #[cfg(any(test, feature = "test-utils"))]
        if self.store.authority_format == 8 {
            return self
                .plan_gc_page_bounded(now, additional_protected_paths, continuation)
                .await;
        }
        self.store
            .require_physical_lifecycle("plan_gc_page_at")
            .await?;
        self.plan_gc_page_inner(now, additional_protected_paths, continuation)
            .await
    }

    #[cfg(any(test, feature = "test-utils"))]
    async fn plan_gc_page_bounded(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
        continuation: Option<&str>,
    ) -> Result<ControlMvpGcPlan> {
        let scoped = self
            .lifecycle
            .as_legacy_scoped()
            .ok_or_else(|| invariant_violation("bounded GC requires a workspace root"))?;
        let mut io = crate::workspace_io_budget::WorkspaceIoBudget::for_control_gc();
        let epoch_version =
            RetentionMutationEpoch::gc_dry_run_epoch_version_bounded(scoped, &mut io).await?;
        let (mut plan, pointer) = self
            .inventory_gc_page_bounded(now, additional_protected_paths, continuation, &mut io)
            .await?;
        let candidates = &mut plan.candidates;
        if !candidates.is_empty() {
            let mut paths = candidates
                .iter()
                .map(|candidate| candidate.path.clone())
                .collect::<BTreeSet<_>>();
            crate::workspace_restore::deny_gc_while_restore_journal_protected(
                scoped,
                self.store.scope.domain(),
                &mut io,
            )
            .await?;
            retained::protect_gc_selected_pointer(
                &self.store,
                &mut paths,
                &mut retained::ReadBudget::for_gc(&mut io),
            )
            .await?;
            self.protect_gc_workspace_roots(now, &mut paths, &mut io)
                .await?;
            let mut budget = retained::ReadBudget::for_gc(&mut io);
            bounded::protect_gc_manifest(
                &self.store,
                &pointer.manifest_id,
                Some(&pointer.manifest_checksum_sha256),
                &mut paths,
                &mut budget,
            )
            .await?;
            let manifest_prefix = format!("{}/manifests/", self.store.paths.base_prefix());
            let mut cursor = None;
            loop {
                let page = budget
                    .list_gc_manifests(
                        &self.lifecycle,
                        &manifest_prefix,
                        cursor.as_deref(),
                        CONTROL_MVP_GC_PAGE_SIZE,
                    )
                    .await?;
                for object in &page.objects {
                    let path = object.path.clone();
                    let id = path
                        .strip_prefix(&manifest_prefix)
                        .and_then(|path| path.strip_suffix(".json"))
                        .filter(|id| !id.contains('/'))
                        .ok_or_else(|| {
                            invariant_violation("invalid bounded manifest inventory path")
                        })?;
                    if id != pointer.manifest_id {
                        bounded::protect_gc_manifest(
                            &self.store,
                            id,
                            None,
                            &mut paths,
                            &mut budget,
                        )
                        .await?;
                    }
                }
                match page.next_start_after {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            candidates.retain(|candidate| paths.contains(&candidate.path));
        }
        let after = io
            .head(&self.lifecycle, &self.store.paths.current_pointer())
            .await?
            .ok_or_else(|| invariant_violation("bounded GC HEAD disappeared"))?;
        if after.version != plan.head_version {
            return Err(CatalogError::CasFailed {
                message: "bounded GC HEAD changed during closure scan".into(),
            });
        }
        if RetentionMutationEpoch::gc_dry_run_epoch_version_bounded(scoped, &mut io).await?
            != epoch_version
        {
            return Err(CatalogError::CasFailed {
                message: "bounded GC retention epoch changed during closure scan".into(),
            });
        }
        Ok(plan)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[allow(
        clippy::too_many_lines,
        reason = "one bounded inventory page shares exact cursor, class, age and version validation"
    )]
    async fn inventory_gc_page_bounded(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
        continuation: Option<&str>,
        io: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<(ControlMvpGcPlan, ControlMvpPointer)> {
        let authority_prefix = format!("{}/", self.store.paths.base_prefix());
        let directory_prefix = format!(
            "control/directory/v1/domains/{}/",
            self.store.scope.domain()
        );
        let (prefix, start_after, directory_phase) = match continuation {
            None => (authority_prefix.as_str(), None, false),
            Some("v8:directory:") => (directory_prefix.as_str(), None, true),
            Some(cursor) if cursor.starts_with("v8:authority:") => {
                let start = &cursor["v8:authority:".len()..];
                if !start.starts_with(&authority_prefix) {
                    return Err(validation_failed("invalid bounded GC authority cursor"));
                }
                (authority_prefix.as_str(), Some(start), false)
            }
            Some(cursor) if cursor.starts_with("v8:directory:") => {
                let start = &cursor["v8:directory:".len()..];
                if !start.starts_with(&directory_prefix) {
                    return Err(validation_failed("invalid bounded GC directory cursor"));
                }
                (directory_prefix.as_str(), Some(start), true)
            }
            _ => return Err(validation_failed("invalid bounded GC cursor")),
        };
        let mut protected = BTreeSet::new();
        for path in additional_protected_paths {
            io.reserve_bytes(path.capacity() + 128)?;
            io.charge_operations(1)?;
            ScopedStorage::validate_path(&path)?;
            if !path.starts_with(&authority_prefix) && !path.starts_with(&directory_prefix) {
                return Err(validation_failed(
                    "bounded GC protected path is outside scope",
                ));
            }
            protected.insert(path);
        }
        let inventory = io
            .list_page(
                &self.lifecycle,
                prefix,
                start_after,
                CONTROL_MVP_GC_PAGE_SIZE,
            )
            .await?;
        io.charge_operations(inventory.objects.len())?;
        for object in &inventory.objects {
            io.reserve_bytes(size_of::<ControlMvpGcCandidate>() + object.path.len())?;
        }
        let next = inventory.next_start_after.map_or_else(
            || (!directory_phase).then(|| "v8:directory:".to_owned()),
            |cursor| {
                Some(format!(
                    "v8:{}:{cursor}",
                    if directory_phase {
                        "directory"
                    } else {
                        "authority"
                    }
                ))
            },
        );
        let (pointer_bytes, head_version) = io
            .read_stable(
                &self.lifecycle,
                &self.store.paths.current_pointer(),
                MAX_HEAD_JSON_BYTES,
            )
            .await?
            .ok_or_else(|| invariant_violation("bounded GC requires an authority HEAD"))?;
        validate_version_header(
            &pointer_bytes,
            self.store.authority_format,
            "control MVP HEAD",
        )?;
        let pointer: ControlMvpPointer = decode_json_limited(
            &pointer_bytes,
            MAX_HEAD_JSON_BYTES,
            "control MVP mutable head",
        )?;
        pointer.validate_versioned(&self.store.scope, self.store.authority_format)?;
        let cutoff = now - ChronoDuration::days(CONTROL_MVP_ORPHAN_MIN_AGE_DAYS);
        // ponytail: retain reusable key objects until a versioned key path can
        // prevent a delayed DELETE from removing a later attachment.
        // The canonical empty page and long-key objects can be attached by a
        // later writer even after a generation fence. Delayed DELETE responses
        // therefore have no safe reclamation authority for these paths.
        let empty_root = directory::Directory::new(self.lifecycle.clone(), &self.store.scope)?
            .empty_root_reference()?
            .encode();
        let empty_digest = empty_root
            .get(empty_root.len().saturating_sub(32)..)
            .filter(|digest| digest.len() == 32)
            .ok_or_else(|| invariant_violation("invalid empty directory root digest"))?;
        let empty_page = format!("{directory_prefix}pages/{}", hex::encode(empty_digest));
        let candidates = inventory
            .objects
            .into_iter()
            .filter_map(|object| {
                let path = object.path.clone();
                let suffix = if directory_phase {
                    path.strip_prefix(&directory_prefix)
                        .and_then(|path| path.strip_prefix("pages/"))
                        .filter(|suffix| valid_raw_digest(suffix))
                } else {
                    path.strip_prefix(&authority_prefix).and_then(|path| {
                        path.strip_prefix("physical/descriptors/")
                            .and_then(|path| path.strip_suffix(".json"))
                            .filter(|suffix| valid_raw_digest(suffix))
                            .or_else(|| {
                                path.strip_prefix("segments/l1/")
                                    .and_then(|path| path.strip_suffix(".arrow"))
                                    .filter(|suffix| integrity::valid_immutable_id(suffix))
                            })
                            .or_else(|| {
                                path.strip_prefix("indexes/")
                                    .and_then(|path| path.strip_suffix(".idx"))
                                    .filter(|suffix| integrity::valid_immutable_id(suffix))
                            })
                    })
                };
                if suffix.is_none()
                    || path == empty_page
                    || protected.contains(&path)
                    || object
                        .last_modified
                        .is_none_or(|modified| modified > cutoff)
                {
                    return None;
                }
                Some(ControlMvpGcCandidate {
                    path,
                    version: object.version,
                    size: object.size,
                })
            })
            .collect::<Vec<_>>();
        Ok((
            ControlMvpGcPlan {
                head_version,
                candidates,
                continuation: next,
            },
            pointer,
        ))
    }

    #[cfg(any(test, feature = "test-utils"))]
    async fn protect_gc_workspace_roots(
        &self,
        now: DateTime<Utc>,
        candidates: &mut BTreeSet<String>,
        budget: &mut crate::workspace_io_budget::WorkspaceIoBudget,
    ) -> Result<()> {
        let mut roots = RetainedAuthorityRoots::new(&self.lifecycle, now);
        let mut seen = 0_usize;
        while let Some(root) = roots.next_bounded(budget).await? {
            seen = seen
                .checked_add(1)
                .ok_or_else(|| CatalogError::MaintenanceBackpressure {
                    message: "bounded GC retained root count overflow".into(),
                })?;
            if seen > 4096 {
                return Err(CatalogError::MaintenanceBackpressure {
                    message: "bounded GC exceeds 4096 selected workspace roots".into(),
                });
            }
            for path in root.required_paths {
                candidates.remove(&path);
            }
            for prefix in root.protected_prefixes {
                candidates.retain(|path| !path.starts_with(&prefix));
            }
            for reference in root.authorities {
                if reference.scope() != &self.store.scope {
                    continue;
                }
                reference.validate()?;
                if reference.implementation() != IMPLEMENTATION
                    || reference.reference_kind() != PersistedAuthorityKind::StateToken
                    || reference.manifest_path()
                        != self.store.paths.manifest_object(reference.manifest_id())
                {
                    return Err(invariant_violation(
                        "bounded GC retained authority differs from exact scope",
                    ));
                }
                let digest = reference
                    .manifest_sha256()
                    .strip_prefix("sha256:")
                    .filter(|digest| valid_raw_digest(digest))
                    .ok_or_else(|| invariant_violation("bounded GC retained digest is invalid"))?;
                bounded::protect_gc_manifest(
                    &self.store,
                    reference.manifest_id(),
                    Some(digest),
                    candidates,
                    &mut retained::ReadBudget::for_gc(budget),
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Executes conservative active GC under the workspace retention lock and
    /// durable mutation epoch.
    ///
    /// The inventory is rebuilt after the epoch is claimed, before any delete.
    /// The authority head and each candidate version are rechecked during the
    /// sweep. A concurrent head advance aborts the remaining pass.
    ///
    /// # Errors
    ///
    /// Returns coordination, storage, corruption, or revalidation errors.
    pub async fn collect_gc_at(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
    ) -> Result<ControlMvpGcOutcome> {
        self.collect_gc_page_at(now, additional_protected_paths, None)
            .await
    }

    /// Executes one bounded, resumable GC page under retention coordination.
    ///
    /// # Errors
    ///
    /// Returns coordination, storage, corruption, invalid-cursor, or
    /// revalidation errors.
    pub async fn collect_gc_page_at(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
        continuation: Option<&str>,
    ) -> Result<ControlMvpGcOutcome> {
        self.store
            .require_physical_lifecycle("collect_gc_page_at")
            .await?;
        let protected = additional_protected_paths.into_iter().collect::<Vec<_>>();
        let mut guard =
            DistributedLock::new(Arc::new(self.lifecycle.clone()), RETENTION_GC_LOCK_PATH)
                .acquire_with_operation(
                    RETENTION_GC_LOCK_TTL,
                    RETENTION_GC_LOCK_MAX_RETRIES,
                    Some(format!("control-v1-gc:{}", self.store.scope.domain())),
                )
                .await
                .map_err(CatalogError::from)?;
        let operation_id = guard.holder_id().to_string();
        let mut epoch = match RetentionMutationEpoch::claim(
            self.lifecycle.clone(),
            &mut guard,
            RetentionMutationKind::ControlGc,
            operation_id,
        )
        .await
        {
            Ok(epoch) => epoch,
            Err(error) => {
                let _ = guard.release().await;
                return Err(error);
            }
        };
        let collection = async {
            let plan = self
                .plan_gc_page_inner(now, protected, continuation)
                .await?;
            let mut outcome = ControlMvpGcOutcome {
                objects_deleted: 0,
                bytes_reclaimed: 0,
                continuation: plan.continuation.clone(),
            };
            // Fence the exact inventoried authority before authorizing any DELETE.
            // Even a delayed DELETE can then affect only objects which publishers
            // in the new generation cannot introduce into their closure.
            let head_version = if plan.candidates.is_empty() {
                plan.head_version.clone()
            } else {
                self.fence_reclamation(&plan.head_version).await?
            };
            for candidate in &plan.candidates {
                let head = self
                    .lifecycle
                    .head_raw(&self.store.paths.current_pointer())
                    .await?
                    .ok_or_else(|| invariant_violation("control MVP head disappeared during GC"))?;
                if head.version != head_version {
                    return Err(CatalogError::CasFailed {
                        message: "control MVP head advanced during GC revalidation".to_string(),
                    });
                }
                let Some(selected) = self.lifecycle.head_raw(&candidate.path).await? else {
                    continue;
                };
                if selected.version != candidate.version {
                    return Err(CatalogError::CasFailed {
                        message: format!(
                            "control MVP GC candidate changed after inventory: {}",
                            candidate.path
                        ),
                    });
                }
                epoch.delete_reclaimable(&candidate.path).await?;
                outcome.objects_deleted = outcome.objects_deleted.saturating_add(1);
                outcome.bytes_reclaimed = outcome.bytes_reclaimed.saturating_add(candidate.size);
            }
            Ok(outcome)
        }
        .await;
        let settlement = epoch.settle().await;
        let release = guard.release().await.map_err(CatalogError::from);
        match (collection, settlement, release) {
            (Ok(outcome), Ok(()), Ok(())) => Ok(outcome),
            (Err(error), _, _) | (Ok(_), Err(error), _) | (Ok(_), Ok(()), Err(error)) => Err(error),
        }
    }

    async fn fence_reclamation(&self, observed_version: &str) -> Result<String> {
        let pointer = self.store.load_pointer().await?;
        let generation = pointer
            .reclamation_generation
            .checked_add(1)
            .ok_or_else(|| invariant_violation("control MVP reclamation generation exhausted"))?;
        let fenced = ControlMvpPointer {
            reclamation_generation: generation,
            ..pointer
        };
        let bytes = encode_json_limited(
            &fenced,
            MAX_HEAD_JSON_BYTES,
            "control MVP reclamation fence",
        )?;
        match self
            .store
            .storage
            .put(
                &self.store.paths.current_pointer(),
                bytes.clone(),
                AuthorityWritePrecondition::MatchesVersion(observed_version.to_string()),
            )
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(version),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(CatalogError::CasFailed {
                message: "control MVP authority changed before reclamation fence".to_string(),
            }),
            Err(error) => {
                // Pair the read-back bytes with an exact version. A later authority
                // publication invalidates this plan even if its generation matches.
                let before = self
                    .store
                    .storage
                    .head(&self.store.paths.current_pointer())
                    .await?;
                let visible = self
                    .store
                    .get_json(&self.store.paths.current_pointer(), MAX_HEAD_JSON_BYTES)
                    .await?;
                let after = self
                    .store
                    .storage
                    .head(&self.store.paths.current_pointer())
                    .await?;
                if let (Some(before), Some(after)) = (before, after)
                    && before.version == after.version
                    && visible == bytes
                {
                    return Ok(after.version);
                }
                Err(ambiguous_authority_outcome_for(
                    self.store.scope.domain(),
                    format!("control MVP reclamation fence could not be reconciled: {error}"),
                ))
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn plan_gc_page_inner(
        &self,
        now: DateTime<Utc>,
        additional_protected_paths: impl IntoIterator<Item = String>,
        continuation: Option<&str>,
    ) -> Result<ControlMvpGcPlan> {
        #[cfg(feature = "test-utils")]
        if let Some(page) = self.identity_reference_gc_page(now, continuation).await? {
            return Ok(page);
        }
        if let Some(cursor) = continuation
            && self.lifecycle.as_legacy_scoped().is_some()
            && let Some(plan) = maintenance::expired_pin_page(self, now, cursor).await?
        {
            return Ok(plan);
        }
        let base_prefix = format!("{}/", self.store.paths.base_prefix());
        let mut protected = BTreeSet::new();
        for path in additional_protected_paths {
            ScopedStorage::validate_path(&path)?;
            if !path.starts_with(&base_prefix) {
                return Err(validation_failed(&format!(
                    "control MVP GC protected path is outside authority domain: {path}"
                )));
            }
            protected.insert(path);
        }

        let inventory_page = self
            .lifecycle
            .list_page_meta(&base_prefix, continuation, CONTROL_MVP_GC_PAGE_SIZE)
            .await?;
        let next_continuation = if self.lifecycle.as_legacy_scoped().is_some() {
            inventory_page
                .next_start_after
                .clone()
                .or_else(|| Some(maintenance::pin_gc_cursor().to_string()))
        } else {
            #[cfg(feature = "test-utils")]
            {
                inventory_page
                    .next_start_after
                    .clone()
                    .or_else(|| Some(super::identity_probe::REFERENCE_GC_CURSOR.to_string()))
            }
            #[cfg(not(feature = "test-utils"))]
            {
                inventory_page.next_start_after.clone()
            }
        };

        let Some(head) = self
            .lifecycle
            .head_raw(&self.store.paths.current_pointer())
            .await?
        else {
            return Ok(ControlMvpGcPlan {
                head_version: String::new(),
                candidates: Vec::new(),
                continuation: next_continuation,
            });
        };

        let token_cutoff = now - ChronoDuration::days(CONTROL_MVP_TOKEN_RETENTION_DAYS);
        // Manifests are held one clock-skew margin longer than tokens. The
        // retention horizon judges anchors by writer stamps against
        // `now - 30 d - skew`; an anchor collected while still above that
        // floor would read as corruption, so GC never collects one before
        // its object age has cleared the floor by the same margin.
        let manifest_cutoff =
            token_cutoff - ChronoDuration::milliseconds(CONTROL_MVP_RETENTION_CLOCK_SKEW_MS);
        let orphan_cutoff = now - ChronoDuration::days(CONTROL_MVP_ORPHAN_MIN_AGE_DAYS);
        let manifests_prefix = format!("{base_prefix}manifests/");
        let checkpoints_prefix = format!("{base_prefix}checkpoints/");
        let mut candidates = inventory_page
            .objects
            .into_iter()
            .filter_map(|object| {
                let path = object.path.to_string();
                if protected.contains(&path) || !Self::is_gc_managed_immutable(&base_prefix, &path)
                {
                    return None;
                }
                let cutoff = if path.starts_with(&manifests_prefix) {
                    manifest_cutoff
                } else if path.starts_with(&checkpoints_prefix) {
                    token_cutoff
                } else {
                    orphan_cutoff
                };
                object
                    .last_modified
                    .is_some_and(|last_modified| last_modified <= cutoff)
                    .then_some(ControlMvpGcCandidate {
                        path,
                        version: object.version,
                        size: object.size,
                    })
            })
            .collect::<Vec<_>>();

        if candidates.is_empty() {
            return Ok(ControlMvpGcPlan {
                head_version: head.version,
                candidates,
                continuation: next_continuation,
            });
        }

        candidates.retain(|candidate| !protected.contains(&candidate.path));
        let pointer = self.store.load_pointer().await?;
        let mut current_closure = BTreeSet::from([self.store.paths.current_pointer()]);
        self.protect_manifest_closure(
            &pointer.manifest_id,
            Some(&pointer.manifest_checksum_sha256),
            &mut current_closure,
        )
        .await?;
        candidates.retain(|candidate| !current_closure.contains(&candidate.path));

        // Caller-supplied paths are not a substitute for durable retained roots.
        self.exclude_retained_roots(now, &mut candidates).await?;

        // Stream every retained root through a page-sized inventory and a
        // single-root closure. Only the bounded candidate page survives across
        // iterations, so total authority inventory can grow without increasing
        // process memory or wedging reclamation.
        let mut root_cursor = None;
        while !candidates.is_empty() {
            let root_page = self
                .lifecycle
                .list_page_meta(
                    &base_prefix,
                    root_cursor.as_deref(),
                    CONTROL_MVP_GC_PAGE_SIZE,
                )
                .await?;
            for object in &root_page.objects {
                let path = object.path.to_string();
                let retained_by_age = object
                    .last_modified
                    .is_none_or(|last_modified| last_modified >= manifest_cutoff);
                let mut retained_closure = BTreeSet::new();
                if retained_by_age && path.starts_with(&manifests_prefix) {
                    let manifest_id = path
                        .strip_prefix(&manifests_prefix)
                        .and_then(|suffix| suffix.strip_suffix(".json"))
                        .filter(|id| !id.is_empty() && !id.contains('/'))
                        .ok_or_else(|| {
                            invariant_violation("noncanonical control MVP manifest path")
                        })?;
                    self.protect_manifest_closure(manifest_id, None, &mut retained_closure)
                        .await?;
                } else if path.starts_with(&checkpoints_prefix) {
                    let checkpoint_id = path
                        .strip_prefix(&checkpoints_prefix)
                        .and_then(|suffix| suffix.strip_suffix(".json"))
                        .filter(|id| !id.is_empty() && !id.contains('/'))
                        .ok_or_else(|| {
                            invariant_violation("noncanonical control MVP checkpoint path")
                        })?;
                    let bytes = self.store.get_json(&path, MAX_CONTROL_JSON_BYTES).await?;
                    let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
                        &bytes,
                        "control-mvp-checkpoint",
                        MAX_CONTROL_JSON_BYTES,
                        "control MVP checkpoint",
                    )?;
                    checkpoint.validate(&self.store.scope, checkpoint_id)?;
                    let retained_checkpoint = checkpoint_retained_at(
                        checkpoint.min_retention_seconds,
                        object.last_modified,
                        now,
                    )?;
                    if retained_checkpoint {
                        let source = self
                            .store
                            .load_manifest_with_expected_checksum(
                                &checkpoint.manifest_id,
                                Some(&checkpoint.manifest_checksum_sha256),
                            )
                            .await?;
                        checkpoint.validate_source(&source)?;
                        retained_closure.insert(path);
                        self.protect_manifest_closure(
                            &checkpoint.manifest_id,
                            Some(&checkpoint.manifest_checksum_sha256),
                            &mut retained_closure,
                        )
                        .await?;
                        for reference in &checkpoint.states {
                            Self::protect_segment(
                                &self.store.paths,
                                reference,
                                &mut retained_closure,
                            );
                        }
                    }
                }
                if !retained_closure.is_empty() {
                    candidates.retain(|candidate| !retained_closure.contains(&candidate.path));
                }
            }
            match root_page.next_start_after {
                Some(next) => root_cursor = Some(next),
                None => break,
            }
        }

        Ok(ControlMvpGcPlan {
            head_version: head.version,
            candidates,
            continuation: next_continuation,
        })
    }

    #[cfg(feature = "test-utils")]
    async fn identity_reference_gc_page(
        &self,
        now: DateTime<Utc>,
        continuation: Option<&str>,
    ) -> Result<Option<ControlMvpGcPlan>> {
        let Some(cursor) = continuation else {
            return Ok(None);
        };
        if !matches!(&self.lifecycle, RootStorage::Identity(_))
            || !cursor.starts_with(super::identity_probe::REFERENCE_GC_CURSOR)
        {
            return Ok(None);
        }
        let (expired, continuation) = super::identity_probe::expired_reference_page(
            &self.lifecycle,
            &self.store.scope,
            now,
            cursor,
        )
        .await?;
        let head = self
            .lifecycle
            .head_raw(&self.store.paths.current_pointer())
            .await?
            .ok_or_else(|| invariant_violation("identity authority head disappeared"))?;
        Ok(Some(ControlMvpGcPlan {
            head_version: head.version,
            candidates: expired
                .into_iter()
                .map(|(path, version, size)| ControlMvpGcCandidate {
                    path,
                    version,
                    size,
                })
                .collect(),
            continuation,
        }))
    }

    async fn exclude_retained_roots(
        &self,
        now: DateTime<Utc>,
        candidates: &mut Vec<ControlMvpGcCandidate>,
    ) -> Result<()> {
        if self.lifecycle.as_legacy_scoped().is_some() {
            let mut roots = RetainedAuthorityRoots::new(&self.lifecycle, now);
            while let Some(root) = roots.next().await? {
                // Workspace roots may include provider objects beyond authority.
                candidates.retain(|candidate| !root.required_paths.contains(&candidate.path));
                candidates.retain(|candidate| {
                    !root
                        .protected_prefixes
                        .iter()
                        .any(|prefix| candidate.path.starts_with(prefix))
                });
                for reference in root.authorities {
                    if reference.scope() != &self.store.scope {
                        continue;
                    }
                    let closure = self.protected_reference_closure(&reference).await?;
                    candidates.retain(|candidate| !closure.contains(&candidate.path));
                }
            }
        }
        #[cfg(feature = "test-utils")]
        if matches!(&self.lifecycle, RootStorage::Identity(_)) {
            let mut roots = super::identity_probe::IdentityRetainedReferences::new(
                &self.lifecycle,
                &self.store.scope,
                now,
            );
            while let Some(reference) = roots.next().await? {
                let closure = self.protected_reference_closure(&reference).await?;
                candidates.retain(|candidate| !closure.contains(&candidate.path));
            }
        }
        Ok(())
    }

    async fn protect_manifest_closure(
        &self,
        manifest_id: &str,
        expected_digest: Option<&str>,
        protected: &mut BTreeSet<String>,
    ) -> Result<()> {
        let manifest_path = self.store.paths.manifest_object(manifest_id);
        if !protected.insert(manifest_path) {
            return Ok(());
        }
        let manifest = self
            .store
            .load_manifest_with_expected_checksum(manifest_id, expected_digest)
            .await?;
        for reference in manifest.owning_states() {
            Self::protect_segment(&self.store.paths, reference, protected);
        }
        for tx_ref in &manifest.tx_refs {
            protected.insert(self.store.paths.tx_object(&tx_ref.tx_id));
            let tx = self.store.load_tx_metadata(tx_ref).await?;
            protected.insert(
                self.store
                    .paths
                    .l0_segment_object(&tx.l0_segment.segment_id),
            );
            protected.insert(self.store.paths.segment_index(&tx.l0_segment.segment_id));
        }
        Ok(())
    }

    async fn protected_reference_closure(
        &self,
        reference: &PersistedAuthorityReference,
    ) -> Result<BTreeSet<String>> {
        if reference.implementation() != IMPLEMENTATION {
            return Err(validation_failed(
                "retained authority implementation does not match control store",
            ));
        }
        validate_control_mvp_authority_format(&self.store.paths, reference)?;
        let checksum = reference
            .manifest_sha256()
            .strip_prefix("sha256:")
            .ok_or_else(|| validation_failed("retained manifest digest is malformed"))?;
        let manifest = self
            .store
            .load_manifest_with_expected_checksum(reference.manifest_id(), Some(checksum))
            .await?;
        if manifest.logical_sequence != reference.logical_sequence() {
            return Err(invariant_violation(
                "retained manifest logical sequence mismatch",
            ));
        }
        let mut protected = BTreeSet::new();
        self.protect_manifest_closure(reference.manifest_id(), Some(checksum), &mut protected)
            .await?;
        if let Some(path) = reference.checkpoint_path() {
            let bytes = self.store.get_json(path, MAX_CONTROL_JSON_BYTES).await?;
            if Some(prefixed_sha256(&bytes).as_str()) != reference.checkpoint_sha256() {
                return Err(invariant_violation("retained checkpoint checksum mismatch"));
            }
            let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
                &bytes,
                "control-mvp-checkpoint",
                MAX_CONTROL_JSON_BYTES,
                "retained checkpoint",
            )?;
            checkpoint.validate(&self.store.scope, &checkpoint.checkpoint_id)?;
            checkpoint.validate_source(&manifest)?;
            if self
                .store
                .paths
                .checkpoint_object(&checkpoint.checkpoint_id)
                != path
                || checkpoint.manifest_id != reference.manifest_id()
                || checkpoint.manifest_checksum_sha256 != checksum
                || checkpoint.logical_sequence != reference.logical_sequence()
            {
                return Err(invariant_violation(
                    "retained checkpoint authority binding mismatch",
                ));
            }
            protected.insert(path.to_string());
            for segment in &checkpoint.states {
                Self::protect_segment(&self.store.paths, segment, &mut protected);
            }
        }
        Ok(protected)
    }

    fn protect_segment(
        paths: &ControlMvpPaths,
        reference: &ControlMvpStateRef,
        protected: &mut BTreeSet<String>,
    ) {
        protected.insert(paths.state_object(&reference.state_id));
        protected.insert(paths.segment_index(&reference.state_id));
    }

    fn is_gc_managed_immutable(base_prefix: &str, path: &str) -> bool {
        [
            "maintenance/",
            "manifests/",
            "transactions/",
            "segments/l0/",
            "segments/l1/",
            "indexes/",
            "checkpoints/",
        ]
        .iter()
        .any(|suffix| path.starts_with(&format!("{base_prefix}{suffix}")))
    }

    /// Returns the durable intent selected by the current authority manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when the current head or manifest is unavailable or corrupt.
    pub async fn pending_intent(&self) -> Result<Option<LayoutMaintenanceIntentV1>> {
        self.store
            .require_legacy_lifecycle("pending_intent")
            .await?;
        let Some(_) = self
            .store
            .storage
            .head(&self.store.paths.current_pointer())
            .await?
        else {
            return Ok(None);
        };
        let pointer = self.store.load_pointer().await?;
        let manifest = self.store.load_manifest_for_pointer(&pointer).await?;
        Ok(manifest.maintenance_intent)
    }

    #[cfg(test)]
    async fn test_consolidate_pending(
        &self,
        binding: DurableAuthorityBinding,
    ) -> Result<Option<ControlMvpMaintenanceOutcome>> {
        let worker = DurableMaintenanceWorker::new(
            self.lifecycle
                .as_legacy_scoped()
                .ok_or_else(|| validation_failed("identity root maintenance is not admitted"))?
                .clone(),
            self.store.scope.clone(),
            binding,
        )?
        .with_fixture_store(self.store.clone());
        Box::pin(fixture_driver::consolidate_pending(&worker)).await
    }
}

fn stale_writer_epoch(held: u64, current: u64) -> CatalogError {
    CatalogError::StaleWriterEpoch {
        message: format!(
            "control MVP writer epoch {held} is superseded by published epoch {current}; \
             retry with an explicit epoch of exactly {current}, or resolve the published \
             epoch cooperatively before writing"
        ),
    }
}

fn unclaimed_writer_epoch(held: u64, current: u64) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!(
            "control MVP writer epoch {held} is ahead of published epoch {current} but was \
             never claimed; publication requires exact equality with the published epoch and \
             only claim_writer_authority may advance it, so a future epoch supplied from \
             outside is refused instead of silently becoming authority"
        ),
    }
}

fn unclaimable_writer_epoch() -> CatalogError {
    CatalogError::Validation {
        message: format!(
            "control MVP writer epoch {} is not an acceptable epoch: publishing it would make \
             every later claim_writer_authority increment overflow and wedge the domain \
             permanently, so it is rejected rather than saturated",
            u64::MAX
        ),
    }
}

/// Returns the fail-closed error for a *published* pointer already carrying the
/// terminal epoch.
///
/// No claim, publication, or restore can produce this pointer, so observing one
/// means the pointer was corrupted or forged. Refusing it here is what stops
/// the paths that never supply an epoch — cooperative adoption through
/// [`ControlMvpStateStore::at_current_writer_epoch`] and restore-candidate
/// generation, which both copy the published epoch — from spreading a terminal
/// epoch into transactions, manifests, and new pointers.
fn terminal_published_writer_epoch() -> CatalogError {
    CatalogError::InvariantViolation {
        message: format!(
            "control MVP pointer publishes writer epoch {}, which no claim, publication, or \
             restore can produce; the domain is refused in place rather than repaired, because \
             lowering a published epoch would un-fence writers the pointer says are fenced. \
             Retained history stays readable through checkpoint and state-token reads, which \
             resolve by manifest identity and never consult the pointer; recover by restoring \
             that retained authority into a fresh domain scope",
            u64::MAX
        ),
    }
}

/// Enforces the publication epoch condition: the held epoch must equal the
/// epoch recorded in the published pointer. A lower epoch has been fenced out;
/// a higher one was never claimed and must not become authority by publishing.
fn validate_publication_epoch(held: u64, published: u64) -> Result<()> {
    if held < published {
        return Err(stale_writer_epoch(held, published));
    }
    if held > published {
        return Err(unclaimed_writer_epoch(held, published));
    }
    Ok(())
}

/// MVP projection outbox record staged inside a control transaction.
///
/// A staged record has no `origin_sequence`; replay stamps the committing
/// transaction's logical sequence so consumers can acknowledge and derive
/// projection watermarks from the record's provenance.
///
/// # Delivery identity
///
/// The `record_id` is a **business** identifier and is deliberately reusable:
/// once a record has been trimmed, a producer may stage the same id again.
/// Delivery identity is therefore [`Self::event_id`] — the immutable
/// *incarnation* of one staging, derived from the committing transaction's
/// logical sequence plus the record id. Record ids are unique across the
/// retained outbox and the logical sequence increases strictly, so every
/// staging that ever happens in a domain has a distinct event id, and a
/// re-staged record id can never be mistaken for the incarnation that was
/// consumed before it. The derivation is a pure function of committed
/// transaction data, so replay is deterministic and the state-checksum chain
/// is unchanged (event ids are derived, never stored).
#[derive(Debug, Clone, Eq)]
pub struct ControlMvpProjectionOutboxRecord {
    observed_root: Option<StateToken>,
    record_id: String,
    payload: Bytes,
    origin_sequence: Option<u64>,
}

/// Returns the immutable outbox-event id for one staging incarnation.
///
/// Deterministic from committed transaction data only: `origin_sequence` is
/// the committing transaction's logical sequence (fixed width, so the
/// encoding is unambiguous) and `record_id` is unique within it.
#[must_use]
pub fn control_mvp_outbox_event_id(origin_sequence: u64, record_id: &str) -> String {
    format!("evt-{origin_sequence:020}-{record_id}")
}

/// Exact outbox event one trim removes from the source domain.
///
/// Trims are conditional on this identity, not on the reusable record id
/// alone: an observation captured before a concurrent trim/re-stage cycle
/// names an incarnation that no longer exists, and staging it fails closed
/// with [`CatalogError::PreconditionFailed`] instead of deleting whatever
/// record currently happens to carry that id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMvpOutboxTrimTarget {
    record_id: String,
    origin_sequence: u64,
}

impl ControlMvpOutboxTrimTarget {
    /// Names the exact outbox event incarnation to remove.
    #[must_use]
    pub fn new(record_id: impl Into<String>, origin_sequence: u64) -> Self {
        Self {
            record_id: record_id.into(),
            origin_sequence,
        }
    }

    /// Returns the business record id.
    #[must_use]
    pub fn record_id(&self) -> &str {
        &self.record_id
    }

    /// Returns the observed origin sequence.
    #[must_use]
    pub const fn origin_sequence(&self) -> u64 {
        self.origin_sequence
    }

    /// Returns the immutable event id this target names.
    #[must_use]
    pub fn event_id(&self) -> String {
        control_mvp_outbox_event_id(self.origin_sequence, &self.record_id)
    }
}

/// Outbox record id prefix of a restore notice. Every record id with this
/// prefix claims to be one; catalog projection intent ids never take it.
const RESTORE_NOTICE_RECORD_ID_PREFIX: &str = "restore:";

/// Outbox record id of a restore notice, which is also the restore
/// transaction's request id: `restore:{restore_id}:{attempt}:{domain}`.
fn restore_notice_record_id(restore_id: &str, attempt: u64, domain: &str) -> String {
    format!("{RESTORE_NOTICE_RECORD_ID_PREFIX}{restore_id}:{attempt}:{domain}")
}

/// Prefix of the id of a restore transaction committed at `sequence`; the
/// restore identity suffix follows. Plain transaction ids start with
/// `tx-` and twenty digits, so they never take it.
fn restore_transaction_id_prefix(sequence: u64) -> String {
    format!("tx-restore-{sequence:020}-")
}

/// Prefix of the id of a restore's result manifest at `sequence`; the restore
/// identity suffix follows.
fn restore_manifest_id_prefix(sequence: u64) -> String {
    format!("manifest-{sequence:020}-restore-")
}

/// A validation error naming the restore notice record it refutes.
fn restore_notice_validation(record_id: &str, reason: impl fmt::Display) -> CatalogError {
    CatalogError::Validation {
        message: format!("restore notice {record_id}: {reason}"),
    }
}

/// An invariant violation naming the restore notice record it refutes.
fn restore_notice_invariant(record_id: &str, reason: &str) -> CatalogError {
    invariant_violation(format!("restore notice {record_id}: {reason}"))
}

/// Read-only view of the projection outbox notice a committed Control MVP
/// restore carries.
///
/// A restore commit stages exactly one outbox record and no projection
/// intent: its id is `restore:{restore_id}:{participant_attempt}:{domain}`,
/// and its payload is the canonical JSON of the five fields this view
/// exposes. The record is an announcement, not a projection intent; a
/// projection consumer materializes the restored state at
/// [`Self::result_logical_sequence`]. Views are obtained only from
/// [`ControlMvpStateStore::resolve_restore_notice_source`], which
/// authenticates the record against the committed restore first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlMvpRestoreNoticeView {
    restore_id: String,
    participant_attempt: u64,
    domain: String,
    source_logical_sequence: u64,
    result_logical_sequence: u64,
}

impl ControlMvpRestoreNoticeView {
    /// Returns the workspace restore id.
    #[must_use]
    pub fn restore_id(&self) -> &str {
        &self.restore_id
    }

    /// Returns the restore participant attempt that committed the restore.
    #[must_use]
    pub const fn participant_attempt(&self) -> u64 {
        self.participant_attempt
    }

    /// Returns the restored state domain.
    #[must_use]
    pub fn domain(&self) -> &str {
        &self.domain
    }

    /// Returns the logical sequence of the restore source (the checkpoint or
    /// retained root whose state was restored).
    #[must_use]
    pub const fn source_logical_sequence(&self) -> u64 {
        self.source_logical_sequence
    }

    /// Returns the logical sequence of the restore commit itself, which is
    /// also the notice record's origin sequence.
    #[must_use]
    pub const fn result_logical_sequence(&self) -> u64 {
        self.result_logical_sequence
    }
}

/// A restore notice authenticated against the committed restore it
/// announces; see [`ControlMvpStateStore::resolve_restore_notice_source`].
#[derive(Debug, Clone)]
pub struct ControlMvpResolvedRestoreNotice {
    notice: ControlMvpRestoreNoticeView,
    token: StateToken,
    committed_at_ms: i64,
}

impl ControlMvpResolvedRestoreNotice {
    /// Returns the decoded notice.
    #[must_use]
    pub const fn notice(&self) -> &ControlMvpRestoreNoticeView {
        &self.notice
    }

    /// Returns a read token at the restore's result manifest: the manifest
    /// that committed the restore, at the notice's result sequence. Reading
    /// at it yields the restored state, whatever later maintenance or
    /// retention-horizon rewrites published at the same sequence.
    #[must_use]
    pub const fn token(&self) -> &StateToken {
        &self.token
    }

    /// Returns the id of the restore's result manifest.
    #[must_use]
    pub fn result_manifest_id(&self) -> &str {
        self.token.authority_manifest_id()
    }

    /// Returns the result manifest's `committed_at_ms` stamp: when the
    /// restore was rendered for commit, in milliseconds since the Unix epoch.
    #[must_use]
    pub const fn committed_at_ms(&self) -> i64 {
        self.committed_at_ms
    }
}

/// Durable deterministic evidence for one Control MVP restore participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ControlMvpRestoreCurrentBaseKind {
    Empty,
    Pointer,
}

impl ControlMvpRestoreCurrentBaseKind {
    const fn identity_label(self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::Pointer => "pointer",
        }
    }
}

/// Durable deterministic evidence for one Control MVP restore participant.
///
/// # Plan versioning
///
/// Version 8 binds the digest of the [`RestoreKeyPolicy`] its candidate was
/// rendered under (`restore_key_policy_sha256`), on top of version 7's
/// `committed_at_ms` stamp, version 6's exact transaction/history reference,
/// observed reclamation generation and exact HEAD identity. A participant
/// configured with a different policy reports such a plan superseded instead
/// of applying it. The policy governs rendering, not recognition of a
/// committed restore: once the plan's transaction is in the lineage,
/// inspection reports `Visible` whatever the participant's policy.
///
/// Versions 1 through 7 are supersession-only; recovery must replan them
/// before writing any artifacts. Like a landed version-6 plan before it, a
/// version-7 plan whose restore already landed now inspects `Superseded`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ControlMvpRestorePlan {
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_ref: Option<ControlMvpTxRef>,
    record_type: String,
    version: u32,
    implementation: String,
    scope: StateScope,
    identity: RestoreAttemptIdentity,
    source: PersistedAuthorityReference,
    current_base_kind: ControlMvpRestoreCurrentBaseKind,
    base_pointer_version: Option<String>,
    observed_base_pointer_sha256: String,
    observed_writer_epoch: u64,
    observed_reclamation_generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    checkpoint_interval: Option<u64>,
    /// Wall-clock stamp the candidate transaction and manifest carry. Plan 7
    /// pins it so inspection and apply re-render byte-identical candidates.
    #[serde(skip_serializing_if = "Option::is_none")]
    committed_at_ms: Option<i64>,
    /// Digest of the restore key policy the candidate was rendered under.
    /// Plan 8 binds it so a participant with another policy supersedes the
    /// plan instead of failing to reproduce its bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_key_policy_sha256: Option<String>,
    base_manifest_id: String,
    base_logical_sequence: u64,
    transaction_id: String,
    transaction_path: String,
    transaction_sha256: String,
    candidate_manifest_id: String,
    candidate_manifest_path: String,
    candidate_manifest_sha256: String,
    candidate_pointer_sha256: String,
    result_logical_sequence: u64,
    restore_outbox_record_id: String,
}

/// Wire shape used to decode any supported restore-plan version.
///
/// `observed_writer_epoch` is optional here **only** so a version 1 record can
/// be read at all; the migration below decides what its absence means per
/// version instead of letting Serde silently default it.
#[derive(Deserialize)]
struct ControlMvpRestorePlanWire {
    #[serde(default)]
    transaction_ref: Option<ControlMvpTxRef>,
    record_type: String,
    version: u32,
    implementation: String,
    scope: StateScope,
    identity: RestoreAttemptIdentity,
    source: PersistedAuthorityReference,
    current_base_kind: ControlMvpRestoreCurrentBaseKind,
    base_pointer_version: Option<String>,
    observed_base_pointer_sha256: String,
    #[serde(default)]
    observed_writer_epoch: Option<u64>,
    #[serde(default)]
    observed_reclamation_generation: Option<u64>,
    #[serde(default)]
    checkpoint_interval: Option<u64>,
    #[serde(default)]
    committed_at_ms: Option<i64>,
    #[serde(default)]
    restore_key_policy_sha256: Option<String>,
    base_manifest_id: String,
    base_logical_sequence: u64,
    transaction_id: String,
    transaction_path: String,
    transaction_sha256: String,
    candidate_manifest_id: String,
    candidate_manifest_path: String,
    candidate_manifest_sha256: String,
    candidate_pointer_sha256: String,
    result_logical_sequence: u64,
    restore_outbox_record_id: String,
}

impl<'de> Deserialize<'de> for ControlMvpRestorePlan {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = ControlMvpRestorePlanWire::deserialize(deserializer)?;
        let observed_writer_epoch = if wire.version == RESTORE_PLAN_VERSION_V1 {
            // Version 1 never carried the field. Present means the record is
            // malformed for its declared version, absent means "not observed",
            // which apply-time handling treats as fail-closed (never Ready).
            match wire.observed_writer_epoch {
                None => 0,
                Some(_) => {
                    return Err(serde::de::Error::custom(
                        "control MVP restore plan version 1 must not carry observed_writer_epoch",
                    ));
                }
            }
        } else {
            wire.observed_writer_epoch.ok_or_else(|| {
                serde::de::Error::custom(
                    "control MVP restore plan is missing observed_writer_epoch",
                )
            })?
        };
        let checkpoint_interval = match wire.version {
            RESTORE_PLAN_VERSION_V1 | RESTORE_PLAN_VERSION_V2 => {
                if wire.checkpoint_interval.is_some() {
                    return Err(serde::de::Error::custom(
                        "legacy Control MVP restore plans must not carry checkpoint_interval",
                    ));
                }
                None
            }
            RESTORE_PLAN_VERSION => match wire.checkpoint_interval {
                Some(interval) if interval > 0 => Some(interval),
                Some(_) => {
                    return Err(serde::de::Error::custom(
                        "Control MVP restore plan checkpoint_interval must be positive",
                    ));
                }
                None => {
                    return Err(serde::de::Error::custom(
                        "Control MVP restore plan is missing checkpoint_interval",
                    ));
                }
            },
            _ => wire.checkpoint_interval,
        };
        let committed_at_ms =
            restore_plan_committed_at_ms::<D::Error>(wire.version, wire.committed_at_ms)?;
        let restore_key_policy_sha256 = restore_plan_key_policy_sha256::<D::Error>(
            wire.version,
            wire.restore_key_policy_sha256,
        )?;
        Ok(Self {
            transaction_ref: if wire.version == RESTORE_PLAN_VERSION {
                Some(wire.transaction_ref.ok_or_else(|| {
                    serde::de::Error::custom("restore plan lacks transaction history witness")
                })?)
            } else {
                wire.transaction_ref
            },
            record_type: wire.record_type,
            version: wire.version,
            implementation: wire.implementation,
            scope: wire.scope,
            identity: wire.identity,
            source: wire.source,
            current_base_kind: wire.current_base_kind,
            base_pointer_version: wire.base_pointer_version,
            observed_base_pointer_sha256: wire.observed_base_pointer_sha256,
            observed_writer_epoch,
            observed_reclamation_generation: if wire.version == RESTORE_PLAN_VERSION {
                wire.observed_reclamation_generation.ok_or_else(|| {
                    serde::de::Error::custom(
                        "control MVP restore plan is missing observed_reclamation_generation",
                    )
                })?
            } else {
                wire.observed_reclamation_generation.unwrap_or(0)
            },
            checkpoint_interval,
            committed_at_ms,
            restore_key_policy_sha256,
            base_manifest_id: wire.base_manifest_id,
            base_logical_sequence: wire.base_logical_sequence,
            transaction_id: wire.transaction_id,
            transaction_path: wire.transaction_path,
            transaction_sha256: wire.transaction_sha256,
            candidate_manifest_id: wire.candidate_manifest_id,
            candidate_manifest_path: wire.candidate_manifest_path,
            candidate_manifest_sha256: wire.candidate_manifest_sha256,
            candidate_pointer_sha256: wire.candidate_pointer_sha256,
            result_logical_sequence: wire.result_logical_sequence,
            restore_outbox_record_id: wire.restore_outbox_record_id,
        })
    }
}

impl ControlMvpRestorePlan {
    fn transaction_reference(&self) -> Result<&ControlMvpTxRef> {
        let reference = self
            .transaction_ref
            .as_ref()
            .ok_or_else(|| validation_failed("restore plan lacks transaction reference"))?;
        if reference.tx_id != self.transaction_id
            || reference.sequence != self.result_logical_sequence
            || format!("sha256:{}", reference.checksum_sha256) != self.transaction_sha256
            || reference.size_bytes == 0
            || reference.size_bytes > MAX_TRANSACTION_JSON_BYTES as u64
        {
            return Err(invariant_violation(
                "restore transaction reference mismatch",
            ));
        }
        reference
            .history
            .validate(&self.scope, reference.sequence)?;
        Ok(reference)
    }
    /// Returns the durable plan version.
    #[must_use]
    pub const fn version(&self) -> u32 {
        self.version
    }

    /// Returns whether this plan is a supersession-only version (1 through
    /// 7): it names the retired authority layout or predates the current
    /// candidate rendering, and therefore may only be superseded, never
    /// applied.
    #[must_use]
    pub const fn is_legacy_version(&self) -> bool {
        legacy_restore_plan_version(self.version)
    }

    /// Returns the exact source authority reference.
    #[must_use]
    pub const fn source(&self) -> &PersistedAuthorityReference {
        &self.source
    }

    pub(crate) fn validate_source_authority_format(&self) -> Result<()> {
        validate_control_mvp_authority_format(
            &ControlMvpPaths::new(self.scope.domain()),
            &self.source,
        )
    }

    /// Returns the originating participant attempt identity.
    #[must_use]
    pub const fn identity(&self) -> &RestoreAttemptIdentity {
        &self.identity
    }

    /// Returns the exact base-pointer object version.
    #[must_use]
    pub fn base_pointer_version(&self) -> Option<&str> {
        self.base_pointer_version.as_deref()
    }

    /// Returns the digest of raw base-pointer bytes bound to the observed version.
    #[must_use]
    pub fn observed_base_pointer_sha256(&self) -> &str {
        &self.observed_base_pointer_sha256
    }

    /// Returns the deterministic candidate-pointer payload digest.
    #[must_use]
    pub fn candidate_pointer_sha256(&self) -> &str {
        &self.candidate_pointer_sha256
    }

    /// Returns the deterministic transaction ID.
    #[must_use]
    pub fn transaction_id(&self) -> &str {
        &self.transaction_id
    }

    /// Returns the exact immutable transaction path.
    #[must_use]
    pub fn transaction_path(&self) -> &str {
        &self.transaction_path
    }

    /// Returns the exact planned transaction digest.
    #[must_use]
    pub fn transaction_sha256(&self) -> &str {
        &self.transaction_sha256
    }

    /// Returns the deterministic candidate manifest ID.
    #[must_use]
    pub fn candidate_manifest_id(&self) -> &str {
        &self.candidate_manifest_id
    }

    /// Returns the exact immutable candidate manifest path.
    #[must_use]
    pub fn candidate_manifest_path(&self) -> &str {
        &self.candidate_manifest_path
    }

    /// Returns the exact candidate manifest digest.
    #[must_use]
    pub fn candidate_manifest_sha256(&self) -> &str {
        &self.candidate_manifest_sha256
    }

    /// Returns the strictly newer planned logical sequence.
    #[must_use]
    pub const fn result_logical_sequence(&self) -> u64 {
        self.result_logical_sequence
    }

    /// Returns the `sha256:<hex>` digest of the [`RestoreKeyPolicy`] the
    /// candidate was rendered under; `None` on versions before 8.
    #[must_use]
    pub fn restore_key_policy_sha256(&self) -> Option<&str> {
        self.restore_key_policy_sha256.as_deref()
    }

    fn required_restore_key_policy_sha256(&self) -> Result<&str> {
        self.restore_key_policy_sha256().ok_or_else(|| {
            validation_failed("Control MVP restore plan restore_key_policy_sha256 is missing")
        })
    }

    fn required_committed_at_ms(&self) -> Result<i64> {
        self.committed_at_ms
            .filter(|stamp| *stamp > 0)
            .ok_or_else(|| {
                validation_failed(
                    "Control MVP restore plan committed_at_ms is missing or not positive",
                )
            })
    }

    fn required_checkpoint_interval(&self) -> Result<u64> {
        self.checkpoint_interval
            .filter(|interval| *interval > 0)
            .ok_or_else(|| {
                validation_failed("Control MVP restore plan checkpoint_interval is missing or zero")
            })
    }

    fn validate(&self, store: &ControlMvpStateStore) -> Result<()> {
        self.transaction_reference()?;
        self.scope.validate()?;
        self.source.validate()?;
        let validated_identity = RestoreAttemptIdentity::new(
            self.identity.restore_id(),
            self.identity.attempt(),
            self.identity.domain(),
        )?;
        let current_base_valid = match self.current_base_kind {
            ControlMvpRestoreCurrentBaseKind::Empty => {
                self.base_pointer_version.is_none()
                    && self.observed_base_pointer_sha256
                        == prefixed_sha256(EMPTY_CURRENT_BASE_MARKER)
                    && self.observed_writer_epoch == 0
                    && self.base_manifest_id == self.source.manifest_id()
                    && self.base_logical_sequence == self.source.logical_sequence()
            }
            ControlMvpRestoreCurrentBaseKind::Pointer => self
                .base_pointer_version
                .as_ref()
                .is_some_and(|version| !version.is_empty()),
        };
        let checkpoint_interval = self.required_checkpoint_interval()?;
        self.required_committed_at_ms()?;
        let restore_key_policy_sha256 = self.required_restore_key_policy_sha256()?;
        if self.record_type != RESTORE_PLAN_RECORD_TYPE
            || self.version != RESTORE_PLAN_VERSION
            || self.implementation != IMPLEMENTATION
            || self.scope != store.scope
            || self.identity != validated_identity
            || self.identity.domain() != store.scope.domain()
            || self.source.implementation() != IMPLEMENTATION
            || self.source.scope() != &store.scope
            || self.source.reference_kind() != PersistedAuthorityKind::Checkpoint
            || self.source.checkpoint_path().is_none()
            || self.source.checkpoint_sha256().is_none()
            || !current_base_valid
            || self.base_manifest_id.is_empty()
            || self.base_logical_sequence == 0
            || self.result_logical_sequence
                != self.base_logical_sequence.checked_add(1).unwrap_or(0)
            || (self.current_base_kind == ControlMvpRestoreCurrentBaseKind::Empty
                && self.result_logical_sequence <= self.source.logical_sequence())
        {
            return Err(validation_failed("invalid Control MVP restore plan"));
        }
        let suffix = restore_identity_suffix(
            &self.scope,
            &self.identity,
            &self.source,
            self.current_base_kind,
            &self.base_manifest_id,
            self.base_pointer_version.as_deref(),
            &self.observed_base_pointer_sha256,
            self.result_logical_sequence,
            Some(checkpoint_interval),
        )?;
        let suffix = format!("{suffix}-rg-{:020}", self.observed_reclamation_generation);
        let expected_transaction_id = format!(
            "{}{suffix}",
            restore_transaction_id_prefix(self.result_logical_sequence)
        );
        let expected_manifest_id = format!(
            "{}{suffix}",
            restore_manifest_id_prefix(self.result_logical_sequence)
        );
        let expected_outbox_id = restore_notice_record_id(
            self.identity.restore_id(),
            self.identity.attempt(),
            self.identity.domain(),
        );
        if self.transaction_id != expected_transaction_id
            || self.transaction_path != store.paths.tx_object(&expected_transaction_id)
            || self.candidate_manifest_id != expected_manifest_id
            || self.candidate_manifest_path != store.paths.manifest_object(&expected_manifest_id)
            || self.restore_outbox_record_id != expected_outbox_id
        {
            return Err(validation_failed(
                "Control MVP restore plan deterministic identity mismatch",
            ));
        }
        for digest in [
            self.observed_base_pointer_sha256.as_str(),
            self.transaction_sha256.as_str(),
            self.candidate_manifest_sha256.as_str(),
            self.candidate_pointer_sha256.as_str(),
            restore_key_policy_sha256,
        ] {
            validate_prefixed_digest(digest, "Control MVP restore digest")?;
        }
        Ok(())
    }

    /// Validates only the inert evidence needed to classify a retired plan.
    ///
    /// Old transaction, manifest, and checkpoint paths intentionally are not
    /// compared with the current layout and must never be dereferenced. The
    /// remaining checks prevent a malformed or cross-scope record from being
    /// silently accepted as a legitimate recovery artifact.
    fn validate_legacy_for_supersession(&self, store: &ControlMvpStateStore) -> Result<()> {
        self.scope.validate()?;
        self.source.validate()?;
        let validated_identity = RestoreAttemptIdentity::new(
            self.identity.restore_id(),
            self.identity.attempt(),
            self.identity.domain(),
        )?;
        let current_base_valid = match self.current_base_kind {
            ControlMvpRestoreCurrentBaseKind::Empty => {
                self.base_pointer_version.is_none()
                    && self.observed_base_pointer_sha256
                        == prefixed_sha256(EMPTY_CURRENT_BASE_MARKER)
                    && self.observed_writer_epoch == 0
                    && self.base_manifest_id == self.source.manifest_id()
                    && self.base_logical_sequence == self.source.logical_sequence()
            }
            ControlMvpRestoreCurrentBaseKind::Pointer => self
                .base_pointer_version
                .as_ref()
                .is_some_and(|version| !version.is_empty()),
        };
        if self.record_type != RESTORE_PLAN_RECORD_TYPE
            || !self.is_legacy_version()
            || (self.version == RESTORE_PLAN_VERSION_V1 && self.observed_writer_epoch != 0)
            || (self.version < RESTORE_PLAN_VERSION_V3 && self.checkpoint_interval.is_some())
            || self.committed_at_ms.is_some() != stamped_restore_plan_version(self.version)
            || self.committed_at_ms.is_some_and(|stamp| stamp <= 0)
            || self.restore_key_policy_sha256.is_some()
                != key_policy_bound_restore_plan_version(self.version)
            || self.implementation != IMPLEMENTATION
            || self.scope != store.scope
            || self.identity != validated_identity
            || self.identity.domain() != store.scope.domain()
            || self.source.implementation() != IMPLEMENTATION
            || self.source.scope() != &store.scope
            || self.source.reference_kind() != PersistedAuthorityKind::Checkpoint
            || self.source.checkpoint_path().is_none()
            || self.source.checkpoint_sha256().is_none()
            || !current_base_valid
            || self.base_manifest_id.is_empty()
            || self.base_logical_sequence == 0
            || self.result_logical_sequence
                != self.base_logical_sequence.checked_add(1).unwrap_or(0)
            || self.result_logical_sequence <= self.source.logical_sequence()
        {
            return Err(validation_failed("invalid legacy Control MVP restore plan"));
        }
        let expected_outbox_id = restore_notice_record_id(
            self.identity.restore_id(),
            self.identity.attempt(),
            self.identity.domain(),
        );
        if self.restore_outbox_record_id != expected_outbox_id {
            return Err(validation_failed(
                "legacy Control MVP restore plan deterministic identity mismatch",
            ));
        }
        for path in [&self.transaction_path, &self.candidate_manifest_path] {
            ScopedStorage::validate_path(path)?;
        }
        for digest in [
            &self.observed_base_pointer_sha256,
            &self.transaction_sha256,
            &self.candidate_manifest_sha256,
            &self.candidate_pointer_sha256,
        ] {
            validate_prefixed_digest(digest, "legacy Control MVP restore digest")?;
        }
        Ok(())
    }
}

/// Explicit deterministic roll-forward adapter for [`ControlMvpStateStore`].
#[derive(Clone)]
pub struct ControlMvpRestoreParticipant {
    store: ControlMvpStateStore,
    key_policy: RestoreKeyPolicy,
}

impl ControlMvpRestoreParticipant {
    /// Creates an explicitly configured restore participant whose restores
    /// follow the plain rules for every key ([`RestoreKeyPolicy::none`]).
    #[must_use]
    pub const fn new(store: ControlMvpStateStore) -> Self {
        Self {
            store,
            key_policy: RestoreKeyPolicy::none(),
        }
    }

    /// Replaces the participant's [`RestoreKeyPolicy`].
    ///
    /// Plans this participant writes bind the policy's digest, and it reports
    /// an unapplied plan bound to any other policy as superseded instead of
    /// applying it. The policy governs rendering, not recognition of a
    /// committed restore: once a plan's transaction is in the lineage,
    /// inspection reports `Visible` whatever the policy. A version-7 plan
    /// (which binds no policy) inspects `Superseded` even when its restore
    /// already landed, as version-6 plans do.
    ///
    /// The policy applies to the format-9 restore only: bounded authority-8
    /// planning and advance refuse a participant whose policy excludes
    /// anything.
    #[must_use]
    pub fn with_key_policy(mut self, policy: RestoreKeyPolicy) -> Self {
        self.key_policy = policy;
        self
    }

    /// Returns the participant's restore key policy.
    #[must_use]
    pub const fn key_policy(&self) -> &RestoreKeyPolicy {
        &self.key_policy
    }

    /// Bounded authority-8 restore cannot honour a key policy, so it refuses
    /// one before reading or writing anything rather than ignoring it.
    fn reject_bounded_key_policy(&self) -> Result<()> {
        if self.key_policy.excludes_nothing() {
            return Ok(());
        }
        Err(CatalogError::UnsupportedOperation {
            message: "bounded authority-8 restore cannot honour a restore key policy".into(),
        })
    }

    async fn write_restore_immutable_artifacts(
        &self,
        plan: &ControlMvpRestorePlan,
        rendered: &RenderedControlMvpRestore,
    ) -> Result<()> {
        put_restore_immutable(
            &self.store.storage,
            &plan.transaction_path,
            rendered.transaction_bytes.clone(),
        )
        .await?;
        put_restore_immutable(
            &self.store.storage,
            &self.store.paths.l0_segment_object(&rendered.transaction_id),
            rendered.l0_segment_bytes.clone(),
        )
        .await?;
        put_restore_immutable(
            &self.store.storage,
            &self.store.paths.segment_index(&rendered.transaction_id),
            rendered.l0_index_bytes.clone(),
        )
        .await?;
        for l1_segment in &rendered.l1_segments {
            put_restore_immutable(
                &self.store.storage,
                &self
                    .store
                    .paths
                    .state_object(&l1_segment.reference.state_id),
                l1_segment.bytes.clone(),
            )
            .await?;
            put_restore_immutable(
                &self.store.storage,
                &self
                    .store
                    .paths
                    .segment_index(&l1_segment.reference.state_id),
                l1_segment.index_bytes.clone(),
            )
            .await?;
        }
        put_restore_immutable(
            &self.store.storage,
            &plan.candidate_manifest_path,
            rendered.manifest_bytes.clone(),
        )
        .await
    }

    #[allow(clippy::too_many_lines)]
    async fn inspect_visible_restore(
        &self,
        plan: &ControlMvpRestorePlan,
    ) -> Result<RestoreParticipantInspection> {
        let planned_tx_ref = plan.transaction_reference()?;
        let tx = self.store.load_tx(planned_tx_ref).await?;
        let expected_request_id = restore_notice_record_id(
            plan.identity.restore_id(),
            plan.identity.attempt(),
            plan.identity.domain(),
        );
        let [restore_notice] = tx.outbox.as_slice() else {
            return Err(invariant_violation(
                "visible restore transaction does not contain exactly one outbox notice",
            ));
        };
        if tx.base_manifest_id.as_deref() != Some(plan.base_manifest_id.as_str())
            || tx.request_id.as_deref() != Some(expected_request_id.as_str())
            || restore_notice.record_id != plan.restore_outbox_record_id
        {
            return Err(invariant_violation(
                "visible restore transaction does not match planned restore metadata",
            ));
        }
        let notice: ControlMvpRestoreNotice = decode_json(
            &restore_notice.payload,
            "Control MVP visible restore outbox notice",
        )?;
        if notice.restore_id != plan.identity.restore_id()
            || notice.participant_attempt != plan.identity.attempt()
            || notice.domain != plan.identity.domain()
            || notice.source_logical_sequence != plan.source.logical_sequence()
            || notice.result_logical_sequence != plan.result_logical_sequence
        {
            return Err(invariant_violation(
                "visible restore outbox notice does not match planned restore",
            ));
        }
        let manifest_bytes = self
            .store
            .get_json(&plan.candidate_manifest_path, MAX_CONTROL_JSON_BYTES)
            .await?;
        if prefixed_sha256(&manifest_bytes) != plan.candidate_manifest_sha256 {
            return Err(invariant_violation(
                "visible restore manifest checksum mismatch",
            ));
        }
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &manifest_bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "Control MVP restore candidate manifest",
        )?;
        manifest.validate(&self.store.scope, &plan.candidate_manifest_id)?;
        let base_manifest = self
            .store
            .load_manifest_with_expected_checksum(
                &plan.base_manifest_id,
                Some(manifest.parent_manifest_sha256.as_deref().ok_or_else(|| {
                    invariant_violation("restore candidate parent witness absent")
                })?),
            )
            .await?;
        let (expected_base_states, expected_prefix) = base_manifest.successor_anchor();
        let checkpoint_interval = plan.required_checkpoint_interval()?;
        let should_anchor =
            u64::try_from(expected_prefix.len() + 1).unwrap_or(u64::MAX) >= checkpoint_interval;
        if manifest.logical_sequence != plan.result_logical_sequence
            || manifest.base_manifest_id.as_deref() != Some(plan.base_manifest_id.as_str())
            || manifest.base_states != expected_base_states
            || manifest.anchor_states.is_empty() == should_anchor
            || manifest.tx_refs.len() != expected_prefix.len() + 1
            || manifest.tx_refs.get(..expected_prefix.len()) != Some(expected_prefix.as_slice())
            || manifest.tx_refs.last() != Some(planned_tx_ref)
        {
            return Err(invariant_violation(
                "visible restore candidate manifest does not extend the planned base",
            ));
        }
        let replayed = self.store.replay_manifest(&manifest).await?;
        if !manifest.anchor_states.is_empty() {
            let anchored = self
                .store
                .load_state_snapshots(&manifest.anchor_states)
                .await?;
            if anchored.checksum()? != replayed.checksum()? {
                return Err(invariant_violation(
                    "visible restore L1 anchor does not match replayed state",
                ));
            }
        }
        let candidate_pointer = ControlMvpPointer {
            reclamation_generation: manifest.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.store.scope.clone(),
            manifest_id: plan.candidate_manifest_id.clone(),
            logical_sequence: plan.result_logical_sequence,
            manifest_checksum_sha256: sha256_hex(&manifest_bytes),
            writer_epoch: plan.observed_writer_epoch,
            claim_id: None,
        };
        if prefixed_sha256(&encode_json(
            &candidate_pointer,
            "Control MVP visible restore candidate pointer",
        )?) != plan.candidate_pointer_sha256
        {
            return Err(invariant_violation(
                "visible restore candidate pointer digest mismatch",
            ));
        }
        let evidence = RestoredAuthorityEvidence::new(
            IMPLEMENTATION,
            self.store.scope.clone(),
            &plan.transaction_id,
            &plan.candidate_manifest_id,
            &plan.candidate_manifest_path,
            &plan.candidate_manifest_sha256,
            plan.result_logical_sequence,
            plan.identity.attempt(),
        )?;
        Ok(RestoreParticipantInspection::Visible {
            token: self
                .store
                .token(
                    plan.candidate_manifest_id.clone(),
                    plan.result_logical_sequence,
                )
                .with_manifest_witness(sha256_hex(&manifest_bytes)),
            evidence,
        })
    }
}

impl PartialEq for ControlMvpProjectionOutboxRecord {
    fn eq(&self, other: &Self) -> bool {
        self.record_id == other.record_id
            && self.payload == other.payload
            && self.origin_sequence == other.origin_sequence
    }
}

impl ControlMvpProjectionOutboxRecord {
    /// Creates a projection outbox record for staging in a transaction.
    #[must_use]
    pub fn new(record_id: impl Into<String>, payload: Bytes) -> Self {
        Self {
            record_id: record_id.into(),
            payload,
            observed_root: None,
            origin_sequence: None,
        }
    }

    /// Returns the outbox record identifier.
    #[must_use]
    pub fn record_id(&self) -> &str {
        &self.record_id
    }

    /// Returns whether this record claims to be a restore notice: its id
    /// starts with `restore:`. Such a record is never a projection intent;
    /// [`ControlMvpStateStore::resolve_restore_notice_source`] authenticates
    /// the claim.
    #[must_use]
    pub fn claims_restore_notice(&self) -> bool {
        self.record_id.starts_with(RESTORE_NOTICE_RECORD_ID_PREFIX)
    }

    /// Returns the outbox payload.
    #[must_use]
    pub const fn payload(&self) -> &Bytes {
        &self.payload
    }

    /// Returns the logical sequence of the commit that produced this record.
    ///
    /// `None` only for records that have been staged but not yet committed.
    #[must_use]
    pub const fn origin_sequence(&self) -> Option<u64> {
        self.origin_sequence
    }

    /// Returns this staging incarnation's immutable event id — the delivery
    /// identity consumers acknowledge and trim by.
    ///
    /// `None` only for records that have been staged but not yet committed,
    /// because the event id is derived from the committing sequence.
    #[must_use]
    pub fn event_id(&self) -> Option<String> {
        self.origin_sequence
            .map(|sequence| control_mvp_outbox_event_id(sequence, &self.record_id))
    }

    /// Returns the trim target naming exactly this staging incarnation.
    ///
    /// `None` only for records that have been staged but not yet committed.
    #[must_use]
    pub fn trim_target(&self) -> Option<ControlMvpOutboxTrimTarget> {
        self.origin_sequence
            .map(|sequence| ControlMvpOutboxTrimTarget::new(self.record_id.clone(), sequence))
    }

    /// Creates a record as it appears when read back from committed state,
    /// carrying the producing commit's logical sequence.
    #[must_use]
    pub fn with_origin_sequence(
        record_id: impl Into<String>,
        payload: Bytes,
        origin_sequence: u64,
    ) -> Self {
        Self {
            record_id: record_id.into(),
            payload,
            observed_root: None,
            origin_sequence: Some(origin_sequence),
        }
    }
}

/// Concrete control-MVP transaction with MVP-only staging helpers.
pub struct ControlMvpTxn {
    store: ControlMvpStateStore,
    base: TransactionBase,
    reads: TransactionReads,
    logical_operation: Option<logical_v2::Operation>,
    bounded_trims: Vec<logical_v2::Trim>,
    nonce: u128,
    #[cfg(any(test, feature = "test-utils"))]
    eager_base: Option<ControlMvpBase>,
    request_id: Option<String>,
    tx_id: String,
    manifest_id: String,
    preconditions: Vec<Precondition>,
    writes: BTreeMap<Vec<u8>, StagedWrite>,
    outbox: Vec<ControlMvpProjectionOutboxRecord>,
    outbox_trim: Vec<ControlMvpOutboxTrimEntry>,
    projection_intents: Vec<StagedProjectionIntent>,
    checked_versions: Arc<physical::CheckedVersions>,
    objects: Arc<object_memo::ObjectMemo>,
}

struct StagedProjectionIntent {
    intent_id: String,
    projection_kind: String,
    payload: Bytes,
}

/// Successful synthetic authority-8 publication and its logical envelopes.
#[derive(Debug)]
pub struct CommitOutcomeV2 {
    token: StateToken,
    projection_intents: Vec<ProjectionIntentV2>,
    logical_commit_id: String,
}
impl CommitOutcomeV2 {
    /// Returns the committed authority token.
    #[must_use]
    pub const fn token(&self) -> &StateToken {
        &self.token
    }
    /// Returns the committed logical projection envelopes.
    #[must_use]
    pub fn projection_intents(&self) -> &[ProjectionIntentV2] {
        &self.projection_intents
    }
    /// Returns the physical-layout-independent logical commit identity.
    #[must_use]
    pub fn logical_commit_id(&self) -> &str {
        &self.logical_commit_id
    }
}

impl ControlMvpTxn {
    /// Staged KV writes in key order. Instrumentation for adapter tests that
    /// must prove the exact write shape they stage before it commits.
    #[cfg(test)]
    pub(crate) fn staged_kv_writes(&self) -> Vec<(Vec<u8>, StagedKvWrite)> {
        self.writes
            .iter()
            .map(|(key, write)| {
                let shape = match write {
                    StagedWrite::Put { expires_at_ms, .. } => StagedKvWrite::Put {
                        expires_at_ms: *expires_at_ms,
                    },
                    StagedWrite::Delete => StagedKvWrite::Delete,
                };
                (key.clone(), shape)
            })
            .collect()
    }

    /// Freezes the stable operation identity for an explicit synthetic V2 transaction.
    ///
    /// # Errors
    /// Rejects a V1 transaction, a malformed identity, or replacement of an already frozen identity.
    #[cfg(feature = "test-utils")]
    pub fn set_logical_operation_v2(&mut self, id: &str, family: &str, digest: &str) -> Result<()> {
        self.set_logical_operation(id, family, digest)
    }

    pub(crate) fn set_logical_operation(
        &mut self,
        id: &str,
        family: &str,
        digest: &str,
    ) -> Result<()> {
        if self.store.authority_format != 8 || self.logical_operation.is_some() {
            return Err(unsupported(
                "setting a V2 operation on V1 or replacing a frozen operation",
            ));
        }
        let operation = logical_v2::Operation {
            operation_id: id.into(),
            family: family.into(),
            request_digest: digest.into(),
        };
        let TransactionBase::Bounded(base) = &self.base else {
            return Err(unsupported("V2 logical operation on V1 base"));
        };
        let prior = if base.logical_sequence() == 0 {
            logical_v2::genesis(&self.store.scope)
        } else {
            base.logical_history().to_owned()
        };
        logical_v2::commit_id(
            &self.store.scope,
            &prior,
            base.logical_sequence() + 1,
            &operation,
        )?;
        self.logical_operation = Some(operation);
        Ok(())
    }
    pub(crate) fn logical_commit_id(&self) -> Result<String> {
        let TransactionBase::Bounded(base) = &self.base else {
            return Err(unsupported("V2 identity on V1 base"));
        };
        let operation = self
            .logical_operation
            .as_ref()
            .ok_or_else(|| validation_failed("missing frozen V2 logical operation"))?;
        let prior = if base.logical_sequence() == 0 {
            logical_v2::genesis(&self.store.scope)
        } else {
            base.logical_history().to_owned()
        };
        logical_v2::commit_id(
            &self.store.scope,
            &prior,
            next_logical_sequence(base.logical_sequence(), "V2 identity")?,
            operation,
        )
    }
    /// Stages an authority-8 projection envelope for the frozen logical operation.
    ///
    /// # Errors
    /// Returns an error for a V1 base, malformed envelope, duplicate ID, or capacity exhaustion.
    pub async fn stage_projection_intent_v2(
        &mut self,
        intent_id: impl Into<String>,
        projection_kind: impl Into<String>,
        payload: Bytes,
    ) -> Result<()> {
        let staged = StagedProjectionIntent {
            intent_id: intent_id.into(),
            projection_kind: projection_kind.into(),
            payload,
        };
        ProjectionIntentV2::new(
            &staged.intent_id,
            &staged.projection_kind,
            self.store.scope.clone(),
            self.base.logical_sequence() + 1,
            self.logical_commit_id()?,
            self.projection_intents.len() as u64,
            &staged.payload,
        )?;
        self.ensure_outbox_id_available(&staged.intent_id, "V2 projection intent")
            .await?;
        self.reads.reserve(
            staged.intent_id.len() + staged.projection_kind.len() + staged.payload.len() + 96,
            1,
        )?;
        self.projection_intents.push(staged);
        Ok(())
    }
    /// Publishes a synthetic authority-8 transaction.
    ///
    /// # Errors
    /// Returns validation, integrity, capacity, conflict, or unresolved publication errors.
    pub async fn commit_v2(self) -> Result<CommitOutcomeV2> {
        if self.store.authority_format != 8 {
            return Err(unsupported("V2 commit on V1 authority"));
        }
        let (token, projection_intents, logical_commit_id) =
            Box::pin(self.store.clone().commit_bounded(self)).await?;
        Ok(CommitOutcomeV2 {
            token,
            projection_intents,
            logical_commit_id,
        })
    }

    /// Returns the immutable transaction object identifier this transaction will write.
    #[must_use]
    pub fn tx_id(&self) -> &str {
        &self.tx_id
    }

    /// Returns the candidate manifest identifier this transaction will write.
    #[must_use]
    pub fn candidate_manifest_id(&self) -> &str {
        &self.manifest_id
    }

    pub(crate) fn predicted_state_token(&self) -> Result<StateToken> {
        let predicted_sequence = next_logical_sequence(
            self.base.logical_sequence(),
            "predicting a control MVP transaction token",
        )?;
        Ok(self
            .store
            .token(self.manifest_id.clone(), predicted_sequence))
    }

    /// Stages a projection outbox record in this MVP transaction.
    ///
    /// Record ids are unique across the retained outbox: staging an id that
    /// is currently retained, staged for trimming, or already staged in this
    /// transaction fails with a typed duplicate-id error, so a duplicate can
    /// never wedge acknowledgement or trimming of the original record. Ack
    /// retirement is ordered before source trims (see the projection outbox
    /// worker), so an id absent from the retained outbox has no live
    /// acknowledgement bound to it and re-staging it produces a fresh record.
    /// Concurrent staging of the same id is resolved by the single-writer
    /// pointer CAS: the losing commit fails and any retry begins from the
    /// winning state, where this validation rejects the duplicate.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::AlreadyExists`] when the record id is already
    /// retained in the transaction's base outbox or staged in this
    /// transaction.
    pub async fn stage_projection_outbox(
        &mut self,
        record: ControlMvpProjectionOutboxRecord,
    ) -> Result<()> {
        self.store.reject_bounded_v1("V1 outbox staging")?;
        self.ensure_outbox_id_available(&record.record_id, "projection outbox record")
            .await?;
        self.reads
            .reserve(record.record_id.len() + record.payload.len() + 96, 1)?;
        self.outbox.push(record);
        Ok(())
    }

    /// Stages a version-one projection intent in the authority transaction.
    ///
    /// The committed envelope is bound to the successful transaction's
    /// [`StateToken`], persisted in the source outbox, and returned in the
    /// [`CommitOutcome`]. Queue delivery happens only after this method's
    /// transaction commits.
    ///
    /// # Errors
    ///
    /// Returns a validation error for an invalid version-one envelope or an
    /// already-retained/staged intent identifier.
    pub async fn stage_projection_intent(
        &mut self,
        intent_id: impl Into<String>,
        projection_kind: impl Into<String>,
        payload: Bytes,
    ) -> Result<()> {
        self.store.reject_bounded_v1("V1 projection staging")?;
        let staged = StagedProjectionIntent {
            intent_id: intent_id.into(),
            projection_kind: projection_kind.into(),
            payload,
        };
        let predicted_sequence = next_logical_sequence(
            self.base.logical_sequence(),
            "predicting a control MVP projection token",
        )?;
        let predicted_token = self
            .store
            .token(self.manifest_id.clone(), predicted_sequence);
        ProjectionIntentV1::new(
            staged.intent_id.clone(),
            staged.projection_kind.clone(),
            &predicted_token,
            staged.payload.clone(),
        )?;
        self.ensure_outbox_id_available(&staged.intent_id, "projection intent")
            .await?;
        self.reads.reserve(
            staged.intent_id.len() + staged.projection_kind.len() + staged.payload.len() + 96,
            1,
        )?;
        self.projection_intents.push(staged);
        Ok(())
    }

    /// Stages removal of already-consumed projection outbox events.
    ///
    /// Trimming bounds outbox growth through snapshots: trimmed records leave
    /// the replayed state from this commit forward, while token-pinned reads of
    /// retained history still observe them. Callers must trim only events the
    /// consuming projection has durably acknowledged — the store enforces that
    /// each named *event incarnation* currently exists, not that it was
    /// acknowledged.
    ///
    /// Targets name `(record_id, origin_sequence)`, and that identity is
    /// validated against the transaction's base state — i.e. inside the
    /// transaction that will publish the trim. A caller whose observation
    /// predates a concurrent trim-and-re-stage cycle therefore fails closed
    /// instead of deleting the fresh incarnation that inherited the id.
    ///
    /// # Errors
    ///
    /// Returns a precondition failure when a record id is not present in the
    /// transaction's base outbox, when it is present under a different origin
    /// sequence than the target observed, or when it is trimmed twice.
    pub async fn trim_projection_outbox(
        &mut self,
        targets: impl IntoIterator<Item = ControlMvpOutboxTrimTarget>,
    ) -> Result<()> {
        self.store.reject_bounded_v1("V1 outbox trimming")?;
        let mut staged = BTreeMap::new();
        let mut bytes = 0_usize;
        for target in targets {
            if self
                .outbox_trim
                .iter()
                .any(|entry| entry.record_id == target.record_id)
                || staged.contains_key(&target.record_id)
            {
                return Err(precondition_failed(
                    "projection outbox record is already staged for trimming",
                ));
            }
            let present = self
                .base_outbox_record(&target.record_id)
                .await?
                .ok_or_else(|| {
                    precondition_failed(
                        "cannot trim projection outbox record: not present in current state",
                    )
                })?;
            if present.origin_sequence != Some(target.origin_sequence) {
                return Err(precondition_failed(
                    "cannot trim a different incarnation of the same record id",
                ));
            }
            bytes = bytes.saturating_add(target.record_id.len() + 96);
            self.reads.check_essential(bytes, staged.len() + 1)?;
            staged.insert(
                target.record_id.clone(),
                ControlMvpOutboxTrimEntry {
                    record_id: target.record_id,
                    origin_sequence: target.origin_sequence,
                },
            );
        }
        // No mutation before all awaited validation completes: errors and
        // cancellation cannot expose a partially staged batch.
        self.reads.reserve(bytes, staged.len())?;
        self.outbox_trim.extend(staged.into_values());
        Ok(())
    }

    /// Commits the transaction and returns the resulting state token.
    ///
    /// # Errors
    ///
    /// Returns an error when artifact writes fail, preconditions are not met, or
    /// pointer CAS publication loses to another writer.
    pub async fn commit(self) -> Result<CommitOutcome> {
        Box::pin(self.commit_inner()).await
    }

    #[allow(clippy::too_many_lines)]
    #[allow(unused_mut, reason = "test-only eager reference consumes its snapshot")]
    async fn commit_inner(mut self) -> Result<CommitOutcome> {
        self.store.reject_bounded_v1("V1 commit")?;
        // Preparation observations never substitute for publication-time liveness checks.
        self.store.transaction_versions = None;
        let mut directories = Vec::new();
        // This is the complete Gate 3 publication boundary. Selective caches
        // never substitute for replay or redundant-anchor equivalence checks.
        #[cfg(any(test, feature = "test-utils"))]
        let base = match self.eager_base.take() {
            Some(base) => Ok(base),
            None => {
                cost::phase(
                    "commit_replay",
                    self.base
                        .materialize_for_commit(&self.store, &mut directories),
                )
                .await
            }
        };
        #[cfg(not(any(test, feature = "test-utils")))]
        let base = cost::phase(
            "commit_replay",
            self.base
                .materialize_for_commit(&self.store, &mut directories),
        )
        .await;
        let base = match base {
            Ok(base) => base,
            Err(error) => {
                return Err(self
                    .store
                    .classify_commit_directory_error(&self.base, error)
                    .await);
            }
        };
        self.reads.validate(&base.state)?;
        for precondition in &self.preconditions {
            base.state.validate_precondition(precondition)?;
        }
        validate_publication_epoch(self.store.writer_epoch, base.writer_epoch)?;
        if base.tx_refs.is_empty() && !base.base_states.is_empty() {
            cost::phase(
                "commit_replay",
                self.store
                    .verify_materialized_state(&base.base_states, &base.state),
            )
            .await?;
        }

        let rendering_phase = cost::PhaseGuard::enter("candidate_rendering");
        let next_sequence = next_logical_sequence(
            base.state.logical_sequence,
            "committing a control MVP transaction",
        )?;
        let mut committed_token = self.store.token(self.manifest_id.clone(), next_sequence);
        let projection_intents = self
            .projection_intents
            .iter()
            .map(|intent| {
                ProjectionIntentV1::new(
                    intent.intent_id.clone(),
                    intent.projection_kind.clone(),
                    &committed_token,
                    intent.payload.clone(),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let encoded_projection_intents = projection_intents
            .iter()
            .map(|intent| encode_json(intent, "projection intent"))
            .collect::<Result<Vec<_>>>()?;
        let aggregate_intent_bytes =
            encoded_projection_intents
                .iter()
                .try_fold(0_usize, |total, intent| {
                    total.checked_add(intent.len()).ok_or_else(|| {
                        CatalogError::MaintenanceBackpressure {
                            message: "projection intent aggregate byte count overflow".to_string(),
                        }
                    })
                })?;
        if aggregate_intent_bytes > MAX_PROJECTION_INTENT_AGGREGATE_BYTES {
            return Err(CatalogError::MaintenanceBackpressure {
                message: format!(
                    "projection intents require {aggregate_intent_bytes} JSON bytes, above the {MAX_PROJECTION_INTENT_AGGREGATE_BYTES}-byte transaction budget"
                ),
            });
        }
        let mut committed_outbox = self.outbox;
        for (intent, encoded) in projection_intents.iter().zip(encoded_projection_intents) {
            committed_outbox.push(ControlMvpProjectionOutboxRecord::new(
                intent.intent_id(),
                encoded,
            ));
        }
        // Stamps are monotone along ancestry: never before the pinned parent.
        let committed_at_ms = base.child_stamp(cost::now().timestamp_millis());
        let mut tx = ControlMvpTxObject {
            history: HistoryLink::default(),
            reclamation_generation: base.reclamation_generation,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.store.scope.clone(),
            tx_id: self.tx_id.clone(),
            base_manifest_id: base.manifest_id.clone(),
            sequence: next_sequence,
            writer_epoch: self.store.writer_epoch,
            committed_at_ms,
            request_id: self.request_id.clone(),
            l0_segment: unwritten_l0_segment_ref(&self.tx_id, next_sequence),
            writes: self
                .writes
                .into_iter()
                .map(|(key, write)| ControlMvpWriteEntry::from_staged(key, next_sequence, write))
                .collect(),
            outbox: committed_outbox
                .iter()
                .map(ControlMvpOutboxEntry::from_record)
                .collect(),
            outbox_trim: self.outbox_trim,
        };
        tx.history = HistoryLink::new(&tx, &base.state.history_root)?;
        let l0_rows = segment_rows_for_tx(&tx);
        let (l0_bytes, l0_index_bytes, l0_reference) = encode_segment(
            &self.tx_id,
            ControlMvpSegmentLevel::L0,
            next_sequence,
            &self.store.scope,
            &l0_rows,
            self.store.segment_limits,
        )?;
        tx.l0_segment = l0_reference.clone();
        self.store
            .validate_rendered_transaction(&tx, &l0_bytes, &l0_index_bytes)?;
        let tx_bytes = encode_envelope_limited(
            "control-mvp-tx",
            &tx,
            MAX_TRANSACTION_JSON_BYTES,
            "control MVP transaction",
        )?;
        let tx_checksum = sha256_hex(&tx_bytes);
        let candidate_tx_ref = ControlMvpTxRef {
            size_bytes: tx_bytes.len() as u64,
            history: tx.history.clone(),
            tx_id: self.tx_id.clone(),
            sequence: next_sequence,
            checksum_sha256: tx_checksum.clone(),
        };
        let age_anchor = age_anchor_for_child(committed_at_ms, base.anchor_parent());
        let mut candidate_state = base.state;
        candidate_state.apply_tx(&tx)?;

        let mut tx_refs = base.tx_refs;
        tx_refs.push(candidate_tx_ref.clone());
        crate::metrics::record_state_store_l0_segments(
            self.store.scope.domain(),
            u64::try_from(tx_refs.len()).unwrap_or(u64::MAX),
        );

        // ponytail: the synthetic identity probe stops before it would publish
        // a maintenance intent; lift this cap with identity-root lifecycle proof.
        if self.store.retention.as_legacy_scoped().is_none()
            && tx_refs.len() >= L0_MAINTENANCE_INTENT_THRESHOLD
        {
            return Err(CatalogError::MaintenanceBackpressure {
                message: "identity root maintenance is not admitted".to_string(),
            });
        }

        let production_async_layout =
            self.store.checkpoint_interval == ControlMvpStateStore::DEFAULT_CHECKPOINT_INTERVAL;
        if production_async_layout && tx_refs.len() >= L0_MAINTENANCE_BACKPRESSURE_THRESHOLD {
            crate::metrics::record_state_store_backpressure(self.store.scope.domain());
            return Err(CatalogError::MaintenanceBackpressure {
                message: "control MVP reached 32 L0 segments before layout maintenance completed"
                    .to_string(),
            });
        }

        // Explicit non-production intervals retain the deterministic inline
        // anchor path used by restore tests. Production uses maintenance intent.
        let rendered_anchor =
            if !production_async_layout && tx_refs.len() as u64 >= self.store.checkpoint_interval {
                self.store
                    .render_state_snapshots(&candidate_state, &self.manifest_id)?
            } else {
                Vec::new()
            };
        let anchor_states = rendered_anchor
            .iter()
            .map(|rendered| rendered.reference.clone())
            .collect();
        let maintenance_intent = layout_maintenance_intent_for_manifest(
            &self.store.scope,
            &self.manifest_id,
            next_sequence,
            base.layout_generation,
            tx_refs.len(),
        )?;

        let mut manifest = ControlMvpManifest {
            history_anchor: base.history_anchor.clone(),
            history_root: candidate_state.history_root.clone(),
            physical_root: String::new(),
            equivalence: None,
            parent_manifest_sha256: base.manifest_checksum_sha256.clone(),
            reclamation_generation: base.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.store.scope.clone(),
            manifest_id: self.manifest_id.clone(),
            logical_sequence: next_sequence,
            base_manifest_id: base.manifest_id,
            writer_epoch: self.store.writer_epoch,
            layout_generation: base.layout_generation,
            committed_at_ms,
            base_states: base.base_states,
            anchor_states,
            tx_refs,
            state_checksum_sha256: candidate_state.checksum()?,
            maintenance_intent,
            retention_horizon: None,
            age_anchor,
        };
        manifest.physical_root = manifest.physical_digest()?;
        manifest.validate(&self.store.scope, &manifest.manifest_id)?;
        let manifest_bytes = encode_envelope_limited(
            "control-mvp-manifest",
            &manifest,
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        let manifest_checksum = sha256_hex(&manifest_bytes);
        committed_token = committed_token.with_manifest_witness(manifest_checksum.clone());
        let pointer = ControlMvpPointer {
            reclamation_generation: base.reclamation_generation,
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: self.store.scope.clone(),
            manifest_id: self.manifest_id.clone(),
            logical_sequence: next_sequence,
            manifest_checksum_sha256: manifest_checksum,
            writer_epoch: self.store.writer_epoch,
            claim_id: None,
        };
        let pointer_bytes =
            encode_json_limited(&pointer, MAX_HEAD_JSON_BYTES, "control MVP mutable head")?;
        let precondition = base.pointer_version.map_or(
            AuthorityWritePrecondition::DoesNotExist,
            AuthorityWritePrecondition::MatchesVersion,
        );

        // Candidate replay, required-anchor rendering, manifest encoding, and
        // head encoding all complete before the first immutable artifact is
        // published. A capacity failure therefore leaves no orphan candidate.
        drop(rendering_phase);
        cost::phase("candidate_publication", async {
            let transaction_path = self.store.paths.tx_object(&self.tx_id);
            let segment_path = self.store.paths.l0_segment_object(&l0_reference.segment_id);
            let index_path = self.store.paths.segment_index(&l0_reference.segment_id);
            let transaction = put_immutable(
                &self.store.storage,
                &transaction_path,
                tx_bytes,
                "control MVP transaction object already exists",
            );
            let segment = put_immutable_matching(
                &self.store.storage,
                &segment_path,
                l0_bytes,
                "control MVP L0 segment already exists with different bytes",
            );
            let index = put_immutable_matching(
                &self.store.storage,
                &index_path,
                l0_index_bytes,
                "control MVP L0 segment index already exists with different bytes",
            );
            #[cfg(feature = "experimental-parallel-publication")]
            {
                // Drain the fixed experimental batch before propagating any error.
                let (transaction, segment, index) = futures::join!(transaction, segment, index);
                transaction?;
                segment?;
                index?;
            }
            #[cfg(not(feature = "experimental-parallel-publication"))]
            {
                transaction.await?;
                segment.await?;
                index.await?;
            }
            // GC expands young manifests, so all dependencies, including
            // optional anchors, must succeed before the manifest is uploaded.
            for rendered in rendered_anchor {
                put_immutable_matching(
                    &self.store.storage,
                    &self.store.paths.state_object(&rendered.reference.state_id),
                    rendered.bytes,
                    "control MVP L1 segment already exists with different bytes",
                )
                .await?;
                put_immutable_matching(
                    &self.store.storage,
                    &self.store.paths.segment_index(&rendered.reference.state_id),
                    rendered.index_bytes,
                    "control MVP L1 segment index already exists with different bytes",
                )
                .await?;
            }
            put_immutable(
                &self.store.storage,
                &self.store.paths.manifest_object(&self.manifest_id),
                manifest_bytes,
                "control MVP manifest object already exists",
            )
            .await?;
            Ok::<(), CatalogError>(())
        })
        .await?;
        // Check the consumed directories after candidate writes, just before dispatching HEAD.
        if !directories.is_empty()
            && let Err(error) = cost::phase(
                "commit_replay",
                self.store.check_commit_directories(&directories),
            )
            .await
        {
            return Err(self
                .store
                .classify_commit_directory_error(&self.base, error)
                .await);
        }
        let pointer_write = cost::phase(
            "head_cas",
            self.store.storage.put(
                &self.store.paths.current_pointer(),
                pointer_bytes.clone(),
                precondition,
            ),
        )
        .await;
        let domain = self.store.scope.domain();
        let outcome = match pointer_write {
            Err(error) => {
                // S3 may accept a conditional PUT and lose the response. The
                // exact canonical pointer bytes prove direct publication. A
                // successor may advance the head before readback, so the same
                // exact transaction reference in visible lineage also proves
                // commitment. Anything else remains genuinely ambiguous.
                let exact_pointer_match = self
                    .store
                    .get_json(&self.store.paths.current_pointer(), MAX_HEAD_JSON_BYTES)
                    .await
                    .is_ok_and(|current| current == pointer_bytes);
                if exact_pointer_match {
                    Ok(CommitOutcome::new(committed_token, projection_intents))
                } else {
                    let visible_lineage_contains_candidate =
                        match self.store.load_current_base_state().await {
                            Ok(visible) => {
                                match self.store.tx_in_lineage(&visible, &candidate_tx_ref).await {
                                    Ok(found) => Ok(found),
                                    Err(
                                        error @ (CatalogError::InvariantViolation { .. }
                                        | CatalogError::Validation { .. }),
                                    ) => Err(error),
                                    Err(_) => Ok(false),
                                }
                            }
                            Err(
                                error @ (CatalogError::InvariantViolation { .. }
                                | CatalogError::Validation { .. }),
                            ) => Err(error),
                            Err(_) => Ok(false),
                        };
                    match visible_lineage_contains_candidate {
                        Ok(true) => Ok(CommitOutcome::new(committed_token, projection_intents)),
                        Ok(false) => Err(ambiguous_authority_outcome_for(
                            domain,
                            format!(
                                "control MVP commit {} could not be reconciled after storage failure: {error}",
                                candidate_tx_ref.tx_id
                            ),
                        )),
                        Err(inspection_error) => Err(inspection_error),
                    }
                }
            }
            Ok(WriteResult::Success { .. }) => {
                Ok(CommitOutcome::new(committed_token, projection_intents))
            }
            Ok(WriteResult::PreconditionFailed { .. }) => {
                // Distinguish an epoch supersession from an ordinary CAS race
                // so fenced-out writers get the typed fail-closed error.
                if let Ok(current) = self.store.load_pointer().await
                    && current.writer_epoch > self.store.writer_epoch
                {
                    Err(stale_writer_epoch(
                        self.store.writer_epoch,
                        current.writer_epoch,
                    ))
                } else {
                    Err(CatalogError::CasFailed {
                        message: "control MVP pointer CAS lost to a newer manifest".to_string(),
                    })
                }
            }
        };
        crate::metrics::record_state_store_cas_publish(domain, cas_publish_outcome(&outcome));
        outcome
    }
}

#[async_trait]
impl ArcoStateReader for ControlMvpStateStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if self.authority_format == 8 {
            return Ok(self
                .pin_bounded_base()
                .await?
                .get(self, key)
                .await?
                .filter(|value| !value.tombstone)
                .map(|value| value.bytes));
        }
        let Some((pointer, _, _)) = self.load_pinned_pointer().await? else {
            return Ok(None);
        };
        let manifest = self.load_manifest_for_pointer(&pointer).await?;
        self.get_from_manifest(&manifest, key).await
    }

    async fn scan(&self, request: ScanRequest) -> Result<ScanPage> {
        request.validate_for_scope(&self.scope)?;
        if let Some(token) = request.continuation_token() {
            if self.authenticated_token_layout(token).await? == ControlReadLayout::BoundedV8 {
                let base = self.read_bounded_token(token).await?;
                return self.scan_bounded_base(&base, request).await;
            }
        } else if self.authority_format == 8 {
            let base = self.pin_bounded_base().await?;
            return self.scan_bounded_base(&base, request).await;
        }
        let (manifest, observed_token) = if let Some(token) = request.continuation_token() {
            let manifest = self
                .load_manifest_with_expected_checksum(
                    token.authority_manifest_id(),
                    Some(token.manifest_witness()?),
                )
                .await?;
            if manifest.logical_sequence != token.logical_sequence() {
                return Err(invariant_violation(
                    "scan continuation logical sequence does not match authority manifest",
                ));
            }
            (manifest, Some(token.clone()))
        } else {
            let Some((pointer, _, _)) = self.load_pinned_pointer().await? else {
                return build_scan_page(&self.scope, request, None, Vec::new());
            };
            let manifest = self.load_manifest_for_pointer(&pointer).await?;
            (
                manifest,
                Some(
                    self.token(pointer.manifest_id, pointer.logical_sequence)
                        .with_manifest_witness(pointer.manifest_checksum_sha256),
                ),
            )
        };
        let observed_token = observed_token.ok_or_else(|| {
            invariant_violation("control MVP manifest scan has no observed authority token")
        })?;
        self.scan_manifest_page(&manifest, request, observed_token)
            .await
    }

    async fn read_at(&self, token: StateToken) -> Result<Box<dyn ArcoStateReader>> {
        Ok(Box::new(self.retained_reader_at(token).await?))
    }

    async fn read_checkpoint(&self, token: CheckpointToken) -> Result<Box<dyn ArcoStateReader>> {
        Ok(Box::new(self.retained_checkpoint_reader(token).await?))
    }
}

pub(crate) struct MigrationRevisions {
    pub(crate) revisions: Vec<(StateToken, i64)>,
    pub(crate) predecessor: Option<(StateToken, i64)>,
    pub(crate) genesis: bool,
    pub(crate) restore: bool,
    pub(crate) boundary: Option<&'static str>,
}

impl ControlMvpStateStore {
    /// Select currently visible, authenticated revisions newest first. A restore
    /// can switch branches, so its source is not a timeline before that restore.
    pub(crate) async fn migration_revisions(
        &self,
        oldest_needed: Option<i64>,
        max_revisions: usize,
    ) -> Result<MigrationRevisions> {
        let Some((pointer, _, _)) = self.load_pinned_pointer().await? else {
            return Ok(MigrationRevisions {
                revisions: Vec::new(),
                predecessor: None,
                genesis: false,
                restore: false,
                boundary: Some("catalog_authority_pointer_missing"),
            });
        };
        let current = self.load_manifest_for_pointer(&pointer).await?;
        let mut revisions = Vec::new();
        let mut predecessor = None;
        let mut genesis = false;
        let mut restore = false;
        let mut boundary = None;
        let mut reached_window_base = false;
        let mut consider = |manifest: &ControlMvpManifest, digest: &str| {
            let sequence = manifest.logical_sequence;
            let stamp = manifest.committed_at_ms;
            restore = manifest
                .manifest_id
                .starts_with(&restore_manifest_id_prefix(sequence));
            genesis = manifest.base_manifest_id.is_none() && sequence == 1 && !restore;
            if restore && oldest_needed.is_some_and(|lower| stamp >= lower) {
                boundary = Some("control_catalog_restore_boundary");
            }
            let revision = (
                self.token(manifest.manifest_id.clone(), sequence)
                    .with_manifest_witness(digest.to_string()),
                stamp,
            );
            // Authenticate the base's own predecessor edge, even when the
            // base is already below the window. Control publishers clamp the
            // stamp to the parent for every mutation and layout replacement.
            if reached_window_base {
                predecessor = Some(revision);
                return Some(());
            }
            revisions.push(revision);
            reached_window_base = oldest_needed.is_some_and(|lower| stamp < lower);
            (genesis || restore).then_some(())
        };
        if oldest_needed.is_none() {
            consider(&current, &pointer.manifest_checksum_sha256);
        } else {
            let result = self
                .resolve_ancestor_bounded(
                    &pointer.manifest_id,
                    &pointer.manifest_checksum_sha256,
                    consider,
                    max_revisions,
                    64 * 1024 * 1024,
                )
                .await;
            match result {
                Err(error) => {
                    if revisions.is_empty() {
                        return Err(error);
                    }
                    // The walker never delivers the rejected parent to
                    // consider, and an error cannot establish a terminal.
                    genesis = false;
                    restore = false;
                    boundary = Some(match error {
                        CatalogError::AmbiguousAuthorityOutcome { message }
                            if message.ends_with(ANCESTRY_COUNT_BUDGET)
                                || message.ends_with(ANCESTRY_BYTE_BUDGET) =>
                        {
                            "chronology_budget_exhausted"
                        }
                        CatalogError::InvariantViolation { message }
                            if message == ANCESTRY_STAMP_REGRESSION =>
                        {
                            "catalog_chronology_regressed"
                        }
                        _ => "retained_control_history_incomplete",
                    });
                }
                Ok(None) => boundary = Some("retained_control_history_incomplete"),
                Ok(Some(())) => {}
            }
        }
        Ok(MigrationRevisions {
            revisions,
            predecessor,
            genesis,
            restore,
            boundary,
        })
    }

    fn can_reuse_versions(&self) -> bool {
        self.authority_format == CONTROL_MVP_FORMAT_VERSION
            && self.read_cache.is_some()
            && self.bounded_recovery_bytes.is_none()
    }

    /// Selects the authenticated current revision without sharing evidence
    /// between independent reads.
    pub(crate) async fn read_current(&self) -> Result<Option<impl ArcoStateReader>> {
        Ok(self.pin_current_reader(false).await?.map(|pin| pin.reader))
    }

    /// Starts a private, provisional lookup. The caller must finish it before
    /// exposing any result or using it for an authorization decision.
    pub(crate) async fn begin_compound_read(&self) -> Result<Option<CompoundRead>> {
        self.pin_current_reader(self.can_reuse_versions()).await
    }

    /// The cursor, not a fresh pointer read, selects the retained revision.
    pub(crate) async fn begin_compound_read_at(&self, token: StateToken) -> Result<CompoundRead> {
        let mut reader = self.retained_reader_at(token).await?;
        if let ControlMvpRetainedSource::Manifest { store, .. } = &mut reader.source {
            store.transaction_versions = self.can_reuse_versions().then(Arc::default);
        }
        Ok(CompoundRead {
            reader,
            binding: None,
        })
    }

    /// Authenticate the original page witness again after assembly. A live
    /// current pointer cannot establish that a retained manifest still exists.
    pub(crate) async fn recheck_page_token(&self, token: &StateToken) -> Result<()> {
        if self.authenticated_token_layout(token).await? == ControlReadLayout::BoundedV8 {
            self.read_bounded_token(token).await?;
        }
        Ok(())
    }

    async fn pin_current_reader(&self, reuse: bool) -> Result<Option<CompoundRead>> {
        let mut binding = None;
        let (token, source) = if self.authority_format == 8 {
            let base = self.pin_bounded_base().await?;
            let Some(token) = base.token(self) else {
                return Ok(None);
            };
            (
                token,
                ControlMvpRetainedSource::Bounded {
                    store: Box::new(self.clone()),
                    base: Box::new(base),
                },
            )
        } else {
            let Some((pointer, version, bytes)) = self.load_pinned_pointer().await? else {
                return Ok(None);
            };
            let manifest = self.load_manifest_for_pointer(&pointer).await?;
            let mut store = self.clone();
            store.transaction_versions = reuse.then(Arc::default);
            if reuse {
                binding = Some((version, bytes.len() as u64));
            }
            let token = self
                .token(pointer.manifest_id, pointer.logical_sequence)
                .with_manifest_witness(pointer.manifest_checksum_sha256);
            (
                token,
                ControlMvpRetainedSource::Manifest {
                    store: Box::new(store),
                    manifest: Box::new(manifest),
                },
            )
        };
        Ok(Some(CompoundRead {
            reader: ControlMvpRetainedReader {
                scope: self.scope.clone(),
                token,
                source,
            },
            binding,
        }))
    }

    async fn retained_reader_at(&self, token: StateToken) -> Result<ControlMvpRetainedReader> {
        if token.scope() != &self.scope {
            return Err(validation_failed(
                "StateToken scope does not match control MVP store",
            ));
        }
        if self.authenticated_token_layout(&token).await? == ControlReadLayout::BoundedV8 {
            let base = self.read_bounded_token(&token).await?;
            return Ok(ControlMvpRetainedReader {
                scope: self.scope.clone(),
                token,
                source: ControlMvpRetainedSource::Bounded {
                    store: Box::new(self.clone()),
                    base: Box::new(base),
                },
            });
        }
        let manifest = self
            .load_manifest_with_expected_checksum(
                token.authority_manifest_id(),
                Some(token.manifest_witness()?),
            )
            .await?;
        if manifest.logical_sequence != token.logical_sequence() {
            return Err(invariant_violation(
                "StateToken logical sequence does not match manifest",
            ));
        }
        self.validate_manifest_read_metadata(&manifest)?;
        Ok(ControlMvpRetainedReader {
            scope: self.scope.clone(),
            token,
            source: ControlMvpRetainedSource::Manifest {
                store: Box::new(self.clone()),
                manifest: Box::new(manifest),
            },
        })
    }

    async fn retained_checkpoint_reader(
        &self,
        token: CheckpointToken,
    ) -> Result<ControlMvpRetainedReader> {
        if token.scope() != &self.scope {
            return Err(validation_failed(
                "CheckpointToken scope does not match control MVP store",
            ));
        }
        let checkpoint = self.load_checkpoint(&token).await?;
        if checkpoint.states.is_empty()
            || checkpoint
                .states
                .iter()
                .any(|state| state.logical_sequence != checkpoint.logical_sequence)
        {
            return Err(invariant_violation(
                "control MVP checkpoint state segments do not match checkpoint sequence",
            ));
        }
        // Sequence agreement alone does not prove the snapshot is the state
        // the checkpoint's authority manifest names. Concurrent losing anchor
        // commits leave valid, same-scope, same-sequence orphan snapshots
        // behind, so a coherently substituted state reference would otherwise
        // select a losing fork. Load the named manifest under the
        // checkpoint's own manifest checksum and require the snapshot's
        // semantic state checksum to equal the manifest's. This stays bounded
        // (checkpoint + manifest + snapshot) and never replays history.
        let manifest = self
            .load_manifest_with_expected_checksum(
                &checkpoint.manifest_id,
                Some(&checkpoint.manifest_checksum_sha256),
            )
            .await?;
        checkpoint.validate_source(&manifest)?;
        let mut state = self.load_state_snapshots(&checkpoint.states).await?;
        checkpoint.validate_state(&mut state)?;
        Ok(ControlMvpRetainedReader {
            scope: self.scope.clone(),
            token: self
                .token(checkpoint.manifest_id, checkpoint.logical_sequence)
                .with_manifest_witness(checkpoint.manifest_checksum_sha256),
            source: ControlMvpRetainedSource::Materialized(state),
        })
    }
}

#[async_trait]
impl ArcoStateAdmin for ControlMvpStateStore {
    fn capabilities(&self) -> StateStoreCapabilities {
        if self.authority_format == 8 {
            StateStoreCapabilities::synthetic_bounded(Self::IMPLEMENTATION)
        } else {
            StateStoreCapabilities::control_mvp(Self::IMPLEMENTATION)
        }
    }

    async fn current_state_token(&self) -> Result<StateToken> {
        if self.authority_format == 8 {
            return self.pin_bounded_base().await?.token(self).ok_or_else(|| {
                CatalogError::NotFound {
                    entity: "bounded HEAD".into(),
                    name: self.paths.current_pointer(),
                }
            });
        }
        let pointer = self.load_pointer().await?;
        self.load_manifest_for_pointer(&pointer).await?;
        Ok(self
            .token(pointer.manifest_id, pointer.logical_sequence)
            .with_manifest_witness(pointer.manifest_checksum_sha256))
    }

    async fn checkpoint(&self, opts: CheckpointOptions) -> Result<CheckpointToken> {
        self.require_physical_lifecycle("checkpoint publication")
            .await?;
        if let Some(scope) = opts.scope()
            && scope != &self.scope
        {
            return Err(validation_failed(
                "checkpoint scope does not match control MVP store",
            ));
        }
        if opts.is_externally_retention_coordinated() {
            return self.publish_checkpoint_under_retention(&opts).await;
        }
        let mut guard =
            DistributedLock::new(Arc::new(self.retention.clone()), RETENTION_GC_LOCK_PATH)
                .acquire_with_operation(
                    RETENTION_GC_LOCK_TTL,
                    RETENTION_GC_LOCK_MAX_RETRIES,
                    Some(format!("control-v1-checkpoint:{}", self.scope.domain())),
                )
                .await
                .map_err(CatalogError::from)?;
        let operation_id = format!(
            "control-v1-checkpoint-{}",
            cost::nonce().to_string().to_ascii_lowercase()
        );
        let lifecycle = self.retention.clone();
        let mut epoch = match RetentionMutationEpoch::claim(
            lifecycle,
            &mut guard,
            RetentionMutationKind::CatalogCheckpointPublish,
            operation_id,
        )
        .await
        {
            Ok(epoch) => epoch,
            Err(error) => {
                let _ = guard.release().await;
                return Err(error);
            }
        };
        let publication = async {
            let (checkpoint, rendered) = self.prepare_checkpoint(&opts).await?;
            // Incomplete segments do not publish protection. A failed staging
            // write can leave only orphan objects, so it need not hold the epoch.
            self.write_rendered_state_snapshots(&rendered).await?;
            let bytes = encode_envelope_limited(
                "control-mvp-checkpoint",
                &checkpoint,
                MAX_CONTROL_JSON_BYTES,
                "checkpoint",
            )?;
            let witness = sha256_hex(&bytes);
            epoch
                .run_external_mutation(self.write_checkpoint(&checkpoint, bytes))
                .await?;
            Ok(self
                .checkpoint_token(checkpoint.checkpoint_id)
                .with_checkpoint_witness(witness))
        }
        .await;
        // A transport error may return before a remote immutable PUT completes.
        // Only successful publication (including exact readback reconciliation)
        // permits settlement. Otherwise the durable epoch remains in flight.
        let settlement = epoch.settle().await;
        let release = guard.release().await.map_err(CatalogError::from);
        match (publication, settlement, release) {
            (Ok(token), Ok(()), Ok(())) => Ok(token),
            (Err(error), _, _) | (Ok(_), Err(error), _) | (Ok(_), Ok(()), Err(error)) => Err(error),
        }
    }
}

#[async_trait]
impl PersistedAuthorityAdapter for ControlMvpStateStore {
    fn workspace_capture_config(&self) -> Option<super::WorkspaceCaptureConfig> {
        Some(self.capture_config())
    }

    async fn prepare_retained_source(
        &self,
        context: &mut super::RetainedSourceCaptureContext<'_>,
        retention_deadline: DateTime<Utc>,
    ) -> Result<Option<super::PreparedRetainedSource>> {
        if self.authority_format != 8 {
            if context.scope() != &self.scope {
                return Err(validation_failed(
                    "bounded checkpoint capture context does not match the configured authority",
                ));
            }
            return self
                .prepare_bounded_checkpoint_source(context, retention_deadline)
                .await
                .map(Some);
        }
        if context.scope() != &self.scope || retention_deadline <= cost::now() {
            return Err(validation_failed(
                "bounded retained source capture context does not match the configured authority",
            ));
        }
        retained::prepare(self, context, retention_deadline)
            .await
            .map(Some)
    }

    async fn verify_retained_source(
        &self,
        context: &mut super::RetainedSourceCaptureContext<'_>,
        reference: &PersistedAuthorityReference,
    ) -> Result<Option<super::VerifiedRetainedSource>> {
        if self.authority_format != 8
            || context.scope() != &self.scope
            || reference.scope() != &self.scope
            || reference.retention_deadline() <= cost::now()
        {
            return Err(validation_failed(
                "bounded retained verification scope, format or lifetime differs",
            ));
        }
        retained::verify(self, context, reference).await
    }

    async fn preflight_persisted_reference_bounded(
        &self,
        reference: &PersistedAuthorityReference,
        now: DateTime<Utc>,
        io: &mut crate::workspace_io_budget::WorkspaceCaptureIo<'_>,
    ) -> Result<()> {
        self.preflight_bounded_persisted_reference(reference, now, io)
            .await
    }

    async fn persist_state_reference(
        &self,
        token: &StateToken,
        retention_deadline: DateTime<Utc>,
    ) -> Result<PersistedAuthorityReference> {
        if retention_deadline <= cost::now() {
            return Err(validation_failed(
                "persisted authority retention deadline must be in the future",
            ));
        }
        if token.scope() != &self.scope {
            return Err(validation_failed(
                "StateToken scope does not match control MVP store",
            ));
        }
        if self.authority_format == 8 {
            return self
                .persist_bounded_state_reference(token, retention_deadline)
                .await;
        }
        self.validate_state_token_protection(token, cost::now())
            .await?;
        let manifest_path = self.paths.manifest_object(token.authority_manifest_id());
        let bytes = self
            .get_json(&manifest_path, MAX_CONTROL_JSON_BYTES)
            .await?;
        validate_raw_checksum_for(
            self.scope.domain(),
            &bytes,
            Some(token.manifest_witness()?),
            "persisted state token witness",
        )?;
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, token.authority_manifest_id())?;
        if manifest.logical_sequence != token.logical_sequence() {
            return Err(invariant_violation(
                "StateToken logical sequence does not match manifest",
            ));
        }
        PersistedAuthorityReference::new(
            IMPLEMENTATION,
            self.scope.clone(),
            PersistedAuthorityKind::StateToken,
            token.authority_manifest_id(),
            token.logical_sequence(),
            manifest_path,
            prefixed_sha256(&bytes),
            None,
            None,
            retention_deadline,
        )
    }

    async fn persist_checkpoint_reference(
        &self,
        token: &CheckpointToken,
        retention_deadline: DateTime<Utc>,
    ) -> Result<PersistedAuthorityReference> {
        self.reject_bounded_v1("persist_checkpoint_reference")?;
        if retention_deadline <= cost::now() {
            return Err(validation_failed(
                "persisted authority retention deadline must be in the future",
            ));
        }
        if token.scope() != &self.scope {
            return Err(validation_failed(
                "CheckpointToken scope does not match control MVP store",
            ));
        }
        let checkpoint_path = self.paths.checkpoint_object(token.checkpoint_id());
        let checkpoint_bytes = self
            .get_json(&checkpoint_path, MAX_CONTROL_JSON_BYTES)
            .await?;
        validate_raw_checksum_for(
            self.scope.domain(),
            &checkpoint_bytes,
            Some(token.checkpoint_witness()?),
            "persisted checkpoint token witness",
        )?;
        let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
            &checkpoint_bytes,
            "control-mvp-checkpoint",
            MAX_CONTROL_JSON_BYTES,
            "control MVP checkpoint",
        )?;
        checkpoint.validate(&self.scope, token.checkpoint_id())?;
        self.validate_checkpoint_protection(&checkpoint, cost::now())
            .await?;

        let manifest_path = self.paths.manifest_object(&checkpoint.manifest_id);
        let manifest_bytes = self
            .get_json(&manifest_path, MAX_CONTROL_JSON_BYTES)
            .await?;
        validate_raw_checksum_for(
            self.scope.domain(),
            &manifest_bytes,
            Some(&checkpoint.manifest_checksum_sha256),
            "control MVP checkpoint manifest checksum",
        )?;
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &manifest_bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, &checkpoint.manifest_id)?;
        checkpoint.validate_source(&manifest)?;
        let mut state = self.load_state_snapshots(&checkpoint.states).await?;
        checkpoint.validate_state(&mut state)?;

        PersistedAuthorityReference::new(
            IMPLEMENTATION,
            self.scope.clone(),
            PersistedAuthorityKind::Checkpoint,
            checkpoint.manifest_id,
            checkpoint.logical_sequence,
            manifest_path,
            prefixed_sha256(&manifest_bytes),
            Some(checkpoint_path),
            Some(prefixed_sha256(&checkpoint_bytes)),
            retention_deadline,
        )
    }

    async fn resolve_persisted_reference_at(
        &self,
        reference: &PersistedAuthorityReference,
        now: DateTime<Utc>,
    ) -> Result<Box<dyn ArcoStateReader>> {
        Ok(Box::new(
            self.resolve_persisted_retained_reader_at(reference, now)
                .await?,
        ))
    }
}

impl ControlMvpStateStore {
    /// Resolves a persisted reference to the concrete retained reader so the
    /// restore source scan can carry expiry hints; the trait wrapper above
    /// boxes it for public callers.
    #[allow(clippy::too_many_lines)] // Keep the persisted-reference validation boundary together.
    async fn resolve_persisted_retained_reader_at(
        &self,
        reference: &PersistedAuthorityReference,
        now: DateTime<Utc>,
    ) -> Result<ControlMvpRetainedReader> {
        reference.validate()?;
        if reference.implementation() != IMPLEMENTATION {
            return Err(validation_failed(
                "persisted authority implementation does not match control MVP",
            ));
        }
        if reference.scope() != &self.scope {
            return Err(validation_failed(
                "persisted authority scope does not match control MVP store",
            ));
        }
        if reference.retention_deadline() <= now {
            return Err(validation_failed(
                "persisted authority reference is expired",
            ));
        }

        let manifest_path = self.paths.manifest_object(reference.manifest_id());
        if reference.manifest_path() != manifest_path {
            return Err(validation_failed(
                "persisted authority manifest path is not canonical for this store",
            ));
        }
        if self.authority_format == 8 {
            return self.resolve_bounded_persisted_reference(reference).await;
        }
        let manifest_bytes = self
            .get_json(&manifest_path, MAX_CONTROL_JSON_BYTES)
            .await?;
        if prefixed_sha256(&manifest_bytes) != reference.manifest_sha256() {
            return Err(invariant_violation(
                "persisted authority manifest checksum mismatch",
            ));
        }
        let manifest: ControlMvpManifest = decode_envelope_limited(
            &manifest_bytes,
            "control-mvp-manifest",
            MAX_CONTROL_JSON_BYTES,
            "control MVP manifest",
        )?;
        manifest.validate(&self.scope, reference.manifest_id())?;
        if manifest.logical_sequence != reference.logical_sequence() {
            return Err(invariant_violation(
                "persisted authority sequence does not match manifest",
            ));
        }

        match reference.reference_kind() {
            PersistedAuthorityKind::StateToken => {
                let token = self
                    .token(
                        reference.manifest_id().to_string(),
                        reference.logical_sequence(),
                    )
                    .with_manifest_witness(sha256_hex(&manifest_bytes));
                self.retained_reader_at(token).await
            }
            PersistedAuthorityKind::Checkpoint => {
                let checkpoint_path = reference
                    .checkpoint_path()
                    .ok_or_else(|| validation_failed("checkpoint path is missing"))?;
                let prefix = format!("{}/checkpoints/", self.paths.base_prefix());
                let checkpoint_id = checkpoint_path
                    .strip_prefix(&prefix)
                    .and_then(|path| path.strip_suffix(".json"))
                    .filter(|id| !id.is_empty() && !id.contains('/'))
                    .ok_or_else(|| {
                        validation_failed(
                            "persisted checkpoint path is not canonical for this store",
                        )
                    })?;
                if self.paths.checkpoint_object(checkpoint_id) != checkpoint_path {
                    return Err(validation_failed(
                        "persisted checkpoint path is not canonical for this store",
                    ));
                }
                let checkpoint_bytes = self
                    .get_json(checkpoint_path, MAX_CONTROL_JSON_BYTES)
                    .await?;
                if prefixed_sha256(&checkpoint_bytes) != reference.checkpoint_sha256().unwrap_or("")
                {
                    return Err(invariant_violation(
                        "persisted checkpoint checksum mismatch",
                    ));
                }
                let checkpoint: ControlMvpCheckpoint = decode_envelope_limited(
                    &checkpoint_bytes,
                    "control-mvp-checkpoint",
                    MAX_CONTROL_JSON_BYTES,
                    "control MVP checkpoint",
                )?;
                checkpoint.validate(&self.scope, checkpoint_id)?;
                checkpoint.validate_source(&manifest)?;
                self.validate_checkpoint_protection(&checkpoint, now)
                    .await?;
                if checkpoint.manifest_checksum_sha256 != sha256_hex(&manifest_bytes) {
                    return Err(invariant_violation(
                        "persisted checkpoint does not match authority manifest",
                    ));
                }
                self.retained_checkpoint_reader(
                    self.checkpoint_token(checkpoint_id.to_string())
                        .with_checkpoint_witness(sha256_hex(&checkpoint_bytes)),
                )
                .await
            }
        }
    }
}

#[async_trait]
impl StateRestoreParticipant for ControlMvpRestoreParticipant {
    fn implementation(&self) -> &'static str {
        IMPLEMENTATION
    }

    fn scope(&self) -> &StateScope {
        &self.store.scope
    }

    fn restore_binding_identity(&self) -> StateStoreBindingIdentity {
        self.store.binding_identity.clone()
    }

    async fn plan_restore(
        &self,
        source: &PersistedAuthorityReference,
        identity: &RestoreAttemptIdentity,
        now: DateTime<Utc>,
    ) -> Result<PersistedRestoreParticipantPlan> {
        self.store.require_legacy_lifecycle("plan_restore").await?;
        Ok(PersistedRestoreParticipantPlan::ControlMvp(
            self.store
                .build_restore_plan(source, identity, &self.key_policy, now)
                .await?,
        ))
    }

    async fn plan_restore_bounded(
        &self,
        source: &PersistedAuthorityReference,
        identity: &RestoreAttemptIdentity,
        context: &mut crate::state_store::RestorePlanningContext<'_>,
    ) -> Result<PersistedRestoreParticipantPlan> {
        self.reject_bounded_key_policy()?;
        Ok(PersistedRestoreParticipantPlan::ControlMvpV7(Box::new(
            bounded::restore::plan(&self.store, source, identity, context).await?,
        )))
    }

    fn supports_bounded_restore_advance(&self) -> bool {
        self.store.authority_format == 8 && self.key_policy.excludes_nothing()
    }

    #[allow(
        clippy::large_futures,
        reason = "native bounded driver retains accounted fixed products on stack"
    )]
    async fn advance_restore(
        &self,
        plan: &PersistedRestoreParticipantPlan,
        context: &mut crate::state_store::RestoreAdvanceContext<'_>,
    ) -> Result<crate::state_store::RestoreParticipantAdvance> {
        if context.is_bounded() {
            self.reject_bounded_key_policy()?;
            if self.store.authority_format != 8 {
                return Err(CatalogError::UnsupportedOperation {
                    message: "bounded advance requires synthetic authority 8".into(),
                });
            }
            return bounded::restore::advance(&self.store, plan, context).await;
        }
        self.apply_restore(plan, context.observed_now())
            .await
            .map(crate::state_store::RestoreParticipantAdvance::Terminal)
    }

    async fn inspect_restore_bounded(
        &self,
        plan: &PersistedRestoreParticipantPlan,
        context: &mut crate::state_store::RestoreBoundedInspectionContext<'_>,
    ) -> Result<RestoreParticipantInspection> {
        bounded::restore::inspect(&self.store, plan, context).await
    }

    async fn inspect_restore(
        &self,
        plan: &PersistedRestoreParticipantPlan,
    ) -> Result<RestoreParticipantInspection> {
        let PersistedRestoreParticipantPlan::ControlMvp(plan) = plan else {
            return Err(CatalogError::UnsupportedOperation {
                message: "Plan7 requires bounded restore inspection".into(),
            });
        };
        self.store
            .require_legacy_lifecycle("inspect_restore")
            .await?;
        if plan.is_legacy_version() {
            plan.validate_legacy_for_supersession(&self.store)?;
            return Ok(RestoreParticipantInspection::Superseded);
        }
        self.store
            .validate_restore_authority_format(plan.source())?;
        plan.validate(&self.store)?;
        let stable = self.store.load_stable_restore_base(&plan.source).await?;
        let planned_tx_ref = plan.transaction_reference()?;
        let in_lineage = self
            .store
            .tx_in_lineage(&stable.candidate_parent, planned_tx_ref)
            .await?;
        if in_lineage {
            return self.inspect_visible_restore(plan).await;
        }

        let version_matches = stable.current_base_kind == plan.current_base_kind
            && stable.current.pointer_version.as_deref() == plan.base_pointer_version.as_deref()
            && stable.writer_epoch == plan.observed_writer_epoch;
        let bytes_match =
            prefixed_sha256(&stable.pointer_bytes) == plan.observed_base_pointer_sha256;
        let manifest_matches =
            stable.candidate_parent.manifest_id.as_deref() == Some(plan.base_manifest_id.as_str());
        // A plan rendered under another key policy cannot reproduce this
        // participant's bytes; it is stale configuration, so the driver
        // replans it rather than failing it as an invariant violation.
        let policy_matches =
            plan.restore_key_policy_sha256() == Some(self.key_policy.sha256().as_str());
        if version_matches && bytes_match && manifest_matches && policy_matches {
            let source_values = self
                .store
                .restore_source_values(&plan.source, &self.key_policy, cost::now())
                .await?;
            let rendered = self.store.render_restore_candidate(
                &plan.source,
                &source_values,
                &plan.identity,
                &stable,
                plan.required_checkpoint_interval()?,
                plan.required_committed_at_ms()?,
            )?;
            if plan.base_logical_sequence != stable.candidate_parent.state.logical_sequence
                || rendered.transaction_id != plan.transaction_id
                || prefixed_sha256(&rendered.transaction_bytes) != plan.transaction_sha256
                || rendered.candidate_manifest_id != plan.candidate_manifest_id
                || prefixed_sha256(&rendered.manifest_bytes) != plan.candidate_manifest_sha256
                || prefixed_sha256(&rendered.pointer_bytes) != plan.candidate_pointer_sha256
                || rendered.outbox_record_id != plan.restore_outbox_record_id
                || rendered.result_sequence != plan.result_logical_sequence
            {
                return Err(invariant_violation(
                    "Control MVP Ready restore plan cannot reproduce deterministic candidate bytes",
                ));
            }
            Ok(RestoreParticipantInspection::Ready)
        } else {
            Ok(RestoreParticipantInspection::Superseded)
        }
    }

    async fn apply_restore(
        &self,
        persisted: &PersistedRestoreParticipantPlan,
        now: DateTime<Utc>,
    ) -> Result<RestoreParticipantInspection> {
        let PersistedRestoreParticipantPlan::ControlMvp(plan) = persisted else {
            return Err(CatalogError::UnsupportedOperation {
                message: "Plan7 requires bounded restore advance".into(),
            });
        };
        self.store.require_legacy_lifecycle("apply_restore").await?;
        if plan.is_legacy_version() {
            plan.validate_legacy_for_supersession(&self.store)?;
            return Ok(RestoreParticipantInspection::Superseded);
        }
        self.store
            .validate_restore_authority_format(plan.source())?;
        plan.validate(&self.store)?;
        match self.inspect_restore(persisted).await? {
            RestoreParticipantInspection::Ready => {}
            other => return Ok(other),
        }

        let source_values = self
            .store
            .restore_source_values(&plan.source, &self.key_policy, now)
            .await?;
        let stable = self.store.load_stable_restore_base(&plan.source).await?;
        if stable.current_base_kind != plan.current_base_kind
            || stable.current.pointer_version.as_deref() != plan.base_pointer_version.as_deref()
            || prefixed_sha256(&stable.pointer_bytes) != plan.observed_base_pointer_sha256
        {
            return self.inspect_restore(persisted).await;
        }
        let rendered = self.store.render_restore_candidate(
            &plan.source,
            &source_values,
            &plan.identity,
            &stable,
            plan.required_checkpoint_interval()?,
            plan.required_committed_at_ms()?,
        )?;
        if rendered.transaction_id != plan.transaction_id
            || prefixed_sha256(&rendered.transaction_bytes) != plan.transaction_sha256
            || rendered.candidate_manifest_id != plan.candidate_manifest_id
            || prefixed_sha256(&rendered.manifest_bytes) != plan.candidate_manifest_sha256
            || prefixed_sha256(&rendered.pointer_bytes) != plan.candidate_pointer_sha256
            || rendered.result_sequence != plan.result_logical_sequence
        {
            return Err(invariant_violation(
                "Control MVP restore plan cannot reproduce deterministic candidate bytes",
            ));
        }

        self.write_restore_immutable_artifacts(plan, &rendered)
            .await?;
        let pointer_precondition = match plan.current_base_kind {
            ControlMvpRestoreCurrentBaseKind::Empty => AuthorityWritePrecondition::DoesNotExist,
            ControlMvpRestoreCurrentBaseKind::Pointer => {
                AuthorityWritePrecondition::MatchesVersion(
                    plan.base_pointer_version
                        .clone()
                        .ok_or_else(|| validation_failed("restore base pointer version missing"))?,
                )
            }
        };
        let pointer_write = self
            .store
            .storage
            .put(
                &self.store.paths.current_pointer(),
                rendered.pointer_bytes,
                pointer_precondition,
            )
            .await;
        let inspection = self.inspect_restore(persisted).await;
        match (pointer_write, inspection) {
            (_, Ok(RestoreParticipantInspection::Visible { token, evidence })) => {
                Ok(RestoreParticipantInspection::Visible { token, evidence })
            }
            (_, Ok(RestoreParticipantInspection::Superseded)) => {
                Ok(RestoreParticipantInspection::Superseded)
            }
            (Ok(_), Ok(RestoreParticipantInspection::Ready)) => Err(invariant_violation(
                "Control MVP pointer CAS reported success but restore is not visible",
            )),
            (Err(error), Ok(RestoreParticipantInspection::Ready)) => Err(error.into()),
            (Err(write_error), Err(inspection_error)) => Err(ambiguous_authority_outcome_for(
                self.store.scope.domain(),
                format!(
                    "control MVP restore pointer write could not be reconciled after storage failure: {write_error}; reconciliation inspection failed: {inspection_error}"
                ),
            )),
            (_, Err(error)) => Err(error),
        }
    }
}

#[async_trait]
impl ArcoStateStore for ControlMvpStateStore {
    fn workspace_capture_config(&self) -> Option<super::WorkspaceCaptureConfig> {
        Some(self.capture_config())
    }

    fn restore_binding_identity(&self) -> Option<StateStoreBindingIdentity> {
        Some(self.binding_identity.clone())
    }

    async fn begin_txn(&self, opts: TxnOptions) -> Result<Box<dyn ArcoStateTxn>> {
        Ok(Box::new(self.begin_control_txn(opts).await?))
    }
}

#[derive(Debug, Clone)]
struct ControlMvpBase {
    history_anchor: HistoryAnchor,
    manifest_checksum_sha256: Option<String>,
    reclamation_generation: u64,
    pointer_version: Option<String>,
    manifest_id: Option<String>,
    writer_epoch: u64,
    layout_generation: u64,
    /// The parent manifest's stamp (0 at genesis): a child is stamped no
    /// earlier than this.
    committed_at_ms: i64,
    /// The parent manifest's age anchor, inherited or replaced by the render rule.
    age_anchor: Option<AgeAnchorV1>,
    state: ReplayState,
    base_states: Vec<ControlMvpStateRef>,
    tx_refs: Vec<ControlMvpTxRef>,
}

impl ControlMvpBase {
    /// The parent as the age-anchor render rule sees it; `None` at genesis.
    fn anchor_parent(&self) -> Option<AnchorParent<'_>> {
        Some(AnchorParent {
            manifest_id: self.manifest_id.as_deref()?,
            manifest_sha256: self.manifest_checksum_sha256.as_deref()?,
            sequence: self.state.logical_sequence,
            committed_at_ms: self.committed_at_ms,
            age_anchor: &self.age_anchor,
        })
    }

    /// Monotone stamp for a child rendered at `clock_ms`: never before the parent.
    fn child_stamp(&self, clock_ms: i64) -> i64 {
        clock_ms.max(self.committed_at_ms)
    }
}

struct AncestorTransition {
    sequence: u64,
    layout: u64,
    checksum: String,
    predecessor_digest: String,
    parent_history_root: String,
    committed_at_ms: i64,
    equivalence: Option<RewriteEquivalence>,
    retention_horizon: Option<RetentionHorizonV1>,
    age_anchor: Option<AgeAnchorV1>,
}

struct StableRestoreBase {
    current: ControlMvpBase,
    candidate_parent: ControlMvpBase,
    current_base_kind: ControlMvpRestoreCurrentBaseKind,
    writer_epoch: u64,
    pointer_bytes: Bytes,
}

struct RenderedControlMvpRestore {
    transaction_ref: ControlMvpTxRef,
    transaction_id: String,
    transaction_bytes: Bytes,
    l0_segment_bytes: Bytes,
    l0_index_bytes: Bytes,
    l1_segments: Vec<RenderedControlMvpStateSegment>,
    candidate_manifest_id: String,
    manifest_bytes: Bytes,
    pointer_bytes: Bytes,
    outbox_record_id: String,
    result_sequence: u64,
}

struct BlockScanBudget {
    blocks: usize,
    segments: usize,
    bytes: usize,
}

type BinaryKeyBounds = Option<(Vec<u8>, Vec<u8>)>;

struct BlockScanCursor {
    range: Option<KeyRange>,
    expected_bounds: BTreeMap<String, BinaryKeyBounds>,
    references: std::collections::VecDeque<ControlMvpSegmentRef>,
    current: Option<(ControlMvpSegmentRef, ControlMvpSegmentIndex, usize, bool)>,
    rows: std::collections::VecDeque<ControlMvpSegmentRow>,
}

impl BlockScanCursor {
    fn new(references: std::collections::VecDeque<ControlMvpSegmentRef>) -> Self {
        Self {
            range: None,
            expected_bounds: BTreeMap::new(),
            references,
            current: None,
            rows: std::collections::VecDeque::new(),
        }
    }
    fn may_have_more(&self) -> bool {
        !self.rows.is_empty()
            || !self.references.is_empty()
            || self
                .current
                .as_ref()
                .is_some_and(|(_, index, next, _)| *next < index.blocks.len())
    }
    async fn fill(
        &mut self,
        store: &ControlMvpStateStore,
        prefix: &[u8],
        start: Option<&[u8]>,
        budget: &mut BlockScanBudget,
    ) -> Result<bool> {
        while self.rows.is_empty() {
            if self.current.is_none() {
                let Some(reference) = self.references.pop_front() else {
                    return Ok(true);
                };
                let (_, index) = store.load_segment_index(&reference).await?;
                if let Some(bounds) = self.expected_bounds.get(&reference.segment_id)
                    && &index_key_bounds(&index)? != bounds
                {
                    return Err(invariant_violation(
                        "scan directory bounds differ from manifest",
                    ));
                }
                self.current = Some((reference, index, 0, false));
            }
            let (reference, index, next, charged) = self
                .current
                .as_mut()
                .ok_or_else(|| invariant_violation("scan cursor lost directory"))?;
            let Some(block) = index.blocks.get(*next) else {
                self.current = None;
                continue;
            };
            let bounds = block_key_bounds(block)?;
            if self.range.as_ref().is_some_and(|range| {
                bounds.as_ref().is_none_or(|(min, max)| {
                    max.as_slice() < range.start() || min.as_slice() >= range.end()
                })
            }) || block.record_kind != Some(SEGMENT_RECORD_KV)
                || !key_bounds_overlap_prefix(bounds.as_ref(), prefix)
                || bounds
                    .as_ref()
                    .is_some_and(|(_, max)| start.is_some_and(|start| max.as_slice() <= start))
            {
                *next += 1;
                continue;
            }
            if budget.blocks == 0
                || (!*charged && budget.segments == 0)
                || block.length > budget.bytes as u64
            {
                return Ok(false);
            }
            budget.blocks -= 1;
            budget.bytes -= usize::try_from(block.length)
                .map_err(|_| invariant_violation("block length exceeds address space"))?;
            if !*charged {
                budget.segments -= 1;
                *charged = true;
            }
            self.rows = store
                .load_block(reference, block)
                .await?
                .into_iter()
                .filter(|row| {
                    self.range
                        .as_ref()
                        .is_none_or(|range| key_in_range(&row.key, range))
                        && row.key.starts_with(prefix)
                        && start.is_none_or(|start| row.key.as_slice() > start)
                })
                .collect();
            *next += 1;
        }
        Ok(true)
    }
}

fn block_key_bounds(block: &ControlMvpBlock) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    match (&block.min_key_hex, &block.max_key_hex) {
        (Some(min), Some(max)) => Ok(Some((
            hex::decode(min).map_err(|_| invariant_violation("invalid block minimum"))?,
            hex::decode(max).map_err(|_| invariant_violation("invalid block maximum"))?,
        ))),
        (None, None) => Ok(None),
        _ => Err(invariant_violation("incomplete block bounds")),
    }
}

fn stored_row_value(row: ControlMvpSegmentRow) -> StoredValue {
    StoredValue {
        bytes: Bytes::from(row.value.unwrap_or_default()),
        generation: row.generation,
        tombstone: row.tombstone,
        expires_at_ms: row.expires_at_ms,
    }
}

/// A live row read from a restore source, with the hint the restore render
/// must reproduce.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RestoreSourceValue {
    bytes: Bytes,
    expires_at_ms: Option<i64>,
}

/// The restore source rows, already filtered by the key policy the render
/// applies to the base, so a render can never mix two policies.
struct RestoreSourceScan {
    rows: BTreeMap<Vec<u8>, RestoreSourceValue>,
    policy: RestoreKeyPolicy,
}

/// Write counts of one rendered restore, named when its L0 cannot hold them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RestoreWriteCounts {
    puts: usize,
    deletes: usize,
    excluded_key_deletes: usize,
}

impl RestoreWriteCounts {
    fn of(writes: &BTreeMap<Vec<u8>, StagedWrite>, policy: &RestoreKeyPolicy) -> Self {
        let mut counts = Self {
            puts: 0,
            deletes: 0,
            excluded_key_deletes: 0,
        };
        for (key, write) in writes {
            let count = match write {
                StagedWrite::Put { .. } => &mut counts.puts,
                StagedWrite::Delete if policy.excludes(key) => &mut counts.excluded_key_deletes,
                StagedWrite::Delete => &mut counts.deletes,
            };
            *count = count.saturating_add(1);
        }
        counts
    }

    /// Names the restore and its write counts in an L0 capacity error, which
    /// is always `Validation` at L0, keeping the segment's own detail. Any
    /// other error passes through unchanged.
    fn l0_capacity_error(
        self,
        identity: &RestoreAttemptIdentity,
        error: CatalogError,
    ) -> CatalogError {
        match error {
            CatalogError::Validation { message } => CatalogError::Validation {
                message: format!(
                    "Control MVP restore {} attempt {} of domain {} does not fit one L0 segment \
                     (puts: {}, deletes: {}, excluded-key deletes: {}, plus one restore notice): \
                     {message}",
                    identity.restore_id(),
                    identity.attempt(),
                    identity.domain(),
                    self.puts,
                    self.deletes,
                    self.excluded_key_deletes,
                ),
            },
            other => other,
        }
    }
}

impl RestoreSourceValue {
    fn matches(&self, current: &StoredValue) -> bool {
        self.bytes == current.bytes && self.expires_at_ms == current.expires_at_ms
    }

    fn staged(&self) -> StagedWrite {
        StagedWrite::Put {
            value: self.bytes.clone(),
            expires_at_ms: self.expires_at_ms,
        }
    }
}

struct RenderedControlMvpStateSegment {
    reference: ControlMvpStateRef,
    bytes: Bytes,
    index_bytes: Bytes,
}

/// Wire payload of a restore notice. Decoding denies unknown fields;
/// encoding is unchanged (the field set and order are the wire contract).
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlMvpRestoreNotice {
    restore_id: String,
    participant_attempt: u64,
    domain: String,
    source_logical_sequence: u64,
    result_logical_sequence: u64,
}

/// The commit manifest found at a restore notice's result sequence.
struct RestoreNoticeCommit {
    manifest_id: String,
    manifest_digest: String,
    committed_at_ms: i64,
    tx_ref: Option<ControlMvpTxRef>,
}

/// Checks a `restore:` record's own content (checks 1 to 4 of
/// `resolve_restore_notice_source`); every failure is a validation error.
fn decode_restore_notice_record(
    record: &ControlMvpProjectionOutboxRecord,
    domain: &str,
) -> Result<ControlMvpRestoreNoticeView> {
    let id = record.record_id();
    let notice: ControlMvpRestoreNotice =
        serde_json::from_slice(record.payload()).map_err(|error| {
            restore_notice_validation(id, format!("payload does not decode: {error}"))
        })?;
    if encode_json_vec(&notice, "restore notice")? != record.payload().as_ref() {
        return Err(restore_notice_validation(id, "payload is not canonical"));
    }
    if id
        != restore_notice_record_id(
            &notice.restore_id,
            notice.participant_attempt,
            &notice.domain,
        )
    {
        return Err(restore_notice_validation(
            id,
            "record id does not match its payload",
        ));
    }
    RestoreAttemptIdentity::new(
        notice.restore_id.as_str(),
        notice.participant_attempt,
        notice.domain.as_str(),
    )
    .map_err(|error| restore_notice_validation(id, format!("invalid restore identity: {error}")))?;
    if notice.domain != domain {
        return Err(restore_notice_validation(id, "it names another domain"));
    }
    if record.origin_sequence() != Some(notice.result_logical_sequence) {
        return Err(restore_notice_validation(
            id,
            "it was not committed at its result sequence",
        ));
    }
    Ok(ControlMvpRestoreNoticeView {
        restore_id: notice.restore_id,
        participant_attempt: notice.participant_attempt,
        domain: notice.domain,
        source_logical_sequence: notice.source_logical_sequence,
        result_logical_sequence: notice.result_logical_sequence,
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ReplayState {
    history_root: String,
    logical_sequence: u64,
    kv: BTreeMap<Vec<u8>, StoredValue>,
    outbox: Vec<ControlMvpProjectionOutboxRecord>,
}

impl ReplayState {
    fn append_snapshot(&mut self, shard: ControlMvpStateObject) -> Result<()> {
        #[cfg(feature = "test-utils")]
        cost::record(8, shard.entries.len() + shard.outbox.len());
        if shard.logical_sequence != self.logical_sequence
            || shard
                .kv_start_ordinal
                .is_some_and(|start| start != self.kv.len() as u64)
            || shard
                .outbox_start_ordinal
                .is_some_and(|start| start != self.outbox.len() as u64)
        {
            return Err(invariant_violation(
                "discontinuous L1 shard sequence or ordinals",
            ));
        }
        for entry in shard.entries {
            let value = StoredValue {
                tombstone: entry.value.is_none(),
                bytes: Bytes::from(entry.value.unwrap_or_default()),
                generation: entry.generation,
                expires_at_ms: entry.expires_at_ms,
            };
            if self.kv.insert(entry.key, value).is_some() {
                return Err(invariant_violation("duplicate L1 key"));
            }
        }
        let mut ids = self
            .outbox
            .iter()
            .map(|record| record.record_id.clone())
            .collect::<BTreeSet<_>>();
        for entry in shard.outbox {
            if !ids.insert(entry.record_id.clone()) {
                return Err(invariant_violation("duplicate L1 outbox incarnation"));
            }
            self.outbox.push(entry.to_record());
        }
        Ok(())
    }
    fn empty(scope: &StateScope) -> Result<Self> {
        Ok(Self {
            history_root: integrity::genesis(scope)?.root,
            ..Self::default()
        })
    }
    fn apply_tx(&mut self, tx: &ControlMvpTxObject) -> Result<()> {
        #[cfg(feature = "test-utils")]
        cost::record(8, tx.writes.len() + tx.outbox.len() + tx.outbox_trim.len());
        tx.history.validate(&tx.scope, tx.sequence)?;
        if tx.history.preceding_root != self.history_root
            || integrity::mutation_digest(tx)? != tx.history.mutation_sha256
        {
            return Err(invariant_violation(
                "replayed mutation differs from logical history",
            ));
        }
        let expected =
            next_logical_sequence(self.logical_sequence, "replaying a control MVP transaction")?;
        if tx.sequence != expected {
            return Err(invariant_violation(format!(
                "control MVP replay expected sequence {expected}, got {}",
                tx.sequence
            )));
        }

        for write in &tx.writes {
            if write.generation != tx.sequence {
                return Err(invariant_violation(
                    "control MVP write generation does not match transaction sequence",
                ));
            }
            if !expiry_hint_is_valid(write.expires_at_ms, write.value.is_some()) {
                return Err(invariant_violation(
                    "control MVP write carries an invalid expiry hint",
                ));
            }
            self.kv.insert(
                write.key.clone(),
                StoredValue {
                    bytes: Bytes::from(write.value.clone().unwrap_or_default()),
                    generation: write.generation,
                    tombstone: write.value.is_none(),
                    expires_at_ms: write.expires_at_ms,
                },
            );
        }
        for trimmed in &tx.outbox_trim {
            let record_id = trimmed.record_id();
            let retained = self
                .outbox
                .iter()
                .enumerate()
                .find(|(_, record)| record.record_id == record_id)
                .map(|(position, record)| (position, record.origin_sequence, record.event_id()));
            let Some((position, retained_sequence, retained_event)) = retained else {
                return Err(invariant_violation(format!(
                    "control MVP outbox trim names record {record_id} that is not present in replayed state"
                )));
            };
            // Identified trims are conditional on the exact event
            // incarnation, so a forged or stale trim cannot delete a record id
            // that was re-staged after the observation it was built from.
            let expected = trimmed.origin_sequence();
            if retained_sequence != Some(expected) {
                return Err(invariant_violation(format!(
                    "control MVP outbox trim names event {} but record {record_id} is retained as \
                     event {}",
                    control_mvp_outbox_event_id(expected, record_id),
                    retained_event.unwrap_or_else(|| "<uncommitted>".to_string()),
                )));
            }
            self.outbox.remove(position);
        }
        for entry in &tx.outbox {
            // Mirror of the stage-time uniqueness validation: honestly
            // produced histories can never contain a duplicate id, so a
            // duplicate observed at replay is a corrupt or forged artifact.
            if self
                .outbox
                .iter()
                .any(|record| record.record_id == entry.record_id)
            {
                return Err(invariant_violation(format!(
                    "control MVP outbox stages record {} that is already present in replayed state",
                    entry.record_id
                )));
            }
            self.outbox.push(entry.to_record_with_sequence(tx.sequence));
        }
        self.logical_sequence = tx.sequence;
        self.history_root.clone_from(&tx.history.resulting_root);
        Ok(())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Vec<KvPair> {
        self.kv
            .iter()
            .filter(|(key, value)| key.starts_with(prefix) && !value.tombstone)
            .map(|(key, value)| {
                KvPair::new(
                    key.clone(),
                    VersionedValue::new(value.bytes.clone(), Some(value.generation)),
                )
            })
            .collect()
    }

    fn point_witness(&self, key: &[u8]) -> PointWitness {
        self.kv.get(key).map_or(PointWitness::Absent, |value| {
            if value.tombstone {
                PointWitness::Tombstone(value.generation)
            } else {
                PointWitness::Present(value.generation)
            }
        })
    }

    fn validate_precondition(&self, precondition: &Precondition) -> Result<()> {
        match precondition {
            Precondition::Absent { key, witness } => {
                if self.point_witness(key) == *witness
                    && !matches!(witness, PointWitness::Present(_))
                {
                    Ok(())
                } else {
                    Err(precondition_failed(
                        "absent key witness changed before control MVP commit",
                    ))
                }
            }
            Precondition::Generation { key, expected } => {
                if self.point_witness(key) == PointWitness::Present(*expected) {
                    Ok(())
                } else {
                    Err(precondition_failed(
                        "point generation witness changed before control MVP commit",
                    ))
                }
            }
            Precondition::RangeEmpty { range, witness } => {
                if self.range_witness(range) == *witness && !self.range_has_entries(range) {
                    Ok(())
                } else {
                    Err(precondition_failed(
                        "empty range witness changed before control MVP commit",
                    ))
                }
            }
            Precondition::RangeUnchanged { range, witness } => {
                if self.range_witness(range) == *witness {
                    Ok(())
                } else {
                    Err(precondition_failed(
                        "unchanged range witness changed before control MVP commit",
                    ))
                }
            }
            Precondition::Predicate { inputs, witness } => {
                if self.predicate_witness(inputs.point_keys(), inputs.ranges()) == *witness {
                    Ok(())
                } else {
                    Err(precondition_failed(
                        "predicate input witness changed before control MVP commit",
                    ))
                }
            }
        }
    }

    fn range_has_entries(&self, range: &KeyRange) -> bool {
        // Tombstoned keys are not entries; `range_witness` still covers them.
        self.kv
            .iter()
            .any(|(key, value)| !value.tombstone && key_in_range(key, range))
    }

    fn range_witness(&self, range: &KeyRange) -> u64 {
        let mut hasher = Sha256::new();
        hash_bytes(&mut hasher, range.start());
        hash_bytes(&mut hasher, range.end());
        for (key, value) in self
            .kv
            .iter()
            .filter(|(key, _value)| key_in_range(key, range))
        {
            hash_bytes(&mut hasher, key);
            hash_u64(&mut hasher, value.generation);
            hash_tag(&mut hasher, u8::from(value.tombstone));
        }
        digest_u64(hasher)
    }

    fn predicate_witness(&self, keys: &[Vec<u8>], ranges: &[KeyRange]) -> u64 {
        let mut hasher = Sha256::new();

        let mut sorted_keys = keys.iter().collect::<Vec<_>>();
        sorted_keys.sort();
        for key in sorted_keys {
            hash_bytes(&mut hasher, key);
            match self.point_witness(key) {
                PointWitness::Absent => hash_tag(&mut hasher, 0),
                PointWitness::Present(generation) => {
                    hash_tag(&mut hasher, 1);
                    hash_u64(&mut hasher, generation);
                }
                PointWitness::Tombstone(generation) => {
                    hash_tag(&mut hasher, 2);
                    hash_u64(&mut hasher, generation);
                }
            }
        }

        let mut sorted_ranges = ranges.iter().collect::<Vec<_>>();
        sorted_ranges.sort_by(|left, right| {
            left.start()
                .cmp(right.start())
                .then_with(|| left.end().cmp(right.end()))
        });
        for range in sorted_ranges {
            hash_bytes(&mut hasher, range.start());
            hash_bytes(&mut hasher, range.end());
            hash_u64(&mut hasher, self.range_witness(range));
        }

        digest_u64(hasher)
    }

    fn checksum(&self) -> Result<String> {
        #[cfg(feature = "test-utils")]
        cost::record(9, 1);
        replay_checksum::checksum(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredValue {
    bytes: Bytes,
    generation: u64,
    tombstone: bool,
    /// Purge-eligibility hint (segment format 2). Reads, witnesses and range
    /// preconditions ignore it; only the full-state checksum and the
    /// mutation digest bind it.
    expires_at_ms: Option<i64>,
}

#[derive(Debug)]
enum StagedWrite {
    Put {
        value: Bytes,
        /// Purge-eligibility hint carried onto the committed row. Never a
        /// read filter.
        expires_at_ms: Option<i64>,
    },
    Delete,
}

/// Shape of one staged KV write, as reported by
/// `ControlMvpTxn::staged_kv_writes` for adapter tests.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StagedKvWrite {
    /// A put, with its purge-eligibility hint when one was staged.
    Put {
        /// The expiry hint, `None` for a plain put.
        expires_at_ms: Option<i64>,
    },
    /// A delete (tombstone).
    Delete,
}

#[derive(Debug)]
enum Precondition {
    Absent {
        key: Vec<u8>,
        witness: PointWitness,
    },
    Generation {
        key: Vec<u8>,
        expected: u64,
    },
    RangeEmpty {
        range: KeyRange,
        witness: u64,
    },
    RangeUnchanged {
        range: KeyRange,
        witness: u64,
    },
    Predicate {
        inputs: PredicateInputSet,
        witness: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PointWitness {
    Absent,
    Present(u64),
    Tombstone(u64),
}

#[derive(Debug, Serialize, Deserialize)]
struct ChecksumEnvelope<T> {
    format_version: u32,
    artifact_type: String,
    checksum_sha256: String,
    payload: T,
}

#[derive(Debug, Serialize, Deserialize)]
struct ControlMvpPointer {
    reclamation_generation: u64,
    format_version: u32,
    implementation: String,
    scope: StateScope,
    manifest_id: String,
    logical_sequence: u64,
    manifest_checksum_sha256: String,
    writer_epoch: u64,
    /// Identity of the writer-epoch claim that published this head, if any.
    ///
    /// Two writers pinning the same base and claiming the same epoch would
    /// otherwise render byte-identical heads, so a claimer whose PUT response
    /// was lost could read back a concurrent claim and adopt it. The id binds
    /// readback reconciliation to exactly one claimer's write. Commits and
    /// maintenance publications clear it; reclamation fences preserve it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claim_id: Option<String>,
}

impl ControlMvpPointer {
    fn validate(&self, scope: &StateScope) -> Result<()> {
        self.validate_versioned(scope, CONTROL_MVP_FORMAT_VERSION)
    }

    fn validate_versioned(&self, scope: &StateScope, format: u32) -> Result<()> {
        if self.format_version != format {
            return Err(invariant_violation(
                "control MVP pointer format version mismatch",
            ));
        }
        if self.implementation != IMPLEMENTATION {
            return Err(invariant_violation(
                "control MVP pointer implementation mismatch",
            ));
        }
        if &self.scope != scope {
            return Err(validation_failed("control MVP pointer scope mismatch"));
        }
        if self.writer_epoch == u64::MAX {
            return Err(terminal_published_writer_epoch());
        }
        if !integrity::valid_immutable_id(&self.manifest_id)
            || !valid_raw_digest(&self.manifest_checksum_sha256)
        {
            return Err(invariant_violation("invalid pointer manifest reference"));
        }
        if self
            .claim_id
            .as_deref()
            .is_some_and(|id| !integrity::valid_immutable_id(id))
        {
            return Err(invariant_violation("invalid pointer writer claim id"));
        }
        Ok(())
    }
}

/// The head of a principal authority, decoded from one storage response.
pub(super) struct PrincipalHead(ControlMvpPointer);

impl PrincipalHead {
    /// Whether both heads select the same manifest bytes.
    pub(super) fn selects_same_manifest(&self, other: &Self) -> bool {
        self.0.manifest_id == other.0.manifest_id
            && self.0.manifest_checksum_sha256 == other.0.manifest_checksum_sha256
            && self.0.logical_sequence == other.0.logical_sequence
    }

    /// Whether any counter that only grows is lower than in `seen`.
    pub(super) fn went_back_from(&self, seen: &Self) -> bool {
        self.0.logical_sequence < seen.0.logical_sequence
            || self.0.writer_epoch < seen.0.writer_epoch
            || self.0.reclamation_generation < seen.0.reclamation_generation
    }

    /// Names the selected manifest as a state token of `store`.
    pub(super) fn token(&self, store: &ControlMvpStateStore) -> StateToken {
        store
            .token(self.0.manifest_id.clone(), self.0.logical_sequence)
            .with_manifest_witness(self.0.manifest_checksum_sha256.clone())
    }
}

/// Reference to an immutable state-snapshot object, bound by raw-byte checksum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ControlMvpStateRef {
    segment_size_bytes: u64,
    index_size_bytes: u64,
    state_id: String,
    logical_sequence: u64,
    checksum_sha256: String,
    index_checksum_sha256: String,
    min_key_hex: Option<String>,
    max_key_hex: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ControlMvpSegmentLevel {
    L0,
    L1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ControlMvpSegmentRef {
    segment_size_bytes: u64,
    index_size_bytes: u64,
    segment_id: String,
    level: ControlMvpSegmentLevel,
    logical_sequence: u64,
    checksum_sha256: String,
    index_checksum_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ControlMvpSegmentIndex {
    blocks: Vec<ControlMvpBlock>,
    bloom_mode: BloomMode,
    bloom_hash_version: u32,
    bloom_probes: u32,
    distinct_kv_keys: u64,
    format_version: u32,
    implementation: String,
    scope: StateScope,
    segment_id: String,
    level: ControlMvpSegmentLevel,
    logical_sequence: u64,
    row_count: u64,
    segment_size_bytes: u64,
    min_key_hex: Option<String>,
    max_key_hex: Option<String>,
    min_key_utf8: Option<String>,
    max_key_utf8: Option<String>,
    record_batch_offsets: Vec<u64>,
    bloom_bits_hex: String,
    segment_checksum_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ControlMvpBlock {
    offset: u64,
    length: u64,
    record_kind: Option<u8>,
    min_key_hex: Option<String>,
    max_key_hex: Option<String>,
    row_count: u64,
    min_ordinal: Option<u64>,
    max_ordinal: Option<u64>,
    checksum_sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum BloomMode {
    Empty,
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ControlMvpSegmentRow {
    record_kind: u8,
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    generation: u64,
    tombstone: bool,
    logical_sequence: u64,
    logical_ordinal: u64,
    origin_sequence: Option<u64>,
    /// Segment format 2: positive only on live KV rows, null otherwise.
    expires_at_ms: Option<i64>,
}

/// Immutable materialized replay state anchored to one manifest.
#[derive(Debug)]
struct ControlMvpStateObject {
    format_version: u32,
    implementation: String,
    scope: StateScope,
    state_id: String,
    logical_sequence: u64,
    entries: Vec<ReplayStateDigestEntry>,
    kv_start_ordinal: Option<u64>,
    outbox_start_ordinal: Option<u64>,
    outbox: Vec<ControlMvpOutboxStateEntry>,
}

impl ControlMvpStateObject {
    fn from_replay(state: &ReplayState, state_id: String, scope: &StateScope) -> Self {
        Self {
            format_version: CONTROL_MVP_FORMAT_VERSION,
            implementation: IMPLEMENTATION.to_string(),
            scope: scope.clone(),
            state_id,
            logical_sequence: state.logical_sequence,
            kv_start_ordinal: (!state.kv.is_empty()).then_some(0),
            entries: state
                .kv
                .iter()
                .map(|(key, value)| ReplayStateDigestEntry {
                    key: key.clone(),
                    generation: value.generation,
                    value: (!value.tombstone).then(|| value.bytes.to_vec()),
                    expires_at_ms: value.expires_at_ms,
                })
                .collect(),
            outbox_start_ordinal: (!state.outbox.is_empty()).then_some(0),
            outbox: state
                .outbox
                .iter()
                .map(ControlMvpOutboxStateEntry::from_record)
                .collect(),
        }
    }

    fn validate(&self, scope: &StateScope, reference: &ControlMvpStateRef) -> Result<()> {
        if self.format_version != CONTROL_MVP_FORMAT_VERSION {
            return Err(invariant_violation(
                "control MVP state snapshot format version mismatch",
            ));
        }
        if self.implementation != IMPLEMENTATION {
            return Err(invariant_violation(
                "control MVP state snapshot implementation mismatch",
            ));
        }
        if &self.scope != scope {
            return Err(validation_failed(
                "control MVP state snapshot scope mismatch",
            ));
        }
        if self.state_id != reference.state_id {
            return Err(invariant_violation(
                "control MVP state snapshot id does not match reference",
            ));
        }
        if self.logical_sequence != reference.logical_sequence {
            return Err(invariant_violation(
                "control MVP state snapshot sequence does not match reference",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlMvpManifest {
    history_anchor: HistoryAnchor,
    history_root: String,
    physical_root: String,
    equivalence: Option<RewriteEquivalence>,
    parent_manifest_sha256: Option<String>,
    reclamation_generation: u64,
    format_version: u32,
    implementation: String,
    scope: StateScope,
    manifest_id: String,
    logical_sequence: u64,
    base_manifest_id: Option<String>,
    writer_epoch: u64,
    layout_generation: u64,
    /// Wall-clock milliseconds since the Unix epoch when this manifest was
    /// rendered. Informational for ordering (logical order is the sequence);
    /// retention reads it as the sequence-to-time mapping. Always positive.
    committed_at_ms: i64,
    base_states: Vec<ControlMvpStateRef>,
    anchor_states: Vec<ControlMvpStateRef>,
    tx_refs: Vec<ControlMvpTxRef>,
    state_checksum_sha256: String,
    maintenance_intent: Option<LayoutMaintenanceIntentV1>,
    /// Present exactly on manifests published by a `RetentionHorizon`
    /// maintenance transition: the certified purged set this manifest's
    /// state omits relative to its parent. Absent on mutations,
    /// consolidations and restores.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_horizon: Option<RetentionHorizonV1>,
    /// Age-anchor chain link: the last manifest of the previous hour bucket,
    /// recorded when this manifest's stamp crossed into a new bucket and
    /// otherwise inherited from the parent. Genesis has none. Not part of any
    /// canonical digest; the manifest envelope authenticates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    age_anchor: Option<AgeAnchorV1>,
}

impl ControlMvpManifest {
    fn validate(&self, scope: &StateScope, expected_manifest_id: &str) -> Result<()> {
        if !integrity::valid_immutable_id(&self.manifest_id)
            || self
                .base_manifest_id
                .as_deref()
                .is_some_and(|id| !integrity::valid_immutable_id(id))
            || !valid_raw_digest(&self.state_checksum_sha256)
        {
            return Err(invariant_violation(
                "invalid manifest identity or state digest",
            ));
        }
        if self.format_version != CONTROL_MVP_FORMAT_VERSION {
            return Err(invariant_violation(
                "control MVP manifest format version mismatch",
            ));
        }
        if self.committed_at_ms <= 0 {
            return Err(invariant_violation(
                "control MVP manifest committed_at stamp is not positive",
            ));
        }
        if self.implementation != IMPLEMENTATION {
            return Err(invariant_violation(
                "control MVP manifest implementation mismatch",
            ));
        }
        if &self.scope != scope {
            return Err(validation_failed("control MVP manifest scope mismatch"));
        }
        if self.manifest_id != expected_manifest_id {
            return Err(invariant_violation(
                "control MVP manifest id does not match requested path",
            ));
        }
        if self.base_manifest_id.is_some() != self.parent_manifest_sha256.is_some()
            || self
                .parent_manifest_sha256
                .as_ref()
                .is_some_and(|digest| !valid_raw_digest(digest))
            || self.base_manifest_id.as_deref() == Some(self.manifest_id.as_str())
        {
            return Err(invariant_violation("invalid manifest parent witness"));
        }
        if self.base_manifest_id.is_none()
            && (self.logical_sequence != 1
                || !self.base_states.is_empty()
                || self.tx_refs.len() != 1
                || self.tx_refs.first().is_none_or(|tx| tx.sequence != 1))
        {
            return Err(invariant_violation(
                "non-genesis manifest has no authenticated parent or logical sequence overflow",
            ));
        }
        let base_sequence = self.validate_base_states()?;
        self.validate_replay_suffix(base_sequence)?;
        self.validate_anchor_states()?;
        self.validate_maintenance_intent(scope)?;
        self.validate_integrity()?;
        Ok(())
    }

    fn validate_base_states(&self) -> Result<Option<u64>> {
        let sequence = integrity::validate_state_refs(&self.base_states)?;
        integrity::validate_state_refs(&self.anchor_states)?;
        let mut ids = BTreeSet::new();
        if self
            .owning_states()
            .any(|reference| !ids.insert(&reference.state_id))
        {
            return Err(invariant_violation("duplicate owning state identity"));
        }
        Ok(sequence)
    }

    fn owning_states(&self) -> impl Iterator<Item = &ControlMvpStateRef> {
        self.base_states.iter().chain(&self.anchor_states)
    }

    fn validate_replay_suffix(&self, base_sequence: Option<u64>) -> Result<()> {
        let mut ids = BTreeSet::new();
        if self.tx_refs.iter().any(|reference| {
            !integrity::valid_immutable_id(&reference.tx_id) || !ids.insert(&reference.tx_id)
        }) {
            return Err(invariant_violation(
                "duplicate or noncanonical transaction identity",
            ));
        }
        if self.tx_refs.windows(2).any(|pair| match pair {
            [first, second] => first.sequence.checked_add(1) != Some(second.sequence),
            _ => true,
        }) || self
            .tx_refs
            .iter()
            .any(|tx| !valid_raw_digest(&tx.checksum_sha256))
        {
            return Err(invariant_violation("invalid manifest transaction suffix"));
        }
        if self.tx_refs.is_empty() {
            if base_sequence != Some(self.logical_sequence) {
                return Err(invariant_violation(
                    "control MVP suffix-free manifest must select an equivalent L1 state",
                ));
            }
        } else {
            let expected_first = match base_sequence {
                Some(sequence) => {
                    next_logical_sequence(sequence, "validating a control MVP manifest suffix")?
                }
                None => 1,
            };
            if self.tx_refs.first().map_or(0, |tx_ref| tx_ref.sequence) != expected_first {
                return Err(invariant_violation(
                    "control MVP manifest suffix does not start at its replay anchor",
                ));
            }
            if self.tx_refs.last().map_or(0, |tx_ref| tx_ref.sequence) != self.logical_sequence {
                return Err(invariant_violation(
                    "control MVP manifest sequence does not match selected tx refs",
                ));
            }
        }
        Ok(())
    }

    fn validate_anchor_states(&self) -> Result<()> {
        for (ordinal, anchor) in self.anchor_states.iter().enumerate() {
            if anchor.logical_sequence != self.logical_sequence
                || anchor.state_id != state_segment_id_for_manifest(&self.manifest_id, ordinal)
            {
                return Err(invariant_violation(
                    "control MVP manifest anchor segment does not match manifest identity",
                ));
            }
        }
        Ok(())
    }

    fn validate_maintenance_intent(&self, scope: &StateScope) -> Result<()> {
        match &self.maintenance_intent {
            Some(intent)
                if self.tx_refs.len() >= L0_MAINTENANCE_INTENT_THRESHOLD
                    && intent.source_scope() == scope
                    && intent.source_logical_sequence() == self.logical_sequence
                    && intent.source_authority_manifest_id() == self.manifest_id
                    && self
                        .layout_generation
                        .checked_add(1)
                        .is_some_and(|next| next == intent.layout_generation()) => {}
            Some(_) => {
                return Err(invariant_violation(
                    "control MVP layout-maintenance intent does not match its source manifest",
                ));
            }
            None if self.tx_refs.len() >= L0_MAINTENANCE_INTENT_THRESHOLD => {
                return Err(invariant_violation(
                    "control MVP manifest above the L0 maintenance threshold has no intent",
                ));
            }
            None => {}
        }
        Ok(())
    }

    /// Returns the replay anchor and transaction suffix a successor manifest
    /// must extend: a fresh suffix on this manifest's own snapshot when one
    /// was anchored, otherwise this manifest's anchor and suffix.
    fn successor_anchor(&self) -> (Vec<ControlMvpStateRef>, Vec<ControlMvpTxRef>) {
        if self.anchor_states.is_empty() {
            (self.base_states.clone(), self.tx_refs.clone())
        } else {
            (self.anchor_states.clone(), Vec::new())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ControlMvpTxRef {
    size_bytes: u64,
    history: HistoryLink,
    tx_id: String,
    sequence: u64,
    checksum_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlMvpTxObject {
    history: HistoryLink,
    reclamation_generation: u64,
    implementation: String,
    scope: StateScope,
    tx_id: String,
    base_manifest_id: Option<String>,
    sequence: u64,
    writer_epoch: u64,
    /// Wall-clock milliseconds since the Unix epoch when this transaction was
    /// rendered for commit. Informational; the sequence orders history.
    committed_at_ms: i64,
    request_id: Option<String>,
    l0_segment: ControlMvpSegmentRef,
    /// Hydrated only from the checksummed Arrow L0 segment. Transaction JSON
    /// contains metadata and immutable segment references, never state data.
    #[serde(skip)]
    writes: Vec<ControlMvpWriteEntry>,
    #[serde(skip)]
    outbox: Vec<ControlMvpOutboxEntry>,
    /// Outbox events removed from replayed state by this transaction.
    /// Consumers trim only events they have durably acknowledged; the store
    /// enforces that every trimmed event incarnation exists at apply time and
    /// fails closed otherwise.
    #[serde(skip)]
    outbox_trim: Vec<ControlMvpOutboxTrimEntry>,
}

/// Exact event incarnation removed by an identified L0 transaction row.
#[derive(Debug, Clone)]
struct ControlMvpOutboxTrimEntry {
    record_id: String,
    origin_sequence: u64,
}

impl ControlMvpOutboxTrimEntry {
    fn record_id(&self) -> &str {
        &self.record_id
    }

    const fn origin_sequence(&self) -> u64 {
        self.origin_sequence
    }
}

impl ControlMvpTxObject {
    fn validate(&self, scope: &StateScope, tx_ref: &ControlMvpTxRef) -> Result<()> {
        self.history.validate(&self.scope, self.sequence)?;
        if self.history != tx_ref.history {
            return Err(invariant_violation(
                "transaction history differs from owning reference",
            ));
        }
        if self.implementation != IMPLEMENTATION {
            return Err(invariant_violation(
                "control MVP transaction implementation mismatch",
            ));
        }
        if self.committed_at_ms <= 0 {
            return Err(invariant_violation(
                "control MVP transaction committed_at stamp is not positive",
            ));
        }
        if &self.scope != scope {
            return Err(validation_failed("control MVP transaction scope mismatch"));
        }
        if self.tx_id != tx_ref.tx_id || self.sequence != tx_ref.sequence {
            return Err(invariant_violation(
                "control MVP transaction ref does not match transaction payload",
            ));
        }
        if self.l0_segment.segment_id != self.tx_id
            || self.l0_segment.level != ControlMvpSegmentLevel::L0
            || self.l0_segment.logical_sequence != self.sequence
            || !valid_raw_digest(&self.l0_segment.checksum_sha256)
            || !valid_raw_digest(&self.l0_segment.index_checksum_sha256)
            || self.l0_segment.segment_size_bytes == 0
            || self.l0_segment.segment_size_bytes > MAX_SEGMENT_BYTES as u64
            || self.l0_segment.index_size_bytes == 0
            || self.l0_segment.index_size_bytes > MAX_SEGMENT_INDEX_BYTES as u64
        {
            return Err(invariant_violation(
                "control MVP transaction L0 segment reference is invalid",
            ));
        }
        Ok(())
    }

    fn hydrate_from_segment_rows(&mut self, rows: Vec<ControlMvpSegmentRow>) -> Result<()> {
        let mut writes = Vec::new();
        let mut outbox = Vec::new();
        let mut outbox_trim = Vec::new();
        for row in rows {
            if row.logical_sequence != self.sequence {
                return Err(invariant_violation(
                    "control MVP L0 row sequence does not match transaction sequence",
                ));
            }
            match row.record_kind {
                SEGMENT_RECORD_KV => {
                    if row.origin_sequence.is_some() || row.generation != self.sequence {
                        return Err(invariant_violation(
                            "control MVP L0 key/value row metadata is invalid",
                        ));
                    }
                    writes.push((
                        row.logical_ordinal,
                        ControlMvpWriteEntry {
                            key: row.key,
                            generation: row.generation,
                            value: row.value,
                            expires_at_ms: row.expires_at_ms,
                        },
                    ));
                }
                SEGMENT_RECORD_OUTBOX => {
                    if row.tombstone
                        || row.generation != 0
                        || row.origin_sequence != Some(self.sequence)
                        || row.expires_at_ms.is_some()
                    {
                        return Err(invariant_violation(
                            "control MVP L0 outbox row metadata is invalid",
                        ));
                    }
                    let record_id = String::from_utf8(row.key).map_err(|error| {
                        segment_serialization_error("decode L0 outbox record id", error)
                    })?;
                    let payload = row.value.ok_or_else(|| {
                        invariant_violation("control MVP L0 outbox row has no payload")
                    })?;
                    outbox.push((
                        row.logical_ordinal,
                        ControlMvpOutboxEntry { record_id, payload },
                    ));
                }
                SEGMENT_RECORD_OUTBOX_TRIM => {
                    if !row.tombstone
                        || row.generation != 0
                        || row.value.is_some()
                        || row.origin_sequence.is_none()
                        || row.expires_at_ms.is_some()
                    {
                        return Err(invariant_violation(
                            "control MVP L0 outbox-trim row metadata is invalid",
                        ));
                    }
                    let record_id = String::from_utf8(row.key).map_err(|error| {
                        segment_serialization_error("decode L0 outbox trim record id", error)
                    })?;
                    let entry = ControlMvpOutboxTrimEntry {
                        record_id,
                        origin_sequence: row.origin_sequence.ok_or_else(|| {
                            invariant_violation(
                                "control MVP L0 outbox-trim row is missing origin sequence",
                            )
                        })?,
                    };
                    outbox_trim.push((row.logical_ordinal, entry));
                }
                _ => {
                    return Err(invariant_violation(
                        "control MVP L0 segment contains an unknown row kind",
                    ));
                }
            }
        }
        sort_and_validate_segment_ordinals(&mut writes, "key/value")?;
        sort_and_validate_segment_ordinals(&mut outbox, "outbox")?;
        sort_and_validate_segment_ordinals(&mut outbox_trim, "outbox trim")?;

        validate_unique_hydrated_rows(&writes, &outbox, &outbox_trim)?;

        self.writes = writes.into_iter().map(|(_, entry)| entry).collect();
        self.outbox = outbox.into_iter().map(|(_, entry)| entry).collect();
        self.outbox_trim = outbox_trim.into_iter().map(|(_, entry)| entry).collect();
        Ok(())
    }
}

fn validate_unique_hydrated_rows(
    writes: &[(u64, ControlMvpWriteEntry)],
    outbox: &[(u64, ControlMvpOutboxEntry)],
    outbox_trim: &[(u64, ControlMvpOutboxTrimEntry)],
) -> Result<()> {
    let write_keys = writes
        .iter()
        .map(|(_, entry)| entry.key.as_slice())
        .collect::<BTreeSet<_>>();
    if write_keys.len() != writes.len() {
        return Err(invariant_violation(
            "control MVP L0 segment contains duplicate key/value rows",
        ));
    }
    let outbox_ids = outbox
        .iter()
        .map(|(_, entry)| entry.record_id.as_str())
        .collect::<BTreeSet<_>>();
    if outbox_ids.len() != outbox.len() {
        return Err(invariant_violation(
            "control MVP L0 segment contains duplicate outbox rows",
        ));
    }
    let trim_ids = outbox_trim
        .iter()
        .map(|(_, entry)| entry.record_id())
        .collect::<BTreeSet<_>>();
    if !trim_ids.is_disjoint(&outbox_ids) {
        return Err(invariant_violation(
            "outbox ID cannot be trimmed and added in one transaction",
        ));
    }
    if trim_ids.len() != outbox_trim.len() {
        return Err(invariant_violation(
            "control MVP L0 segment contains duplicate outbox-trim rows",
        ));
    }
    Ok(())
}

fn sort_and_validate_segment_ordinals<T>(
    entries: &mut [(u64, T)],
    record_kind: &str,
) -> Result<()> {
    entries.sort_by_key(|(ordinal, _)| *ordinal);
    for (expected, (actual, _)) in entries.iter().enumerate() {
        let expected = u64::try_from(expected)
            .map_err(|error| segment_serialization_error("convert L0 logical ordinal", error))?;
        if *actual != expected {
            return Err(invariant_violation(format!(
                "control MVP L0 {record_kind} logical ordinals are not contiguous"
            )));
        }
    }
    Ok(())
}

fn unwritten_l0_segment_ref(segment_id: &str, logical_sequence: u64) -> ControlMvpSegmentRef {
    ControlMvpSegmentRef {
        segment_size_bytes: 0,
        index_size_bytes: 0,
        segment_id: segment_id.to_string(),
        level: ControlMvpSegmentLevel::L0,
        logical_sequence,
        checksum_sha256: String::new(),
        index_checksum_sha256: String::new(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlMvpWriteEntry {
    key: Vec<u8>,
    generation: u64,
    value: Option<Vec<u8>>,
    /// Purge-eligibility hint; `None` for plain puts and every delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at_ms: Option<i64>,
}

impl ControlMvpWriteEntry {
    fn from_staged(key: Vec<u8>, generation: u64, write: StagedWrite) -> Self {
        match write {
            StagedWrite::Put {
                value,
                expires_at_ms,
            } => Self {
                key,
                generation,
                value: Some(value.to_vec()),
                expires_at_ms,
            },
            StagedWrite::Delete => Self {
                key,
                generation,
                value: None,
                expires_at_ms: None,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlMvpOutboxEntry {
    record_id: String,
    payload: Vec<u8>,
}

impl ControlMvpOutboxEntry {
    fn from_record(record: &ControlMvpProjectionOutboxRecord) -> Self {
        Self {
            record_id: record.record_id.clone(),
            payload: record.payload.to_vec(),
        }
    }

    fn to_record_with_sequence(&self, origin_sequence: u64) -> ControlMvpProjectionOutboxRecord {
        ControlMvpProjectionOutboxRecord {
            observed_root: None,
            record_id: self.record_id.clone(),
            payload: Bytes::from(self.payload.clone()),
            origin_sequence: Some(origin_sequence),
        }
    }
}

/// Sequenced outbox entry as persisted in state snapshots and hashed into
/// replay-state digests. Unlike the transaction wire entry, it carries the
/// provenance sequence stamped at replay time.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlMvpOutboxStateEntry {
    record_id: String,
    payload: Vec<u8>,
    origin_sequence: Option<u64>,
}

impl ControlMvpOutboxStateEntry {
    fn from_record(record: &ControlMvpProjectionOutboxRecord) -> Self {
        Self {
            record_id: record.record_id.clone(),
            payload: record.payload.to_vec(),
            origin_sequence: record.origin_sequence,
        }
    }

    fn to_record(&self) -> ControlMvpProjectionOutboxRecord {
        ControlMvpProjectionOutboxRecord {
            observed_root: None,
            record_id: self.record_id.clone(),
            payload: Bytes::from(self.payload.clone()),
            origin_sequence: self.origin_sequence,
        }
    }
}

const SEGMENT_RECORD_KV: u8 = 0;
const SEGMENT_RECORD_OUTBOX: u8 = 1;
const SEGMENT_RECORD_OUTBOX_TRIM: u8 = 2;

fn segment_rows_for_state(state: &ControlMvpStateObject) -> Vec<ControlMvpSegmentRow> {
    let mut rows = state
        .entries
        .iter()
        .enumerate()
        .map(|(ordinal, entry)| ControlMvpSegmentRow {
            record_kind: SEGMENT_RECORD_KV,
            key: entry.key.clone(),
            value: entry.value.clone(),
            generation: entry.generation,
            tombstone: entry.value.is_none(),
            logical_sequence: state.logical_sequence,
            logical_ordinal: u64::try_from(ordinal).unwrap_or(u64::MAX),
            origin_sequence: None,
            expires_at_ms: entry.expires_at_ms,
        })
        .chain(state.outbox.iter().enumerate().map(|(ordinal, entry)| {
            ControlMvpSegmentRow {
                record_kind: SEGMENT_RECORD_OUTBOX,
                key: entry.record_id.as_bytes().to_vec(),
                value: Some(entry.payload.clone()),
                generation: 0,
                tombstone: false,
                logical_sequence: state.logical_sequence,
                logical_ordinal: state
                    .outbox_start_ordinal
                    .unwrap_or(0)
                    .saturating_add(u64::try_from(ordinal).unwrap_or(u64::MAX)),
                origin_sequence: entry.origin_sequence,
                expires_at_ms: None,
            }
        }))
        .collect::<Vec<_>>();
    sort_segment_rows(&mut rows);
    rows
}

fn state_object_from_segment_rows(
    reference: &ControlMvpStateRef,
    rows: Vec<ControlMvpSegmentRow>,
    scope: &StateScope,
) -> Result<ControlMvpStateObject> {
    let mut entries = Vec::new();
    let mut kv_start_ordinal: Option<u64> = None;
    let mut outbox = Vec::new();
    for row in rows {
        if row.logical_sequence != reference.logical_sequence {
            return Err(invariant_violation(
                "control MVP L1 segment row sequence does not match its reference",
            ));
        }
        match row.record_kind {
            SEGMENT_RECORD_KV => {
                let start = *kv_start_ordinal.get_or_insert(row.logical_ordinal);
                if row.generation == 0
                    || row.generation > reference.logical_sequence
                    || row.origin_sequence.is_some()
                    || start.checked_add(entries.len() as u64) != Some(row.logical_ordinal)
                {
                    return Err(invariant_violation(
                        "control MVP L1 segment contains an invalid key generation",
                    ));
                }
                entries.push(ReplayStateDigestEntry {
                    key: row.key,
                    generation: row.generation,
                    value: row.value,
                    expires_at_ms: row.expires_at_ms,
                });
            }
            SEGMENT_RECORD_OUTBOX => {
                let origin_sequence = row.origin_sequence.ok_or_else(|| {
                    invariant_violation("control MVP L1 outbox row is missing origin sequence")
                })?;
                if row.generation != 0
                    || origin_sequence == 0
                    || origin_sequence > reference.logical_sequence
                {
                    return Err(invariant_violation(
                        "control MVP L1 outbox row origin metadata is invalid",
                    ));
                }
                let record_id = String::from_utf8(row.key).map_err(|error| {
                    segment_serialization_error("decode L1 outbox record id", error)
                })?;
                let payload = row.value.ok_or_else(|| {
                    invariant_violation("control MVP L1 outbox row has no payload")
                })?;
                outbox.push((
                    row.logical_ordinal,
                    ControlMvpOutboxStateEntry {
                        record_id,
                        payload,
                        origin_sequence: Some(origin_sequence),
                    },
                ));
            }
            SEGMENT_RECORD_OUTBOX_TRIM => {
                return Err(invariant_violation(
                    "control MVP consolidated L1 state contains an outbox trim row",
                ));
            }
            _ => {
                return Err(invariant_violation(
                    "control MVP consolidated L1 state contains an unknown row kind",
                ));
            }
        }
    }
    outbox.sort_by_key(|(ordinal, _)| *ordinal);
    let outbox_start_ordinal = outbox.first().map(|(ordinal, _)| *ordinal);
    for (expected, (actual, _)) in outbox.iter().enumerate() {
        let expected =
            outbox_start_ordinal
                .unwrap_or(0)
                .checked_add(u64::try_from(expected).map_err(|error| {
                    segment_serialization_error("convert L1 outbox ordinal", error)
                })?)
                .ok_or_else(|| invariant_violation("control MVP L1 outbox ordinal overflow"))?;
        if *actual != expected {
            return Err(invariant_violation(
                "control MVP L1 outbox logical ordinals are not contiguous",
            ));
        }
    }
    Ok(ControlMvpStateObject {
        format_version: CONTROL_MVP_FORMAT_VERSION,
        implementation: IMPLEMENTATION.to_string(),
        scope: scope.clone(),
        state_id: reference.state_id.clone(),
        logical_sequence: reference.logical_sequence,
        entries,
        kv_start_ordinal,
        outbox_start_ordinal,
        outbox: outbox.into_iter().map(|(_, entry)| entry).collect(),
    })
}

fn segment_rows_for_tx(tx: &ControlMvpTxObject) -> Vec<ControlMvpSegmentRow> {
    let mut rows = tx
        .writes
        .iter()
        .enumerate()
        .map(|(ordinal, write)| ControlMvpSegmentRow {
            record_kind: SEGMENT_RECORD_KV,
            key: write.key.clone(),
            value: write.value.clone(),
            generation: write.generation,
            tombstone: write.value.is_none(),
            logical_sequence: tx.sequence,
            logical_ordinal: u64::try_from(ordinal).unwrap_or(u64::MAX),
            origin_sequence: None,
            expires_at_ms: write.expires_at_ms,
        })
        .chain(
            tx.outbox
                .iter()
                .enumerate()
                .map(|(ordinal, entry)| ControlMvpSegmentRow {
                    record_kind: SEGMENT_RECORD_OUTBOX,
                    key: entry.record_id.as_bytes().to_vec(),
                    value: Some(entry.payload.clone()),
                    generation: 0,
                    tombstone: false,
                    logical_sequence: tx.sequence,
                    logical_ordinal: u64::try_from(ordinal).unwrap_or(u64::MAX),
                    origin_sequence: Some(tx.sequence),
                    expires_at_ms: None,
                }),
        )
        .chain(
            tx.outbox_trim
                .iter()
                .enumerate()
                .map(|(ordinal, entry)| ControlMvpSegmentRow {
                    record_kind: SEGMENT_RECORD_OUTBOX_TRIM,
                    key: entry.record_id().as_bytes().to_vec(),
                    value: None,
                    generation: 0,
                    tombstone: true,
                    logical_sequence: tx.sequence,
                    logical_ordinal: u64::try_from(ordinal).unwrap_or(u64::MAX),
                    origin_sequence: Some(entry.origin_sequence()),
                    expires_at_ms: None,
                }),
        )
        .collect::<Vec<_>>();
    sort_segment_rows(&mut rows);
    rows
}

fn sort_segment_rows(rows: &mut [ControlMvpSegmentRow]) {
    rows.sort_by(|left, right| {
        (left.record_kind, left.key.as_slice()).cmp(&(right.record_kind, right.key.as_slice()))
    });
}

const fn half_segment_limits(limits: SegmentLimits) -> SegmentLimits {
    SegmentLimits {
        block_target: limits.block_target,
        bytes: if limits.bytes < 2 {
            1
        } else {
            limits.bytes / 2
        },
        index_bytes: if limits.index_bytes < 2 {
            1
        } else {
            limits.index_bytes / 2
        },
        rows: if limits.rows < 2 { 1 } else { limits.rows / 2 },
    }
}

fn partition_state_rows(
    rows: &[ControlMvpSegmentRow],
    logical_sequence: u64,
    manifest_id: &str,
    scope: &StateScope,
    target_limits: SegmentLimits,
) -> Result<Vec<Vec<ControlMvpSegmentRow>>> {
    let initial = if rows.is_empty() {
        vec![Vec::new()]
    } else {
        rows.chunks(target_limits.rows)
            .map(<[ControlMvpSegmentRow]>::to_vec)
            .collect()
    };
    let probe_id = state_segment_id_for_manifest(manifest_id, 999_999);
    let mut shards = Vec::new();
    for rows in initial {
        partition_state_row_chunk(
            rows,
            logical_sequence,
            &probe_id,
            scope,
            target_limits,
            &mut shards,
        )?;
    }
    Ok(shards)
}

fn partition_state_row_chunk(
    mut rows: Vec<ControlMvpSegmentRow>,
    logical_sequence: u64,
    probe_id: &str,
    scope: &StateScope,
    target_limits: SegmentLimits,
    shards: &mut Vec<Vec<ControlMvpSegmentRow>>,
) -> Result<()> {
    match encode_segment(
        probe_id,
        ControlMvpSegmentLevel::L1,
        logical_sequence,
        scope,
        &rows,
        target_limits,
    ) {
        Ok(_) => {
            shards.push(rows);
            Ok(())
        }
        Err(CatalogError::MaintenanceBackpressure { .. }) if rows.len() > 1 => {
            let right = rows.split_off(rows.len() / 2);
            partition_state_row_chunk(
                rows,
                logical_sequence,
                probe_id,
                scope,
                target_limits,
                shards,
            )?;
            partition_state_row_chunk(
                right,
                logical_sequence,
                probe_id,
                scope,
                target_limits,
                shards,
            )
        }
        Err(error) => Err(error),
    }
}

// Writer offsets are derived solely from checked bounds in this loop.
#[allow(clippy::indexing_slicing, clippy::too_many_lines)]
fn encode_segment(
    segment_id: &str,
    level: ControlMvpSegmentLevel,
    logical_sequence: u64,
    scope: &StateScope,
    rows: &[ControlMvpSegmentRow],
    limits: SegmentLimits,
) -> Result<(Bytes, Bytes, ControlMvpSegmentRef)> {
    if rows.len() > limits.rows {
        return Err(segment_capacity_error(
            level,
            "control MVP segment exceeds the supported row limit",
        ));
    }
    let mut output = Vec::new();
    let mut blocks = Vec::new();
    let mut start = 0;
    loop {
        let mut end = start;
        let mut estimate = 2048_usize;
        while end < rows.len()
            && (end == start
                || (rows[end].record_kind == rows[start].record_kind
                    && estimate < limits.block_target.saturating_sub(2048)))
        {
            estimate = estimate
                .saturating_add(rows[end].key.len())
                .saturating_add(rows[end].value.as_ref().map_or(0, Vec::len))
                .saturating_add(64);
            end += 1;
        }
        let mut block_bytes = encode_arrow_block(&rows[start..end])?;
        while end - start > 1 && block_bytes.len() > MAX_BLOCK_BYTES {
            end = start + (end - start) / 2;
            block_bytes = encode_arrow_block(&rows[start..end])?;
        }
        if blocks.len() == MAX_SEGMENT_BLOCKS {
            return Err(segment_capacity_error(
                level,
                "control MVP segment block count exceeds capacity",
            ));
        }
        blocks.push(block_metadata(
            output.len() as u64,
            &block_bytes,
            &rows[start..end],
        ));
        if output
            .len()
            .checked_add(block_bytes.len())
            .is_none_or(|total| total > limits.bytes)
        {
            return Err(segment_capacity_error(
                level,
                "control MVP segment exceeds the supported byte limit",
            ));
        }
        output.extend_from_slice(&block_bytes);
        start = end;
        if start == rows.len() {
            break;
        }
    }
    if output.len() > limits.bytes {
        return Err(segment_capacity_error(
            level,
            "control MVP segment exceeds the supported byte limit",
        ));
    }
    let segment_bytes = Bytes::from(output);
    let segment_checksum_sha256 = sha256_hex(&segment_bytes);
    let mut index = build_segment_index(
        segment_id,
        level,
        logical_sequence,
        scope,
        rows,
        &segment_bytes,
        segment_checksum_sha256.clone(),
        blocks,
    )?;
    let mut index_bytes = encode_json(&index, "control MVP segment index")?;
    if (index_bytes.len() > limits.index_bytes || index.bloom_mode == BloomMode::Disabled)
        && level == ControlMvpSegmentLevel::L0
    {
        index.bloom_mode = BloomMode::Disabled;
        index.bloom_probes = 0;
        index.bloom_bits_hex.clear();
        index_bytes = encode_json(&index, "control MVP segment index")?;
    } else if index.bloom_mode == BloomMode::Disabled {
        return Err(segment_capacity_error(
            level,
            "control MVP L1 Bloom filter exceeds capacity",
        ));
    }
    if index_bytes.len() > limits.index_bytes {
        return Err(segment_capacity_error(
            level,
            "control MVP segment index exceeds the supported byte limit",
        ));
    }
    let reference = ControlMvpSegmentRef {
        segment_size_bytes: segment_bytes.len() as u64,
        index_size_bytes: index_bytes.len() as u64,
        segment_id: segment_id.to_string(),
        level,
        logical_sequence,
        checksum_sha256: segment_checksum_sha256,
        index_checksum_sha256: sha256_hex(&index_bytes),
    };
    Ok((segment_bytes, index_bytes, reference))
}

fn encode_arrow_block(rows: &[ControlMvpSegmentRow]) -> Result<Vec<u8>> {
    // Keep the IPC schema metadata-free. Arrow stores schema metadata in a
    // hash map, whose iteration order is not a stable serialization contract.
    // Authority identity is checksum-bound in the deterministic JSON index.
    let schema = Arc::new(control_mvp_segment_schema());

    let mut record_kinds = UInt8Builder::new();
    let mut keys = BinaryBuilder::new();
    let mut values = BinaryBuilder::new();
    let mut generations = UInt64Builder::new();
    let mut tombstones = BooleanBuilder::new();
    let mut logical_sequences = UInt64Builder::new();
    let mut logical_ordinals = UInt64Builder::new();
    let mut origin_sequences = UInt64Builder::new();
    let mut expiries = Int64Builder::new();
    for row in rows {
        record_kinds.append_value(row.record_kind);
        keys.append_value(&row.key);
        if let Some(value) = &row.value {
            values.append_value(value);
        } else {
            values.append_null();
        }
        generations.append_value(row.generation);
        tombstones.append_value(row.tombstone);
        logical_sequences.append_value(row.logical_sequence);
        logical_ordinals.append_value(row.logical_ordinal);
        if let Some(origin_sequence) = row.origin_sequence {
            origin_sequences.append_value(origin_sequence);
        } else {
            origin_sequences.append_null();
        }
        if let Some(expires_at_ms) = row.expires_at_ms {
            expiries.append_value(expires_at_ms);
        } else {
            expiries.append_null();
        }
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(record_kinds.finish()),
            Arc::new(keys.finish()),
            Arc::new(values.finish()),
            Arc::new(generations.finish()),
            Arc::new(tombstones.finish()),
            Arc::new(logical_sequences.finish()),
            Arc::new(logical_ordinals.finish()),
            Arc::new(origin_sequences.finish()),
            Arc::new(expiries.finish()),
        ],
    )
    .map_err(|error| segment_serialization_error("build Arrow record batch", error))?;
    let mut output = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut output, schema.as_ref())
            .map_err(|error| segment_serialization_error("create Arrow IPC writer", error))?;
        writer
            .write(&batch)
            .map_err(|error| segment_serialization_error("write Arrow IPC batch", error))?;
        writer
            .finish()
            .map_err(|error| segment_serialization_error("finish Arrow IPC segment", error))?;
    }
    Ok(output)
}

fn block_metadata(offset: u64, bytes: &[u8], rows: &[ControlMvpSegmentRow]) -> ControlMvpBlock {
    ControlMvpBlock {
        offset,
        length: bytes.len() as u64,
        record_kind: rows.first().map(|row| row.record_kind),
        min_key_hex: rows.first().map(|row| hex::encode(&row.key)),
        max_key_hex: rows.last().map(|row| hex::encode(&row.key)),
        row_count: rows.len() as u64,
        min_ordinal: rows.iter().map(|row| row.logical_ordinal).min(),
        max_ordinal: rows.iter().map(|row| row.logical_ordinal).max(),
        checksum_sha256: sha256_hex(bytes),
    }
}

/// Segment format 2: the eight format-1 columns plus the nullable per-row
/// expiry hint. Format-1 (eight-column) segments fail the exact-schema
/// preflight; the authority format 9 hard cut carries no migration.
fn control_mvp_segment_schema() -> Schema {
    Schema::new(vec![
        Field::new("record_kind", DataType::UInt8, false),
        Field::new("key", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("generation", DataType::UInt64, false),
        Field::new("tombstone", DataType::Boolean, false),
        Field::new("logical_sequence", DataType::UInt64, false),
        Field::new("logical_ordinal", DataType::UInt64, false),
        Field::new("origin_sequence", DataType::UInt64, true),
        Field::new("expires_at_ms", DataType::Int64, true),
    ])
}

#[allow(clippy::too_many_arguments)]
fn build_segment_index(
    segment_id: &str,
    level: ControlMvpSegmentLevel,
    logical_sequence: u64,
    scope: &StateScope,
    rows: &[ControlMvpSegmentRow],
    segment_bytes: &[u8],
    segment_checksum_sha256: String,
    blocks: Vec<ControlMvpBlock>,
) -> Result<ControlMvpSegmentIndex> {
    let keys = rows
        .iter()
        .filter(|row| row.record_kind == SEGMENT_RECORD_KV)
        .map(|row| row.key.as_slice())
        .collect::<Vec<_>>();
    let min_key = keys.first().copied();
    let max_key = keys.last().copied();
    let (bloom_mode, bloom_bits_hex) = sized_bloom(&keys);
    Ok(ControlMvpSegmentIndex {
        record_batch_offsets: blocks.iter().map(|block| block.offset).collect(),
        blocks,
        bloom_mode,
        bloom_hash_version: 1,
        bloom_probes: if bloom_mode == BloomMode::Enabled {
            7
        } else {
            0
        },
        distinct_kv_keys: keys.len() as u64,
        format_version: SEGMENT_FORMAT_VERSION,
        implementation: IMPLEMENTATION.to_string(),
        scope: scope.clone(),
        segment_id: segment_id.to_string(),
        level,
        logical_sequence,
        row_count: u64::try_from(rows.len())
            .map_err(|error| segment_serialization_error("convert segment row count", error))?,
        segment_size_bytes: u64::try_from(segment_bytes.len())
            .map_err(|error| segment_serialization_error("convert segment byte size", error))?,
        min_key_hex: min_key.map(hex::encode),
        max_key_hex: max_key.map(hex::encode),
        min_key_utf8: min_key.and_then(|key| std::str::from_utf8(key).ok().map(str::to_string)),
        max_key_utf8: max_key.and_then(|key| std::str::from_utf8(key).ok().map(str::to_string)),
        bloom_bits_hex,
        segment_checksum_sha256,
    })
}

#[derive(Debug)]
struct ArrowSegmentPreflight {
    record_batch_offsets: Vec<u64>,
    row_count: u64,
}

fn verified_arrow_footer(bytes: &[u8]) -> Result<(arrow::ipc::Footer<'_>, usize)> {
    if bytes.len() > MAX_SEGMENT_BYTES {
        return Err(invariant_violation(
            "control MVP Arrow segment exceeds the supported byte limit",
        ));
    }
    let trailer_start = bytes
        .len()
        .checked_sub(10)
        .ok_or_else(|| invariant_violation("control MVP Arrow segment trailer is missing"))?;
    let trailer_bytes = bytes
        .get(trailer_start..)
        .ok_or_else(|| invariant_violation("control MVP Arrow segment trailer is missing"))?;
    let trailer: [u8; 10] = trailer_bytes
        .try_into()
        .map_err(|error| segment_serialization_error("read Arrow IPC trailer", error))?;
    let footer_len = arrow::ipc::reader::read_footer_length(trailer)
        .map_err(|error| segment_serialization_error("read Arrow IPC footer length", error))?;
    let footer_start = trailer_start
        .checked_sub(footer_len)
        .ok_or_else(|| invariant_violation("control MVP Arrow segment footer is out of bounds"))?;
    let footer_bytes = bytes
        .get(footer_start..trailer_start)
        .ok_or_else(|| invariant_violation("control MVP Arrow segment footer is out of bounds"))?;
    let verifier_options = segment_verifier_options();
    let footer =
        arrow::ipc::root_as_footer_with_opts(&verifier_options, footer_bytes).map_err(|error| {
            invariant_violation(format!("control MVP Arrow footer is invalid: {error}"))
        })?;
    Ok((footer, footer_start))
}

#[allow(clippy::too_many_lines)]
fn preflight_arrow_segment(bytes: &[u8]) -> Result<ArrowSegmentPreflight> {
    let (footer, footer_start) = verified_arrow_footer(bytes)?;
    if footer.version() != MetadataVersion::V5 {
        return Err(invariant_violation(
            "control MVP Arrow segment metadata version is unsupported",
        ));
    }
    if footer
        .dictionaries()
        .is_some_and(|dictionaries| !dictionaries.is_empty())
    {
        return Err(invariant_violation(
            "control MVP Arrow segment dictionaries are unsupported",
        ));
    }
    if footer
        .custom_metadata()
        .is_some_and(|metadata| !metadata.is_empty())
    {
        return Err(invariant_violation(
            "control MVP Arrow footer metadata is unsupported",
        ));
    }
    let ipc_schema = footer
        .schema()
        .ok_or_else(|| invariant_violation("control MVP Arrow segment footer has no schema"))?;
    if ipc_schema
        .features()
        .is_some_and(|features| !features.is_empty())
    {
        return Err(invariant_violation(
            "control MVP Arrow schema features are unsupported",
        ));
    }
    let decoded_schema = catch_unwind(AssertUnwindSafe(|| {
        arrow::ipc::convert::fb_to_schema(ipc_schema)
    }))
    .map_err(|_| invariant_violation("control MVP Arrow schema conversion panicked"))?;
    if decoded_schema != control_mvp_segment_schema() {
        return Err(invariant_violation(
            "control MVP Arrow segment schema does not match the supported schema",
        ));
    }
    let batches = footer.recordBatches().ok_or_else(|| {
        invariant_violation("control MVP Arrow segment footer has no record batches")
    })?;
    if batches.len() != 1 {
        return Err(invariant_violation(
            "control MVP segment must contain exactly one record batch",
        ));
    }
    let mut offsets = Vec::with_capacity(1);
    let mut row_count = 0;
    let footer_start = u64::try_from(footer_start)
        .map_err(|error| segment_serialization_error("convert Arrow footer offset", error))?;
    for block in batches {
        let offset = u64::try_from(block.offset())
            .map_err(|_| invariant_violation("control MVP Arrow batch offset is negative"))?;
        let metadata_length = u64::try_from(block.metaDataLength()).map_err(|_| {
            invariant_violation("control MVP Arrow batch metadata length is negative")
        })?;
        let body_length = u64::try_from(block.bodyLength())
            .map_err(|_| invariant_violation("control MVP Arrow batch body length is negative"))?;
        let block_end = offset
            .checked_add(metadata_length)
            .and_then(|end| end.checked_add(body_length))
            .ok_or_else(|| invariant_violation("control MVP Arrow record-batch bounds overflow"))?;
        if offset == 0 || metadata_length == 0 || block_end > footer_start {
            return Err(invariant_violation(
                "control MVP Arrow record-batch block is out of bounds",
            ));
        }
        let start = usize::try_from(offset)
            .map_err(|_| invariant_violation("Arrow message offset overflow"))?;
        let span = usize::try_from(metadata_length)
            .map_err(|_| invariant_violation("Arrow metadata span overflow"))?;
        let message = preflight_ipc_message(bytes, start, span)?;
        let batch = message
            .header_as_record_batch()
            .ok_or_else(|| invariant_violation("Arrow block message is not a record batch"))?;
        if message.bodyLength() != block.bodyLength()
            || batch.compression().is_some()
            || batch.length() < 0
            || u64::try_from(batch.length()).unwrap_or(u64::MAX) > MAX_SEGMENT_ROWS as u64
        {
            return Err(invariant_violation(
                "Arrow batch length or compression is unsupported",
            ));
        }
        let nodes = batch
            .nodes()
            .ok_or_else(|| invariant_violation("Arrow batch nodes absent"))?;
        if nodes.len() != 9
            || nodes.iter().any(|node| {
                node.length() != batch.length()
                    || node.null_count() < 0
                    || node.null_count() > node.length()
            })
        {
            return Err(invariant_violation("Arrow batch nodes are invalid"));
        }
        let buffers = batch
            .buffers()
            .ok_or_else(|| invariant_violation("Arrow batch buffers absent"))?;
        if buffers.len() > 32
            || buffers.iter().any(|buffer| {
                buffer.offset() < 0
                    || buffer.length() < 0
                    || buffer
                        .offset()
                        .checked_add(buffer.length())
                        .is_none_or(|end| end > message.bodyLength())
            })
        {
            return Err(invariant_violation("Arrow batch buffers are out of bounds"));
        }
        row_count = u64::try_from(batch.length())
            .map_err(|_| invariant_violation("negative Arrow row count"))?;
        offsets.push(offset);
    }
    if offsets.is_empty() {
        return Err(invariant_violation(
            "control MVP Arrow segment footer has no record-batch offsets",
        ));
    }
    Ok(ArrowSegmentPreflight {
        record_batch_offsets: offsets,
        row_count,
    })
}

fn preflight_ipc_message(
    bytes: &[u8],
    offset: usize,
    span: usize,
) -> Result<arrow::ipc::Message<'_>> {
    let end = offset
        .checked_add(span)
        .ok_or_else(|| invariant_violation("IPC metadata span overflow"))?;
    let region = bytes
        .get(offset..end)
        .ok_or_else(|| invariant_violation("IPC metadata span out of bounds"))?;
    let first: [u8; 4] = region
        .get(..4)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| invariant_violation("IPC message prefix absent"))?;
    let (prefix, length) = if first == [255; 4] {
        let length: [u8; 4] = region
            .get(4..8)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| invariant_violation("IPC message length absent"))?;
        (8_usize, u32::from_le_bytes(length))
    } else {
        (4_usize, u32::from_le_bytes(first))
    };
    let length =
        usize::try_from(length).map_err(|_| invariant_violation("IPC metadata length overflow"))?;
    let payload = region
        .get(
            prefix
                ..prefix
                    .checked_add(length)
                    .ok_or_else(|| invariant_violation("IPC metadata length overflow"))?,
        )
        .ok_or_else(|| invariant_violation("IPC metadata length exceeds span"))?;
    arrow::ipc::root_as_message_with_opts(&segment_verifier_options(), payload)
        .map_err(|error| segment_serialization_error("preflight IPC message", error))
}

fn segment_verifier_options() -> VerifierOptions {
    VerifierOptions {
        max_depth: MAX_SEGMENT_FOOTER_DEPTH,
        max_tables: MAX_SEGMENT_FOOTER_TABLES,
        max_apparent_size: MAX_SEGMENT_FOOTER_APPARENT_BYTES,
        ignore_missing_null_terminator: false,
    }
}

// SHA-256 always contains 32 bytes; probe positions are reduced to the byte-bounded filter.
#[allow(clippy::indexing_slicing)]
fn bloom_positions(key: &[u8], bits: usize) -> impl Iterator<Item = usize> {
    #[cfg(any(test, feature = "test-utils"))]
    {
        cost::record(15, 1);
        cost::record(16, key.len());
    }
    let digest = Sha256::digest(key);
    let mut first = [0; 8];
    first.copy_from_slice(&digest[..8]);
    let mut second = [0; 8];
    second.copy_from_slice(&digest[8..16]);
    let first = u64::from_be_bytes(first);
    let second = u64::from_be_bytes(second) | 1;
    (0_u64..7).map(move |probe| {
        usize::try_from(first.wrapping_add(probe.wrapping_mul(second)) % bits as u64)
            .unwrap_or_default()
    })
}

fn sized_bloom(keys: &[&[u8]]) -> (BloomMode, String) {
    if keys.is_empty() {
        return (BloomMode::Empty, String::new());
    }
    let size = keys.len().saturating_mul(10).div_ceil(8);
    if size > MAX_BLOOM_BYTES {
        return (BloomMode::Disabled, String::new());
    }
    let mut bytes = vec![0_u8; size];
    for key in keys {
        for bit in bloom_positions(key, size * 8) {
            if let Some(byte) = bytes.get_mut(bit / 8) {
                *byte |= 1 << (bit % 8);
            }
        }
    }
    (BloomMode::Enabled, hex::encode(bytes))
}

#[allow(clippy::too_many_lines)]
fn validate_segment_directory(index: &ControlMvpSegmentIndex) -> Result<()> {
    if index.blocks.is_empty() || index.blocks.len() > MAX_SEGMENT_BLOCKS {
        return Err(invariant_violation("invalid block count"));
    }
    let mut end = 0_u64;
    let mut count = 0_u64;
    let mut kv_count = 0_u64;
    let mut prior: Option<(u8, Vec<u8>)> = None;
    for block in &index.blocks {
        if block.offset != end
            || block.length == 0
            || block.length > MAX_SEGMENT_BYTES as u64
            || (block.row_count > 1 && block.length > MAX_BLOCK_BYTES as u64)
            || !valid_raw_digest(&block.checksum_sha256)
        {
            return Err(invariant_violation("invalid block span or digest"));
        }
        end = end
            .checked_add(block.length)
            .ok_or_else(|| invariant_violation("block span overflow"))?;
        count = count
            .checked_add(block.row_count)
            .ok_or_else(|| invariant_violation("block count overflow"))?;
        if block.row_count == 0 {
            if index.blocks.len() != 1
                || block.record_kind.is_some()
                || block.min_key_hex.is_some()
                || block.max_key_hex.is_some()
                || block.min_ordinal.is_some()
                || block.max_ordinal.is_some()
            {
                return Err(invariant_violation("invalid empty block"));
            }
        } else {
            let kind = block
                .record_kind
                .ok_or_else(|| invariant_violation("block kind absent"))?;
            if kind > SEGMENT_RECORD_OUTBOX_TRIM
                || (index.level == ControlMvpSegmentLevel::L1 && kind == SEGMENT_RECORD_OUTBOX_TRIM)
            {
                return Err(invariant_violation("invalid block record kind"));
            }
            let minimum = hex::decode(
                block
                    .min_key_hex
                    .as_deref()
                    .ok_or_else(|| invariant_violation("block minimum absent"))?,
            )
            .map_err(|_| invariant_violation("invalid block minimum"))?;
            let maximum = hex::decode(
                block
                    .max_key_hex
                    .as_deref()
                    .ok_or_else(|| invariant_violation("block maximum absent"))?,
            )
            .map_err(|_| invariant_violation("invalid block maximum"))?;
            if minimum > maximum
                || prior
                    .as_ref()
                    .is_some_and(|(k, key)| *k > kind || (*k == kind && key >= &minimum))
                || block
                    .min_ordinal
                    .zip(block.max_ordinal)
                    .is_none_or(|(min, max)| min > max)
            {
                return Err(invariant_violation(
                    "invalid block ordering or ordinal bounds",
                ));
            }
            if kind == SEGMENT_RECORD_KV {
                kv_count = kv_count
                    .checked_add(block.row_count)
                    .ok_or_else(|| invariant_violation("KV count overflow"))?;
            }
            prior = Some((kind, maximum));
        }
    }
    if end != index.segment_size_bytes
        || count != index.row_count
        || count > MAX_SEGMENT_ROWS as u64
        || kv_count != index.distinct_kv_keys
        || index.record_batch_offsets
            != index
                .blocks
                .iter()
                .map(|block| block.offset)
                .collect::<Vec<_>>()
    {
        return Err(invariant_violation("block directory totals mismatch"));
    }
    let kv_blocks = index
        .blocks
        .iter()
        .filter(|block| block.record_kind == Some(SEGMENT_RECORD_KV))
        .collect::<Vec<_>>();
    if index.min_key_hex.as_ref()
        != kv_blocks
            .first()
            .and_then(|block| block.min_key_hex.as_ref())
        || index.max_key_hex.as_ref()
            != kv_blocks
                .last()
                .and_then(|block| block.max_key_hex.as_ref())
    {
        return Err(invariant_violation(
            "directory key bounds differ from KV blocks",
        ));
    }
    let bloom = hex::decode(&index.bloom_bits_hex)
        .map_err(|_| invariant_violation("invalid Bloom bits"))?;
    if index.bloom_hash_version != 1 || bloom.len() > MAX_BLOOM_BYTES {
        return Err(invariant_violation("unsupported Bloom encoding"));
    }
    let valid = match index.bloom_mode {
        BloomMode::Empty => kv_count == 0 && bloom.is_empty() && index.bloom_probes == 0,
        BloomMode::Disabled => bloom.is_empty() && index.bloom_probes == 0,
        BloomMode::Enabled => {
            kv_count > 0 && bloom.len() as u64 * 8 >= kv_count * 10 && index.bloom_probes == 7
        }
    };
    if !valid {
        return Err(invariant_violation("invalid Bloom parameters"));
    }
    validate_segment_index_key_metadata(index)
}

fn decode_segment_rows(
    bytes: &[u8],
    index_bytes: &[u8],
    reference: &ControlMvpSegmentRef,
    scope: &StateScope,
) -> Result<Vec<ControlMvpSegmentRow>> {
    if bytes.len() > MAX_SEGMENT_BYTES {
        return Err(invariant_violation(
            "control MVP Arrow segment exceeds the supported byte limit",
        ));
    }
    if index_bytes.len() > MAX_SEGMENT_INDEX_BYTES {
        return Err(invariant_violation(
            "control MVP segment index exceeds the supported byte limit",
        ));
    }
    validate_raw_checksum_for(
        scope.domain(),
        bytes,
        Some(&reference.checksum_sha256),
        "control MVP segment reference checksum",
    )?;
    validate_raw_checksum_for(
        scope.domain(),
        index_bytes,
        Some(&reference.index_checksum_sha256),
        "control MVP segment index reference checksum",
    )?;
    validate_version_header(index_bytes, SEGMENT_FORMAT_VERSION, "segment directory")?;
    let index: ControlMvpSegmentIndex = decode_json(index_bytes, "control MVP segment index")?;
    validate_segment_index_identity(&index, reference, scope)?;
    validate_segment_directory(&index)?;
    if bytes.len() as u64 != reference.segment_size_bytes
        || index_bytes.len() as u64 != reference.index_size_bytes
    {
        return Err(invariant_violation(
            "segment or index length differs from owning reference",
        ));
    }
    let mut rows = Vec::new();
    for block in &index.blocks {
        let end = block
            .offset
            .checked_add(block.length)
            .ok_or_else(|| invariant_violation("block span overflow"))?;
        let data = bytes
            .get(
                usize::try_from(block.offset)
                    .map_err(|_| invariant_violation("block offset overflow"))?
                    ..usize::try_from(end)
                        .map_err(|_| invariant_violation("block end overflow"))?,
            )
            .ok_or_else(|| invariant_violation("block span outside segment"))?;
        rows.extend(decode_block_rows(data, block, scope.domain())?);
    }
    let mut expected_index = build_segment_index(
        &reference.segment_id,
        reference.level,
        reference.logical_sequence,
        scope,
        &rows,
        bytes,
        sha256_hex(bytes),
        index.blocks.clone(),
    )?;
    if index.bloom_mode == BloomMode::Disabled {
        expected_index.bloom_mode = BloomMode::Disabled;
        expected_index.bloom_bits_hex.clear();
        expected_index.bloom_probes = 0;
    }
    if index != expected_index {
        return Err(invariant_violation(
            "control MVP segment directory does not match contents",
        ));
    }
    Ok(rows)
}

fn decode_block_rows(
    bytes: &[u8],
    block: &ControlMvpBlock,
    domain: &str,
) -> Result<Vec<ControlMvpSegmentRow>> {
    decode_block_rows_with_preflight(bytes, block, domain, preflight_arrow_segment)
}

fn decode_block_rows_with_preflight(
    bytes: &[u8],
    block: &ControlMvpBlock,
    domain: &str,
    preflight: fn(&[u8]) -> Result<ArrowSegmentPreflight>,
) -> Result<Vec<ControlMvpSegmentRow>> {
    if bytes.len() as u64 != block.length {
        return Err(invariant_violation("block length mismatch"));
    }
    validate_raw_checksum_for(domain, bytes, Some(&block.checksum_sha256), "block digest")?;
    let preflight = preflight(bytes)?;
    if preflight.row_count != block.row_count {
        return Err(invariant_violation(
            "authenticated block row count differs from Arrow metadata",
        ));
    }
    if preflight.record_batch_offsets.len() != 1 {
        return Err(invariant_violation("block must contain one batch"));
    }
    #[cfg(any(test, feature = "test-utils"))]
    {
        cost::record(20, 1);
        cost::record(21, bytes.len());
    }
    let batches = cost::allocated(24, || {
        catch_unwind(AssertUnwindSafe(|| -> Result<Vec<RecordBatch>> {
            let mut reader = FileReaderBuilder::new()
                .with_max_footer_fb_tables(MAX_SEGMENT_FOOTER_TABLES)
                .with_max_footer_fb_depth(MAX_SEGMENT_FOOTER_DEPTH)
                .build(Cursor::new(bytes))
                .map_err(|error| segment_serialization_error("open Arrow IPC segment", error))?;
            let mut batches = Vec::new();
            for batch in &mut reader {
                batches.push(batch.map_err(|error| {
                    segment_serialization_error("read Arrow IPC segment", error)
                })?);
            }
            Ok(batches)
        }))
    })
    .map_err(|_| invariant_violation("control MVP Arrow reader panicked after preflight"))??;
    let [batch] = batches.as_slice() else {
        return Err(invariant_violation(
            "control MVP segment must contain exactly one record batch",
        ));
    };
    if batch.num_rows() > MAX_SEGMENT_ROWS {
        return Err(invariant_violation(
            "control MVP Arrow segment exceeds the supported row limit",
        ));
    }
    #[cfg(any(test, feature = "test-utils"))]
    cost::bounded_work(BoundedWork {
        decoded_rows: batch.num_rows() as u64,
        ..Default::default()
    });
    let rows = cost::allocated(30, || decode_segment_batch(batch))?;
    if block_metadata(block.offset, bytes, &rows) != *block {
        return Err(invariant_violation("decoded block metadata mismatch"));
    }
    if rows.windows(2).any(|pair| match pair {
        [first, second] => first.record_kind != second.record_kind || first.key >= second.key,
        _ => true,
    }) {
        return Err(invariant_violation(
            "decoded block rows are not strictly ordered",
        ));
    }
    Ok(rows)
}

#[allow(clippy::suspicious_operation_groupings)]
fn validate_segment_index_identity(
    index: &ControlMvpSegmentIndex,
    reference: &ControlMvpSegmentRef,
    scope: &StateScope,
) -> Result<()> {
    let identity_matches = index.format_version == SEGMENT_FORMAT_VERSION
        && index.implementation == IMPLEMENTATION
        && &index.scope == scope
        && index.segment_id == reference.segment_id
        && index.level == reference.level
        && index.logical_sequence == reference.logical_sequence
        && index.segment_checksum_sha256 == reference.checksum_sha256;
    if !identity_matches {
        return Err(invariant_violation(
            "control MVP segment index identity does not match its reference",
        ));
    }
    if index.row_count
        > u64::try_from(MAX_SEGMENT_ROWS).map_err(|error| {
            segment_serialization_error("convert supported segment row limit", error)
        })?
    {
        return Err(invariant_violation(
            "control MVP segment index exceeds the supported row limit",
        ));
    }
    if index.segment_size_bytes == 0
        || index.segment_size_bytes
            > u64::try_from(MAX_SEGMENT_BYTES).map_err(|error| {
                segment_serialization_error("convert supported segment byte limit", error)
            })?
    {
        return Err(invariant_violation(
            "control MVP segment index has an invalid segment byte size",
        ));
    }
    if index.segment_size_bytes != reference.segment_size_bytes {
        return Err(invariant_violation(
            "directory segment length differs from reference",
        ));
    }
    validate_segment_directory(index)?;
    Ok(())
}

fn validate_segment_index_key_metadata(index: &ControlMvpSegmentIndex) -> Result<()> {
    let bounds = match (&index.min_key_hex, &index.max_key_hex) {
        (None, None) => None,
        (Some(minimum), Some(maximum)) => {
            let minimum = hex::decode(minimum).map_err(|error| {
                segment_serialization_error("decode segment minimum key", error)
            })?;
            let maximum = hex::decode(maximum).map_err(|error| {
                segment_serialization_error("decode segment maximum key", error)
            })?;
            if minimum > maximum {
                return Err(invariant_violation(
                    "control MVP segment index minimum key exceeds maximum key",
                ));
            }
            Some((minimum, maximum))
        }
        _ => {
            return Err(invariant_violation(
                "control MVP segment index key bounds are incomplete",
            ));
        }
    };
    if let Some((minimum, maximum)) = &bounds {
        let expected_min_utf8 = std::str::from_utf8(minimum).ok();
        let expected_max_utf8 = std::str::from_utf8(maximum).ok();
        if index.min_key_utf8.as_deref() != expected_min_utf8
            || index.max_key_utf8.as_deref() != expected_max_utf8
        {
            return Err(invariant_violation(
                "control MVP segment index UTF-8 key bounds do not match binary bounds",
            ));
        }
    } else if index.min_key_utf8.is_some() || index.max_key_utf8.is_some() {
        return Err(invariant_violation(
            "control MVP segment index has UTF-8 bounds without binary bounds",
        ));
    }
    Ok(())
}

fn index_key_bounds(index: &ControlMvpSegmentIndex) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    validate_segment_index_key_metadata(index)?;
    match (&index.min_key_hex, &index.max_key_hex) {
        (Some(minimum), Some(maximum)) => Ok(Some((
            hex::decode(minimum).map_err(|error| {
                segment_serialization_error("decode segment minimum key", error)
            })?,
            hex::decode(maximum).map_err(|error| {
                segment_serialization_error("decode segment maximum key", error)
            })?,
        ))),
        (None, None) => Ok(None),
        _ => Err(invariant_violation(
            "control MVP segment index key bounds are incomplete",
        )),
    }
}

fn state_reference_key_bounds(
    reference: &ControlMvpStateRef,
) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    match (&reference.min_key_hex, &reference.max_key_hex) {
        (Some(minimum), Some(maximum)) => {
            let minimum = hex::decode(minimum).map_err(|error| {
                segment_serialization_error("decode manifest L1 minimum key", error)
            })?;
            let maximum = hex::decode(maximum).map_err(|error| {
                segment_serialization_error("decode manifest L1 maximum key", error)
            })?;
            if minimum > maximum {
                return Err(invariant_violation(
                    "control MVP manifest L1 minimum key exceeds maximum key",
                ));
            }
            Ok(Some((minimum, maximum)))
        }
        (None, None) => Ok(None),
        _ => Err(invariant_violation(
            "control MVP manifest L1 key bounds are incomplete",
        )),
    }
}

fn key_bounds_overlap_prefix(bounds: Option<&(Vec<u8>, Vec<u8>)>, prefix: &[u8]) -> bool {
    let Some((minimum, maximum)) = bounds else {
        return false;
    };
    if maximum.as_slice() < prefix {
        return false;
    }
    prefix_exclusive_end(prefix).is_none_or(|exclusive_end| minimum < &exclusive_end)
}

fn segment_row_key_bounds_hex(rows: &[ControlMvpSegmentRow]) -> (Option<String>, Option<String>) {
    let mut keys = rows
        .iter()
        .filter(|row| row.record_kind == SEGMENT_RECORD_KV)
        .map(|row| row.key.as_slice());
    let minimum = keys.next();
    let maximum = keys.next_back().or(minimum);
    (minimum.map(hex::encode), maximum.map(hex::encode))
}

fn state_segment_reference(reference: &ControlMvpStateRef) -> ControlMvpSegmentRef {
    ControlMvpSegmentRef {
        segment_size_bytes: reference.segment_size_bytes,
        index_size_bytes: reference.index_size_bytes,
        segment_id: reference.state_id.clone(),
        level: ControlMvpSegmentLevel::L1,
        logical_sequence: reference.logical_sequence,
        checksum_sha256: reference.checksum_sha256.clone(),
        index_checksum_sha256: reference.index_checksum_sha256.clone(),
    }
}

fn segment_index_might_contain_key(index: &ControlMvpSegmentIndex, key: &[u8]) -> Result<bool> {
    validate_segment_index_key_metadata(index)?;
    let (Some(minimum), Some(maximum)) = (&index.min_key_hex, &index.max_key_hex) else {
        return Ok(false);
    };
    let minimum = hex::decode(minimum)
        .map_err(|error| segment_serialization_error("decode segment minimum key", error))?;
    let maximum = hex::decode(maximum)
        .map_err(|error| segment_serialization_error("decode segment maximum key", error))?;
    if key < minimum.as_slice() || key > maximum.as_slice() {
        return Ok(false);
    }
    let bloom = hex::decode(&index.bloom_bits_hex)
        .map_err(|error| segment_serialization_error("decode segment Bloom filter", error))?;
    if index.bloom_mode == BloomMode::Disabled {
        return Ok(true);
    }
    if index.bloom_mode == BloomMode::Empty {
        return Ok(false);
    }
    for bit in bloom_positions(key, bloom.len() * 8) {
        if bloom
            .get(bit / 8)
            .is_none_or(|byte| byte & (1 << (bit % 8)) == 0)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn prefix_exclusive_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    let mut truncate_at = None;
    for (index, byte) in end.iter_mut().enumerate().rev() {
        if *byte != u8::MAX {
            *byte += 1;
            truncate_at = Some(index + 1);
            break;
        }
    }
    truncate_at.map(|length| {
        end.truncate(length);
        end
    })
}

#[allow(clippy::too_many_lines)]
fn decode_segment_batch(batch: &RecordBatch) -> Result<Vec<ControlMvpSegmentRow>> {
    if batch.schema().as_ref() != &control_mvp_segment_schema() {
        return Err(invariant_violation(
            "control MVP Arrow segment schema does not match the supported schema",
        ));
    }
    let record_kinds = segment_column::<UInt8Array>(batch, 0, "record_kind")?;
    let keys = segment_column::<BinaryArray>(batch, 1, "key")?;
    let values = segment_column::<BinaryArray>(batch, 2, "value")?;
    let generations = segment_column::<UInt64Array>(batch, 3, "generation")?;
    let tombstones = segment_column::<BooleanArray>(batch, 4, "tombstone")?;
    let logical_sequences = segment_column::<UInt64Array>(batch, 5, "logical_sequence")?;
    let logical_ordinals = segment_column::<UInt64Array>(batch, 6, "logical_ordinal")?;
    let origin_sequences = segment_column::<UInt64Array>(batch, 7, "origin_sequence")?;
    let expiries = segment_column::<Int64Array>(batch, 8, "expires_at_ms")?;
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row_index in 0..batch.num_rows() {
        let record_kind = record_kinds.value(row_index);
        if !matches!(
            record_kind,
            SEGMENT_RECORD_KV | SEGMENT_RECORD_OUTBOX | SEGMENT_RECORD_OUTBOX_TRIM
        ) {
            return Err(invariant_violation(
                "control MVP Arrow segment has an unknown record kind",
            ));
        }
        let tombstone = tombstones.value(row_index);
        let value = (!values.is_null(row_index)).then(|| values.value(row_index).to_vec());
        if tombstone == value.is_some() {
            return Err(invariant_violation(
                "control MVP Arrow segment tombstone/value polarity is invalid",
            ));
        }
        let expires_at_ms = (!expiries.is_null(row_index)).then(|| expiries.value(row_index));
        if !expiry_hint_is_valid(
            expires_at_ms,
            !tombstone && record_kind == SEGMENT_RECORD_KV,
        ) {
            return Err(invariant_violation(
                "control MVP Arrow segment expiry hint is invalid for its row",
            ));
        }
        rows.push(ControlMvpSegmentRow {
            record_kind,
            key: keys.value(row_index).to_vec(),
            value,
            generation: generations.value(row_index),
            tombstone,
            logical_sequence: logical_sequences.value(row_index),
            logical_ordinal: logical_ordinals.value(row_index),
            origin_sequence: (!origin_sequences.is_null(row_index))
                .then(|| origin_sequences.value(row_index)),
            expires_at_ms,
        });
    }
    if rows.windows(2).any(|pair| match pair {
        [left, right] => {
            (left.record_kind, left.key.as_slice()) >= (right.record_kind, right.key.as_slice())
        }
        _ => false,
    }) {
        return Err(invariant_violation(
            "control MVP Arrow segment rows are not sorted",
        ));
    }
    Ok(rows)
}

fn segment_column<'a, T>(batch: &'a RecordBatch, index: usize, name: &str) -> Result<&'a T>
where
    T: Array + 'static,
{
    batch
        .columns()
        .get(index)
        .ok_or_else(|| {
            invariant_violation(format!(
                "control MVP Arrow segment is missing column {name}"
            ))
        })?
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| {
            invariant_violation(format!(
                "control MVP Arrow segment column {name} has the wrong type"
            ))
        })
}

fn segment_serialization_error(context: &str, error: impl fmt::Display) -> CatalogError {
    CatalogError::Serialization {
        message: format!("failed to {context}: {error}"),
    }
}

#[cfg(test)]
#[derive(Debug, Serialize, Deserialize)]
struct ReplayStateDigest {
    logical_sequence: u64,
    entries: Vec<ReplayStateDigestEntry>,
    outbox: Vec<ControlMvpOutboxStateEntry>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ReplayStateDigestEntry {
    key: Vec<u8>,
    generation: u64,
    value: Option<Vec<u8>>,
    /// Bound into the full-state checksum; omitted from the JSON when absent
    /// so states without hints keep their format-9 checksums.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlMvpCheckpoint {
    validation: CheckpointValidation,
    reclamation_generation: u64,
    format_version: u32,
    implementation: String,
    scope: StateScope,
    checkpoint_id: String,
    manifest_id: String,
    logical_sequence: u64,
    manifest_checksum_sha256: String,
    states: Vec<ControlMvpStateRef>,
    min_retention_seconds: Option<u64>,
    /// Pass-through copy of the source manifest's retention-horizon
    /// certificate, taken at checkpoint creation and bound to the manifest
    /// whenever the checkpoint is read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_horizon: Option<RetentionHorizonV1>,
}

impl ControlMvpCheckpoint {
    fn validate(&self, scope: &StateScope, expected_checkpoint_id: &str) -> Result<()> {
        if !integrity::valid_immutable_id(&self.checkpoint_id)
            || !integrity::valid_immutable_id(&self.manifest_id)
            || !valid_raw_digest(&self.manifest_checksum_sha256)
        {
            return Err(invariant_violation(
                "invalid checkpoint root identity or digest",
            ));
        }
        if self.validation.encoding_version != 1
            || self.validation.source_manifest_sha256 != self.manifest_checksum_sha256
            || !valid_raw_digest(&self.validation.source_history_root)
            || !valid_raw_digest(&self.validation.source_physical_root)
            || !valid_raw_digest(&self.validation.state_checksum_sha256)
            || integrity::checkpoint_physical_digest(&self.scope, &self.states)?
                != self.validation.checkpoint_physical_root
        {
            return Err(invariant_violation(
                "invalid checkpoint validation evidence",
            ));
        }
        if self.format_version != CONTROL_MVP_FORMAT_VERSION {
            return Err(invariant_violation(
                "control MVP checkpoint format version mismatch",
            ));
        }
        if self.implementation != IMPLEMENTATION {
            return Err(invariant_violation(
                "control MVP checkpoint implementation mismatch",
            ));
        }
        if &self.scope != scope {
            return Err(validation_failed("control MVP checkpoint scope mismatch"));
        }
        if self.checkpoint_id != expected_checkpoint_id {
            return Err(invariant_violation(
                "control MVP checkpoint id does not match requested path",
            ));
        }
        if let Some(certificate) = &self.retention_horizon {
            certificate.validate(self.logical_sequence)?;
        }
        Ok(())
    }
}

/// A provisional collection of reads of the same pinned authority. Its
/// bounded memo cannot escape into the reader returned by `finish`.
#[must_use]
pub(crate) struct CompoundRead {
    reader: ControlMvpRetainedReader,
    binding: Option<(String, u64)>,
}

impl CompoundRead {
    /// Use only to assemble the provisional result.
    pub(crate) fn reader(&self) -> &dyn ArcoStateReader {
        &self.reader
    }

    /// Returns the original cut with ordinary checks restored. On false,
    /// discard all provisional values and repeat the lookup on that reader.
    pub(crate) async fn finish(mut self) -> (impl ArcoStateReader, bool) {
        let valid = match &mut self.reader.source {
            ControlMvpRetainedSource::Manifest { store, .. } => {
                store.finish_compound_versions(self.binding).await
            }
            _ => true,
        };
        (self.reader, valid)
    }
}

#[derive(Clone)]
struct ControlMvpRetainedReader {
    scope: StateScope,
    token: StateToken,
    source: ControlMvpRetainedSource,
}

#[derive(Clone)]
enum ControlMvpRetainedSource {
    Bounded {
        store: Box<ControlMvpStateStore>,
        base: Box<bounded::Base>,
    },
    Manifest {
        store: Box<ControlMvpStateStore>,
        manifest: Box<ControlMvpManifest>,
    },
    Materialized(ReplayState),
}

impl ControlMvpRetainedReader {
    /// Collects every live entry the policy does not exclude with its expiry
    /// hint, bounded like a restore source scan; excluded rows never charge
    /// the row or byte budget. This is the only path that surfaces the hint
    /// past the reader boundary, and it is internal: public reads never
    /// expose or filter on it.
    ///
    /// Only the materialized checkpoint cut restore resolves is served. A
    /// manifest-backed reader would need an unbounded replay to answer, so it
    /// is an invariant violation here rather than a silent full replay.
    fn live_entries_bounded(
        &self,
        policy: &RestoreKeyPolicy,
        max_total_rows: usize,
        max_total_bytes: usize,
    ) -> Result<BTreeMap<Vec<u8>, RestoreSourceValue>> {
        let state = match &self.source {
            ControlMvpRetainedSource::Bounded { .. } => {
                return Err(validation_failed(
                    "bounded authority cannot serve an expiry-aware restore source scan",
                ));
            }
            ControlMvpRetainedSource::Manifest { .. } => {
                return Err(invariant_violation(
                    "expiry-aware restore source scan requires a materialized checkpoint cut",
                ));
            }
            ControlMvpRetainedSource::Materialized(state) => state,
        };
        let mut entries = BTreeMap::new();
        let mut decoded_bytes = 0_usize;
        // Excluded rows are dropped before they can charge the budget.
        for (key, value) in state
            .kv
            .iter()
            .filter(|(key, value)| !value.tombstone && !policy.excludes(key))
        {
            decoded_bytes = key
                .len()
                .checked_add(value.bytes.len())
                .and_then(|entry_bytes| decoded_bytes.checked_add(entry_bytes))
                .ok_or_else(|| CatalogError::MaintenanceBackpressure {
                    message: "bounded scan aggregate byte count overflow".to_string(),
                })?;
            if entries.len() == max_total_rows || decoded_bytes > max_total_bytes {
                return Err(CatalogError::MaintenanceBackpressure {
                    message: format!(
                        "bounded scan exceeds aggregate limit of {max_total_rows} rows or {max_total_bytes} decoded bytes"
                    ),
                });
            }
            entries.insert(
                key.clone(),
                RestoreSourceValue {
                    bytes: value.bytes.clone(),
                    expires_at_ms: value.expires_at_ms,
                },
            );
        }
        Ok(entries)
    }
}

#[async_trait]
impl ArcoStateReader for ControlMvpRetainedReader {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        match &self.source {
            ControlMvpRetainedSource::Bounded { store, base } => Ok(base
                .get(store, key)
                .await?
                .filter(|value| !value.tombstone)
                .map(|value| value.bytes)),
            ControlMvpRetainedSource::Manifest { store, manifest } => {
                store.get_from_manifest(manifest, key).await
            }
            ControlMvpRetainedSource::Materialized(state) => Ok(state
                .kv
                .get(key)
                .filter(|value| !value.tombstone)
                .map(|value| value.bytes.clone())),
        }
    }

    async fn scan(&self, request: ScanRequest) -> Result<ScanPage> {
        request.validate_for_scope(&self.scope)?;
        match &self.source {
            ControlMvpRetainedSource::Bounded { store, base } => {
                store.scan_bounded_base(base, request).await
            }
            ControlMvpRetainedSource::Manifest { store, manifest } => {
                store
                    .scan_manifest_page(manifest, request, self.token.clone())
                    .await
            }
            ControlMvpRetainedSource::Materialized(state) => build_scan_page(
                &self.scope,
                request.clone(),
                Some(self.token.clone()),
                state.scan_prefix(request.prefix()),
            ),
        }
    }

    async fn read_at(&self, _token: StateToken) -> Result<Box<dyn ArcoStateReader>> {
        Err(unsupported(
            "nested StateToken reads on control MVP retained readers",
        ))
    }

    async fn read_checkpoint(&self, _token: CheckpointToken) -> Result<Box<dyn ArcoStateReader>> {
        Err(unsupported(
            "nested CheckpointToken reads on control MVP retained readers",
        ))
    }
}

async fn put_immutable(
    storage: &ScopedAuthorityStore,
    path: &str,
    bytes: Bytes,
    precondition_message: &str,
) -> Result<()> {
    match storage
        .put(path, bytes, AuthorityWritePrecondition::DoesNotExist)
        .await?
    {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { .. } => Err(precondition_failed(precondition_message)),
    }
}

async fn put_immutable_matching(
    storage: &ScopedAuthorityStore,
    path: &str,
    bytes: Bytes,
    mismatch_message: &str,
) -> Result<()> {
    match storage
        .put(
            path,
            bytes.clone(),
            AuthorityWritePrecondition::DoesNotExist,
        )
        .await?
    {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { .. } => {
            let probe_end = (bytes.len() as u64)
                .checked_add(1)
                .ok_or_else(|| invariant_violation("immutable readback length overflow"))?;
            let existing = storage.get_range(path, 0..probe_end).await?;
            if existing == bytes {
                Ok(())
            } else {
                Err(precondition_failed(mismatch_message))
            }
        }
    }
}

async fn put_restore_immutable(
    storage: &ScopedAuthorityStore,
    path: &str,
    bytes: Bytes,
) -> Result<()> {
    match storage
        .put(
            path,
            bytes.clone(),
            AuthorityWritePrecondition::DoesNotExist,
        )
        .await?
    {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { .. } => {
            let probe_end = (bytes.len() as u64)
                .checked_add(1)
                .ok_or_else(|| invariant_violation("immutable readback length overflow"))?;
            let existing = storage.get_range(path, 0..probe_end).await?;
            if existing == bytes {
                Ok(())
            } else {
                Err(precondition_failed(
                    "Control MVP restore immutable object already exists with different bytes",
                ))
            }
        }
    }
}

fn encode_envelope<T: Serialize>(artifact_type: &str, payload: &T) -> Result<Bytes> {
    let payload_bytes = encode_json_vec(payload, artifact_type)?;
    let envelope = ChecksumEnvelope {
        format_version: CONTROL_MVP_FORMAT_VERSION,
        artifact_type: artifact_type.to_string(),
        checksum_sha256: sha256_hex(&payload_bytes),
        payload,
    };
    Ok(Bytes::from(encode_json_vec(&envelope, artifact_type)?))
}

fn encode_envelope_limited<T: Serialize>(
    artifact_type: &str,
    payload: &T,
    max_bytes: usize,
    context: &str,
) -> Result<Bytes> {
    let bytes = encode_envelope(artifact_type, payload)?;
    validate_candidate_json_size(&bytes, max_bytes, context)?;
    Ok(bytes)
}

fn decode_envelope<T>(bytes: &[u8], artifact_type: &str, context: &str) -> Result<T>
where
    T: Serialize + for<'de> Deserialize<'de>,
{
    validate_version_header(bytes, CONTROL_MVP_FORMAT_VERSION, context)?;
    let envelope: ChecksumEnvelope<T> = decode_json(bytes, context)?;
    if envelope.artifact_type != artifact_type {
        return Err(invariant_violation(format!(
            "{context} artifact type mismatch"
        )));
    }
    let payload_bytes = encode_json_vec(&envelope.payload, context)?;
    #[cfg(feature = "test-utils")]
    {
        cost::record(13, 1);
        cost::record(14, payload_bytes.len());
    }
    let checksum = sha256_hex(&payload_bytes);
    if checksum != envelope.checksum_sha256 {
        // Compatible wire migrations can change reserialized bytes. Fall back
        // to verifying the exact stored payload before rejecting the envelope.
        let raw_envelope: ChecksumEnvelope<&RawValue> = decode_json(bytes, context)?;
        #[cfg(feature = "test-utils")]
        {
            cost::record(13, 1);
            cost::record(14, raw_envelope.payload.get().len());
        }
        if sha256_hex(raw_envelope.payload.get().as_bytes()) != envelope.checksum_sha256 {
            return Err(invariant_violation(format!("{context} checksum mismatch")));
        }
    }
    Ok(envelope.payload)
}

fn decode_envelope_limited<T>(
    bytes: &[u8],
    artifact_type: &str,
    max_bytes: usize,
    context: &str,
) -> Result<T>
where
    T: Serialize + for<'de> Deserialize<'de>,
{
    validate_persisted_json_size(bytes, max_bytes, context)?;
    decode_envelope(bytes, artifact_type, context)
}

fn validate_version_header(bytes: &[u8], expected: u32, context: &str) -> Result<()> {
    #[derive(Deserialize)]
    struct Header {
        #[serde(alias = "formatVersion")]
        format_version: Option<u32>,
    }
    if bytes.len() > MAX_TRANSACTION_JSON_BYTES {
        return Err(invariant_violation("authority header byte budget exceeded"));
    }
    let header: Header = decode_json(bytes, context)?;
    if header.format_version != Some(expected) {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!(
                "{context}: unsupported format {:?}, expected {expected}",
                header.format_version
            ),
        });
    }
    Ok(())
}

fn valid_raw_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .as_bytes()
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Fail-closed raw-byte digest check for callers without a domain at hand
/// (maintenance artifacts); mismatches are counted under domain `unknown`.
fn validate_raw_checksum(bytes: &[u8], expected: Option<&str>, context: &str) -> Result<()> {
    validate_raw_checksum_for("unknown", bytes, expected, context)
}

/// Fail-closed raw-byte digest check; a mismatch is counted as a read
/// integrity failure for `domain` under the `context` artifact label.
fn validate_raw_checksum_for(
    domain: &str,
    bytes: &[u8],
    expected: Option<&str>,
    context: &str,
) -> Result<()> {
    if let Some(expected) = expected {
        #[cfg(any(test, feature = "test-utils"))]
        {
            cost::record(13, 1);
            cost::record(14, bytes.len());
        }
        let actual = sha256_hex(bytes);
        if actual != expected {
            crate::metrics::record_state_store_integrity_failure(domain, context);
            return Err(invariant_violation(format!("{context} mismatch")));
        }
    }
    Ok(())
}

fn encode_json<T: Serialize>(value: &T, context: &str) -> Result<Bytes> {
    Ok(Bytes::from(encode_json_vec(value, context)?))
}

fn encode_json_limited<T: Serialize>(value: &T, max_bytes: usize, context: &str) -> Result<Bytes> {
    let bytes = encode_json(value, context)?;
    validate_candidate_json_size(&bytes, max_bytes, context)?;
    Ok(bytes)
}

fn encode_json_vec<T: Serialize>(value: &T, context: &str) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| CatalogError::Serialization {
        message: format!("failed to serialize {context}: {error}"),
    })
}

fn decode_json<'de, T>(bytes: &'de [u8], context: &str) -> Result<T>
where
    T: Deserialize<'de>,
{
    #[cfg(any(test, feature = "test-utils"))]
    if matches!(
        context,
        "control MVP segment index" | "control MVP transaction"
    ) {
        cost::record(22, 1);
        cost::record(23, bytes.len());
    }
    cost::allocated(32, || serde_json::from_slice(bytes)).map_err(|error| {
        CatalogError::Serialization {
            message: format!("failed to deserialize {context}: {error}"),
        }
    })
}

fn decode_json_limited<'de, T>(bytes: &'de [u8], max_bytes: usize, context: &str) -> Result<T>
where
    T: Deserialize<'de>,
{
    validate_persisted_json_size(bytes, max_bytes, context)?;
    decode_json(bytes, context)
}

fn validate_candidate_json_size(bytes: &[u8], max_bytes: usize, context: &str) -> Result<()> {
    if bytes.len() > max_bytes {
        return Err(CatalogError::MaintenanceBackpressure {
            message: format!(
                "{context} requires {} JSON bytes, above the {max_bytes}-byte limit",
                bytes.len()
            ),
        });
    }
    Ok(())
}

fn validate_persisted_json_size(bytes: &[u8], max_bytes: usize, context: &str) -> Result<()> {
    if bytes.len() > max_bytes {
        return Err(invariant_violation(format!(
            "{context} is {} bytes, above the supported {max_bytes}-byte limit",
            bytes.len()
        )));
    }
    Ok(())
}

#[cfg(feature = "test-utils")]
thread_local! {
    static TEST_SHA256_WORK: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
    static TEST_INTEGRITY_WORK: std::cell::Cell<[u64; 6]> = const { std::cell::Cell::new([0; 6]) };
}

#[cfg(feature = "test-utils")]
#[allow(clippy::indexing_slicing)] // Three internal kinds, each owning its count/byte pair.
fn record_integrity_work(kind: usize, bytes: usize) {
    cost::record(2 + kind * 2, 1);
    cost::record(3 + kind * 2, bytes);
    TEST_INTEGRITY_WORK.with(|work| {
        let mut counts = work.get();
        counts[kind * 2] += 1;
        counts[kind * 2 + 1] += bytes as u64;
        work.set(counts);
    });
}

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn record_sha256_work(bytes: usize) {
    cost::record(0, 1);
    cost::record(1, bytes);
    #[cfg(feature = "test-utils")]
    if !cost::native_capture_active() {
        TEST_SHA256_WORK.with(|work| {
            let (calls, total) = work.get();
            work.set((calls + 1, total + bytes as u64));
        });
    }
}

/// Account bytes when a streaming hash consumes them, including unfinished streams.
#[cfg(any(test, feature = "test-utils"))]
fn record_sha256_update(bytes: usize) {
    cost::record(1, bytes);
    #[cfg(feature = "test-utils")]
    if !cost::native_capture_active() {
        TEST_SHA256_WORK.with(|work| {
            let (calls, total) = work.get();
            work.set((calls, total + bytes as u64));
        });
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    #[cfg(any(test, feature = "test-utils"))]
    record_sha256_work(bytes.len());
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn prefixed_sha256(bytes: &[u8]) -> String {
    format!("sha256:{}", sha256_hex(bytes))
}

fn validate_prefixed_digest(value: &str, context: &str) -> Result<()> {
    let Some(hex) = value.strip_prefix("sha256:") else {
        return Err(CatalogError::Validation {
            message: format!("{context} must use sha256: prefix"),
        });
    };
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(CatalogError::Validation {
            message: format!("{context} must contain 64 lowercase hexadecimal characters"),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn restore_identity_suffix(
    scope: &StateScope,
    identity: &RestoreAttemptIdentity,
    source: &PersistedAuthorityReference,
    current_base_kind: ControlMvpRestoreCurrentBaseKind,
    base_manifest_id: &str,
    base_pointer_version: Option<&str>,
    observed_base_pointer_sha256: &str,
    result_sequence: u64,
    checkpoint_interval: Option<u64>,
) -> Result<String> {
    let mut hasher = Sha256::new();
    // Scope must stay first to preserve legacy workspace digests.
    hash_scope(&mut hasher, scope)?;
    for value in [
        identity.restore_id(),
        identity.domain(),
        source.implementation(),
        source.manifest_id(),
        source.manifest_path(),
        source.manifest_sha256(),
        source.checkpoint_path().unwrap_or_default(),
        source.checkpoint_sha256().unwrap_or_default(),
        current_base_kind.identity_label(),
        base_manifest_id,
        base_pointer_version.unwrap_or_default(),
        observed_base_pointer_sha256,
    ] {
        hash_bytes(&mut hasher, value.as_bytes());
    }
    hash_u64(&mut hasher, identity.attempt());
    hash_u64(&mut hasher, source.logical_sequence());
    hash_u64(&mut hasher, result_sequence);
    if let Some(checkpoint_interval) = checkpoint_interval {
        hash_u64(&mut hasher, checkpoint_interval);
    }
    Ok(hex::encode(hasher.finalize())[..32].to_string())
}

fn digest_u64(hasher: Sha256) -> u64 {
    #[cfg(feature = "test-utils")]
    cost::record(10, 1);
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 8];
    for (target, source) in bytes.iter_mut().zip(digest.iter()) {
        *target = *source;
    }
    u64::from_be_bytes(bytes)
}

fn key_in_range(key: &[u8], range: &KeyRange) -> bool {
    key >= range.start() && key < range.end()
}

fn hash_tag(hasher: &mut Sha256, tag: u8) {
    #[cfg(feature = "test-utils")]
    cost::record(11, 1);
    hasher.update([tag]);
}

fn hash_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    #[cfg(feature = "test-utils")]
    cost::record(11, bytes.len());
    hash_u64(hasher, bytes.len() as u64);
    hasher.update(bytes);
}

fn hash_u64(hasher: &mut Sha256, value: u64) {
    #[cfg(feature = "test-utils")]
    cost::record(11, 8);
    hasher.update(value.to_be_bytes());
}

fn hash_scope(hasher: &mut Sha256, scope: &StateScope) -> Result<()> {
    hash_bytes(hasher, scope.tenant_id().as_bytes());
    match scope.root() {
        AuthorityRoot::Workspace { workspace_id } => {
            // Workspace hash are unchanged from legacy v1 `StateScope`.
            // Avoid adding `hash_bytes(hasher, b"root=workspace")`.
            hash_bytes(hasher, workspace_id.as_bytes());
        }
        AuthorityRoot::Metastore { metastore_id } => {
            hash_bytes(hasher, b"root=metastore");
            hash_bytes(hasher, metastore_id.as_bytes());
        }
        AuthorityRoot::TenantIdentity => {
            hash_bytes(hasher, b"root=identity");
        }
        _ => {
            return Err(invariant_violation(
                "unsupported authority root for restore identity",
            ));
        }
    }
    hash_bytes(hasher, scope.domain().as_bytes());
    Ok(())
}

fn unsupported(operation: &str) -> CatalogError {
    CatalogError::UnsupportedOperation {
        message: format!("{operation} are not supported by arco-state-control-mvp"),
    }
}

fn precondition_failed(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: message.to_string(),
    }
}

fn validation_failed(message: &str) -> CatalogError {
    CatalogError::Validation {
        message: message.to_string(),
    }
}

fn invariant_violation(message: impl Into<String>) -> CatalogError {
    CatalogError::InvariantViolation {
        message: message.into(),
    }
}

fn next_logical_sequence(current: u64, context: &str) -> Result<u64> {
    current.checked_add(1).ok_or_else(|| {
        invariant_violation(format!(
            "control MVP logical sequence overflow while {context}"
        ))
    })
}

/// Typed ambiguous-outcome error for callers without a domain at hand
/// (maintenance publication); counted under domain `unknown`.
fn ambiguous_authority_outcome(message: impl Into<String>) -> CatalogError {
    ambiguous_authority_outcome_for("unknown", message)
}

/// Builds the typed ambiguous-outcome error and counts it for `domain`.
fn ambiguous_authority_outcome_for(domain: &str, message: impl Into<String>) -> CatalogError {
    crate::metrics::record_state_store_ambiguous(domain);
    CatalogError::AmbiguousAuthorityOutcome {
        message: message.into(),
    }
}

/// Labels one head-CAS publish outcome for `arco_state_store_cas_publish_*`.
fn cas_publish_outcome(outcome: &Result<CommitOutcome>) -> &'static str {
    match outcome {
        Ok(_) => "success",
        Err(CatalogError::CasFailed { .. }) => "cas_lost",
        Err(CatalogError::StaleWriterEpoch { .. }) => "stale_epoch",
        Err(CatalogError::AmbiguousAuthorityOutcome { .. }) => "ambiguous",
        Err(CatalogError::InvariantViolation { .. } | CatalogError::Validation { .. }) => {
            "integrity"
        }
        Err(_) => "transport",
    }
}

fn segment_capacity_error(level: ControlMvpSegmentLevel, message: &str) -> CatalogError {
    match level {
        ControlMvpSegmentLevel::L0 => validation_failed(message),
        ControlMvpSegmentLevel::L1 => CatalogError::MaintenanceBackpressure {
            message: message.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    mod parallel_publication;
    mod token_evidence;

    use std::ops::Range;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition};
    use arco_core::{MemoryBackend, WriteResult};
    use arrow::ipc::{Block, Footer, FooterArgs};
    use flatbuffers::FlatBufferBuilder;
    use tokio::sync::oneshot;

    use super::*;

    type ArtifactPutGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

    struct PauseCheckpointPutBackend {
        inner: MemoryBackend,
        native_reply: Mutex<Option<arco_core::Result<(Bytes, ObjectMeta)>>>,
        native_reads: AtomicUsize,
        pointer_head_reads: AtomicUsize,
        gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
        gate_path: Mutex<String>,
        artifact_gates: Mutex<BTreeMap<String, ArtifactPutGate>>,
        fail_artifact: Mutex<Option<String>>,
        delete_gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
        pause_after_put: AtomicBool,
        lose_head_response: AtomicBool,
        defer_checkpoint: AtomicBool,
        lose_checkpoint_response: AtomicBool,
        deferred_checkpoint: Mutex<Option<(String, Bytes, WritePrecondition)>>,
        fail_fence_readback: AtomicBool,
        arrow_gets: AtomicUsize,
        head_puts: AtomicUsize,
        put_attempts: AtomicUsize,
        evidence_gets: AtomicUsize,
        fail_head_before: AtomicBool,
    }

    impl PauseCheckpointPutBackend {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: MemoryBackend::new(),
                native_reply: Mutex::new(None),
                native_reads: AtomicUsize::new(0),
                pointer_head_reads: AtomicUsize::new(0),
                gate: Mutex::new(None),
                gate_path: Mutex::new("/checkpoints/".to_string()),
                artifact_gates: Mutex::new(BTreeMap::new()),
                fail_artifact: Mutex::new(None),
                delete_gate: Mutex::new(None),
                pause_after_put: AtomicBool::new(false),
                lose_head_response: AtomicBool::new(false),
                defer_checkpoint: AtomicBool::new(false),
                lose_checkpoint_response: AtomicBool::new(false),
                deferred_checkpoint: Mutex::new(None),
                fail_fence_readback: AtomicBool::new(false),
                arrow_gets: AtomicUsize::new(0),
                head_puts: AtomicUsize::new(0),
                put_attempts: AtomicUsize::new(0),
                evidence_gets: AtomicUsize::new(0),
                fail_head_before: AtomicBool::new(false),
            })
        }

        fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (reached_tx, reached_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            *self.gate.lock().expect("checkpoint gate") = Some((reached_tx, release_rx));
            (reached_rx, release_tx)
        }

        fn reset_arrow_gets(&self) {
            self.arrow_gets.store(0, Ordering::SeqCst);
        }

        fn arm_artifact(&self, path: String) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (reached_tx, reached_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            assert!(
                self.artifact_gates
                    .lock()
                    .unwrap()
                    .insert(path, (reached_tx, release_rx))
                    .is_none()
            );
            (reached_rx, release_tx)
        }

        fn arrow_gets(&self) -> usize {
            self.arrow_gets.load(Ordering::SeqCst)
        }
    }

    async fn native_head_store() -> (
        Arc<PauseCheckpointPutBackend>,
        ControlMvpStateStore,
        Bytes,
        ObjectMeta,
    ) {
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        txn.commit().await.unwrap();
        let path = format!(
            "{}/{}",
            store.storage.scope().prefix(),
            store.paths.current_pointer()
        );
        let bytes = backend.inner.get(&path).await.unwrap();
        let meta = backend.inner.head(&path).await.unwrap().unwrap();
        backend.native_reads.store(0, Ordering::SeqCst);
        backend.pointer_head_reads.store(0, Ordering::SeqCst);
        backend.evidence_gets.store(0, Ordering::SeqCst);
        (backend, store, bytes, meta)
    }

    #[tokio::test]
    async fn native_head_pin_uses_one_read_and_preserves_cas_version() {
        let (backend, store, bytes, meta) = native_head_store().await;
        *backend.native_reply.lock().unwrap() = Some(Ok((bytes.clone(), meta.clone())));
        let (pointer, version, pinned) = store.load_pinned_pointer().await.unwrap().unwrap();
        assert_eq!(pointer.logical_sequence, 1);
        assert_eq!(pinned, bytes);
        assert_eq!(version, meta.version);
        assert_eq!(backend.native_reads.load(Ordering::SeqCst), 1);
        assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 0);
        assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 0);

        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"other", Bytes::from_static(b"next"))
            .await
            .unwrap();
        txn.commit().await.unwrap();
        assert!(matches!(
            store
                .storage
                .put(
                    &store.paths.current_pointer(),
                    pinned,
                    AuthorityWritePrecondition::MatchesVersion(version)
                )
                .await
                .unwrap(),
            WriteResult::PreconditionFailed { .. }
        ));
    }

    #[tokio::test]
    async fn native_head_point_reads_and_scans_skip_redundant_head_probes() {
        for scan in [false, true] {
            let (backend, store, bytes, meta) = native_head_store().await;
            *backend.native_reply.lock().unwrap() = Some(Ok((bytes, meta)));
            if scan {
                let page = store.scan(ScanRequest::new(b"key")).await.unwrap();
                assert_eq!(page.entries().len(), 1);
                assert_eq!(
                    page.entries()[0].value().bytes(),
                    &Bytes::from_static(b"value")
                );
            } else {
                assert_eq!(
                    store.get(b"key").await.unwrap(),
                    Some(Bytes::from_static(b"value"))
                );
            }
            assert_eq!(backend.native_reads.load(Ordering::SeqCst), 1);
            assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn native_head_pin_rejects_invalid_bytes_and_metadata_without_fallback() {
        for fault in 0..4 {
            let (backend, store, mut bytes, mut meta) = native_head_store().await;
            match fault {
                0 => meta.version.clear(),
                1 => meta.size += 1,
                2 => {
                    bytes = Bytes::from(vec![b' '; MAX_HEAD_JSON_BYTES + 1]);
                    meta.size = bytes.len() as u64;
                }
                _ => {
                    let mut pointer: ControlMvpPointer = serde_json::from_slice(&bytes).unwrap();
                    pointer.format_version = 7;
                    bytes = serde_json::to_vec(&pointer).unwrap().into();
                    meta.size = bytes.len() as u64;
                }
            }
            *backend.native_reply.lock().unwrap() = Some(Ok((bytes, meta)));
            assert!(store.load_pinned_pointer().await.is_err());
            assert_eq!(backend.native_reads.load(Ordering::SeqCst), 1);
            assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 0);
            assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn native_head_pin_only_falls_back_for_an_unsupported_operation() {
        let (backend, store, _, _) = native_head_store().await;
        assert!(store.load_pinned_pointer().await.unwrap().is_some());
        assert_eq!(backend.native_reads.load(Ordering::SeqCst), 1);
        assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 2);
        assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 1);
        for error in [
            arco_core::Error::storage("injected native failure"),
            arco_core::Error::UnsupportedOperation {
                operation: "different_operation",
            },
        ] {
            *backend.native_reply.lock().unwrap() = Some(Err(error));
            assert!(store.load_pinned_pointer().await.is_err());
            assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 2);
            assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 1);
        }
        *backend.native_reply.lock().unwrap() =
            Some(Err(arco_core::Error::NotFound("head".into())));
        assert!(store.load_pinned_pointer().await.unwrap().is_none());
        assert_eq!(backend.pointer_head_reads.load(Ordering::SeqCst), 2);
        assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn native_head_pin_keeps_bounded_recovery_reservations() {
        for budget in [0, MAX_HEAD_JSON_BYTES + 1] {
            let (backend, mut store, bytes, _) = native_head_store().await;
            let remaining = Arc::new(Mutex::new(budget));
            store.bounded_recovery_bytes = Some(remaining.clone());
            let result = store.load_pinned_pointer().await;
            assert_eq!(backend.native_reads.load(Ordering::SeqCst), 0);
            if budget == 0 {
                assert!(matches!(
                    result,
                    Err(CatalogError::AmbiguousAuthorityOutcome { .. })
                ));
                assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 0);
                assert_eq!(*remaining.lock().unwrap(), 0);
            } else {
                assert!(result.unwrap().is_some());
                assert_eq!(backend.evidence_gets.load(Ordering::SeqCst), 1);
                assert_eq!(*remaining.lock().unwrap(), budget - bytes.len());
            }
        }
    }

    fn bounded_fault_store() -> (Arc<PauseCheckpointPutBackend>, ControlMvpStateStore) {
        let backend = PauseCheckpointPutBackend::new();
        let store = ControlMvpStateStore::new_synthetic_bounded(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        (backend, store)
    }

    async fn bounded_fault_txn(store: &ControlMvpStateStore, id: &str) -> ControlMvpTxn {
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation(id, "fault-test", &"bc".repeat(32))
            .unwrap();
        txn.put(b"key", Bytes::copy_from_slice(id.as_bytes()))
            .await
            .unwrap();
        txn
    }

    #[tokio::test]
    async fn bounded_candidate_recovery_finds_lost_response_after_head_advances() {
        let (backend, store) = bounded_fault_store();
        let first = bounded_fault_txn(&store, "first").await;
        let candidate = first.candidate_manifest_id().to_owned();
        backend.lose_head_response.store(true, Ordering::SeqCst);
        let _ = first.commit_v2().await;
        assert!(
            !backend.lose_head_response.load(Ordering::SeqCst),
            "the lost head response must fire"
        );
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);
        bounded_fault_txn(&store, "second")
            .await
            .commit_v2()
            .await
            .unwrap();
        let restarted = ControlMvpStateStore::new_synthetic_bounded(
            store.retention.clone(),
            store.scope.clone(),
        )
        .unwrap();
        let recovered = restarted.reconcile_candidate_v2(&candidate).await.unwrap();
        let CandidateRecoveryV2::Committed(token) = recovered else {
            panic!("lost response must recover exact committed candidate: {recovered:?}");
        };
        assert_eq!(token.logical_sequence(), 1);
        assert_eq!(
            restarted
                .read_at(token)
                .await
                .unwrap()
                .get(b"key")
                .await
                .unwrap(),
            Some(Bytes::from_static(b"first"))
        );
        assert_eq!(
            backend.head_puts.load(Ordering::SeqCst),
            2,
            "recovery must not resubmit HEAD"
        );
    }

    async fn cancelled_bounded_candidate(
        after: bool,
    ) -> (Arc<PauseCheckpointPutBackend>, ControlMvpStateStore, String) {
        let (backend, store) = bounded_fault_store();
        let txn = bounded_fault_txn(&store, "cancelled").await;
        let candidate = txn.candidate_manifest_id().to_owned();
        *backend.gate_path.lock().unwrap() = "/head/current.json".into();
        backend.pause_after_put.store(after, Ordering::SeqCst);
        let (reached, release) = backend.arm();
        let task = tokio::spawn(txn.commit_v2());
        tokio::time::timeout(Duration::from_secs(10), reached)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(release);
        (backend, store, candidate)
    }

    #[tokio::test]
    async fn bounded_candidate_cancelled_before_head_remains_unresolved_then_superseded() {
        let (backend, store, candidate) = cancelled_bounded_candidate(false).await;
        assert!(matches!(
            store.reconcile_candidate_v2(&candidate).await.unwrap(),
            CandidateRecoveryV2::Unresolved
        ));
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);
        bounded_fault_txn(&store, "competitor")
            .await
            .commit_v2()
            .await
            .unwrap();
        assert!(matches!(
            store.reconcile_candidate_v2(&candidate).await.unwrap(),
            CandidateRecoveryV2::Superseded(_)
        ));
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn bounded_candidate_cancelled_after_head_recovers_committed_without_resubmission() {
        let (backend, store, candidate) = cancelled_bounded_candidate(true).await;
        assert!(matches!(
            store.reconcile_candidate_v2(&candidate).await.unwrap(),
            CandidateRecoveryV2::Committed(_)
        ));
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn bounded_candidate_before_write_failure_and_missing_evidence_are_unresolved() {
        let (backend, store) = bounded_fault_store();
        let txn = bounded_fault_txn(&store, "before-write").await;
        let candidate = txn.candidate_manifest_id().to_owned();
        backend.fail_head_before.store(true, Ordering::SeqCst);
        let error = txn.commit_v2().await.unwrap_err();
        assert!(matches!(
            &error,
            CatalogError::AmbiguousAuthorityOutcome { .. }
        ));
        assert!(error.to_string().contains(&candidate));
        assert!(matches!(
            store.reconcile_candidate_v2(&candidate).await.unwrap(),
            CandidateRecoveryV2::Unresolved
        ));
        store
            .retention
            .delete(&format!(
                "{}/prepared/{candidate}.json",
                store.paths.base_prefix()
            ))
            .await
            .unwrap();
        assert!(matches!(
            store.reconcile_candidate_v2(&candidate).await.unwrap(),
            CandidateRecoveryV2::Unresolved
        ));
        assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn bounded_candidate_reconciliation_is_read_only_with_an_absent_original_head() {
        let (backend, store) = bounded_fault_store();
        let txn = bounded_fault_txn(&store, "read-only-recovery").await;
        let candidate = txn.candidate_manifest_id().to_owned();
        backend.fail_head_before.store(true, Ordering::SeqCst);
        assert!(txn.commit_v2().await.is_err());
        let before = backend.put_attempts.load(Ordering::SeqCst);
        assert!(matches!(
            store.reconcile_candidate_v2(&candidate).await.unwrap(),
            CandidateRecoveryV2::Unresolved
        ));
        assert_eq!(
            backend.put_attempts.load(Ordering::SeqCst),
            before,
            "recovery must only read retained evidence"
        );
    }

    #[tokio::test]
    async fn bounded_candidate_recovery_budget_covers_prepare_and_validation_before_reads() {
        let (backend, store) = bounded_fault_store();
        let txn = bounded_fault_txn(&store, "budgeted-recovery").await;
        let candidate = txn.candidate_manifest_id().to_owned();
        txn.commit_v2().await.unwrap();
        for (budget, expected_gets) in [(0, 0), (MAX_CONTROL_JSON_BYTES + 1, 1)] {
            let before = backend.evidence_gets.load(Ordering::SeqCst);
            let result = store
                .reconcile_candidate_v2_with_budget(&candidate, budget)
                .await
                .unwrap();
            assert!(
                matches!(result, CandidateRecoveryV2::Unresolved),
                "insufficient evidence budget must stay unresolved: {result:?}"
            );
            assert_eq!(
                backend.evidence_gets.load(Ordering::SeqCst) - before,
                expected_gets,
                "reject the next evidence GET before exceeding its reserved budget"
            );
        }
    }

    #[async_trait]
    impl StorageBackend for PauseCheckpointPutBackend {
        async fn get_bounded_with_meta(
            &self,
            _path: &str,
            _max_bytes: usize,
        ) -> arco_core::Result<(Bytes, ObjectMeta)> {
            self.native_reads.fetch_add(1, Ordering::SeqCst);
            self.native_reply.lock().unwrap().take().unwrap_or_else(|| {
                Err(arco_core::Error::UnsupportedOperation {
                    operation: "get_bounded_with_meta",
                })
            })
        }

        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.evidence_gets.fetch_add(1, Ordering::SeqCst);
            if path.ends_with("/head/current.json")
                && self.fail_fence_readback.load(Ordering::SeqCst)
                && !self.lose_head_response.load(Ordering::SeqCst)
            {
                return Err(arco_core::Error::storage(
                    "injected unavailable fence readback",
                ));
            }
            if std::path::Path::new(path)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("arrow"))
            {
                self.arrow_gets.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.evidence_gets.fetch_add(1, Ordering::SeqCst);
            if path.ends_with("/head/current.json")
                && self.fail_fence_readback.load(Ordering::SeqCst)
                && !self.lose_head_response.load(Ordering::SeqCst)
            {
                return Err(arco_core::Error::storage(
                    "injected unavailable fence readback",
                ));
            }
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.put_attempts.fetch_add(1, Ordering::SeqCst);
            let artifact_gate = self.artifact_gates.lock().unwrap().remove(path);
            if let Some((reached, release)) = artifact_gate {
                let _ = reached.send(());
                let _ = release.await;
            }
            if self.fail_artifact.lock().unwrap().as_deref() == Some(path) {
                return Err(arco_core::Error::storage("injected artifact PUT failure"));
            }
            if path.ends_with("/head/current.json") {
                self.head_puts.fetch_add(1, Ordering::SeqCst);
                if self.fail_head_before.swap(false, Ordering::SeqCst) {
                    return Err(arco_core::Error::storage(
                        "injected failure before HEAD submission",
                    ));
                }
            }
            if path.contains("/checkpoints/") && self.defer_checkpoint.swap(false, Ordering::SeqCst)
            {
                *self.deferred_checkpoint.lock().unwrap() =
                    Some((path.to_string(), data, precondition));
                return Err(arco_core::Error::storage(
                    "checkpoint PUT is still in flight",
                ));
            }
            let result = if self.pause_after_put.load(Ordering::SeqCst) {
                Some(
                    self.inner
                        .put(path, data.clone(), precondition.clone())
                        .await,
                )
            } else {
                None
            };
            if path.contains(&*self.gate_path.lock().unwrap()) {
                let gate = self.gate.lock().expect("checkpoint gate").take();
                if let Some((reached, release)) = gate {
                    let _ = reached.send(());
                    let _ = release.await;
                }
            }
            let result = match result {
                Some(result) => result,
                None => self.inner.put(path, data, precondition).await,
            };
            if path.contains("/checkpoints/")
                && self.lose_checkpoint_response.swap(false, Ordering::SeqCst)
            {
                return Err(arco_core::Error::storage(
                    "injected lost checkpoint response",
                ));
            }
            if path.ends_with("/head/current.json")
                && self.lose_head_response.swap(false, Ordering::SeqCst)
            {
                return Err(arco_core::Error::storage("injected lost fence response"));
            }
            result
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            let gate = self.delete_gate.lock().unwrap().take();
            if let Some((reached, release)) = gate {
                let _ = reached.send(());
                let _ = release.await;
            }
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> arco_core::Result<ListPage> {
            self.inner.list_page(prefix, start_after, limit).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            if path.ends_with("/head/current.json") {
                self.pointer_head_reads.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    fn one_kv_row() -> ControlMvpSegmentRow {
        ControlMvpSegmentRow {
            record_kind: SEGMENT_RECORD_KV,
            key: b"key".to_vec(),
            value: Some(b"value".to_vec()),
            generation: 1,
            tombstone: false,
            logical_sequence: 1,
            logical_ordinal: 0,
            origin_sequence: None,
            expires_at_ms: None,
        }
    }

    #[tokio::test]
    async fn eager_reads_use_bounded_ranges_for_entire_segments() {
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        backend.reset_arrow_gets();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        assert_eq!(
            backend.arrow_gets(),
            0,
            "full reconstruction must use bounded declared-length range probes"
        );
    }

    #[tokio::test]
    async fn keyless_sharded_anchors_remain_readable_after_successor_commit() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap()
                .with_checkpoint_interval(NonZeroU64::new(1).unwrap())
                .with_segment_limits(SegmentLimits {
                    rows: 2,
                    ..PRODUCTION_SEGMENT_LIMITS
                });
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        for id in ["a", "b"] {
            tx.stage_projection_outbox(ControlMvpProjectionOutboxRecord::new(
                id,
                Bytes::from_static(b"payload"),
            ))
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let records = store
            .current_projection_outbox()
            .await
            .expect("successor remains readable");
        assert_eq!(
            records
                .iter()
                .map(ControlMvpProjectionOutboxRecord::record_id)
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
    }

    #[tokio::test]
    async fn committed_history_roots_advance_even_for_empty_mutations() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let mut roots = Vec::new();
        for _ in 0..2 {
            let token = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap()
                .into_state_token();
            let bytes = storage
                .get_raw(&store.paths.manifest_object(token.authority_manifest_id()))
                .await
                .unwrap();
            let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let root = doc["payload"]["history_root"]
                .as_str()
                .expect("durable logical-history root");
            assert_eq!(root.len(), 64);
            assert_eq!(doc["payload"]["physical_root"].as_str().unwrap().len(), 64);
            roots.push(root.to_string());
        }
        assert_ne!(roots[0], roots[1]);
    }

    #[tokio::test]
    async fn migration_control_walk_refuses_a_backdated_authenticated_successor() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let parent = store
            .load_manifest_for_pointer(&store.load_pointer().await.unwrap())
            .await
            .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"new", Bytes::from_static(b"value")).await.unwrap();
        txn.commit().await.unwrap();

        let good = store.migration_revisions(Some(i64::MAX), 8).await.unwrap();
        assert!(good.boundary.is_none());
        assert_eq!(
            good.predecessor.unwrap().0.authority_manifest_id(),
            parent.manifest_id
        );

        let mut pointer = store.load_pointer().await.unwrap();
        let mut manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
        manifest.committed_at_ms = parent.committed_at_ms - 1;
        let bytes = encode_envelope("control-mvp-manifest", &manifest).unwrap();
        pointer.manifest_checksum_sha256 = sha256_hex(&bytes);
        storage
            .put_raw(
                &store.paths.manifest_object(&manifest.manifest_id),
                bytes,
                WritePrecondition::None,
            )
            .await
            .unwrap();
        storage
            .put_raw(
                &store.paths.current_pointer(),
                encode_json(&pointer, "pointer").unwrap(),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        // The selected head is already below the lower bound. Its parent
        // would fall in the proof window and must still be checked.
        let selected = store
            .migration_revisions(Some(parent.committed_at_ms), 8)
            .await
            .unwrap();
        assert_eq!(selected.revisions.len(), 1);
        assert_eq!(
            selected.revisions[0].0.authority_manifest_id(),
            manifest.manifest_id
        );
        assert!(selected.predecessor.is_none());
        assert!(!selected.genesis);
        assert!(!selected.restore);
        assert_eq!(selected.boundary, Some("catalog_chronology_regressed"));
    }

    #[tokio::test]
    async fn migration_control_walk_does_not_cross_a_restore() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let checkpoint = store
            .checkpoint(CheckpointOptions::default().with_min_retention_seconds(60 * 24 * 60 * 60))
            .await
            .unwrap();
        let source = store
            .persist_checkpoint_reference(&checkpoint, Utc::now() + ChronoDuration::days(60))
            .await
            .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"later", Bytes::from_static(b"value"))
            .await
            .unwrap();
        txn.commit().await.unwrap();

        let participant = ControlMvpRestoreParticipant::new(store.clone());
        let identity =
            RestoreAttemptIdentity::new("rst_00000000000000000000000001", 1, "catalog").unwrap();
        let restore = participant
            .plan_restore(&source, &identity, Utc::now())
            .await
            .unwrap();
        assert!(matches!(
            participant
                .apply_restore(&restore, Utc::now())
                .await
                .unwrap(),
            RestoreParticipantInspection::Visible { .. }
        ));

        let selected = store.migration_revisions(Some(0), 8).await.unwrap();
        let [(token, stamp)] = selected.revisions.as_slice() else {
            panic!("the walk must stop at the restored revision");
        };
        assert!(
            token
                .authority_manifest_id()
                .starts_with(&restore_manifest_id_prefix(token.logical_sequence()))
        );
        assert!(!selected.genesis);
        assert_eq!(selected.boundary, Some("control_catalog_restore_boundary"));
        let after = store.migration_revisions(Some(stamp + 1), 8).await.unwrap();
        assert_eq!(after.revisions.len(), 1);
        assert_eq!(after.boundary, None);
    }

    #[tokio::test]
    async fn current_pointer_fences_cannot_precede_authenticated_manifest() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let mut pointer = store.load_pointer().await.unwrap();
        let mut manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
        manifest.reclamation_generation = 2;
        manifest.writer_epoch = 2;
        let bytes = encode_envelope("control-mvp-manifest", &manifest).unwrap();
        pointer.manifest_checksum_sha256 = sha256_hex(&bytes);
        storage
            .put_raw(
                &store.paths.manifest_object(&manifest.manifest_id),
                bytes,
                WritePrecondition::None,
            )
            .await
            .unwrap();
        for (writer, reclamation, valid) in [(3, 3, true), (1, 2, false), (2, 1, false)] {
            pointer.writer_epoch = writer;
            pointer.reclamation_generation = reclamation;
            storage
                .put_raw(
                    &store.paths.current_pointer(),
                    encode_json(&pointer, "pointer").unwrap(),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            assert_eq!(store.get(b"key").await.is_ok(), valid);
            assert_eq!(
                store
                    .clone()
                    .with_writer_epoch(writer)
                    .unwrap()
                    .begin_control_txn(TxnOptions::default())
                    .await
                    .is_ok(),
                valid
            );
        }
    }

    #[tokio::test]
    async fn current_pointer_sequence_must_match_authenticated_manifest() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let mut pointer = store.load_pointer().await.unwrap();
        pointer.logical_sequence += 1;
        storage
            .put_raw(
                &store.paths.current_pointer(),
                encode_json(&pointer, "pointer").unwrap(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(matches!(
            store.get(b"key").await,
            Err(CatalogError::InvariantViolation { .. })
        ));
        assert!(store.scan(ScanRequest::new(b"")).await.is_err());
        assert!(
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .is_err()
        );
        assert!(
            store
                .checkpoint(CheckpointOptions::default())
                .await
                .is_err()
        );
    }

    /// Format 9 stamps every committed manifest and transaction with the
    /// wall clock at rendering. The stamp is durable in the envelope payload
    /// (never a decode default) and a non-positive stamp fails closed.
    #[tokio::test]
    async fn committed_manifest_and_transaction_carry_wall_clock_stamps() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let staged_at_ms = cost::now().timestamp_millis();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        tx.commit().await.unwrap();
        let now_ms = cost::now().timestamp_millis();
        let pointer = store.load_pointer().await.unwrap();
        let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
        let tx_ref = manifest.tx_refs.last().unwrap().clone();
        let transaction = store.load_tx_metadata(&tx_ref).await.unwrap();
        for (artifact, stamp) in [
            ("manifest", manifest.committed_at_ms),
            ("transaction", transaction.committed_at_ms),
        ] {
            assert!(
                (staged_at_ms..=now_ms).contains(&stamp),
                "{artifact} stamp {stamp} is outside [{staged_at_ms}, {now_ms}]"
            );
        }
        let manifest_doc: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(&store.paths.manifest_object(&manifest.manifest_id))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest_doc["payload"]["committed_at_ms"].as_i64(),
            Some(manifest.committed_at_ms)
        );
        let tx_doc: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(&store.paths.tx_object(&tx_ref.tx_id))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            tx_doc["payload"]["committed_at_ms"].as_i64(),
            Some(transaction.committed_at_ms)
        );
        let mut unstamped_manifest = manifest.clone();
        unstamped_manifest.committed_at_ms = 0;
        assert!(matches!(
            unstamped_manifest.validate(&store.scope, &manifest.manifest_id),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let mut unstamped_tx = transaction.clone();
        unstamped_tx.committed_at_ms = 0;
        assert!(matches!(
            unstamped_tx.validate(&store.scope, &tx_ref),
            Err(CatalogError::InvariantViolation { .. })
        ));
    }

    /// Rewrites the first `format_version` of a JSON artifact to the retired
    /// format 7, leaving every other byte intact.
    fn downgrade_format_header(bytes: &Bytes) -> Bytes {
        let text = std::str::from_utf8(bytes).unwrap();
        let current = format!("\"format_version\":{CONTROL_MVP_FORMAT_VERSION}");
        assert!(
            text.contains(&current),
            "artifact carries the current format"
        );
        Bytes::from(text.replacen(&current, "\"format_version\":7", 1))
    }

    /// Authority format 9 replaces format 7 with no migration: a HEAD, manifest,
    /// transaction, or checkpoint envelope that still says `format_version: 7`
    /// must fail closed at every load boundary, and the payload validators must
    /// refuse the retired number outright.
    #[tokio::test]
    async fn format_seven_authority_artifacts_fail_closed() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        tx.commit().await.unwrap();
        let checkpoint_token = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let checkpoint = store.load_checkpoint(&checkpoint_token).await.unwrap();
        let mut pointer = store.load_pointer().await.unwrap();
        let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
        let tx_ref = manifest.tx_refs.last().unwrap().clone();

        // Payload validators refuse the retired format number.
        let mut stale_checkpoint = checkpoint.clone();
        stale_checkpoint.format_version = 7;
        assert!(matches!(
            stale_checkpoint.validate(&store.scope, &checkpoint.checkpoint_id),
            Err(CatalogError::InvariantViolation { .. })
        ));
        pointer.format_version = 7;
        assert!(matches!(
            pointer.validate(&store.scope),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let mut stale_manifest = manifest.clone();
        stale_manifest.format_version = 7;
        assert!(matches!(
            stale_manifest.validate(&store.scope, &stale_manifest.manifest_id),
            Err(CatalogError::InvariantViolation { .. })
        ));

        // A format-7 envelope header is refused before any payload is decoded.
        let tx_path = store.paths.tx_object(&tx_ref.tx_id);
        let stale_tx = downgrade_format_header(&storage.get_raw(&tx_path).await.unwrap());
        storage
            .put_raw(&tx_path, stale_tx.clone(), WritePrecondition::None)
            .await
            .unwrap();
        let stale_tx_ref = ControlMvpTxRef {
            size_bytes: stale_tx.len() as u64,
            checksum_sha256: sha256_hex(&stale_tx),
            ..tx_ref.clone()
        };
        assert!(matches!(
            store.load_tx_metadata_direct(&stale_tx_ref).await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));

        let manifest_path = store.paths.manifest_object(&manifest.manifest_id);
        let stale_manifest_bytes =
            downgrade_format_header(&storage.get_raw(&manifest_path).await.unwrap());
        storage
            .put_raw(
                &manifest_path,
                stale_manifest_bytes.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(matches!(
            store
                .load_manifest_with_expected_checksum(
                    &manifest.manifest_id,
                    Some(&sha256_hex(&stale_manifest_bytes)),
                )
                .await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));

        let checkpoint_path = store.paths.checkpoint_object(&checkpoint.checkpoint_id);
        let stale_checkpoint_bytes =
            downgrade_format_header(&storage.get_raw(&checkpoint_path).await.unwrap());
        assert!(matches!(
            decode_envelope_limited::<ControlMvpCheckpoint>(
                &stale_checkpoint_bytes,
                "control-mvp-checkpoint",
                MAX_CONTROL_JSON_BYTES,
                "control MVP checkpoint",
            ),
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));

        let head_path = store.paths.current_pointer();
        let stale_head = downgrade_format_header(&storage.get_raw(&head_path).await.unwrap());
        storage
            .put_raw(&head_path, stale_head, WritePrecondition::None)
            .await
            .unwrap();
        assert!(matches!(
            store.load_pinned_pointer().await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        assert!(matches!(
            store.get(b"key").await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
    }

    #[tokio::test]
    async fn retained_tokens_reject_coherently_replaced_roots() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        let token = tx.commit().await.unwrap().into_state_token();
        let mut manifest = store
            .load_manifest(token.authority_manifest_id())
            .await
            .unwrap();
        manifest.writer_epoch += 1;
        storage
            .put_raw(
                &store.paths.manifest_object(token.authority_manifest_id()),
                encode_envelope("control-mvp-manifest", &manifest).unwrap(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                store.read_at(token).await,
                Err(CatalogError::InvariantViolation { .. })
            ),
            "a self-checksummed replacement must not authenticate a historical root"
        );
    }

    fn encoded_test_segment() -> (Bytes, Bytes, ControlMvpSegmentRef, StateScope) {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let (bytes, index_bytes, reference) = encode_segment(
            "test-segment",
            ControlMvpSegmentLevel::L1,
            1,
            &scope,
            &[one_kv_row()],
            PRODUCTION_SEGMENT_LIMITS,
        )
        .expect("encode test segment");
        (bytes, index_bytes, reference, scope)
    }

    #[test]
    fn full_l1_decode_rejects_invalid_kv_metadata() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        for corruption in 0..3 {
            let mut first = one_kv_row();
            first.key = b"a".to_vec();
            let mut second = one_kv_row();
            second.key = b"b".to_vec();
            second.logical_ordinal = 1;
            match corruption {
                0 => first.origin_sequence = Some(1),
                1 => second.logical_ordinal = 0,
                _ => second.logical_ordinal = 2,
            }
            let (bytes, index, reference) = encode_segment(
                "metadata",
                ControlMvpSegmentLevel::L1,
                1,
                &scope,
                &[first, second],
                PRODUCTION_SEGMENT_LIMITS,
            )
            .unwrap();
            let rows = decode_segment_rows(&bytes, &index, &reference, &scope).unwrap();
            let state_ref = ControlMvpStateRef {
                state_id: reference.segment_id,
                logical_sequence: 1,
                segment_size_bytes: reference.segment_size_bytes,
                index_size_bytes: reference.index_size_bytes,
                checksum_sha256: reference.checksum_sha256,
                index_checksum_sha256: reference.index_checksum_sha256,
                min_key_hex: Some(hex::encode(b"a")),
                max_key_hex: Some(hex::encode(b"b")),
            };
            assert!(
                state_object_from_segment_rows(&state_ref, rows, &scope).is_err(),
                "corruption {corruption}"
            );
        }
    }

    #[test]
    fn block_container_uses_independent_bounded_files() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let rows = (0_u64..1024)
            .map(|ordinal| {
                let mut row = one_kv_row();
                row.key = format!("{ordinal:032}").into_bytes();
                row.value = Some(vec![42; 1024]);
                row.logical_ordinal = ordinal;
                row
            })
            .collect::<Vec<_>>();
        let (bytes, index_bytes, reference) = encode_segment(
            "blocks",
            ControlMvpSegmentLevel::L1,
            1,
            &scope,
            &rows,
            PRODUCTION_SEGMENT_LIMITS,
        )
        .unwrap();
        let directory: serde_json::Value = serde_json::from_slice(&index_bytes).unwrap();
        let blocks = directory["blocks"]
            .as_array()
            .expect("versioned block directory");
        assert!(blocks.len() >= 16);
        for block in blocks {
            let offset = usize::try_from(block["offset"].as_u64().unwrap()).unwrap();
            let length = usize::try_from(block["length"].as_u64().unwrap()).unwrap();
            assert!(length <= 256 * 1024);
            preflight_arrow_segment(&bytes[offset..offset + length]).unwrap();
        }
        assert_eq!(
            decode_segment_rows(&bytes, &index_bytes, &reference, &scope).unwrap(),
            rows
        );
    }

    #[test]
    fn bloom_has_no_false_negatives_and_bounded_false_positives() {
        let keys = (0..4096)
            .map(|i| format!("present-{i:024}").into_bytes())
            .collect::<Vec<_>>();
        let refs = keys.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let (mode, bits) = sized_bloom(&refs);
        assert_eq!(mode, BloomMode::Enabled);
        let bits = hex::decode(bits).unwrap();
        let may_match = |key: &[u8]| {
            bloom_positions(key, bits.len() * 8).all(|bit| bits[bit / 8] & (1 << (bit % 8)) != 0)
        };
        assert!(keys.iter().all(|key| may_match(key)));
        let false_positives = (0..100_000)
            .filter(|i| may_match(format!("absent--{i:024}").as_bytes()))
            .count();
        assert!(false_positives < 2000, "{false_positives} false positives");
        assert_eq!(sized_bloom(&[]), (BloomMode::Empty, String::new()));
        let too_many = vec![b"key".as_slice(); MAX_BLOOM_BYTES * 8 / 10 + 1];
        assert_eq!(sized_bloom(&too_many), (BloomMode::Disabled, String::new()));
    }

    #[test]
    fn blocks_reject_substitution_and_directory_span_corruption() {
        let (bytes, index_bytes, reference, scope) = encoded_test_segment();
        let index: ControlMvpSegmentIndex = decode_json(&index_bytes, "index").unwrap();
        for mutation in 0..6 {
            let mut corrupt = index.clone();
            match mutation {
                0 => corrupt.blocks[0].offset = 1,
                1 => corrupt.blocks[0].length = u64::MAX,
                2 => corrupt.blocks[0].row_count += 1,
                3 => corrupt.bloom_bits_hex.clear(),
                4 => corrupt.blocks[0].max_key_hex = Some(hex::encode(b"aaa")),
                _ => corrupt.blocks.push(corrupt.blocks[0].clone()),
            }
            assert!(validate_segment_directory(&corrupt).is_err());
        }
        let mut substituted = bytes.to_vec();
        substituted[20] ^= 1;
        assert!(decode_block_rows(&substituted, &index.blocks[0], "catalog").is_err());
        assert!(decode_block_rows(&bytes[..bytes.len() - 1], &index.blocks[0], "catalog").is_err());
        let mut appended = bytes.to_vec();
        appended.push(0);
        assert!(decode_block_rows(&appended, &index.blocks[0], "catalog").is_err());
        let mut replaced = reference;
        replaced.index_size_bytes += 1;
        assert!(decode_segment_rows(&bytes, &index_bytes, &replaced, &scope).is_err());
    }

    #[tokio::test]
    async fn token_equality_does_not_replace_digest_authentication() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        let token = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap()
            .into_state_token();
        let replacement = token.clone().with_manifest_witness("f".repeat(64));
        assert_eq!(token, replacement);
        assert!(matches!(
            store.read_at(replacement).await,
            Err(CatalogError::InvariantViolation { .. })
        ));
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let replacement = checkpoint.clone().with_checkpoint_witness("f".repeat(64));
        assert_eq!(checkpoint, replacement);
        assert!(matches!(
            store.read_checkpoint(replacement).await,
            Err(CatalogError::InvariantViolation { .. })
        ));
    }

    #[tokio::test]
    async fn l0_arrow_is_charged_before_fetching_against_the_shared_scan_budget() {
        let backend = PauseCheckpointPutBackend::new();
        let storage =
            ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("scoped storage");
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .expect("store");
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin");
        txn.put(b"catalog/a", Bytes::from_static(b"value"))
            .await
            .expect("put");
        let token = txn.commit().await.expect("commit").into_state_token();
        let manifest = store
            .load_manifest(token.authority_manifest_id())
            .await
            .expect("manifest");

        backend.reset_arrow_gets();
        let error = store
            .scan_manifest_page_with_arrow_budget(
                &manifest,
                ScanRequest::new(b"catalog/"),
                token,
                1,
            )
            .await
            .expect_err("the indexed L0 segment cannot fit the physical byte budget");
        assert!(matches!(
            error,
            CatalogError::MaintenanceBackpressure { .. }
        ));
        assert_eq!(
            0,
            backend.arrow_gets(),
            "the indexed segment size must be charged before its Arrow object is fetched"
        );
    }

    #[test]
    fn l1_row_byte_and_index_capacity_failures_are_typed_backpressure() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        for limits in [
            SegmentLimits {
                rows: 0,
                ..PRODUCTION_SEGMENT_LIMITS
            },
            SegmentLimits {
                bytes: 0,
                ..PRODUCTION_SEGMENT_LIMITS
            },
            SegmentLimits {
                index_bytes: 0,
                ..PRODUCTION_SEGMENT_LIMITS
            },
        ] {
            let error = encode_segment(
                "capacity",
                ControlMvpSegmentLevel::L1,
                1,
                &scope,
                &[one_kv_row()],
                limits,
            )
            .expect_err("required L1 capacity must fail closed");
            assert!(matches!(
                error,
                CatalogError::MaintenanceBackpressure { .. }
            ));
        }

        let l0_error = encode_segment(
            "oversized-input",
            ControlMvpSegmentLevel::L0,
            1,
            &scope,
            &[one_kv_row()],
            SegmentLimits {
                rows: 0,
                ..PRODUCTION_SEGMENT_LIMITS
            },
        )
        .expect_err("an individually oversized L0 mutation is invalid input");
        assert!(matches!(l0_error, CatalogError::Validation { .. }));
    }

    #[tokio::test]
    async fn l1_sharding_keeps_each_segment_below_half_capacity() {
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("scoped storage");
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .expect("store")
                .with_checkpoint_interval(NonZeroU64::new(2).expect("nonzero interval"))
                .with_segment_limits(SegmentLimits {
                    rows: 4,
                    ..PRODUCTION_SEGMENT_LIMITS
                });

        let mut seed = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin seed");
        seed.put(b"catalog/a", Bytes::from_static(b"a"))
            .await
            .expect("put a");
        seed.put(b"catalog/b", Bytes::from_static(b"b"))
            .await
            .expect("put b");
        seed.commit().await.expect("seed commit below L1 boundary");
        let mut candidate = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin candidate");
        candidate
            .delete(b"catalog/a")
            .await
            .expect("retain tombstone");
        candidate
            .put(b"catalog/c", Bytes::from_static(b"c"))
            .await
            .expect("put c");
        let outcome = candidate.commit().await.expect("publish sharded L1 state");
        let manifest = store
            .load_manifest(outcome.state_token().authority_manifest_id())
            .await
            .expect("load sharded manifest");
        assert_eq!(
            2,
            manifest.anchor_states.len(),
            "three retained rows at a two-row target require two ordered shards"
        );
        assert_eq!(None, store.get(b"catalog/a").await.expect("deleted a"));
        assert_eq!(
            Some(Bytes::from_static(b"b")),
            store.get(b"catalog/b").await.expect("retained b")
        );
        assert_eq!(
            Some(Bytes::from_static(b"c")),
            store.get(b"catalog/c").await.expect("inserted c")
        );
    }

    #[tokio::test]
    async fn individually_oversized_l1_row_precedes_every_candidate_artifact_write() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let (_bytes, probe_index, _reference) = encode_segment(
            &"x".repeat(256),
            ControlMvpSegmentLevel::L0,
            1,
            &scope,
            &[one_kv_row()],
            PRODUCTION_SEGMENT_LIMITS,
        )
        .expect("probe L0 index size");
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("scoped storage");
        let store = ControlMvpStateStore::new(storage, scope)
            .expect("store")
            .with_checkpoint_interval(NonZeroU64::new(2).expect("nonzero interval"))
            .with_segment_limits(SegmentLimits {
                index_bytes: probe_index.len(),
                ..PRODUCTION_SEGMENT_LIMITS
            });

        let mut seed = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin seed");
        seed.put(b"key", Bytes::from_static(b"value"))
            .await
            .expect("stage seed");
        seed.commit().await.expect("seed below L1 boundary");
        let head_before = store.current_state_token().await.expect("head before");
        let artifacts_before = backend
            .list("")
            .await
            .expect("inventory before")
            .into_iter()
            .map(|object| object.path)
            .collect::<BTreeSet<_>>();

        let mut candidate = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin candidate");
        candidate
            .put(b"key", Bytes::from_static(b"next"))
            .await
            .expect("stage candidate");
        let error = candidate
            .commit()
            .await
            .expect_err("one row cannot be split below the L1 target index budget");
        assert!(matches!(
            error,
            CatalogError::MaintenanceBackpressure { .. }
        ));
        assert_eq!(
            head_before,
            store.current_state_token().await.expect("head")
        );
        assert_eq!(
            artifacts_before,
            backend
                .list("")
                .await
                .expect("inventory after")
                .into_iter()
                .map(|object| object.path)
                .collect::<BTreeSet<_>>(),
            "known capacity failure must precede transaction, L0, L1, manifest, and head writes"
        );
    }

    #[tokio::test]
    async fn transaction_lineage_crosses_equivalent_maintenance_manifests() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("scoped storage");
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("store");
        for sequence in 1..=16_u64 {
            let mut txn = store
                .begin_control_txn(TxnOptions::default())
                .await
                .expect("begin transaction");
            txn.put(b"catalog/hot", Bytes::from(sequence.to_be_bytes().to_vec()))
                .await
                .expect("stage write");
            txn.commit().await.expect("commit write");
        }
        let source_token = store.current_state_token().await.expect("source token");
        let source_manifest = store
            .load_manifest(source_token.authority_manifest_id())
            .await
            .expect("source manifest");
        let planned = source_manifest.tx_refs[0].clone();
        ControlMvpMaintenanceWorker::new(storage, scope)
            .expect("maintenance worker")
            .test_consolidate_pending(DurableAuthorityBinding::new([17; 32]))
            .await
            .expect("maintenance")
            .expect("selected layout");
        let current = store.load_current_base_state().await.expect("current base");
        assert!(
            store
                .tx_in_lineage(&current, &planned)
                .await
                .expect("lineage lookup"),
            "physical-only publication must retain logical transaction lineage"
        );
    }

    #[tokio::test]
    async fn released_external_pin_cannot_revive_still_present_checkpoint_bytes() {
        use crate::workspace_snapshot::{
            decode_retention_pin_revision, retention_pin_revision_path,
        };
        let (storage, store, reference) = externally_pinned_checkpoint().await;
        let pin_id = "pin_00000000000000000000000001";
        let pin = decode_retention_pin_revision(
            &storage
                .get_raw(&retention_pin_revision_path(pin_id, 1).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        publish_test_pin(
            &storage,
            &pin.release(2, Utc::now() + ChronoDuration::days(32))
                .unwrap(),
        )
        .await;
        let now = Utc::now() + ChronoDuration::days(33);
        assert!(
            storage
                .head_raw(reference.checkpoint_path().unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .resolve_persisted_reference_at(&reference, now)
                .await
                .is_err()
        );
        let token = store
            .token(
                reference.manifest_id().to_string(),
                reference.logical_sequence(),
            )
            .with_manifest_witness(
                reference
                    .manifest_sha256()
                    .strip_prefix("sha256:")
                    .unwrap()
                    .to_string(),
            );
        assert!(
            store
                .validate_state_token_protection(&token, now)
                .await
                .is_err(),
            "released external evidence cannot renew an expired state token"
        );
        let worker =
            ControlMvpMaintenanceWorker::new(storage.clone(), store.scope.clone()).unwrap();
        let plan = worker.plan_gc_at(now, Vec::new()).await.unwrap();
        assert!(
            plan.candidates()
                .iter()
                .any(|candidate| Some(candidate.path()) == reference.checkpoint_path())
        );
        worker.collect_gc_at(now, Vec::new()).await.unwrap();
        assert!(
            storage
                .head_raw(reference.checkpoint_path().unwrap())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn retained_export_independently_protects_authority_across_selector_pages() {
        use crate::workspace_snapshot::{
            ExportManifest, RelocationPolicy, RequiredObject, RequiredObjectKind,
            RetentionPinRevision, RetentionTarget, decode_retention_pin_revision,
            decode_workspace_snapshot, encode_export_manifest, export_record_path,
            retention_pin_revision_path, snapshot_record_path,
        };
        let (storage, store, reference) = externally_pinned_checkpoint().await;
        let snapshot_id = "snap_00000000000000000000000001";
        let source_pin = "pin_00000000000000000000000001";
        let export_id = "exp_00000000000000000000000001";
        let export_pin = "pin_00000000000000000000000002";
        let snapshot_path = snapshot_record_path(snapshot_id).unwrap();
        let bytes = storage.get_raw(&snapshot_path).await.unwrap();
        let snapshot = decode_workspace_snapshot(&bytes).unwrap();
        let export = ExportManifest::new(
            export_id,
            export_pin,
            snapshot_id,
            source_pin,
            snapshot.scope().clone(),
            snapshot.created_at(),
            snapshot.retained_until(),
            snapshot.domains().to_vec(),
            Vec::new(),
            snapshot.event_archives().to_vec(),
            vec![
                RequiredObject::new(
                    snapshot_path,
                    u64::try_from(bytes.len()).unwrap(),
                    RequiredObjectKind::SnapshotRecord,
                    prefixed_sha256(&bytes),
                )
                .unwrap(),
            ],
            Vec::new(),
            RelocationPolicy::relative_to_caller_export_root(),
        )
        .unwrap();
        storage
            .put_raw(
                &export_record_path(export_id).unwrap(),
                Bytes::from(encode_export_manifest(&export).unwrap()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        publish_test_pin(
            &storage,
            &RetentionPinRevision::new(
                export_pin,
                1,
                RetentionTarget::export(export_id).unwrap(),
                snapshot.created_at(),
                snapshot.retained_until(),
                None,
            )
            .unwrap(),
        )
        .await;
        let pin = decode_retention_pin_revision(
            &storage
                .get_raw(&retention_pin_revision_path(source_pin, 1).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        publish_test_pin(
            &storage,
            &pin.release(2, Utc::now() + ChronoDuration::days(1))
                .unwrap(),
        )
        .await;
        // Fill a selector-inventory page with unselected revision objects.
        for ordinal in 0..260 {
            storage
                .put_raw(
                    &format!(
                        "retention/pins/pin_00000000000000000000000000/revisions/{ordinal:020}.json"
                    ),
                    Bytes::new(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        let now = Utc::now() + ChronoDuration::days(31);
        let worker = ControlMvpMaintenanceWorker::new(storage, store.scope.clone()).unwrap();
        worker.collect_gc_at(now, Vec::new()).await.unwrap();
        assert_eq!(
            store
                .resolve_persisted_reference_at(&reference, now)
                .await
                .unwrap()
                .get(b"historical")
                .await
                .unwrap(),
            Some(Bytes::from_static(b"retained"))
        );
    }

    async fn publish_test_pin(
        storage: &ScopedStorage,
        pin: &crate::workspace_snapshot::RetentionPinRevision,
    ) {
        use crate::workspace_snapshot::{
            RetentionPinLatest, encode_retention_pin_latest, encode_retention_pin_revision,
            retention_pin_latest_path, retention_pin_revision_path,
        };
        let bytes = Bytes::from(encode_retention_pin_revision(pin).unwrap());
        let path = retention_pin_revision_path(pin.pin_id(), pin.revision()).unwrap();
        let latest =
            RetentionPinLatest::new(pin.pin_id(), pin.revision(), &path, prefixed_sha256(&bytes))
                .unwrap();
        storage
            .put_raw(&path, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        storage
            .put_raw(
                &retention_pin_latest_path(pin.pin_id()).unwrap(),
                Bytes::from(encode_retention_pin_latest(&latest).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn active_external_pin_protects_checkpoint_closure_after_intrinsic_expiry() {
        let (storage, store, reference) = externally_pinned_checkpoint().await;
        let now = Utc::now() + ChronoDuration::days(31);
        let token = store
            .token(
                reference.manifest_id().to_string(),
                reference.logical_sequence(),
            )
            .with_manifest_witness(
                reference
                    .manifest_sha256()
                    .strip_prefix("sha256:")
                    .unwrap()
                    .to_string(),
            );
        store
            .validate_state_token_protection(&token, now)
            .await
            .expect("active external pin also protects the exact historical state token");
        let worker =
            ControlMvpMaintenanceWorker::new(storage.clone(), store.scope.clone()).unwrap();
        let checkpoint_path = reference.checkpoint_path().unwrap();
        let plan = worker.plan_gc_at(now, Vec::new()).await.unwrap();
        assert!(
            !plan
                .candidates()
                .iter()
                .any(|candidate| candidate.path() == checkpoint_path),
            "active workspace pin must protect checkpoint beyond its intrinsic lifetime"
        );
        worker.collect_gc_at(now, Vec::new()).await.unwrap();
        let reader = store
            .resolve_persisted_reference_at(&reference, now)
            .await
            .unwrap();
        assert_eq!(
            reader.get(b"historical").await.unwrap(),
            Some(Bytes::from_static(b"retained"))
        );
    }

    #[tokio::test]
    async fn malformed_external_pin_aborts_control_gc_before_any_delete() {
        let (storage, store, _reference) = externally_pinned_checkpoint().await;
        let selector =
            crate::workspace_snapshot::retention_pin_latest_path("pin_00000000000000000000000001")
                .unwrap();
        storage
            .put_raw(
                &selector,
                Bytes::from_static(b"corrupt"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let before = storage
            .list_meta(&format!("{}/", store.paths.base_prefix()))
            .await
            .unwrap();
        let worker =
            ControlMvpMaintenanceWorker::new(storage.clone(), store.scope.clone()).unwrap();
        assert!(
            worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(31), Vec::new())
                .await
                .is_err(),
            "invalid retained-root evidence must deny reclamation"
        );
        let after = storage
            .list_meta(&format!("{}/", store.paths.base_prefix()))
            .await
            .unwrap();
        assert_eq!(before.len(), after.len());
    }

    async fn externally_pinned_checkpoint() -> (
        ScopedStorage,
        ControlMvpStateStore,
        PersistedAuthorityReference,
    ) {
        use crate::workspace_snapshot::{
            DomainAuthorityReference, DomainEventArchive, RetentionPinLatest, RetentionPinRevision,
            RetentionTarget, WorkspaceScope, WorkspaceSnapshot, encode_retention_pin_latest,
            encode_retention_pin_revision, encode_workspace_snapshot, retention_pin_latest_path,
            retention_pin_revision_path, snapshot_record_path,
        };
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap()
        .with_checkpoint_interval(NonZeroU64::new(1).unwrap());
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"historical", Bytes::from_static(b"retained"))
            .await
            .unwrap();
        txn.commit().await.unwrap();
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let created = Utc::now();
        let deadline = created + ChronoDuration::days(60);
        let reference = store
            .persist_checkpoint_reference(&checkpoint, deadline)
            .await
            .unwrap();
        let scope = WorkspaceScope::new("tenant", "workspace").unwrap();
        let snapshot_id = "snap_00000000000000000000000001";
        let pin_id = "pin_00000000000000000000000001";
        let snapshot = WorkspaceSnapshot::new(
            snapshot_id,
            pin_id,
            scope.clone(),
            created,
            deadline,
            None,
            vec![DomainAuthorityReference::new("catalog", scope, reference.clone()).unwrap()],
            Vec::new(),
            vec![DomainEventArchive::empty("catalog").unwrap()],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let pin = RetentionPinRevision::new(
            pin_id,
            1,
            RetentionTarget::snapshot(snapshot_id).unwrap(),
            created,
            deadline,
            None,
        )
        .unwrap();
        let revision = Bytes::from(encode_retention_pin_revision(&pin).unwrap());
        let revision_path = retention_pin_revision_path(pin_id, 1).unwrap();
        let selector =
            RetentionPinLatest::new(pin_id, 1, &revision_path, prefixed_sha256(&revision)).unwrap();
        // This fixture installs already-published retained-root evidence. Service
        // tests cover its coordinated publication; these tests exercise readers/GC.
        for (path, bytes) in [
            (
                snapshot_record_path(snapshot_id).unwrap(),
                Bytes::from(encode_workspace_snapshot(&snapshot).unwrap()),
            ),
            (revision_path, revision),
            (
                retention_pin_latest_path(pin_id).unwrap(),
                Bytes::from(encode_retention_pin_latest(&selector).unwrap()),
            ),
        ] {
            storage
                .put_raw(&path, bytes, WritePrecondition::DoesNotExist)
                .await
                .unwrap();
        }
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.delete(b"historical").await.unwrap();
        txn.commit().await.unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        (storage, store, reference)
    }

    #[tokio::test]
    async fn late_maintenance_recovery_reauthenticates_after_waiting_for_gc() {
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
        for _ in 0..16 {
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
        }
        let worker = DurableMaintenanceWorker::new(
            storage.clone(),
            scope.clone(),
            DurableAuthorityBinding::new([31; 32]),
        )
        .unwrap();
        let now = Utc::now();
        let plan = worker.prepare_at(now).await.unwrap().unwrap();
        worker.start_at(&plan, now).await.unwrap();
        let pin_paths = storage
            .list_meta("retention/pins/")
            .await
            .unwrap()
            .into_iter()
            .map(|object| object.path.to_string())
            .collect::<Vec<_>>();
        assert!(!pin_paths.is_empty());
        *backend.gate_path.lock().unwrap() = RETENTION_GC_LOCK_PATH.into();
        let (reached, release) = backend.arm();
        let expired = now + ChronoDuration::days(9);
        let id = plan.job_id().clone();
        let recovery =
            tokio::spawn(async move { worker.recover_activation_at(&id, expired).await });
        // The backend pauses the lock PUT after the descriptor and every plan page
        // have been read, but before recovery owns retention coordination.
        reached.await.unwrap();
        let collector = ControlMvpMaintenanceWorker::new(storage.clone(), scope).unwrap();
        let mut cursor = None;
        loop {
            let page = collector
                .collect_gc_page_at(expired, Vec::new(), cursor.as_deref())
                .await
                .unwrap();
            cursor = page.continuation().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        for path in &pin_paths {
            assert!(storage.head_raw(path).await.unwrap().is_none());
        }
        let descriptor = format!(
            "{}/maintenance/{}/descriptor.json",
            store.paths.base_prefix(),
            plan.job_id().as_str()
        );
        assert!(storage.head_raw(&descriptor).await.unwrap().is_none());
        release.send(()).unwrap();
        assert!(recovery.await.unwrap().is_err());
        for path in &pin_paths {
            assert!(
                storage.head_raw(path).await.unwrap().is_none(),
                "recovery published a pin after GC removed its authenticated plan"
            );
        }
    }

    #[tokio::test]
    async fn maintenance_crossing_reclamation_fence_regenerates_outputs() {
        for after in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
            for ordinal in 0..L0_MAINTENANCE_INTENT_THRESHOLD {
                let mut txn = store
                    .begin_control_txn(TxnOptions::default())
                    .await
                    .unwrap();
                txn.put(b"key", Bytes::from(ordinal.to_string()))
                    .await
                    .unwrap();
                txn.commit().await.unwrap();
            }
            let before = store.load_pointer().await.unwrap();
            *backend.gate_path.lock().unwrap() = "/manifests/".to_string();
            backend.pause_after_put.store(after, Ordering::SeqCst);
            let (reached, release) = backend.arm();
            let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope.clone()).unwrap();
            let maintenance = tokio::spawn(async move {
                worker
                    .test_consolidate_pending(DurableAuthorityBinding::new([17; 32]))
                    .await
            });
            reached.await.unwrap();
            let prior_outputs = storage
                .list_meta(&format!("{}/segments/l1/", store.paths.base_prefix()))
                .await
                .unwrap()
                .into_iter()
                .map(|object| object.path.to_string())
                .collect::<BTreeSet<_>>();
            assert!(!prior_outputs.is_empty());
            // Force an eligible deletion while the maintenance pin is still live.
            // At 31 days the fixed job evidence is correctly collectible and cannot
            // authorize an automatic retry of the missing job.
            storage
                .put_raw(
                    &store.paths.state_object("reclamation-fence-orphan"),
                    Bytes::from_static(b"orphan"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            let collector = ControlMvpMaintenanceWorker::new(storage, scope).unwrap();
            collector
                .collect_gc_at(
                    Utc::now() + ChronoDuration::days(7) + ChronoDuration::hours(1),
                    Vec::new(),
                )
                .await
                .unwrap();
            release.send(()).unwrap();
            maintenance
                .await
                .unwrap()
                .unwrap()
                .expect("regenerated maintenance publishes");
            let selected = store.load_pointer().await.unwrap();
            assert_eq!(selected.reclamation_generation, 1);
            assert_eq!(selected.logical_sequence, before.logical_sequence);
            assert_eq!(selected.writer_epoch, before.writer_epoch);
            let manifest = store.load_manifest_for_pointer(&selected).await.unwrap();
            assert_eq!(manifest.reclamation_generation, 1);
            assert!(manifest.base_states.iter().all(|reference| {
                !prior_outputs.contains(&store.paths.state_object(&reference.state_id))
            }));
            assert_eq!(store.get(b"key").await.unwrap(), Some(Bytes::from("15")));
        }
    }

    #[tokio::test]
    async fn restore_crossing_reclamation_fence_is_superseded() {
        for after in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            let checkpoint = store
                .checkpoint(
                    CheckpointOptions::default().with_min_retention_seconds(60 * 24 * 60 * 60),
                )
                .await
                .unwrap();
            let source = store
                .persist_checkpoint_reference(&checkpoint, Utc::now() + ChronoDuration::days(60))
                .await
                .unwrap();
            let mut txn = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            txn.put(b"live", Bytes::from_static(b"current"))
                .await
                .unwrap();
            let current = txn.commit().await.unwrap().state_token().clone();
            let participant = ControlMvpRestoreParticipant::new(store.clone());
            let identity =
                RestoreAttemptIdentity::new("rst_00000000000000000000000001", 1, "catalog")
                    .unwrap();
            let plan = participant
                .plan_restore(&source, &identity, Utc::now())
                .await
                .unwrap();
            storage
                .put_raw(
                    &store.paths.tx_object("orphan"),
                    Bytes::new(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            *backend.gate_path.lock().unwrap() = "/transactions/".to_string();
            backend.pause_after_put.store(after, Ordering::SeqCst);
            let (reached, release) = backend.arm();
            let restore =
                tokio::spawn(async move { participant.apply_restore(&plan, Utc::now()).await });
            reached.await.unwrap();
            let collector = ControlMvpMaintenanceWorker::new(storage, scope).unwrap();
            collector
                .collect_gc_at(Utc::now() + ChronoDuration::days(31), Vec::new())
                .await
                .unwrap();
            release.send(()).unwrap();
            assert!(matches!(
                restore.await.unwrap().unwrap(),
                RestoreParticipantInspection::Superseded
            ));
            assert_eq!(store.current_state_token().await.unwrap(), current);
            assert_eq!(
                store.get(b"live").await.unwrap(),
                Some(Bytes::from_static(b"current"))
            );
            let fresh = ControlMvpRestoreParticipant::new(store.clone())
                .plan_restore(&source, &identity, Utc::now())
                .await
                .unwrap();
            assert!(matches!(
                ControlMvpRestoreParticipant::new(store)
                    .apply_restore(&fresh, Utc::now())
                    .await
                    .unwrap(),
                RestoreParticipantInspection::Visible { .. }
            ));
        }
    }

    /// The restore notice recogniser trusts only the authenticated root the
    /// record was read at: a record without one, with one older than the
    /// result sequence, or with one of another scope is an invariant
    /// violation, while the record read from the outbox resolves.
    #[tokio::test]
    async fn restore_notice_recognition_requires_the_authenticated_root_it_was_read_at() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope).unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"key", Bytes::from_static(b"v1")).await.unwrap();
        txn.commit().await.unwrap();
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let source = store
            .persist_checkpoint_reference(&checkpoint, Utc::now() + ChronoDuration::hours(1))
            .await
            .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"key", Bytes::from_static(b"v2")).await.unwrap();
        let before_restore = txn.commit().await.unwrap().state_token().clone();
        let participant = ControlMvpRestoreParticipant::new(store.clone());
        let plan = participant
            .plan_restore(
                &source,
                &RestoreAttemptIdentity::new("rst_00000000000000000000000401", 1, "catalog")
                    .unwrap(),
                Utc::now(),
            )
            .await
            .unwrap();
        participant.apply_restore(&plan, Utc::now()).await.unwrap();
        let notice = store
            .current_projection_outbox()
            .await
            .unwrap()
            .into_iter()
            .find(|record| {
                record
                    .record_id()
                    .starts_with(RESTORE_NOTICE_RECORD_ID_PREFIX)
            })
            .unwrap();
        assert!(
            store
                .resolve_restore_notice_source(&notice)
                .await
                .unwrap()
                .is_some()
        );

        let other = ControlMvpStateStore::new(
            storage,
            StateScope::new("tenant", "workspace", "orchestration"),
        )
        .unwrap();
        // Enough commits that the foreign root is not older than the result,
        // so only its scope refutes it.
        let mut foreign_root = None;
        for _ in 0..3 {
            foreign_root = Some(
                other
                    .begin_control_txn(TxnOptions::default())
                    .await
                    .unwrap()
                    .commit()
                    .await
                    .unwrap()
                    .state_token()
                    .clone(),
            );
        }
        let foreign_root = foreign_root.unwrap();
        // The restore committed right after `before_restore`.
        assert!(foreign_root.logical_sequence() > before_restore.logical_sequence());
        for (root, reason) in [
            (None, "no authenticated observed root"),
            (
                Some(before_restore),
                "newer than the authenticated root it was read at",
            ),
            (Some(foreign_root), "observed root belongs to another scope"),
        ] {
            let mut forged = notice.clone();
            forged.observed_root = root;
            let error = store
                .resolve_restore_notice_source(&forged)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    &error,
                    CatalogError::InvariantViolation { message } if message.contains(reason)
                ),
                "expected an invariant violation naming {reason:?}, got {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn frozen_operation_retry_after_head_only_change_gets_fresh_artifact_identity() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let options = TxnOptions::default().with_operation_id("frozen-command");
        let stale = store.begin_control_txn(options.clone()).await.unwrap();
        let old_id = stale.tx_id.clone();
        let claimed = store.claim_writer_authority().await.unwrap();
        assert!(stale.commit().await.is_err());
        let fresh = claimed.begin_control_txn(options).await.unwrap();
        assert_ne!(
            old_id, fresh.tx_id,
            "identities bind the exact HEAD, not only its sequence and generation"
        );
        fresh.commit().await.unwrap();
    }

    #[tokio::test]
    async fn reclamation_fence_racing_authority_invalidates_the_deletion_plan() {
        for after in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            let orphan = store.paths.tx_object("orphan");
            storage
                .put_raw(&orphan, Bytes::new(), WritePrecondition::DoesNotExist)
                .await
                .unwrap();
            *backend.gate_path.lock().unwrap() = "/head/current.json".to_string();
            backend.pause_after_put.store(after, Ordering::SeqCst);
            let (reached, release) = backend.arm();
            let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope).unwrap();
            let collector = tokio::spawn(async move {
                worker
                    .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                    .await
            });
            reached.await.unwrap();
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            release.send(()).unwrap();
            assert!(matches!(
                collector.await.unwrap(),
                Err(CatalogError::CasFailed { .. })
            ));
            assert!(storage.head_raw(&orphan).await.unwrap().is_some());
        }
    }

    #[tokio::test]
    async fn delayed_delete_with_concurrent_commit_aborts_remaining_page_and_restarts() {
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        for id in ["orphan-a", "orphan-b"] {
            storage
                .put_raw(
                    &store.paths.tx_object(id),
                    Bytes::new(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        let (reached_tx, reached) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *backend.delete_gate.lock().unwrap() = Some((reached_tx, release_rx));
        let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope.clone()).unwrap();
        let collector = tokio::spawn(async move {
            worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                .await
        });
        reached.await.unwrap();
        let mut fresh = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        fresh
            .put(b"live", Bytes::from_static(b"after fence"))
            .await
            .unwrap();
        let acknowledged = fresh.commit().await.unwrap().state_token().clone();
        release.send(()).unwrap();
        assert!(matches!(
            collector.await.unwrap(),
            Err(CatalogError::CasFailed { .. })
        ));
        assert!(
            storage
                .head_raw(&store.paths.tx_object("orphan-a"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            storage
                .head_raw(&store.paths.tx_object("orphan-b"))
                .await
                .unwrap()
                .is_some()
        );
        let restarted = ControlMvpMaintenanceWorker::new(storage, scope).unwrap();
        assert_eq!(
            restarted
                .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                .await
                .unwrap()
                .objects_deleted(),
            1
        );
        assert_eq!(store.current_state_token().await.unwrap(), acknowledged);
        assert_eq!(
            store.get(b"live").await.unwrap(),
            Some(Bytes::from_static(b"after fence"))
        );
    }

    #[tokio::test]
    async fn persisted_reference_preparation_rejects_an_unpublished_manifest() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope).unwrap();
        let token = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap()
            .state_token()
            .clone();
        let mut manifest = store
            .load_manifest(token.authority_manifest_id())
            .await
            .unwrap();
        manifest.manifest_id = "unpublished-manifest".to_string();
        let bytes = encode_envelope_limited(
            "control-mvp-manifest",
            &manifest,
            MAX_CONTROL_JSON_BYTES,
            "unpublished manifest",
        )
        .unwrap();
        storage
            .put_raw(
                &store.paths.manifest_object(&manifest.manifest_id),
                bytes,
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let unacknowledged = store.token(manifest.manifest_id, manifest.logical_sequence);
        assert!(
            store
                .persist_state_reference(&unacknowledged, Utc::now() + ChronoDuration::days(1))
                .await
                .is_err(),
            "staging an artifact is not publication of a retained authority"
        );
    }

    #[tokio::test]
    async fn expired_checkpoint_cannot_be_revived_by_preparing_a_longer_reference() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let reference = store
            .persist_checkpoint_reference(&checkpoint, Utc::now() + ChronoDuration::days(60))
            .await
            .unwrap();
        assert!(
            store
                .resolve_persisted_reference_at(&reference, Utc::now() + ChronoDuration::days(31))
                .await
                .is_err(),
            "a prepared reference is not a durable extension of checkpoint protection"
        );
    }

    #[tokio::test]
    async fn reclamation_fence_rejects_commit_paused_before_and_after_artifact_put() {
        for after in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            let mut stale = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            stale
                .put(b"key", Bytes::from_static(b"stale"))
                .await
                .unwrap();
            let old_id = stale.tx_id.clone();
            storage
                .put_raw(
                    &store.paths.tx_object("orphan"),
                    Bytes::new(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            *backend.gate_path.lock().unwrap() = "/transactions/".to_string();
            backend.pause_after_put.store(after, Ordering::SeqCst);
            let (reached, release) = backend.arm();
            let task = tokio::spawn(stale.commit());
            reached.await.unwrap();
            let worker = ControlMvpMaintenanceWorker::new(storage, scope).unwrap();
            worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                .await
                .unwrap();
            release.send(()).unwrap();
            assert!(matches!(
                task.await.unwrap(),
                Err(CatalogError::CasFailed { .. })
            ));
            let fresh = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            assert!(old_id.ends_with("-rg-00000000000000000000"));
            assert!(fresh.tx_id.ends_with("-rg-00000000000000000001"));
            fresh.commit().await.unwrap();
            assert_eq!(store.get(b"key").await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn reclamation_fence_lost_response_requires_exact_readback_before_delete() {
        for fail_readback in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            let orphan = store.paths.tx_object("orphan");
            storage
                .put_raw(&orphan, Bytes::new(), WritePrecondition::DoesNotExist)
                .await
                .unwrap();
            backend.lose_head_response.store(true, Ordering::SeqCst);
            backend
                .fail_fence_readback
                .store(fail_readback, Ordering::SeqCst);
            let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope).unwrap();
            let result = worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                .await;
            assert!(
                !backend.lose_head_response.load(Ordering::SeqCst),
                "the lost fence response must fire (fail_readback={fail_readback})"
            );
            assert_eq!(result.is_err(), fail_readback);
            assert_eq!(
                storage.head_raw(&orphan).await.unwrap().is_some(),
                fail_readback
            );
        }
    }

    #[tokio::test]
    async fn reclamation_generation_exhaustion_never_authorizes_delete() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let mut pointer = store.load_pointer().await.unwrap();
        pointer.reclamation_generation = u64::MAX;
        let bytes = encode_json(&pointer, "exhausted head").unwrap();
        storage
            .put_raw(
                &store.paths.current_pointer(),
                bytes.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let orphan = store.paths.tx_object("orphan");
        storage
            .put_raw(&orphan, Bytes::new(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope).unwrap();
        assert!(
            worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                .await
                .is_err()
        );
        assert!(storage.head_raw(&orphan).await.unwrap().is_some());
        assert_eq!(
            storage
                .get_raw(&store.paths.current_pointer())
                .await
                .unwrap(),
            bytes
        );
    }

    #[tokio::test]
    async fn reclamation_fence_invalidates_prepared_commit_without_changing_authority() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")
            .expect("storage");
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("store");
        let mut initial = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        initial
            .put(b"live", Bytes::from_static(b"before"))
            .await
            .unwrap();
        let token = initial.commit().await.unwrap().state_token().clone();
        let before = store.load_pointer().await.unwrap();
        let mut stale = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        stale
            .put(b"live", Bytes::from_static(b"stale"))
            .await
            .unwrap();
        storage
            .put_raw(
                &store.paths.tx_object("orphan"),
                Bytes::new(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let worker = ControlMvpMaintenanceWorker::new(storage.clone(), scope).unwrap();
        assert_eq!(
            worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
                .await
                .unwrap()
                .objects_deleted(),
            1
        );
        assert!(
            matches!(stale.commit().await, Err(CatalogError::CasFailed { .. })),
            "a transaction prepared before reclamation must rerun from the fenced HEAD"
        );
        assert_eq!(store.current_state_token().await.unwrap(), token);
        let after = store.load_pointer().await.unwrap();
        assert_eq!(before.writer_epoch, after.writer_epoch);
        assert_eq!(
            store.get(b"live").await.unwrap(),
            Some(Bytes::from_static(b"before"))
        );
        let mut fresh = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        fresh
            .put(b"live", Bytes::from_static(b"after"))
            .await
            .unwrap();
        fresh.commit().await.unwrap();
        assert_eq!(
            store.get(b"live").await.unwrap(),
            Some(Bytes::from_static(b"after"))
        );
    }

    #[tokio::test]
    async fn stale_gc_epoch_recovery_cannot_reenable_pre_fence_candidates() {
        use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let mut stale = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        stale
            .put(b"catalog/live", Bytes::from_static(b"stale"))
            .await
            .unwrap();
        let orphan = store.paths.tx_object("orphan-before-recovery");
        storage
            .put_raw(&orphan, Bytes::new(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *backend.delete_gate.lock().unwrap() = Some((reached_tx, release_rx));
        let first = ControlMvpMaintenanceWorker::new(storage.clone(), scope.clone()).unwrap();
        let now = Utc::now() + ChronoDuration::days(8);
        let first_task = tokio::spawn(async move { first.collect_gc_at(now, Vec::new()).await });
        reached_rx.await.unwrap();
        assert_eq!(
            store.load_pointer().await.unwrap().reclamation_generation,
            1
        );

        // Advance the fixture's durable epoch clock and expire its lease without
        // completing the already-issued DELETE. A later collector may adopt it.
        let mut epoch: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap(),
        )
        .unwrap();
        epoch["started_at"] = serde_json::to_value(Utc::now() - ChronoDuration::hours(1)).unwrap();
        storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                Bytes::from(serde_json::to_vec(&epoch).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        storage.delete(RETENTION_GC_LOCK_PATH).await.unwrap();
        let restarted = ControlMvpMaintenanceWorker::new(storage.clone(), scope).unwrap();
        assert_eq!(
            restarted
                .collect_gc_at(now, Vec::new())
                .await
                .unwrap()
                .objects_deleted(),
            1
        );
        assert_eq!(
            store.load_pointer().await.unwrap().reclamation_generation,
            2
        );
        assert!(matches!(
            stale.commit().await,
            Err(CatalogError::CasFailed { .. })
        ));
        let mut fresh = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        fresh
            .put(b"catalog/live", Bytes::from_static(b"fresh"))
            .await
            .unwrap();
        let selected = fresh.commit().await.unwrap().state_token().clone();
        release_tx.send(()).unwrap();
        assert!(
            first_task.await.unwrap().is_err(),
            "the old collector cannot settle the adopted epoch"
        );
        assert_eq!(store.current_state_token().await.unwrap(), selected);
        assert_eq!(
            store.get(b"catalog/live").await.unwrap(),
            Some(Bytes::from_static(b"fresh"))
        );
        assert!(storage.head_raw(&orphan).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn control_gc_deletes_only_aged_unreachable_artifacts() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("scoped storage");
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("store");
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin transaction");
        txn.put(b"catalog/live", Bytes::from_static(b"value"))
            .await
            .expect("stage write");
        let live = txn.commit().await.expect("commit live state");
        let paths = store.paths();
        let orphan_path = paths.tx_object("tx-orphan");
        storage
            .put_raw(
                &orphan_path,
                Bytes::from_static(b"orphan"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed orphan");

        let worker =
            ControlMvpMaintenanceWorker::new(storage.clone(), scope).expect("maintenance worker");
        let now = Utc::now() + ChronoDuration::days(8);
        let plan = worker.plan_gc_at(now, Vec::new()).await.expect("plan GC");
        assert_eq!(
            vec![orphan_path.as_str()],
            plan.candidates()
                .iter()
                .map(ControlMvpGcCandidate::path)
                .collect::<Vec<_>>()
        );
        assert!(
            !plan.candidates().iter().any(|candidate| candidate.path()
                == paths.manifest_object(live.state_token().authority_manifest_id())),
            "current authority closure is retained regardless of age"
        );

        let outcome = worker
            .collect_gc_at(now, Vec::new())
            .await
            .expect("collect GC");
        assert_eq!(1, outcome.objects_deleted());
        assert!(
            storage
                .head_raw(&orphan_path)
                .await
                .expect("head")
                .is_none()
        );
        assert_eq!(
            Some(Bytes::from_static(b"value")),
            store.get(b"catalog/live").await.expect("read live state")
        );
    }

    #[tokio::test]
    async fn control_gc_honors_checkpoint_retention_above_thirty_day_floor() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("scoped storage");
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("store");
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin transaction");
        txn.put(b"catalog/live", Bytes::from_static(b"value"))
            .await
            .expect("stage write");
        txn.commit().await.expect("commit live state");
        let checkpoint = store
            .checkpoint(
                CheckpointOptions::new(Some(scope.clone()))
                    .with_min_retention_seconds(60 * 24 * 60 * 60),
            )
            .await
            .expect("checkpoint");
        let checkpoint_path = store.paths().checkpoint_object(checkpoint.checkpoint_id());

        let plan = ControlMvpMaintenanceWorker::new(storage, scope)
            .expect("maintenance worker")
            .plan_gc_at(Utc::now() + ChronoDuration::days(31), Vec::new())
            .await
            .expect("plan GC");
        assert!(
            !plan
                .candidates()
                .iter()
                .any(|candidate| candidate.path() == checkpoint_path),
            "explicit 60-day checkpoint pin must outlive the 30-day floor"
        );
    }

    #[tokio::test]
    async fn control_gc_pages_and_converges_beyond_ten_thousand_objects() {
        const ORPHANS: usize = 10_241;

        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("scoped storage");
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("store");
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin transaction");
        txn.put(b"catalog/live", Bytes::from_static(b"value"))
            .await
            .expect("stage write");
        txn.commit().await.expect("commit live state");
        let checkpoint = store
            .checkpoint(
                CheckpointOptions::new(Some(scope.clone()))
                    .with_min_retention_seconds(60 * 24 * 60 * 60),
            )
            .await
            .expect("checkpoint");

        let paths = store.paths();
        let explicitly_pinned = paths.tx_object("tx-orphan-00000");
        for ordinal in 0..ORPHANS {
            storage
                .put_raw(
                    &paths.tx_object(&format!("tx-orphan-{ordinal:05}")),
                    Bytes::from_static(b"orphan"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .expect("seed orphan");
        }

        let worker =
            ControlMvpMaintenanceWorker::new(storage.clone(), scope).expect("maintenance worker");
        let now = Utc::now() + ChronoDuration::days(31);
        let first = worker
            .plan_gc_page_at(now, vec![explicitly_pinned.clone()], None)
            .await
            .expect("first bounded plan");
        assert!(first.candidates().len() <= CONTROL_MVP_GC_PAGE_SIZE);
        assert!(
            first.continuation().is_some(),
            "large inventory must continue"
        );

        let mut continuation = None;
        let mut deleted = 0_u64;
        loop {
            let outcome = worker
                .collect_gc_page_at(
                    now,
                    vec![explicitly_pinned.clone()],
                    continuation.as_deref(),
                )
                .await
                .expect("bounded GC page");
            deleted = deleted.saturating_add(outcome.objects_deleted());
            continuation = outcome.continuation().map(ToOwned::to_owned);
            if continuation.is_none() {
                break;
            }
        }
        assert_eq!(u64::try_from(ORPHANS - 1).expect("orphan count"), deleted);
        assert!(
            storage
                .head_raw(&explicitly_pinned)
                .await
                .expect("head")
                .is_some()
        );
        assert_eq!(
            Some(Bytes::from_static(b"value")),
            store
                .get(b"catalog/live")
                .await
                .expect("live authority read")
        );
        let retained = store
            .read_checkpoint(checkpoint)
            .await
            .expect("retained checkpoint remains readable");
        assert_eq!(
            Some(Bytes::from_static(b"value")),
            retained
                .get(b"catalog/live")
                .await
                .expect("checkpoint read")
        );
    }

    #[tokio::test]
    async fn checkpoint_lost_response_reconciles_exact_immutable_record() {
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope).unwrap();
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        backend
            .lose_checkpoint_response
            .store(true, Ordering::SeqCst);
        let token = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        assert!(
            !backend.lose_checkpoint_response.load(Ordering::SeqCst),
            "the lost checkpoint response must fire"
        );
        store.read_checkpoint(token).await.unwrap();
        let epoch: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            epoch["state"], "IDLE",
            "exact record reconciles the lost response"
        );
        store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cancelled_checkpoint_publication_retains_durable_exclusion() {
        for after in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            backend.pause_after_put.store(after, Ordering::SeqCst);
            let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            let (reached, _release) = backend.arm();
            let task =
                tokio::spawn(async move { store.checkpoint(CheckpointOptions::default()).await });
            reached.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            let epoch: serde_json::Value = serde_json::from_slice(
                &storage
                    .get_raw(crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(epoch["state"], "IN_FLIGHT");
            // Simulate lease expiry, retaining the durable publication epoch.
            storage.delete(RETENTION_GC_LOCK_PATH).await.unwrap();
            let worker = ControlMvpMaintenanceWorker::new(storage, scope).unwrap();
            assert!(
                worker
                    .collect_gc_at(Utc::now() + ChronoDuration::days(31), Vec::new())
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn checkpoint_transport_error_keeps_epoch_in_flight_until_remote_completion() {
        let backend = PauseCheckpointPutBackend::new();
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"catalog/live", Bytes::from_static(b"retained"))
            .await
            .unwrap();
        txn.commit().await.unwrap();
        backend.defer_checkpoint.store(true, Ordering::SeqCst);
        assert!(
            store
                .checkpoint(CheckpointOptions::default())
                .await
                .is_err()
        );
        let epoch: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            epoch["state"], "IN_FLIGHT",
            "a returned transport error does not prove the remote PUT is terminal"
        );
        let worker = ControlMvpMaintenanceWorker::new(storage, scope).unwrap();
        assert!(
            worker
                .collect_gc_at(Utc::now() + ChronoDuration::days(31), Vec::new())
                .await
                .is_err(),
            "GC cannot cross an uncertain publication epoch"
        );
        let (path, bytes, condition) = backend.deferred_checkpoint.lock().unwrap().take().unwrap();
        backend.inner.put(&path, bytes, condition).await.unwrap();
        let checkpoint_id = path.rsplit('/').next().unwrap().trim_end_matches(".json");
        let reader = store
            .read_checkpoint(
                store
                    .checkpoint_token(checkpoint_id.to_string())
                    .with_checkpoint_witness(sha256_hex(
                        &store
                            .storage
                            .get(&store.paths.checkpoint_object(checkpoint_id))
                            .await
                            .unwrap(),
                    )),
            )
            .await
            .unwrap();
        assert_eq!(
            reader.get(b"catalog/live").await.unwrap(),
            Some(Bytes::from_static(b"retained"))
        );
    }

    #[tokio::test]
    async fn checkpoint_publication_excludes_gc_until_the_retained_root_is_visible() {
        for after in [false, true] {
            let backend = PauseCheckpointPutBackend::new();
            backend.pause_after_put.store(after, Ordering::SeqCst);
            let storage =
                ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("scoped storage");
            let scope = StateScope::new("tenant", "workspace", "catalog");
            let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("store");
            let mut seed = store
                .begin_control_txn(TxnOptions::default())
                .await
                .expect("begin seed");
            seed.put(b"catalog/live", Bytes::from_static(b"old"))
                .await
                .expect("stage seed");
            seed.commit().await.expect("commit seed");

            let (checkpoint_reached, release_checkpoint) = backend.arm();
            let checkpoint_store = store.clone();
            let checkpoint_scope = scope.clone();
            let checkpoint_task = tokio::spawn(async move {
                checkpoint_store
                    .checkpoint(
                        CheckpointOptions::new(Some(checkpoint_scope))
                            .with_min_retention_seconds(60 * 24 * 60 * 60),
                    )
                    .await
            });
            checkpoint_reached
                .await
                .expect("checkpoint reached publication");

            let mut advance = store
                .begin_control_txn(TxnOptions::default())
                .await
                .expect("begin advance");
            advance
                .put(b"catalog/live", Bytes::from_static(b"new"))
                .await
                .expect("stage advance");
            advance.commit().await.expect("advance authority");

            let gc_worker =
                ControlMvpMaintenanceWorker::new(storage, scope).expect("maintenance worker");
            let gc_task = tokio::spawn(async move {
                gc_worker
                    .collect_gc_at(Utc::now() + ChronoDuration::days(31), Vec::new())
                    .await
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                !gc_task.is_finished(),
                "GC must wait while checkpoint publication owns retention coordination"
            );

            release_checkpoint.send(()).expect("release checkpoint");
            let checkpoint = checkpoint_task
                .await
                .expect("checkpoint task")
                .expect("checkpoint publication");
            gc_task.await.expect("GC task").expect("coordinated GC");
            let retained = store
                .read_checkpoint(checkpoint)
                .await
                .expect("successful checkpoint must remain readable");
            assert_eq!(
                Some(Bytes::from_static(b"old")),
                retained
                    .get(b"catalog/live")
                    .await
                    .expect("checkpoint read")
            );
        }
    }

    #[tokio::test]
    async fn prefix_scan_continues_across_more_overlapping_l1_segments_than_one_page() {
        let backend = PauseCheckpointPutBackend::new();
        let storage =
            ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("scoped storage");
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new(storage, scope)
            .expect("store")
            .with_checkpoint_interval(NonZeroU64::new(1).expect("interval"))
            .with_segment_limits(SegmentLimits {
                rows: 1,
                ..PRODUCTION_SEGMENT_LIMITS
            });
        for ordinal in 0..70_u64 {
            let mut txn = store
                .begin_control_txn(TxnOptions::default())
                .await
                .expect("begin seed");
            txn.put(
                format!("catalog/{ordinal:03}").as_bytes(),
                Bytes::from(ordinal.to_be_bytes().to_vec()),
            )
            .await
            .expect("stage seed");
            txn.commit().await.expect("commit seed");
        }
        // The successor reads the preceding 70-shard anchor plus one L0 suffix.
        let mut tail = store
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin tail");
        tail.put(b"catalog/070", Bytes::from_static(b"tail"))
            .await
            .expect("stage tail");
        tail.commit().await.expect("commit tail");

        let mut continuation = None;
        let mut keys = Vec::new();
        let mut pages = 0_usize;
        loop {
            backend.reset_arrow_gets();
            let mut request = ScanRequest::new(b"catalog/").with_limits(1_000, 4 * 1024 * 1024, 3);
            if let Some(token) = continuation.take() {
                request = request.with_token(token);
            }
            let page = store.scan(request).await.expect("bounded scan page");
            assert!(
                backend.arrow_gets() <= 3,
                "one page fetched more Arrow segments than its hard budget"
            );
            keys.extend(page.entries().iter().map(|entry| entry.key().to_vec()));
            pages += 1;
            continuation = page.continuation().cloned();
            if continuation.is_none() {
                break;
            }
        }
        assert!(pages > 1, "segment budget must produce resumable pages");
        assert_eq!(71, keys.len());
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    }

    fn rebind_segment(
        bytes: Vec<u8>,
        index_bytes: &[u8],
        mut reference: ControlMvpSegmentRef,
    ) -> (Bytes, Bytes, ControlMvpSegmentRef) {
        let mut index: ControlMvpSegmentIndex =
            decode_json(index_bytes, "test segment index").expect("decode index");
        let checksum = sha256_hex(&bytes);
        index.segment_checksum_sha256.clone_from(&checksum);
        let index_bytes = encode_json(&index, "test segment index").expect("encode index");
        reference.checksum_sha256 = checksum;
        reference.index_checksum_sha256 = sha256_hex(&index_bytes);
        (Bytes::from(bytes), index_bytes, reference)
    }

    fn footer_bounds(bytes: &[u8]) -> (usize, usize) {
        let trailer_start = bytes.len() - 10;
        let trailer: [u8; 10] = bytes[trailer_start..].try_into().expect("trailer");
        let footer_len = arrow::ipc::reader::read_footer_length(trailer).expect("footer length");
        (trailer_start - footer_len, trailer_start)
    }

    fn footer_without_schema(bytes: &[u8]) -> Vec<u8> {
        let (footer_start, trailer_start) = footer_bounds(bytes);
        let footer = arrow::ipc::root_as_footer(&bytes[footer_start..trailer_start])
            .expect("decode original footer");
        let block = *footer.recordBatches().expect("record batches").get(0);
        let mut builder = FlatBufferBuilder::new();
        let batches = builder.create_vector(&[block]);
        let footer = Footer::create(
            &mut builder,
            &FooterArgs {
                version: footer.version(),
                schema: None,
                dictionaries: None,
                recordBatches: Some(batches),
                custom_metadata: None,
            },
        );
        builder.finish(footer, None);
        let new_footer = builder.finished_data();
        let mut malformed = bytes[..footer_start].to_vec();
        malformed.extend_from_slice(new_footer);
        malformed.extend_from_slice(
            &u32::try_from(new_footer.len())
                .expect("footer length")
                .to_le_bytes(),
        );
        malformed.extend_from_slice(b"ARROW1");
        malformed
    }

    fn footer_with_body_length(bytes: &[u8], body_length: i64) -> Vec<u8> {
        let (footer_start, trailer_start) = footer_bounds(bytes);
        let footer = arrow::ipc::root_as_footer(&bytes[footer_start..trailer_start])
            .expect("decode original footer");
        let original = footer.recordBatches().expect("record batches").get(0);
        let replacement = Block::new(original.offset(), original.metaDataLength(), body_length);
        let needle = original.0;
        let offset = bytes[footer_start..trailer_start]
            .windows(needle.len())
            .position(|window| window == needle)
            .expect("footer block bytes");
        let mut malformed = bytes.to_vec();
        malformed[footer_start + offset..footer_start + offset + replacement.0.len()]
            .copy_from_slice(&replacement.0);
        malformed
    }

    fn two_duplicate_kv_rows() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(control_mvp_segment_schema()),
            vec![
                Arc::new(UInt8Array::from(vec![SEGMENT_RECORD_KV; 2])),
                Arc::new(BinaryArray::from(vec![b"duplicate".as_slice(); 2])),
                Arc::new(BinaryArray::from(vec![
                    Some(b"first".as_slice()),
                    Some(b"second".as_slice()),
                ])),
                Arc::new(UInt64Array::from(vec![1, 1])),
                Arc::new(BooleanArray::from(vec![false, false])),
                Arc::new(UInt64Array::from(vec![1, 1])),
                Arc::new(UInt64Array::from(vec![0, 1])),
                Arc::new(UInt64Array::from(vec![None, None])),
                Arc::new(Int64Array::from(vec![None, None])),
            ],
        )
        .expect("duplicate-key batch")
    }

    #[test]
    fn malformed_arrow_schema_fails_closed_without_panicking() {
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));

        let decoded = catch_unwind(AssertUnwindSafe(|| decode_segment_batch(&batch)));

        assert!(
            decoded.is_ok(),
            "malformed schemas must not reach column panics"
        );
        assert!(decoded.is_ok_and(|result| result.is_err()));
    }

    #[test]
    fn duplicate_physical_segment_keys_fail_closed() {
        let error = decode_segment_batch(&two_duplicate_kv_rows())
            .expect_err("duplicate (record_kind, key) rows must be rejected");

        assert!(matches!(error, CatalogError::InvariantViolation { .. }));
    }

    #[test]
    fn v4_l0_trim_rows_require_origin_sequence() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let mut tx = ControlMvpTxObject {
            history: HistoryLink::default(),
            reclamation_generation: 0,
            implementation: IMPLEMENTATION.to_string(),
            scope,
            tx_id: "tx-1".to_string(),
            base_manifest_id: None,
            sequence: 1,
            writer_epoch: 0,
            committed_at_ms: 1,
            request_id: None,
            l0_segment: unwritten_l0_segment_ref("tx-1", 1),
            writes: Vec::new(),
            outbox: Vec::new(),
            outbox_trim: Vec::new(),
        };

        let error = tx
            .hydrate_from_segment_rows(vec![ControlMvpSegmentRow {
                record_kind: SEGMENT_RECORD_OUTBOX_TRIM,
                key: b"outbox-id".to_vec(),
                value: None,
                generation: 0,
                tombstone: true,
                logical_sequence: 1,
                logical_ordinal: 0,
                origin_sequence: None,
                expires_at_ms: None,
            }])
            .expect_err("trim rows must identify the removed event incarnation");

        assert!(matches!(error, CatalogError::InvariantViolation { .. }));
    }

    #[test]
    fn range_empty_witness_still_covers_tombstones() {
        let range = KeyRange::new(b"a/".to_vec(), b"a0".to_vec());
        let stored = |generation: u64, tombstone: bool| StoredValue {
            bytes: Bytes::from_static(b"v"),
            generation,
            tombstone,
            expires_at_ms: None,
        };
        let mut state = ReplayState::default();
        state.kv.insert(b"a/b".to_vec(), stored(1, false));
        assert!(state.range_has_entries(&range));

        // Tombstone the key: no entries remain, so RangeEmpty is recordable.
        state.kv.insert(b"a/b".to_vec(), stored(2, true));
        assert!(!state.range_has_entries(&range));
        let recorded = Precondition::RangeEmpty {
            range: range.clone(),
            witness: state.range_witness(&range),
        };
        state
            .validate_precondition(&recorded)
            .expect("a retained tombstone is not a range entry");

        // Resurrect the key: the witness changes and the range has an entry.
        state.kv.insert(b"a/b".to_vec(), stored(3, false));
        assert!(matches!(
            state.validate_precondition(&recorded),
            Err(CatalogError::PreconditionFailed { .. })
        ));

        // Re-tombstone at a later generation: still no entries, but the
        // witness hashes tombstones and generations, so it must still differ.
        state.kv.insert(b"a/b".to_vec(), stored(4, true));
        assert!(!state.range_has_entries(&range));
        assert!(matches!(
            state.validate_precondition(&recorded),
            Err(CatalogError::PreconditionFailed { .. })
        ));
    }

    #[test]
    fn replay_rejects_sequence_zero_after_terminal_logical_sequence_without_panicking() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let tx = ControlMvpTxObject {
            history: HistoryLink::default(),
            reclamation_generation: 0,
            implementation: IMPLEMENTATION.to_string(),
            scope,
            tx_id: "tx-zero".to_string(),
            base_manifest_id: Some("manifest-terminal".to_string()),
            sequence: 0,
            writer_epoch: 0,
            committed_at_ms: 1,
            request_id: None,
            l0_segment: unwritten_l0_segment_ref("tx-zero", 0),
            writes: Vec::new(),
            outbox: Vec::new(),
            outbox_trim: Vec::new(),
        };
        let mut state = ReplayState {
            logical_sequence: u64::MAX,
            ..ReplayState::default()
        };

        let applied = catch_unwind(AssertUnwindSafe(|| state.apply_tx(&tx)));

        assert!(applied.is_ok(), "terminal replay must not panic");
        assert!(matches!(
            applied.expect("unwind boundary"),
            Err(CatalogError::InvariantViolation { .. })
        ));
        assert_eq!(u64::MAX, state.logical_sequence);
    }

    #[test]
    fn checksum_coherent_missing_schema_is_typed_not_a_panic() {
        let (bytes, index_bytes, reference, scope) = encoded_test_segment();
        let malformed = footer_without_schema(&bytes);
        let (bytes, index_bytes, reference) = rebind_segment(malformed, &index_bytes, reference);

        let decoded = catch_unwind(AssertUnwindSafe(|| {
            decode_segment_rows(&bytes, &index_bytes, &reference, &scope)
        }));

        assert!(decoded.is_ok(), "missing schema must not panic");
        assert!(matches!(
            decoded.expect("unwind boundary"),
            Err(CatalogError::InvariantViolation { .. })
        ));
    }

    #[test]
    fn checksum_coherent_negative_body_length_is_typed_not_a_panic() {
        let (bytes, index_bytes, reference, scope) = encoded_test_segment();
        let malformed = footer_with_body_length(&bytes, -1);
        let (bytes, index_bytes, reference) = rebind_segment(malformed, &index_bytes, reference);

        let decoded = catch_unwind(AssertUnwindSafe(|| {
            decode_segment_rows(&bytes, &index_bytes, &reference, &scope)
        }));

        assert!(decoded.is_ok(), "negative body length must not panic");
        assert!(matches!(
            decoded.expect("unwind boundary"),
            Err(CatalogError::InvariantViolation { .. })
        ));
    }

    #[test]
    fn checksum_coherent_huge_body_length_is_typed_without_allocation() {
        let (bytes, index_bytes, reference, scope) = encoded_test_segment();
        let malformed = footer_with_body_length(&bytes, 1_i64 << 40);
        let (bytes, index_bytes, reference) = rebind_segment(malformed, &index_bytes, reference);

        let decoded = catch_unwind(AssertUnwindSafe(|| {
            decode_segment_rows(&bytes, &index_bytes, &reference, &scope)
        }));

        assert!(decoded.is_ok(), "huge body length must not panic");
        assert!(matches!(
            decoded.expect("unwind boundary"),
            Err(CatalogError::InvariantViolation { .. })
        ));
    }
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn authenticated_resolution_distinguishes_budgets_missing_links_and_substitution() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.stage_projection_intent("projection", "test", Bytes::from_static(b"payload"))
            .await
            .unwrap();
        let first = tx.commit().await.unwrap();
        for _ in 0..2 {
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
        }
        let token = store.current_state_token().await.unwrap();
        let records = store.current_projection_outbox().await.unwrap();
        let intent = &first.projection_intents()[0];
        assert_eq!(
            store
                .resolve_projection_source(&records[0], intent)
                .await
                .unwrap(),
            *first.state_token()
        );
        for (count, bytes) in [(1, usize::MAX), (4096, 1)] {
            let error = store
                .resolve_ancestor_bounded(
                    token.authority_manifest_id(),
                    token.manifest_witness().unwrap(),
                    |_, _| None::<()>,
                    count,
                    bytes,
                )
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                CatalogError::AmbiguousAuthorityOutcome { .. }
            ));
        }
        let mut forged_record = records[0].clone();
        forged_record.origin_sequence = Some(2);
        assert!(matches!(
            store
                .resolve_projection_source(&forged_record, intent)
                .await,
            Err(CatalogError::InvariantViolation { .. })
        ));
        let manifest = store
            .load_manifest(token.authority_manifest_id())
            .await
            .unwrap();
        let parent_path = store
            .paths
            .manifest_object(manifest.base_manifest_id.as_deref().unwrap());
        let parent_bytes = storage.get_raw(&parent_path).await.unwrap();
        storage.delete(&parent_path).await.unwrap();
        assert!(
            store.read_at(token.clone()).await.is_ok(),
            "witnessed opening does not require its parent"
        );
        assert!(matches!(
            store.resolve_projection_source(&records[0], intent).await,
            Err(CatalogError::AmbiguousAuthorityOutcome { .. })
        ));
        let mut parent: ControlMvpManifest =
            decode_envelope(&parent_bytes, "control-mvp-manifest", "parent").unwrap();
        parent.writer_epoch += 1;
        storage
            .put_raw(
                &parent_path,
                encode_envelope("control-mvp-manifest", &parent).unwrap(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(matches!(
            store.resolve_projection_source(&records[0], intent).await,
            Err(CatalogError::InvariantViolation { .. })
        ));
        let mut orphan = manifest.clone();
        orphan.base_manifest_id = None;
        orphan.parent_manifest_sha256 = None;
        assert!(orphan.validate(&store.scope, &orphan.manifest_id).is_err());
        storage
            .put_raw(&parent_path, parent_bytes, WritePrecondition::None)
            .await
            .unwrap();
        let mut splice = manifest;
        splice.tx_refs[0].checksum_sha256 = "f".repeat(64);
        let bytes = encode_envelope("control-mvp-manifest", &splice).unwrap();
        let digest = sha256_hex(&bytes);
        storage
            .put_raw(
                &store.paths.manifest_object(&splice.manifest_id),
                bytes,
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(matches!(
            store
                .resolve_ancestor(&splice.manifest_id, &digest, |_, _| None::<()>)
                .await,
            Err(CatalogError::InvariantViolation { .. })
        ));
    }

    #[test]
    fn oversized_rows_are_isolated() {
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let mut oversized = one_kv_row();
        oversized.key = Vec::new();
        oversized.value = Some(vec![1; 300 * 1024]);
        let mut ordinary = one_kv_row();
        ordinary.logical_ordinal = 1;
        let rows = vec![oversized, ordinary];
        let (bytes, index_bytes, reference) = encode_segment(
            "large",
            ControlMvpSegmentLevel::L0,
            1,
            &scope,
            &rows,
            PRODUCTION_SEGMENT_LIMITS,
        )
        .unwrap();
        let index: ControlMvpSegmentIndex = decode_json(&index_bytes, "index").unwrap();
        assert_eq!(index.blocks.len(), 2);
        assert_eq!(index.blocks[0].row_count, 1);
        assert!(index.blocks[0].length > MAX_BLOCK_BYTES as u64);
        assert_eq!(
            decode_segment_rows(&bytes, &index_bytes, &reference, &scope).unwrap(),
            rows
        );
    }

    #[tokio::test]
    async fn checkpoint_reuse_and_persistence_validate_entire_closure() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap()
        .with_checkpoint_interval(NonZeroU64::new(1).unwrap());
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        let token = tx.commit().await.unwrap();
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let manifest = store
            .load_manifest(token.authority_manifest_id())
            .await
            .unwrap();
        let path = store
            .paths
            .state_object(&manifest.anchor_states[0].state_id);
        storage.delete(&path).await.unwrap();
        assert!(
            store
                .checkpoint(CheckpointOptions::default())
                .await
                .is_err(),
            "checkpoint publication must verify reused data"
        );
        assert!(
            store
                .persist_checkpoint_reference(&checkpoint, Utc::now() + ChronoDuration::hours(1))
                .await
                .is_err(),
            "checkpoint persistence must verify every owning reference"
        );
    }

    #[test]
    fn compressed_ipc_blocks_are_unsupported() {
        let rows = vec![one_kv_row()];
        let plain = encode_arrow_block(&rows).unwrap();
        let batch = FileReaderBuilder::new()
            .build(Cursor::new(plain))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        for compression in [
            arrow::ipc::CompressionType::LZ4_FRAME,
            arrow::ipc::CompressionType::ZSTD,
        ] {
            let options = arrow::ipc::writer::IpcWriteOptions::default()
                .try_with_compression(Some(compression))
                .unwrap();
            let mut output = Vec::new();
            let mut writer =
                FileWriter::try_new_with_options(&mut output, batch.schema().as_ref(), options)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
            let block = block_metadata(0, &output, &rows);
            assert!(
                decode_block_rows(&output, &block, "catalog").is_err(),
                "compressed files must fail preflight"
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn legacy_workspace_restore_suffix(
        scope: &StateScope,
        identity: &RestoreAttemptIdentity,
        source: &PersistedAuthorityReference,
        current_base_kind: ControlMvpRestoreCurrentBaseKind,
        base_manifest_id: &str,
        base_pointer_version: Option<&str>,
        observed_base_pointer_sha256: &str,
        result_sequence: u64,
        checkpoint_interval: Option<u64>,
    ) -> String {
        let mut hasher = Sha256::new();
        for value in [
            scope.tenant_id(),
            scope.workspace_id().expect("workspace scope"),
            scope.domain(),
            identity.restore_id(),
            identity.domain(),
            source.implementation(),
            source.manifest_id(),
            source.manifest_path(),
            source.manifest_sha256(),
            source.checkpoint_path().unwrap_or_default(),
            source.checkpoint_sha256().unwrap_or_default(),
            current_base_kind.identity_label(),
            base_manifest_id,
            base_pointer_version.unwrap_or_default(),
            observed_base_pointer_sha256,
        ] {
            hash_bytes(&mut hasher, value.as_bytes());
        }
        hash_u64(&mut hasher, identity.attempt());
        hash_u64(&mut hasher, source.logical_sequence());
        hash_u64(&mut hasher, result_sequence);
        if let Some(interval) = checkpoint_interval {
            hash_u64(&mut hasher, interval);
        }
        hex::encode(hasher.finalize())[..32].to_string()
    }

    #[test]
    fn restore_identity_is_root_aware_and_preserves_legacy_workspace_bytes() {
        let workspace = StateScope::new("acme", "lakehouse", "catalog");
        let metastore = StateScope::metastore("acme", "lakehouse", "catalog");
        let identity = RestoreAttemptIdentity::new("rst_00000000000000000000000042", 1, "catalog")
            .expect("identity");

        let source_for = |scope: &StateScope| {
            PersistedAuthorityReference::new(
                IMPLEMENTATION,
                scope.clone(),
                PersistedAuthorityKind::StateToken,
                "manifest-1",
                1,
                "control/v1/domains/catalog/manifests/manifest-1.json",
                format!("sha256:{}", "a".repeat(64)),
                None,
                None,
                Utc::now() + ChronoDuration::hours(1),
            )
            .expect("source reference")
        };

        let workspace_source = source_for(&workspace);
        let metastore_source = source_for(&metastore);
        let observed = format!("sha256:{}", "b".repeat(64));

        let workspace_suffix = restore_identity_suffix(
            &workspace,
            &identity,
            &workspace_source,
            ControlMvpRestoreCurrentBaseKind::Empty,
            "base-manifest",
            None,
            &observed,
            2,
            Some(32),
        )
        .expect("workspace suffix");

        let metastore_suffix = restore_identity_suffix(
            &metastore,
            &identity,
            &metastore_source,
            ControlMvpRestoreCurrentBaseKind::Empty,
            "base-manifest",
            None,
            &observed,
            2,
            Some(32),
        )
        .expect("metastore suffix");

        assert_ne!(
            workspace_suffix, metastore_suffix,
            "equal textual ids must not share a restore identity"
        );

        // Byte stability: recompute the legacy workspace algorithm independently.
        // Scope fields first, no root discriminator, then the remaining inputs.
        let legacy = legacy_workspace_restore_suffix(
            &workspace,
            &identity,
            &workspace_source,
            ControlMvpRestoreCurrentBaseKind::Empty,
            "base-manifest",
            None,
            &observed,
            2,
            Some(32),
        );
        assert_eq!(
            workspace_suffix, legacy,
            "workspace restore identity must keep the legacy byte order"
        );
    }

    #[tokio::test]
    async fn live_entries_bounded_only_serves_a_materialized_restore_source() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put_with_expiry(b"row", Bytes::from_static(b"value"), 5)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let token = store.current_state_token().await.unwrap();
        let manifest_reader = store.retained_reader_at(token).await.unwrap();
        assert!(matches!(
            manifest_reader.source,
            ControlMvpRetainedSource::Manifest { .. }
        ));
        // A manifest-backed reader would need an unbounded replay; the scan is
        // only defined over the materialized checkpoint cut restore resolves.
        assert!(matches!(
            manifest_reader.live_entries_bounded(
                &RestoreKeyPolicy::none(),
                MAX_SEGMENT_ROWS,
                MAX_SEGMENT_BYTES
            ),
            Err(CatalogError::InvariantViolation { .. })
        ));
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let materialized = store.retained_checkpoint_reader(checkpoint).await.unwrap();
        assert!(matches!(
            materialized.source,
            ControlMvpRetainedSource::Materialized(_)
        ));
        let entries = materialized
            .live_entries_bounded(
                &RestoreKeyPolicy::none(),
                MAX_SEGMENT_ROWS,
                MAX_SEGMENT_BYTES,
            )
            .unwrap();
        assert_eq!(
            entries.get(b"row".as_slice()),
            Some(&RestoreSourceValue {
                bytes: Bytes::from_static(b"value"),
                expires_at_ms: Some(5),
            })
        );
    }

    /// Excluded rows never reach the restore source, so they never charge the
    /// scan's row or byte budget: a source whose non-excluded rows fit a
    /// budget the excluded rows alone would exhaust still scans.
    #[tokio::test]
    async fn live_entries_bounded_drops_excluded_rows_before_charging_the_row_and_byte_budget() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store =
            ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
                .unwrap();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        for key in [b"\x03receipt-a".as_slice(), b"\x03receipt-b"] {
            tx.put_with_expiry(key, Bytes::from(vec![7; 1024]), 5)
                .await
                .unwrap();
        }
        tx.put(b"row", Bytes::from_static(b"value")).await.unwrap();
        tx.commit().await.unwrap();
        let checkpoint = store
            .checkpoint(CheckpointOptions::default())
            .await
            .unwrap();
        let reader = store.retained_checkpoint_reader(checkpoint).await.unwrap();
        let row_bytes = b"row".len() + b"value".len();

        // Without a policy the receipt-like rows exhaust either budget first.
        for (rows, bytes) in [(1, MAX_SEGMENT_BYTES), (MAX_SEGMENT_ROWS, row_bytes)] {
            assert!(matches!(
                reader.live_entries_bounded(&RestoreKeyPolicy::none(), rows, bytes),
                Err(CatalogError::MaintenanceBackpressure { .. })
            ));
        }
        let policy = RestoreKeyPolicy::excluding([[0x03_u8]]).unwrap();
        let entries = reader
            .live_entries_bounded(&policy, 1, row_bytes)
            .expect("the one non-excluded row fits a one-row, row-sized budget");
        assert_eq!(vec![&b"row".to_vec()], entries.keys().collect::<Vec<_>>());
    }

    #[test]
    fn restore_writes_reproduce_hint_only_differences_in_both_directions() {
        fn stored(expires_at_ms: Option<i64>) -> StoredValue {
            StoredValue {
                bytes: Bytes::from_static(b"same"),
                generation: 1,
                tombstone: false,
                expires_at_ms,
            }
        }
        fn source(expires_at_ms: Option<i64>) -> RestoreSourceValue {
            RestoreSourceValue {
                bytes: Bytes::from_static(b"same"),
                expires_at_ms,
            }
        }
        fn put_hint(write: Option<&StagedWrite>) -> Option<i64> {
            match write {
                Some(StagedWrite::Put {
                    value,
                    expires_at_ms,
                }) => {
                    assert_eq!(value.as_ref(), b"same");
                    *expires_at_ms
                }
                other => panic!("expected a put, got {other:?}"),
            }
        }
        let mut current = ReplayState::default();
        current.kv.insert(b"gain".to_vec(), stored(None));
        current.kv.insert(b"clear".to_vec(), stored(Some(7)));
        current.kv.insert(b"shift".to_vec(), stored(Some(7)));
        current.kv.insert(b"equal".to_vec(), stored(Some(7)));
        current.kv.insert(b"plain".to_vec(), stored(None));
        let source_values = BTreeMap::from([
            (b"gain".to_vec(), source(Some(7))),
            (b"clear".to_vec(), source(None)),
            (b"shift".to_vec(), source(Some(9))),
            (b"equal".to_vec(), source(Some(7))),
            (b"plain".to_vec(), source(None)),
        ]);
        let scan = RestoreSourceScan {
            rows: source_values,
            policy: RestoreKeyPolicy::none(),
        };
        let writes = ControlMvpStateStore::restore_writes(&scan, &current, &current);
        assert_eq!(
            writes.keys().collect::<Vec<_>>(),
            vec![&b"clear".to_vec(), &b"gain".to_vec(), &b"shift".to_vec()],
            "equal bytes with an equal or equally absent hint need no rewrite"
        );
        assert_eq!(put_hint(writes.get(b"gain".as_slice())), Some(7));
        assert_eq!(put_hint(writes.get(b"clear".as_slice())), None);
        assert_eq!(put_hint(writes.get(b"shift".as_slice())), Some(9));
    }

    /// Every excluded key live in the lineage the writes land on is deleted
    /// and tombstoned ones need no write, for both restore bases: a pointer
    /// base (the candidate parent is the current state) and an empty base
    /// (no current state; the candidate parent is the source lineage). An
    /// excluded source row is never put, whatever the scan holds; other keys
    /// keep the plain rules.
    #[test]
    fn restore_writes_delete_excluded_keys_live_in_the_candidate_parent_for_both_bases() {
        fn stored(tombstone: bool) -> StoredValue {
            StoredValue {
                bytes: Bytes::from_static(b"same"),
                generation: 1,
                tombstone,
                expires_at_ms: Some(7),
            }
        }
        fn scan(keys: &[&[u8]]) -> RestoreSourceScan {
            RestoreSourceScan {
                rows: keys
                    .iter()
                    .map(|key| {
                        (
                            key.to_vec(),
                            RestoreSourceValue {
                                bytes: Bytes::from_static(b"same"),
                                expires_at_ms: Some(7),
                            },
                        )
                    })
                    .collect(),
                policy: RestoreKeyPolicy::excluding([[0x03_u8]]).unwrap(),
            }
        }
        fn summary(writes: &BTreeMap<Vec<u8>, StagedWrite>) -> Vec<(Vec<u8>, bool)> {
            writes
                .iter()
                .map(|(key, write)| (key.clone(), matches!(write, StagedWrite::Delete)))
                .collect()
        }

        let mut current = ReplayState::default();
        current.kv.insert(b"\x03current".to_vec(), stored(false));
        current.kv.insert(b"\x03gone".to_vec(), stored(true));
        current.kv.insert(b"\x03same".to_vec(), stored(false));
        current.kv.insert(b"\x05kept".to_vec(), stored(false));
        let pointer_base = ControlMvpStateStore::restore_writes(
            &scan(&[b"\x03same", b"\x03source", b"\x05kept"]),
            &current,
            &current.clone(),
        );
        assert_eq!(
            vec![
                (b"\x03current".to_vec(), true),
                (b"\x03same".to_vec(), true),
            ],
            summary(&pointer_base),
            "pointer base: live excluded keys are deleted, the rest is the plain diff"
        );

        let mut lineage = ReplayState::default();
        lineage.kv.insert(b"\x03lineage".to_vec(), stored(false));
        lineage
            .kv
            .insert(b"\x03lineage-gone".to_vec(), stored(true));
        lineage.kv.insert(b"\x04audit".to_vec(), stored(false));
        let empty_base = ControlMvpStateStore::restore_writes(
            &scan(&[b"\x03lineage", b"\x04audit"]),
            &ReplayState::default(),
            &lineage,
        );
        assert_eq!(
            vec![
                (b"\x03lineage".to_vec(), true),
                (b"\x04audit".to_vec(), false),
            ],
            summary(&empty_base),
            "empty base: the source lineage's live excluded keys are deleted"
        );
    }

    /// Field presence is decided by version ranges ending at the current
    /// version, so a later bump that makes the current version
    /// supersession-only still decodes it with its fields.
    #[test]
    fn restore_plan_field_presence_follows_version_ranges_through_the_current_version() {
        assert!(!stamped_restore_plan_version(RESTORE_PLAN_VERSION_V6));
        assert!(stamped_restore_plan_version(RESTORE_PLAN_VERSION_V7));
        assert!(stamped_restore_plan_version(RESTORE_PLAN_VERSION_V8));
        assert!(stamped_restore_plan_version(RESTORE_PLAN_VERSION));
        assert!(!key_policy_bound_restore_plan_version(
            RESTORE_PLAN_VERSION_V7
        ));
        assert!(key_policy_bound_restore_plan_version(
            RESTORE_PLAN_VERSION_V8
        ));
        assert!(key_policy_bound_restore_plan_version(RESTORE_PLAN_VERSION));
        assert!(!stamped_restore_plan_version(RESTORE_PLAN_VERSION + 1));
        assert!(!key_policy_bound_restore_plan_version(
            RESTORE_PLAN_VERSION + 1
        ));
    }

    #[test]
    fn restore_l0_capacity_errors_name_the_restore_and_its_write_counts() {
        let policy = RestoreKeyPolicy::excluding([[0x03_u8]]).unwrap();
        let writes = BTreeMap::from([
            (b"\x03a".to_vec(), StagedWrite::Delete),
            (b"\x03b".to_vec(), StagedWrite::Delete),
            (b"plain-delete".to_vec(), StagedWrite::Delete),
            (
                b"plain-put".to_vec(),
                StagedWrite::Put {
                    value: Bytes::from_static(b"v"),
                    expires_at_ms: None,
                },
            ),
        ]);
        let counts = RestoreWriteCounts::of(&writes, &policy);
        assert_eq!(
            RestoreWriteCounts {
                puts: 1,
                deletes: 1,
                excluded_key_deletes: 2,
            },
            counts
        );
        let identity =
            RestoreAttemptIdentity::new("rst_00000000000000000000000001", 3, "catalog").unwrap();
        let error = counts.l0_capacity_error(
            &identity,
            validation_failed("control MVP segment exceeds the supported row limit"),
        );
        let CatalogError::Validation { message } = error else {
            panic!("an L0 capacity error stays Validation: {error:?}");
        };
        assert_eq!(
            "Control MVP restore rst_00000000000000000000000001 attempt 3 of domain catalog does \
             not fit one L0 segment (puts: 1, deletes: 1, excluded-key deletes: 2, plus one \
             restore notice): control MVP segment exceeds the supported row limit",
            message
        );
        assert!(matches!(
            counts.l0_capacity_error(&identity, invariant_violation("other")),
            CatalogError::InvariantViolation { .. }
        ));
    }
}

#[cfg(any(test, feature = "test-utils"))]
mod fixture_driver {
    use crate as arco_catalog;
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/benches/support/durable_maintenance.rs"
    ));
}

#[cfg(feature = "test-utils")]
impl DurableMaintenanceWorker {
    /// Drives an ordinary admitted consolidation in a bounded serial fixture.
    ///
    /// # Errors
    /// Returns the worker's admission and publication errors or retry exhaustion.
    pub async fn consolidate_fixture(&self) -> Result<Option<ControlMvpMaintenanceOutcome>> {
        Box::pin(fixture_driver::consolidate_pending(self)).await
    }
}

#[cfg(test)]
mod gate7_capacity;

#[cfg(test)]
mod capacity_design;
