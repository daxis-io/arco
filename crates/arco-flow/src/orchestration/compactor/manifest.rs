//! Orchestration manifest schema for tracking compaction state.
//!
//! The manifest tracks:
//! - Watermarks: Which events have been processed
//! - Base snapshot: Current merged Parquet files
//! - L0 deltas: Recent micro-compaction outputs (pending merge)
//!
//! The manifest is updated atomically using CAS (Compare-And-Swap) semantics
//! to prevent concurrent compactor conflicts.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use arco_core::canonical_json::to_canonical_bytes;

use super::fold::{CatalogRunIndexKey, event_id_from_ledger_path};
use crate::orchestration::events::OrchestrationEvent;
use crate::orchestration::ledger::LedgerWriter;
use crate::orchestration::worker_pull::PullState;

/// Fixed width for immutable orchestration manifest identifiers.
pub const MANIFEST_ID_WIDTH: usize = 20;

/// Initial manifest ID used for bootstrap state.
pub const INITIAL_MANIFEST_ID: &str = "00000000000000000000";

fn default_manifest_id() -> String {
    INITIAL_MANIFEST_ID.to_string()
}

/// Manifest schema version written before the delta delete channel existed.
///
/// A manifest at this version makes no claim about deletions: its L0 deltas
/// carry no tombstones and every reader (old or new) reconstructs state as
/// `base ⊎ Δ1 ⊎ Δ2 …` with no removals.
pub const MANIFEST_SCHEMA_VERSION_LEGACY: u32 = 1;

/// Manifest schema version that declares the delta delete channel active.
///
/// This is the *required-understanding marker* for the two-phase rollout of
/// the tombstone channel (see [`OrchestrationManifest::validate_delete_channel`]).
pub const MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL: u32 = 2;

/// Manifest schema version that makes the selected revision the worker-pull authority.
pub const MANIFEST_SCHEMA_VERSION_WORKER_PULL: u32 = 3;

/// Required-understanding marker for capability-dependent folds.
///
/// A manifest at this version lists its enabled
/// [`OrchestrationManifest::fold_capabilities`] and keeps its delete-channel and
/// worker-pull level in [`OrchestrationManifest::fold_capability_base_schema_version`].
/// Compactors released before this version refuse it, which is the fold-capability
/// rollout barrier (see [`crate::orchestration::fold_capabilities`]).
pub const MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES: u32 = 4;

/// Highest manifest schema version this build knows how to reconstruct.
pub const MANIFEST_SCHEMA_VERSION_MAX: u32 = MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES;

/// Checked lease-expiry and versioned heartbeat folding.
pub const LEASE_EXPIRY_V1: &str = "lease_expiry.v1";

/// Delete-channel understanding level recorded on a base snapshot.
///
/// Written only by a compactor that folds tombstones into the merged base.
/// A writer that does not understand the delete channel drops this field on
/// round-trip, which is what makes stripping detectable.
pub const BASE_SNAPSHOT_DELETE_CHANNEL_VERSION: u32 = 1;

/// Formats an orchestration manifest ID as fixed-width decimal.
#[must_use]
pub fn format_manifest_id(value: u64) -> String {
    format!("{value:0MANIFEST_ID_WIDTH$}")
}

/// Parses a fixed-width manifest ID.
///
/// # Errors
///
/// Returns an error when the ID is not exactly 20 decimal digits or overflows `u64`.
pub fn parse_manifest_id(manifest_id: &str) -> Result<u64, String> {
    if manifest_id.len() != MANIFEST_ID_WIDTH || !manifest_id.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "invalid manifest_id '{manifest_id}': expected {MANIFEST_ID_WIDTH} decimal digits"
        ));
    }
    manifest_id
        .parse::<u64>()
        .map_err(|e| format!("invalid manifest_id '{manifest_id}': cannot parse as u64 ({e})"))
}

/// Computes the next fixed-width manifest ID.
///
/// # Errors
///
/// Returns an error when the previous ID is invalid or cannot be incremented.
pub fn next_manifest_id(previous: &str) -> Result<String, String> {
    let previous = parse_manifest_id(previous)?;
    let next = previous
        .checked_add(1)
        .ok_or_else(|| "manifest_id overflow while generating successor".to_string())?;
    Ok(format_manifest_id(next))
}

/// Orchestration manifest pointer (visibility gate for immutable snapshots).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestrationManifestPointer {
    /// Immutable manifest ID (fixed-width decimal).
    #[serde(default = "default_manifest_id")]
    pub manifest_id: String,
    /// Path to immutable manifest snapshot.
    pub manifest_path: String,
    /// Lock epoch that published this pointer.
    #[serde(default)]
    pub epoch: u64,
    /// Hash of the previous logical pointer payload.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_pointer_hash: Option<String>,
    /// Publish timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Orchestration manifest tracking compaction state.
///
/// This follows the unified platform pattern from ADR-020:
/// - Controllers read base + L0 deltas (never ledger)
/// - Compactor is sole writer (IAM-enforced)
/// - CAS publish for atomic updates
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestrationManifest {
    /// Immutable manifest snapshot ID (fixed-width decimal).
    #[serde(default = "default_manifest_id")]
    pub manifest_id: String,

    /// Lock epoch that authored this manifest.
    #[serde(default)]
    pub epoch: u64,

    /// Previous immutable manifest snapshot path, when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_manifest_path: Option<String>,

    /// Schema version for forward compatibility.
    pub schema_version: u32,

    /// Fold semantics supported by the selected manifest.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fold_capabilities: BTreeSet<String>,

    /// Original schema semantics retained under the capability barrier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fold_capability_base_schema_version: Option<u32>,

    /// Unique revision identifier (ULID) for CAS operations.
    pub revision_ulid: String,

    /// When this manifest revision was published.
    pub published_at: DateTime<Utc>,

    /// Event processing watermarks.
    pub watermarks: Watermarks,

    /// Current base snapshot (periodically merged).
    pub base_snapshot: BaseSnapshot,

    /// L0 delta files pending merge into base.
    pub l0_deltas: Vec<L0Delta>,

    /// Current L0 count (for compaction triggers).
    pub l0_count: u32,

    /// L0 limits for triggering merge.
    pub l0_limits: L0Limits,

    /// Exact event batch whose processing produced this immutable revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_witness: Option<OrchestrationPublicationWitness>,

    /// Effective inputs for replay of this push publication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay: Option<PublicationReplay>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) worker_pull: Option<PullState>,

    /// Origin of a protected workspace. No build writes it yet, and reading a
    /// manifest that has it fails.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::protection::refuse_manifest_origin"
    )]
    pub(crate) protected_origin_id: Option<ulid::Ulid>,
}

/// Returns whether the selected manifest advertises a fold capability.
#[must_use]
pub fn manifest_supports(manifest: &OrchestrationManifest, capability: &str) -> bool {
    manifest.schema_version == MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES
        && manifest.validate_delete_channel().is_ok()
        && manifest.fold_capabilities.contains(capability)
}

impl OrchestrationManifest {
    /// Creates a new empty manifest.
    #[must_use]
    pub fn new(revision_ulid: impl Into<String>) -> Self {
        Self {
            manifest_id: default_manifest_id(),
            epoch: 0,
            previous_manifest_path: None,
            schema_version: MANIFEST_SCHEMA_VERSION_LEGACY,
            fold_capabilities: BTreeSet::new(),
            fold_capability_base_schema_version: None,
            revision_ulid: revision_ulid.into(),
            published_at: Utc::now(),
            watermarks: Watermarks::default(),
            base_snapshot: BaseSnapshot::default(),
            l0_deltas: Vec::new(),
            l0_count: 0,
            l0_limits: L0Limits::default(),
            publication_witness: None,
            replay: None,
            worker_pull: None,
            protected_origin_id: None,
        }
    }

    /// Returns true when only the worker-pull authority may mutate this scope.
    #[must_use]
    pub const fn uses_worker_pull(&self) -> bool {
        self.base_schema_version() == MANIFEST_SCHEMA_VERSION_WORKER_PULL
    }

    const fn base_schema_version(&self) -> u32 {
        if self.schema_version == MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES {
            match self.fold_capability_base_schema_version {
                Some(version) => version,
                None => 0,
            }
        } else {
            self.schema_version
        }
    }

    pub(crate) fn promote_base_schema(&mut self, version: u32) {
        if self.schema_version == MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES {
            self.fold_capability_base_schema_version =
                Some(self.base_schema_version().max(version));
        } else {
            self.schema_version = self.schema_version.max(version);
        }
    }

    pub(crate) fn enable_fold_capability(&mut self, capability: &str) {
        if self.schema_version != MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES {
            self.fold_capability_base_schema_version = Some(self.schema_version);
            self.schema_version = MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES;
        }
        self.fold_capabilities.insert(capability.to_owned());
    }

    /// Returns true when this manifest declares the delta delete channel.
    #[must_use]
    pub const fn declares_delete_channel(&self) -> bool {
        self.base_schema_version() >= MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL
    }

    /// Returns true when every artifact the delete channel requires is present.
    ///
    /// Emitting writers stamp the channel's schema version only once this
    /// holds, so a workspace that still carries deltas or a base snapshot from
    /// an understand-only (or pre-feature) writer keeps declaring the legacy
    /// version until those artifacts have been merged away or rebuilt.
    #[must_use]
    pub fn delete_channel_markers_complete(&self) -> bool {
        self.l0_deltas.iter().all(|delta| delta.deletions.is_some())
            && (self.base_snapshot.snapshot_id.is_none()
                || self.base_snapshot.delete_channel_version
                    >= BASE_SNAPSHOT_DELETE_CHANNEL_VERSION)
    }

    /// Verifies that a delete-channel manifest was not stripped by a writer
    /// that does not understand tombstones.
    ///
    /// # The stripping hazard
    ///
    /// [`L0Delta::deletions`], [`L0Delta::deletion_count`] and
    /// [`BaseSnapshot::delete_channel_version`] are additive JSON fields, so a
    /// pre-delete-channel compactor deserializes a tombstone-bearing manifest
    /// without them, reconstructs state with no removals, and can republish a
    /// manifest (or a merged base snapshot) in which every expired run,
    /// consumed dispatch outbox row and pruned run-key index entry has been
    /// resurrected. Nothing in JSON can make that old binary reject an
    /// additive document.
    ///
    /// # The marker that makes stripping detectable
    ///
    /// `schema_version` is a scalar the old writer *preserves* on round-trip,
    /// while the three delete-channel fields are ones it *drops*. Emitting
    /// writers therefore:
    ///
    /// - set `schema_version` to [`MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL`],
    /// - attach a `deletions` artifact to **every** L0 delta, even when the
    ///   fold removed nothing (an empty artifact is still an artifact), and
    /// - stamp [`BASE_SNAPSHOT_DELETE_CHANNEL_VERSION`] on every base snapshot
    ///   they merge.
    ///
    /// A stripped round-trip keeps `schema_version = 2` but loses the
    /// artifacts, so the combination is contradictory and this function fails
    /// closed. The projections must then be rebuilt from the ledger; the
    /// stripped manifest is not safe to fold forward.
    ///
    /// # Errors
    ///
    /// Returns a description of the inconsistency when the manifest declares
    /// the delete channel but does not carry its required artifacts, or when
    /// the manifest declares a schema version this build cannot reconstruct.
    pub fn validate_delete_channel(&self) -> Result<(), String> {
        if self.schema_version > MANIFEST_SCHEMA_VERSION_MAX {
            return Err(format!(
                "orchestration manifest schema_version {} is newer than this build supports \
                 (max {MANIFEST_SCHEMA_VERSION_MAX}); refusing to fold forward",
                self.schema_version
            ));
        }
        if self.schema_version == MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES {
            if !(MANIFEST_SCHEMA_VERSION_LEGACY..=MANIFEST_SCHEMA_VERSION_WORKER_PULL)
                .contains(&self.base_schema_version())
                || self.fold_capabilities.is_empty()
            {
                return Err("invalid fold capability manifest barrier".to_string());
            }
            if let Some(capability) =
                crate::orchestration::fold_capabilities::first_unsupported(&self.fold_capabilities)
            {
                return Err(format!(
                    "manifest requires an unsupported fold capability '{capability}'; refusing \
                     to fold forward. Deploy a compactor that implements it."
                ));
            }
        } else if !self.fold_capabilities.is_empty()
            || self.fold_capability_base_schema_version.is_some()
        {
            return Err("fold capabilities require the manifest schema barrier".to_string());
        }
        if self.uses_worker_pull() != self.worker_pull.is_some() {
            return Err("worker-pull manifest authority marker is inconsistent".to_string());
        }
        if self.uses_worker_pull()
            && self.watermarks.last_committed_event_id != self.watermarks.last_visible_event_id
        {
            return Err("worker-pull manifest carries a persisted-only watermark".to_string());
        }
        if !self.declares_delete_channel() {
            return Ok(());
        }

        if let Some(delta) = self
            .l0_deltas
            .iter()
            .find(|delta| delta.deletions.is_none())
        {
            return Err(format!(
                "orchestration manifest declares the delta delete channel \
                 (schema_version {}) but L0 delta '{}' carries no deletions artifact; \
                 a writer without delete-channel support stripped it. Rebuild the \
                 projections from the ledger before compacting again.",
                self.schema_version, delta.delta_id
            ));
        }

        if self.base_snapshot.snapshot_id.is_some()
            && self.base_snapshot.delete_channel_version < BASE_SNAPSHOT_DELETE_CHANNEL_VERSION
        {
            return Err(format!(
                "orchestration manifest declares the delta delete channel \
                 (schema_version {}) but its base snapshot records \
                 delete_channel_version {}; a writer without delete-channel support \
                 merged and stripped it. Rebuild the projections from the ledger \
                 before compacting again.",
                self.schema_version, self.base_snapshot.delete_channel_version
            ));
        }

        Ok(())
    }

    pub(crate) fn shares_projection(&self, other: &Self) -> bool {
        self.schema_version == other.schema_version
            && self.fold_capability_base_schema_version == other.fold_capability_base_schema_version
            && self.fold_capabilities == other.fold_capabilities
            && self.base_snapshot.snapshot_id == other.base_snapshot.snapshot_id
            && self.base_snapshot.delete_channel_version
                == other.base_snapshot.delete_channel_version
            && self.base_snapshot.tables == other.base_snapshot.tables
            && self.l0_deltas.len() == other.l0_deltas.len()
            && self
                .l0_deltas
                .iter()
                .zip(&other.l0_deltas)
                .all(|(left, right)| {
                    left.delta_id == right.delta_id
                        && left.tables == right.tables
                        && left.deletions == right.deletions
                })
    }

    /// Checks if L0 compaction should be triggered.
    #[must_use]
    pub fn should_compact_l0(&self) -> bool {
        if self.l0_count >= self.l0_limits.max_count {
            return true;
        }

        let total_rows: u64 = self
            .l0_deltas
            .iter()
            .map(|delta| u64::from(delta.row_counts.total()) + u64::from(delta.deletion_count))
            .sum();
        if total_rows >= u64::from(self.l0_limits.max_rows) {
            return true;
        }

        let max_age = chrono::Duration::seconds(i64::from(self.l0_limits.max_age_seconds));
        self.l0_deltas
            .iter()
            .any(|delta| Utc::now() - delta.created_at >= max_age)
    }

    /// Returns the watermark lag (time since last processed event).
    #[must_use]
    pub fn watermark_lag(&self) -> chrono::Duration {
        Utc::now() - self.watermarks.last_processed_at
    }

    /// Validates that this manifest is a legal successor to the previous revision.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest chain regresses or would allow a stale holder.
    pub fn validate_succession(&self, previous: &Self) -> Result<(), String> {
        let previous_manifest_id = parse_manifest_id(&previous.manifest_id)?;
        let next_manifest_id = parse_manifest_id(&self.manifest_id)?;
        if next_manifest_id <= previous_manifest_id {
            return Err(format!(
                "manifest_id did not advance: {} -> {}",
                previous.manifest_id, self.manifest_id
            ));
        }

        if self.epoch < previous.epoch {
            return Err(format!(
                "epoch regression: {} -> {} (stale holder)",
                previous.epoch, self.epoch
            ));
        }

        if self.protected_origin_id != previous.protected_origin_id {
            return Err("protected origin changed between manifests".to_string());
        }

        Ok(())
    }
}

/// How the publishing compactor obtained the batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationOrigin {
    /// The selected writer supplied the batch directly.
    Live,
    /// An operator supplied paths without the original publication boundaries.
    LedgerSalvage,
}

/// Versioned inputs that cannot be recovered from event envelopes alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)] // Independent settings of the recorded publication.
pub struct PublicationReplay {
    /// Tenant selected by the publishing compactor.
    pub tenant_id: String,
    /// Workspace selected by the publishing compactor.
    pub workspace_id: String,
    /// Version of the replay contract and persisted-row encoding.
    pub format_version: u32,
    /// Version of the pre-event prune, fold, and materialization rules.
    pub fold_version: u32,
    /// Origin of this batch. Older manifests can lack provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<PublicationOrigin>,
    /// First publication folded against a verified empty workspace.
    pub from_genesis: bool,
    /// Whether pre-event pruning and delta deletions were enabled.
    pub emit_tombstones: bool,
    /// Effective terminal run retention window; zero disables pruning those runs.
    pub terminal_run_days: u32,
    /// Stable fingerprint identifying the tenant HMAC key used by the fold.
    pub tenant_key_version: String,
    /// Whether this publication replaced the entire base.
    pub merged_to_base: bool,
    /// Whether an advancing committed watermark also advanced visibility.
    pub visible_durability: bool,
}

/// Exact immutable evidence for the event batch processed by one manifest revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestrationPublicationWitness {
    /// Canonically ordered event paths and payload digests.
    pub events: Vec<OrchestrationEventPublication>,
}

/// One exact event included in an orchestration publication witness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestrationEventPublication {
    /// Canonical ledger path.
    pub path: String,
    /// SHA-256 digest of the canonical event payload.
    pub checksum_sha256: String,
}

impl OrchestrationPublicationWitness {
    /// Builds a canonical exact-batch witness from typed orchestration events.
    ///
    /// # Errors
    ///
    /// Returns an error when an event cannot be canonically encoded or the
    /// batch contains a duplicate canonical path.
    pub fn for_events(events: &[OrchestrationEvent]) -> Result<Self, String> {
        let mut witnessed = events
            .iter()
            .map(|event| {
                let path = LedgerWriter::event_path(event);
                let bytes = to_canonical_bytes(event)
                    .map_err(|error| format!("failed to canonicalize event '{path}': {error}"))?;
                Ok(OrchestrationEventPublication {
                    path,
                    checksum_sha256: format!("sha256:{}", hex::encode(Sha256::digest(bytes))),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        witnessed.sort_unstable_by(|left, right| left.path.cmp(&right.path));
        if witnessed
            .windows(2)
            .any(|pair| matches!(pair, [left, right] if left.path == right.path))
        {
            return Err("orchestration publication witness contains duplicate event paths".into());
        }
        Ok(Self { events: witnessed })
    }
}

impl OrchestrationManifestPointer {
    /// Validates that this pointer is a legal successor to the previous pointer payload.
    ///
    /// # Errors
    ///
    /// Returns an error when manifest IDs regress, epochs go backwards, or the
    /// stored parent hash does not match the previous logical pointer payload.
    pub fn validate_succession(
        &self,
        previous: &Self,
        previous_logical_hash: &str,
    ) -> Result<(), String> {
        let previous_manifest_id = parse_manifest_id(&previous.manifest_id)?;
        let next_manifest_id = parse_manifest_id(&self.manifest_id)?;
        if next_manifest_id <= previous_manifest_id {
            return Err(format!(
                "pointer manifest_id did not advance: {} -> {}",
                previous.manifest_id, self.manifest_id
            ));
        }

        if self.epoch < previous.epoch {
            return Err(format!(
                "pointer epoch regression: {} -> {} (stale holder)",
                previous.epoch, self.epoch
            ));
        }

        match self.parent_pointer_hash.as_deref() {
            Some(parent_pointer_hash) if parent_pointer_hash == previous_logical_hash => Ok(()),
            Some(parent_pointer_hash) => Err(format!(
                "parent pointer hash mismatch: expected {previous_logical_hash}, got {parent_pointer_hash}"
            )),
            None => Err("missing parent_pointer_hash for pointer succession".to_string()),
        }
    }
}

/// Event processing watermarks.
///
/// Tracks which events have been processed so controllers can trust
/// that Parquet projections are reasonably fresh.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Watermarks {
    /// Last event durably committed by compaction bookkeeping.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_committed_event_id: Option<String>,

    /// Last event currently visible to readers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_visible_event_id: Option<String>,

    /// ULID of last processed event.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub events_processed_through: Option<String>,

    /// Filename of last processed ledger file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_processed_file: Option<String>,

    /// When the last event was processed.
    pub last_processed_at: DateTime<Utc>,
}

impl Watermarks {
    /// Checks if compaction is fresh enough for timer actions.
    ///
    /// Timer actions (retry, heartbeat) should not proceed if compaction
    /// is significantly behind, as they might make decisions based on stale state.
    #[must_use]
    pub fn is_fresh(&self, max_lag: chrono::Duration) -> bool {
        Utc::now() - self.last_processed_at <= max_lag
    }
}

/// Explicit ledger manifest consumed by orchestration rebuild.
///
/// This is intentionally path-driven: rebuild callers must provide explicit
/// event paths rather than relying on bucket-wide listing.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LedgerRebuildManifest {
    /// Ledger event paths to replay.
    pub event_paths: Vec<String>,
}

impl LedgerRebuildManifest {
    /// Returns deterministic replay paths filtered by current watermark floor.
    ///
    /// # Errors
    ///
    /// Returns an error if any provided event path does not match expected
    /// orchestration ledger naming (`.../{event_id}.json`).
    pub fn event_paths_after_watermark(
        &self,
        watermarks: &Watermarks,
    ) -> Result<Vec<String>, String> {
        select_rebuild_event_paths(&self.event_paths, watermarks)
    }
}

/// Selects deterministic replay paths that are newer than the safe watermark floor.
///
/// The floor uses visible/processed watermarks first, then falls back to
/// committed watermark. This ensures rebuild can safely catch up when the
/// compactor has persisted ahead of reader visibility.
///
/// # Errors
///
/// Returns an error if any path cannot be parsed as an orchestration event path.
pub fn select_rebuild_event_paths(
    event_paths: &[String],
    watermarks: &Watermarks,
) -> Result<Vec<String>, String> {
    let floor = replay_floor_event_id(watermarks);
    let mut dedup = BTreeMap::<String, String>::new();

    for path in event_paths {
        let event_id = event_id_from_ledger_path(path)
            .ok_or_else(|| format!("invalid orchestration ledger path for rebuild: '{path}'"))?;

        if floor.is_some_and(|floor| event_id <= floor) {
            continue;
        }

        dedup
            .entry(event_id.to_string())
            .or_insert_with(|| path.clone());
    }

    Ok(dedup.into_values().collect())
}

fn replay_floor_event_id(watermarks: &Watermarks) -> Option<&str> {
    watermarks
        .last_visible_event_id
        .as_deref()
        .or(watermarks.events_processed_through.as_deref())
        .or(watermarks.last_committed_event_id.as_deref())
}

/// Base snapshot metadata.
///
/// The base snapshot contains fully merged Parquet files.
/// Controllers read base + L0 deltas for current state.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BaseSnapshot {
    /// Unique snapshot identifier (ULID).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,

    /// When the base snapshot was created.
    pub published_at: DateTime<Utc>,

    /// Table file paths within the snapshot.
    pub tables: TablePaths,

    /// Delete-channel understanding of the writer that merged this snapshot.
    ///
    /// Zero means "merged without tombstone support". A writer that does not
    /// understand the delete channel drops this field on round-trip, so a
    /// manifest that declares the channel while carrying a zero here has been
    /// stripped; see [`OrchestrationManifest::validate_delete_channel`].
    #[serde(default)]
    pub delete_channel_version: u32,
}

/// Metadata for a stored Parquet artifact.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableArtifactMetadata {
    /// Scope-relative object path.
    pub path: String,
    /// SHA-256 checksum of the stored bytes (hex encoded).
    pub checksum_sha256: String,
    /// Stored object size in bytes.
    pub byte_size: u64,
}

/// Backward-compatible artifact reference for manifest table entries.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum TableArtifact {
    /// Legacy manifests stored only a raw path string.
    Legacy(String),
    /// Current manifests store full artifact metadata.
    Metadata(TableArtifactMetadata),
}

impl TableArtifact {
    /// Creates a new metadata-backed artifact reference.
    #[must_use]
    pub fn new(
        path: impl Into<String>,
        checksum_sha256: impl Into<String>,
        byte_size: u64,
    ) -> Self {
        Self::Metadata(TableArtifactMetadata {
            path: path.into(),
            checksum_sha256: checksum_sha256.into(),
            byte_size,
        })
    }

    /// Creates a legacy path-only artifact reference.
    #[must_use]
    pub fn legacy(path: impl Into<String>) -> Self {
        Self::Legacy(path.into())
    }

    /// Returns the artifact path.
    #[must_use]
    pub fn path(&self) -> &str {
        match self {
            Self::Legacy(path) => path,
            Self::Metadata(metadata) => &metadata.path,
        }
    }

    /// Returns the checksum when available.
    #[must_use]
    pub fn checksum_sha256(&self) -> Option<&str> {
        match self {
            Self::Legacy(_) => None,
            Self::Metadata(metadata) => Some(&metadata.checksum_sha256),
        }
    }

    /// Returns the byte size when available.
    #[must_use]
    pub fn byte_size(&self) -> Option<u64> {
        match self {
            Self::Legacy(_) => None,
            Self::Metadata(metadata) => Some(metadata.byte_size),
        }
    }
}

/// Paths to Parquet table files within a snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct TablePaths {
    /// Path to runs.parquet (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runs: Option<TableArtifact>,

    /// Path to tasks.parquet (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tasks: Option<TableArtifact>,

    /// Paths to org-scoped `catalog_run_index` Parquet artifacts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub catalog_run_index_by_org: BTreeMap<String, TableArtifact>,

    /// Path to `dep_satisfaction.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dep_satisfaction: Option<TableArtifact>,

    /// Path to timers.parquet (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timers: Option<TableArtifact>,

    /// Path to `dispatch_outbox.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatch_outbox: Option<TableArtifact>,

    /// Path to `sensor_state.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sensor_state: Option<TableArtifact>,

    /// Path to `sensor_evals.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sensor_evals: Option<TableArtifact>,

    /// Path to `run_key_index.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key_index: Option<TableArtifact>,

    /// Path to `run_key_conflicts.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_key_conflicts: Option<TableArtifact>,

    /// Path to `partition_status.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_status: Option<TableArtifact>,

    /// Path to `idempotency_keys.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_keys: Option<TableArtifact>,

    /// Path to `schedule_definitions.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_definitions: Option<TableArtifact>,

    /// Path to `schedule_state.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_state: Option<TableArtifact>,

    /// Path to `schedule_ticks.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_ticks: Option<TableArtifact>,

    /// Path to `backfills.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backfills: Option<TableArtifact>,

    /// Path to `backfill_chunks.parquet` (relative to storage root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backfill_chunks: Option<TableArtifact>,
}

impl TablePaths {
    /// Returns all non-empty table paths.
    #[must_use]
    pub fn all(&self) -> HashMap<String, &str> {
        self.artifacts()
            .into_iter()
            .map(|(name, artifact)| (name, artifact.path()))
            .collect()
    }

    pub(crate) fn artifacts(&self) -> HashMap<String, &TableArtifact> {
        let mut paths = HashMap::new();
        if let Some(ref p) = self.runs {
            paths.insert("runs".to_string(), p);
        }
        if let Some(ref p) = self.tasks {
            paths.insert("tasks".to_string(), p);
        }
        for (org_id, p) in &self.catalog_run_index_by_org {
            paths.insert(format!("catalog_run_index:{org_id}"), p);
        }
        if let Some(ref p) = self.dep_satisfaction {
            paths.insert("dep_satisfaction".to_string(), p);
        }
        if let Some(ref p) = self.timers {
            paths.insert("timers".to_string(), p);
        }
        if let Some(ref p) = self.dispatch_outbox {
            paths.insert("dispatch_outbox".to_string(), p);
        }
        if let Some(ref p) = self.sensor_state {
            paths.insert("sensor_state".to_string(), p);
        }
        if let Some(ref p) = self.sensor_evals {
            paths.insert("sensor_evals".to_string(), p);
        }
        if let Some(ref p) = self.run_key_index {
            paths.insert("run_key_index".to_string(), p);
        }
        if let Some(ref p) = self.run_key_conflicts {
            paths.insert("run_key_conflicts".to_string(), p);
        }
        if let Some(ref p) = self.partition_status {
            paths.insert("partition_status".to_string(), p);
        }
        if let Some(ref p) = self.idempotency_keys {
            paths.insert("idempotency_keys".to_string(), p);
        }
        if let Some(ref p) = self.schedule_definitions {
            paths.insert("schedule_definitions".to_string(), p);
        }
        if let Some(ref p) = self.schedule_state {
            paths.insert("schedule_state".to_string(), p);
        }
        if let Some(ref p) = self.schedule_ticks {
            paths.insert("schedule_ticks".to_string(), p);
        }
        if let Some(ref p) = self.backfills {
            paths.insert("backfills".to_string(), p);
        }
        if let Some(ref p) = self.backfill_chunks {
            paths.insert("backfill_chunks".to_string(), p);
        }
        paths
    }
}

/// L0 delta file metadata.
///
/// L0 deltas are small Parquet files produced by micro-compaction.
/// They are merged into the base snapshot when limits are reached.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L0Delta {
    /// Unique delta identifier (ULID).
    pub delta_id: String,

    /// When this delta was created.
    pub created_at: DateTime<Utc>,

    /// Event range covered by this delta.
    pub event_range: EventRange,

    /// Table file paths within this delta.
    pub tables: TablePaths,

    /// Number of rows in this delta (for merge optimization).
    pub row_counts: RowCounts,

    /// Deleted-key artifact for this delta, when the producing fold removed rows.
    ///
    /// Additive field: manifests written before the delete channel existed parse
    /// with no deletions, which matches their producers' behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletions: Option<TableArtifact>,

    /// Number of deleted keys recorded in the deletions artifact.
    #[serde(default)]
    pub deletion_count: u32,

    /// Whether task-related rows in this delta follow selected-chain order.
    #[serde(default, skip_serializing_if = "is_false")]
    pub task_acceptance_ordered: bool,
}

#[allow(clippy::trivially_copy_pass_by_ref)] // Serde's skip predicate takes a reference.
fn is_false(value: &bool) -> bool {
    !value
}

/// Event range covered by a delta or snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventRange {
    /// First event ULID included.
    pub from_event: String,

    /// Last event ULID included.
    pub to_event: String,

    /// Number of events in range.
    pub event_count: u32,
}

/// Row counts for merge optimization.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RowCounts {
    /// Rows in runs table.
    pub runs: u32,

    /// Rows in tasks table.
    pub tasks: u32,

    /// Rows in `catalog_run_index` table.
    pub catalog_run_index: u32,

    /// Rows in `dep_satisfaction` table.
    pub dep_satisfaction: u32,

    /// Rows in timers table.
    pub timers: u32,

    /// Rows in `dispatch_outbox` table.
    pub dispatch_outbox: u32,

    /// Rows in `sensor_state` table.
    pub sensor_state: u32,

    /// Rows in `sensor_evals` table.
    pub sensor_evals: u32,

    /// Rows in `run_key_index` table.
    pub run_key_index: u32,

    /// Rows in `run_key_conflicts` table.
    pub run_key_conflicts: u32,

    /// Rows in `partition_status` table.
    pub partition_status: u32,

    /// Rows in `idempotency_keys` table.
    pub idempotency_keys: u32,

    /// Rows in `schedule_definitions` table.
    pub schedule_definitions: u32,

    /// Rows in `schedule_state` table.
    pub schedule_state: u32,

    /// Rows in `schedule_ticks` table.
    pub schedule_ticks: u32,

    /// Rows in `backfills` table.
    pub backfills: u32,

    /// Rows in `backfill_chunks` table.
    pub backfill_chunks: u32,
}

impl RowCounts {
    /// Total rows across all tables.
    #[must_use]
    pub fn total(&self) -> u32 {
        self.runs
            + self.tasks
            + self.catalog_run_index
            + self.dep_satisfaction
            + self.timers
            + self.dispatch_outbox
            + self.sensor_state
            + self.sensor_evals
            + self.run_key_index
            + self.run_key_conflicts
            + self.partition_status
            + self.idempotency_keys
            + self.schedule_definitions
            + self.schedule_state
            + self.schedule_ticks
            + self.backfills
            + self.backfill_chunks
    }
}

/// Current schema version for [`DeltaDeletions`] artifacts.
pub const DELTA_DELETIONS_SCHEMA_VERSION: u32 = 1;

/// Keys removed from fold state by one L0 delta (the delete channel).
///
/// Persisted as an immutable JSON artifact referenced from
/// [`L0Delta::deletions`]. Readers apply these removals after merging the
/// delta's upserted rows, so deletions performed during a fold survive the
/// `base ⊎ Δ1 ⊎ Δ2 …` state reconstruction instead of being resurrected by
/// older copies of the deleted rows.
///
/// Key vectors are sorted by the producer so artifact bytes are deterministic
/// for a given fold. All fields are additive-defaultable for forward
/// compatibility, mirroring [`RowCounts`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeltaDeletions {
    /// Schema version for forward compatibility.
    pub schema_version: u32,

    /// Deleted run ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub runs: Vec<String>,

    /// Deleted task keys as (`run_id`, `task_key`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<(String, String)>,

    /// Deleted catalog run index keys as (`org_id`, `workspace_id`, `run_id`, `task_key`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub catalog_run_index: Vec<CatalogRunIndexKey>,

    /// Deleted dependency edges as (`run_id`, `upstream_task_key`, `downstream_task_key`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dep_satisfaction: Vec<(String, String, String)>,

    /// Deleted timer ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub timers: Vec<String>,

    /// Deleted dispatch outbox ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dispatch_outbox: Vec<String>,

    /// Deleted sensor ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sensor_state: Vec<String>,

    /// Deleted sensor evaluation ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sensor_evals: Vec<String>,

    /// Deleted backfill ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub backfills: Vec<String>,

    /// Deleted backfill chunk ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub backfill_chunks: Vec<String>,

    /// Deleted run keys.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub run_key_index: Vec<String>,

    /// Deleted run key conflict ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub run_key_conflicts: Vec<String>,

    /// Deleted partition status keys as (`asset_key`, `partition_key`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub partition_status: Vec<(String, String)>,

    /// Deleted idempotency keys.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub idempotency_keys: Vec<String>,

    /// Deleted schedule definition ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub schedule_definitions: Vec<String>,

    /// Deleted schedule state ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub schedule_state: Vec<String>,

    /// Deleted schedule tick ids.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub schedule_ticks: Vec<String>,
}

impl Default for DeltaDeletions {
    fn default() -> Self {
        Self {
            schema_version: DELTA_DELETIONS_SCHEMA_VERSION,
            runs: Vec::new(),
            tasks: Vec::new(),
            catalog_run_index: Vec::new(),
            dep_satisfaction: Vec::new(),
            timers: Vec::new(),
            dispatch_outbox: Vec::new(),
            sensor_state: Vec::new(),
            sensor_evals: Vec::new(),
            backfills: Vec::new(),
            backfill_chunks: Vec::new(),
            run_key_index: Vec::new(),
            run_key_conflicts: Vec::new(),
            partition_status: Vec::new(),
            idempotency_keys: Vec::new(),
            schedule_definitions: Vec::new(),
            schedule_state: Vec::new(),
            schedule_ticks: Vec::new(),
        }
    }
}

impl DeltaDeletions {
    /// Rejects artifacts written by a newer delete-channel schema.
    ///
    /// Tombstones are a *subtractive* channel: silently ignoring keys this
    /// build does not understand reconstructs state with rows that a newer
    /// producer already deleted, which is exactly the resurrection this
    /// channel exists to prevent. Unknown versions therefore fail closed
    /// rather than being tolerated as forward-compatible.
    ///
    /// # Errors
    ///
    /// Returns a description when `schema_version` is not
    /// [`DELTA_DELETIONS_SCHEMA_VERSION`].
    pub fn validate_schema_version(&self) -> Result<(), String> {
        if self.schema_version == DELTA_DELETIONS_SCHEMA_VERSION {
            return Ok(());
        }
        Err(format!(
            "unsupported delta deletions schema_version {}; expected \
             {DELTA_DELETIONS_SCHEMA_VERSION}. Tombstones cannot be partially \
             understood, so this build refuses to reconstruct state from it.",
            self.schema_version
        ))
    }

    /// Returns true when no keys are recorded for deletion.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
            && self.tasks.is_empty()
            && self.catalog_run_index.is_empty()
            && self.dep_satisfaction.is_empty()
            && self.timers.is_empty()
            && self.dispatch_outbox.is_empty()
            && self.sensor_state.is_empty()
            && self.sensor_evals.is_empty()
            && self.backfills.is_empty()
            && self.backfill_chunks.is_empty()
            && self.run_key_index.is_empty()
            && self.run_key_conflicts.is_empty()
            && self.partition_status.is_empty()
            && self.idempotency_keys.is_empty()
            && self.schedule_definitions.is_empty()
            && self.schedule_state.is_empty()
            && self.schedule_ticks.is_empty()
    }

    /// Total deleted keys across all tables.
    #[must_use]
    pub fn total(&self) -> u32 {
        let total = self
            .runs
            .len()
            .saturating_add(self.tasks.len())
            .saturating_add(self.catalog_run_index.len())
            .saturating_add(self.dep_satisfaction.len())
            .saturating_add(self.timers.len())
            .saturating_add(self.dispatch_outbox.len())
            .saturating_add(self.sensor_state.len())
            .saturating_add(self.sensor_evals.len())
            .saturating_add(self.backfills.len())
            .saturating_add(self.backfill_chunks.len())
            .saturating_add(self.run_key_index.len())
            .saturating_add(self.run_key_conflicts.len())
            .saturating_add(self.partition_status.len())
            .saturating_add(self.idempotency_keys.len())
            .saturating_add(self.schedule_definitions.len())
            .saturating_add(self.schedule_state.len())
            .saturating_add(self.schedule_ticks.len());
        u32::try_from(total).unwrap_or(u32::MAX)
    }
}

/// L0 compaction limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L0Limits {
    /// Maximum L0 files before merge is triggered.
    pub max_count: u32,

    /// Maximum L0 total rows before merge is triggered.
    pub max_rows: u32,

    /// Maximum L0 age before merge is triggered.
    pub max_age_seconds: u32,
}

impl Default for L0Limits {
    fn default() -> Self {
        Self {
            max_count: 10,
            max_rows: 100_000,
            max_age_seconds: 300, // 5 minutes
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[test]
    fn capability_barrier_roundtrips_and_older_compactors_refuse_it() {
        let mut manifest = OrchestrationManifest::new("revision");
        assert!(!manifest_supports(&manifest, LEASE_EXPIRY_V1));
        manifest.enable_fold_capability(LEASE_EXPIRY_V1);
        let bytes = serde_json::to_vec(&manifest).unwrap();
        let decoded: OrchestrationManifest = serde_json::from_slice(&bytes).unwrap();
        assert!(manifest_supports(&decoded, LEASE_EXPIRY_V1));
        assert_eq!(
            decoded.fold_capabilities.iter().collect::<Vec<_>>(),
            vec![LEASE_EXPIRY_V1]
        );
        // Reproduce the deployed reader's schema check against the published bytes.
        let old_schema_version: u32 = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
            ["schema_version"]
            .as_u64()
            .unwrap()
            .try_into()
            .unwrap();
        let old_validate = |version| {
            if version > MANIFEST_SCHEMA_VERSION_WORKER_PULL {
                Err("newer than this build supports; refusing to fold forward")
            } else {
                Ok(())
            }
        };
        assert!(old_validate(old_schema_version).is_err());
        assert_eq!(
            decoded.fold_capability_base_schema_version,
            Some(MANIFEST_SCHEMA_VERSION_LEGACY)
        );
    }

    #[test]
    fn capability_barrier_preserves_base_schema_and_rejects_unknown_capabilities() {
        for base in MANIFEST_SCHEMA_VERSION_LEGACY..=MANIFEST_SCHEMA_VERSION_WORKER_PULL {
            let mut manifest = OrchestrationManifest::new("revision");
            manifest.schema_version = base;
            manifest.enable_fold_capability(LEASE_EXPIRY_V1);
            assert_eq!(
                manifest.uses_worker_pull(),
                base == MANIFEST_SCHEMA_VERSION_WORKER_PULL
            );
            assert_eq!(
                manifest.declares_delete_channel(),
                base >= MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL
            );
        }
        // Every registered capability is supported; an unregistered one fails closed.
        let mut manifest = OrchestrationManifest::new("revision");
        manifest.enable_fold_capability("future_area.feature.v9");
        assert!(!manifest_supports(&manifest, "future_area.feature.v9"));
        let error = manifest.validate_delete_channel().unwrap_err();
        assert!(error.contains("future_area.feature.v9"), "{error}");
    }
    #[test]
    fn test_manifest_serialization() {
        let manifest = OrchestrationManifest::new("01HQXYZ123REV");

        let json = serde_json::to_string_pretty(&manifest).unwrap();
        assert!(json.contains("watermarks"));
        assert!(json.contains("base_snapshot"));
        assert!(json.contains("l0_deltas"));

        let parsed: OrchestrationManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.schema_version, 1);
        assert_eq!(parsed.revision_ulid, "01HQXYZ123REV");
    }

    #[test]
    fn test_watermark_freshness() {
        let watermarks = Watermarks {
            last_processed_at: Utc::now() - Duration::seconds(10),
            ..Default::default()
        };

        // Fresh within 30s
        assert!(watermarks.is_fresh(Duration::seconds(30)));

        // Not fresh within 5s
        assert!(!watermarks.is_fresh(Duration::seconds(5)));
    }

    #[test]
    fn test_l0_compaction_trigger() {
        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");
        manifest.l0_limits.max_count = 5;
        manifest.l0_limits.max_rows = u32::MAX;
        manifest.l0_limits.max_age_seconds = u32::MAX;

        // Not triggered initially
        assert!(!manifest.should_compact_l0());

        // Triggered at limit
        manifest.l0_count = 5;
        assert!(manifest.should_compact_l0());

        // Triggered above limit
        manifest.l0_count = 10;
        assert!(manifest.should_compact_l0());
    }

    #[test]
    fn test_l0_compaction_trigger_includes_rows_and_age() {
        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");
        manifest.l0_limits.max_count = u32::MAX;
        manifest.l0_limits.max_rows = 5;
        manifest.l0_limits.max_age_seconds = 10;
        manifest.l0_deltas.push(L0Delta {
            delta_id: "01HQXYZ456DEL".to_string(),
            created_at: Utc::now() - Duration::seconds(30),
            event_range: EventRange {
                from_event: "01HQXYZ001EVT".to_string(),
                to_event: "01HQXYZ010EVT".to_string(),
                event_count: 10,
            },
            tables: TablePaths::default(),
            row_counts: RowCounts {
                runs: 6,
                ..Default::default()
            },
            deletions: None,
            deletion_count: 0,
            task_acceptance_ordered: false,
        });
        manifest.l0_count = 1;

        assert!(
            manifest.should_compact_l0(),
            "row and age thresholds should also trigger merge"
        );
    }

    #[test]
    fn test_manifest_succession_rejects_regression() {
        let mut previous = OrchestrationManifest::new("01HQXYZ123REV");
        previous.manifest_id = "00000000000000000005".to_string();
        previous.epoch = 7;

        let mut next = OrchestrationManifest::new("01HQXYZ124REV");
        next.manifest_id = "00000000000000000004".to_string();
        next.epoch = 6;

        let error = next
            .validate_succession(&previous)
            .expect_err("regression must be rejected");
        assert!(
            error.contains("manifest_id did not advance") || error.contains("epoch regression")
        );
    }

    #[test]
    fn test_pointer_succession_requires_parent_hash_match() {
        let previous = OrchestrationManifestPointer {
            manifest_id: "00000000000000000005".to_string(),
            manifest_path: "state/orchestration/manifests/00000000000000000005.json".to_string(),
            epoch: 7,
            parent_pointer_hash: Some("sha256:older".to_string()),
            updated_at: Utc::now(),
        };
        let next = OrchestrationManifestPointer {
            manifest_id: "00000000000000000006".to_string(),
            manifest_path: "state/orchestration/manifests/00000000000000000006.json".to_string(),
            epoch: 7,
            parent_pointer_hash: Some("sha256:expected".to_string()),
            updated_at: Utc::now(),
        };

        assert!(
            next.validate_succession(&previous, "sha256:expected")
                .is_ok()
        );
        assert!(
            next.validate_succession(&previous, "sha256:different")
                .expect_err("hash mismatch must fail")
                .contains("parent pointer hash mismatch")
        );
    }

    #[test]
    fn test_table_paths_all() {
        let mut tables = TablePaths {
            runs: Some(TableArtifact::legacy("runs/snapshot-01.parquet")),
            tasks: Some(TableArtifact::new(
                "tasks/snapshot-01.abcd1234.parquet",
                "sha256:abcd1234",
                42,
            )),
            ..Default::default()
        };
        tables.catalog_run_index_by_org.insert(
            "org_01".to_string(),
            TableArtifact::legacy("catalog_run_index/org_01/snapshot-01.parquet"),
        );

        let all = tables.all();
        assert_eq!(all.len(), 3);
        assert_eq!(all.get("runs"), Some(&"runs/snapshot-01.parquet"));
        assert_eq!(
            all.get("tasks"),
            Some(&"tasks/snapshot-01.abcd1234.parquet")
        );
        assert_eq!(
            all.get("catalog_run_index:org_01"),
            Some(&"catalog_run_index/org_01/snapshot-01.parquet")
        );
    }

    #[test]
    fn test_row_counts_total() {
        let counts = RowCounts {
            runs: 10,
            tasks: 100,
            catalog_run_index: 3,
            dep_satisfaction: 300,
            timers: 50,
            dispatch_outbox: 40,
            sensor_state: 5,
            sensor_evals: 7,
            run_key_index: 0,
            run_key_conflicts: 0,
            partition_status: 9,
            idempotency_keys: 8,
            schedule_definitions: 0,
            schedule_state: 0,
            schedule_ticks: 0,
            backfills: 0,
            backfill_chunks: 0,
        };

        assert_eq!(counts.total(), 532);
    }

    #[test]
    fn test_manifest_with_l0_deltas() {
        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");

        let delta = L0Delta {
            delta_id: "01HQXYZ456DEL".to_string(),
            created_at: Utc::now(),
            event_range: EventRange {
                from_event: "01HQXYZ001EVT".to_string(),
                to_event: "01HQXYZ010EVT".to_string(),
                event_count: 10,
            },
            tables: TablePaths {
                tasks: Some(TableArtifact::legacy("l0/delta-01/tasks.parquet")),
                ..Default::default()
            },
            row_counts: RowCounts {
                tasks: 25,
                ..Default::default()
            },
            deletions: None,
            deletion_count: 0,
            task_acceptance_ordered: false,
        };

        manifest.l0_deltas.push(delta);
        manifest.l0_count = 1;

        let json = serde_json::to_string_pretty(&manifest).unwrap();
        assert!(json.contains("l0/delta-01/tasks.parquet"));
        assert!(json.contains("01HQXYZ001EVT"));
    }

    /// Builds a manifest whose single L0 delta carries a tombstone artifact,
    /// stamped exactly the way an emitting compactor stamps it.
    fn tombstone_bearing_manifest() -> OrchestrationManifest {
        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");
        manifest.schema_version = MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL;
        manifest.base_snapshot = BaseSnapshot {
            snapshot_id: Some("01HQXYZBASE0000000000000000".to_string()),
            published_at: Utc::now(),
            tables: TablePaths::default(),
            delete_channel_version: BASE_SNAPSHOT_DELETE_CHANNEL_VERSION,
        };
        manifest.l0_deltas.push(L0Delta {
            delta_id: "01HQXYZ456DEL".to_string(),
            created_at: Utc::now(),
            event_range: EventRange {
                from_event: "01HQXYZ001EVT".to_string(),
                to_event: "01HQXYZ010EVT".to_string(),
                event_count: 10,
            },
            tables: TablePaths::default(),
            row_counts: RowCounts::default(),
            deletions: Some(TableArtifact::legacy("l0/delta-01/deletions.json")),
            deletion_count: 3,
            task_acceptance_ordered: false,
        });
        manifest.l0_count = 1;
        manifest
    }

    /// The `c3c0867` shape of an L0 delta: no `deletions`, no `deletion_count`.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct PreDeleteChannelL0Delta {
        delta_id: String,
        created_at: DateTime<Utc>,
        event_range: EventRange,
        tables: TablePaths,
        row_counts: RowCounts,
    }

    /// The `c3c0867` shape of a manifest, carrying the pre-change `L0Delta`
    /// and the pre-change `BaseSnapshot` (no `delete_channel_version`).
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct PreDeleteChannelManifest {
        #[serde(default = "default_manifest_id")]
        manifest_id: String,
        #[serde(default)]
        epoch: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        previous_manifest_path: Option<String>,
        schema_version: u32,
        revision_ulid: String,
        published_at: DateTime<Utc>,
        watermarks: Watermarks,
        base_snapshot: PreDeleteChannelBaseSnapshot,
        l0_deltas: Vec<PreDeleteChannelL0Delta>,
        l0_count: u32,
        l0_limits: L0Limits,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        publication_witness: Option<OrchestrationPublicationWitness>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct PreDeleteChannelBaseSnapshot {
        #[serde(skip_serializing_if = "Option::is_none")]
        snapshot_id: Option<String>,
        published_at: DateTime<Utc>,
        tables: TablePaths,
    }

    #[test]
    fn test_l0_delta_without_deletion_fields_parses_as_no_deletions() {
        // Manifests written before the delete channel existed must keep parsing.
        let json = r#"{
            "delta_id": "01HQXYZ456DEL",
            "created_at": "2026-02-21T00:00:00Z",
            "event_range": {
                "from_event": "01HQXYZ001EVT",
                "to_event": "01HQXYZ010EVT",
                "event_count": 10
            },
            "tables": {},
            "row_counts": {}
        }"#;

        let delta: L0Delta = serde_json::from_str(json).expect("legacy delta parses");
        assert!(delta.deletions.is_none());
        assert_eq!(delta.deletion_count, 0);
        assert!(!delta.task_acceptance_ordered);

        // A legacy manifest that never declared the channel folds forward.
        let mut legacy_manifest = OrchestrationManifest::new("01HQXYZ123REV");
        legacy_manifest.l0_deltas.push(delta);
        legacy_manifest.l0_count = 1;
        assert_eq!(
            legacy_manifest.schema_version,
            MANIFEST_SCHEMA_VERSION_LEGACY
        );
        legacy_manifest
            .validate_delete_channel()
            .expect("a manifest that never declared the channel stays foldable");
    }

    #[test]
    fn test_tombstone_manifest_stripped_by_pre_change_writer_is_rejected() {
        // A compactor at c3c0867 deserializes a tombstone-bearing manifest with
        // the pre-change structs, losing every `deletions` reference and the
        // base snapshot's delete-channel stamp, then republishes. `schema_version`
        // is a plain scalar it round-trips untouched, which is what makes the
        // strip detectable.
        let manifest = tombstone_bearing_manifest();
        manifest
            .validate_delete_channel()
            .expect("a correctly stamped delete-channel manifest is foldable");

        let bytes = serde_json::to_vec(&manifest).expect("serialize v2 manifest");
        let stripped: PreDeleteChannelManifest =
            serde_json::from_slice(&bytes).expect("pre-change reader parses the v2 manifest");
        assert_eq!(
            stripped.schema_version, MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL,
            "the pre-change reader preserves schema_version verbatim"
        );

        let republished = serde_json::to_vec(&stripped).expect("pre-change writer republishes");
        let reloaded: OrchestrationManifest =
            serde_json::from_slice(&republished).expect("new reader parses the republished bytes");
        assert!(
            reloaded.l0_deltas.iter().all(|d| d.deletions.is_none()),
            "the round trip must actually strip the tombstone references"
        );
        assert_eq!(reloaded.base_snapshot.delete_channel_version, 0);

        let error = reloaded
            .validate_delete_channel()
            .expect_err("stripped delete-channel manifest must fail closed, not fold forward");
        assert!(
            error.contains("stripped"),
            "the failure must name the stripping cause: {error}"
        );
        assert!(
            error.contains("Rebuild"),
            "the failure must direct the operator to a ledger rebuild: {error}"
        );
    }

    #[test]
    fn test_delete_channel_manifest_requires_stamped_base_snapshot() {
        // A pre-change compactor that merges every delta into the base leaves
        // no L0 delta to inspect; the base snapshot stamp is the second marker
        // it drops, so the strip is still detected.
        let mut manifest = tombstone_bearing_manifest();
        manifest.l0_deltas.clear();
        manifest.l0_count = 0;
        manifest
            .validate_delete_channel()
            .expect("a stamped base snapshot with no deltas is foldable");

        manifest.base_snapshot.delete_channel_version = 0;
        let error = manifest
            .validate_delete_channel()
            .expect_err("an unstamped base snapshot under schema_version 2 must fail closed");
        assert!(error.contains("base snapshot"), "{error}");
    }

    #[test]
    fn test_manifest_newer_than_this_build_fails_closed() {
        let mut manifest = tombstone_bearing_manifest();
        manifest.schema_version = MANIFEST_SCHEMA_VERSION_MAX + 1;
        let error = manifest
            .validate_delete_channel()
            .expect_err("an unknown future manifest schema must fail closed");
        assert!(error.contains("newer than this build supports"), "{error}");
    }

    #[test]
    fn dependency_release_shares_the_capability_barrier_with_lease_expiry() {
        use crate::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

        let mut manifest = tombstone_bearing_manifest();
        manifest.enable_fold_capability(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1);
        // Compactors released before the barrier accepted at most version 3.
        assert_eq!(
            manifest.schema_version,
            MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES
        );
        assert_eq!(
            manifest.fold_capability_base_schema_version,
            Some(MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL)
        );
        assert!(manifest.declares_delete_channel());
        assert!(manifest_supports(
            &manifest,
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
        ));
        assert!(!manifest_supports(&manifest, LEASE_EXPIRY_V1));

        // Both capabilities share one barrier and one base schema level.
        manifest.enable_fold_capability(LEASE_EXPIRY_V1);
        manifest.promote_base_schema(MANIFEST_SCHEMA_VERSION_LEGACY);
        assert_eq!(
            manifest.fold_capability_base_schema_version,
            Some(MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL)
        );
        let round_trip: OrchestrationManifest =
            serde_json::from_slice(&serde_json::to_vec(&manifest).expect("serialize"))
                .expect("deserialize");
        assert!(manifest_supports(
            &round_trip,
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
        ));
        assert!(manifest_supports(&round_trip, LEASE_EXPIRY_V1));

        // A barrier stripped of its capabilities, or capabilities without the
        // barrier, fail closed.
        let mut stripped = manifest.clone();
        stripped.fold_capabilities.clear();
        assert!(stripped.validate_delete_channel().is_err());
        let mut unmarked = OrchestrationManifest::new("01HQXYZ123REV");
        unmarked
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        assert!(unmarked.validate_delete_channel().is_err());
        assert!(!manifest_supports(
            &unmarked,
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
        ));
    }

    #[test]
    fn test_delta_deletions_roundtrip_and_unknown_version_fails_closed() {
        let deletions = DeltaDeletions {
            runs: vec!["run_01".to_string()],
            tasks: vec![("run_01".to_string(), "extract".to_string())],
            dispatch_outbox: vec!["dispatch:run_01:extract:1".to_string()],
            ..DeltaDeletions::default()
        };
        assert!(!deletions.is_empty());
        assert_eq!(deletions.total(), 3);
        assert_eq!(deletions.schema_version, DELTA_DELETIONS_SCHEMA_VERSION);

        let json = serde_json::to_string_pretty(&deletions).expect("serialize");
        let parsed: DeltaDeletions = serde_json::from_str(&json).expect("parse");
        assert_eq!(parsed, deletions);
        parsed
            .validate_schema_version()
            .expect("the current schema version is accepted");

        // A newer producer's artifact may carry deletion keys this build cannot
        // interpret. Ignoring them would resurrect rows the producer deleted, so
        // the artifact is rejected instead of being treated as forward-compatible.
        let future = r#"{
            "schema_version": 2,
            "runs": ["run_02"],
            "future_table": ["x"]
        }"#;
        let parsed: DeltaDeletions = serde_json::from_str(future).expect("future parses");
        let error = parsed
            .validate_schema_version()
            .expect_err("an unknown deletions schema version must fail closed");
        assert!(
            error.contains("unsupported delta deletions schema_version 2"),
            "{error}"
        );

        let empty = DeltaDeletions::default();
        assert!(empty.is_empty());
        assert_eq!(empty.total(), 0);
        empty
            .validate_schema_version()
            .expect("the default artifact is at the current version");
    }

    #[test]
    fn test_l0_compaction_trigger_counts_deletions_toward_row_limit() {
        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");
        manifest.l0_limits.max_count = u32::MAX;
        manifest.l0_limits.max_rows = 5;
        manifest.l0_limits.max_age_seconds = u32::MAX;
        manifest.l0_deltas.push(L0Delta {
            delta_id: "01HQXYZ457DEL".to_string(),
            created_at: Utc::now(),
            event_range: EventRange {
                from_event: "01HQXYZ001EVT".to_string(),
                to_event: "01HQXYZ010EVT".to_string(),
                event_count: 10,
            },
            tables: TablePaths::default(),
            row_counts: RowCounts::default(),
            deletions: None,
            deletion_count: 6,
            task_acceptance_ordered: false,
        });
        manifest.l0_count = 1;

        assert!(
            manifest.should_compact_l0(),
            "deletion-heavy deltas should trigger base merge via the row limit"
        );
    }

    #[test]
    fn test_select_rebuild_event_paths_filters_by_visible_watermark() {
        let watermarks = Watermarks {
            last_committed_event_id: Some("01J1DR0003".to_string()),
            last_visible_event_id: Some("01J1DR0002".to_string()),
            events_processed_through: Some("01J1DR0002".to_string()),
            last_processed_file: Some(
                "ledger/orchestration/2026-02-21/01J1DR0002.json".to_string(),
            ),
            last_processed_at: Utc::now(),
        };

        let event_paths = vec![
            "ledger/orchestration/2026-02-21/01J1DR0001.json".to_string(),
            "ledger/orchestration/2026-02-21/01J1DR0002.json".to_string(),
            "ledger/orchestration/2026-02-21/01J1DR0003.json".to_string(),
            "ledger/orchestration/2026-02-21/01J1DR0003.json".to_string(),
        ];

        let selected = select_rebuild_event_paths(&event_paths, &watermarks).expect("selected");
        assert_eq!(
            selected,
            vec!["ledger/orchestration/2026-02-21/01J1DR0003.json".to_string()]
        );
    }

    #[test]
    fn test_select_rebuild_event_paths_ignores_stale_timestamp_if_ids_are_ordered() {
        let watermarks = Watermarks {
            last_committed_event_id: Some("01J1DR0001".to_string()),
            last_visible_event_id: Some("01J1DR0001".to_string()),
            events_processed_through: Some("01J1DR0001".to_string()),
            last_processed_file: Some(
                "ledger/orchestration/2026-02-21/01J1DR0001.json".to_string(),
            ),
            last_processed_at: Utc::now() - Duration::minutes(45),
        };

        let manifest = LedgerRebuildManifest {
            event_paths: vec![
                "ledger/orchestration/2026-02-21/01J1DR0001.json".to_string(),
                "ledger/orchestration/2026-02-21/01J1DR0002.json".to_string(),
            ],
        };

        let selected = manifest
            .event_paths_after_watermark(&watermarks)
            .expect("selected");
        assert_eq!(
            selected,
            vec!["ledger/orchestration/2026-02-21/01J1DR0002.json".to_string()]
        );
    }
}
