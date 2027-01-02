//! Orchestration snapshot reconciliation and orphan cleanup.
//!
//! This describes ordinary workspaces. A component that serves protected ones has
//! another walk, which reads the complete history or fails. The file
//! `reconciler/protected.rs` describes it.
//!
//! # Manifest chain walk
//!
//! Every check and repair walks the manifest chain from the snapshot that the
//! manifest pointer selects, through each `previous_manifest_path`. It
//! protects every manifest it reaches and the base and L0 directories those
//! manifests reference; anything else under those prefixes is an orphan.
//!
//! The walk handles a missing pointer, the retired legacy root manifest,
//! `state/orchestration/manifest.json`, and revisits explicitly (#500):
//!
//! - **Without a pointer, the legacy root is the current manifest while no
//!   snapshot exists.** The walk protects what it references, if it exists.
//!   A writer still requires a pointer. A pending pointer can admit the
//!   first snapshot, which has no immutable predecessor.
//! - **A snapshot without a pointer fails the check once it has settled.**
//!   Every publish creates the pointer right after its snapshot, so a
//!   snapshot without one is a first publish whose pointer has not landed
//!   yet, or state whose pointer was lost or never landed. The walk cannot
//!   tell then which snapshot holds the current state, and the legacy root,
//!   if any, can predate all of them, because builds since v0.1.5 no longer
//!   update it. A snapshot older than the delete quarantine is not a publish
//!   in flight, so the check fails with an
//!   [`OrchestrationManifestPointerMissing`]. The check reports a younger one
//!   as an orphan, which the quarantine defers. While the pointer is still
//!   missing, a repair whose report has aged fails the same way when the
//!   report or storage lists any snapshot, settled or not: a snapshot
//!   published after the report was made is not in it, and a younger one can
//!   be a first publish whose L0 directory, written before the snapshot, the
//!   report lists as an orphan.
//! - **The legacy root ends the chain at its oldest snapshot.** Builds before
//!   v0.1.5 recorded the legacy root as the predecessor of a snapshot they
//!   published while no pointer existed, and overwrote that object with
//!   every head they published. Its own link is a copy of some head's link,
//!   so following it loops back into the chain. The walk protects what the
//!   object currently references, if it still exists, and stops there.
//!   Without a pointer no older snapshot existed either, unless the pointer
//!   had been lost. So a listed snapshot outside the chain whose path names
//!   a smaller manifest id than the path of the snapshot that links to the
//!   legacy root is history the walk cut off: that link was rewritten, or
//!   such a build published over a lost pointer. The check then fails with
//!   an [`OrchestrationManifestChainLegacyRootLink`], and a repair fails the
//!   same way when its report or the current listing shows such a snapshot.
//! - **A revisited manifest fails the check and the repair.** Writers link
//!   each snapshot to the one the pointer selected when it was published,
//!   which has a smaller manifest id, so a link back to a manifest the walk
//!   already read means create-only history was rewritten. The error's
//!   source is an [`OrchestrationManifestChainCycle`].
//!
//! In these failures the snapshots the walk cannot reach would look like
//! orphans, and cleanup could delete history or state that is still live,
//! so the reconciler fails closed instead of reporting a finding and
//! carrying on. A legacy root that cannot be read or does not parse fails
//! closed too, because the walk cannot tell what it references. The chain
//! errors name the current manifest and every hop with the manifest id,
//! revision and epoch it records; the missing pointer error names what the
//! legacy root records and every snapshot. Repair automation counts such a
//! run as `check_failed` and deletes nothing.

use std::collections::{BTreeSet, HashMap};
use std::fmt;

use chrono::{DateTime, Duration, Utc};
use metrics::counter;
use serde::{Deserialize, Serialize};

use arco_core::{FlowPaths, ScopedStorage};

use crate::error::{Error, MissingPointerReason, Result};
use crate::metrics::{labels as metric_labels, names as metric_names};
use crate::paths::{
    orchestration_base_snapshot_dir, orchestration_l0_dir, orchestration_manifest_pointer_path,
};

use super::manifest::{OrchestrationManifest, parse_manifest_id};
use super::pointer::{self, LogicalPointer, ReadPointer};
use super::protection;

mod protected;

const ORCHESTRATION_BASE_PREFIX: &str = "state/orchestration/base";
const ORCHESTRATION_L0_PREFIX: &str = "state/orchestration/l0";
const ORCHESTRATION_MANIFEST_PREFIX: &str = "state/orchestration/manifests";
const DEFAULT_MINIMUM_REPORT_AGE_BEFORE_DELETE_SECS: i64 = 60 * 60;
/// Hops a chain error message names at each end of the chain; the rest are
/// counted.
const MESSAGE_EDGE_HOPS: usize = 8;
/// Snapshots a legacy root link or missing pointer message names; the rest
/// are counted.
const MESSAGE_SNAPSHOTS: usize = 8;

/// One manifest the chain walk read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainHop {
    /// Path the manifest was read from.
    pub path: String,
    /// Manifest id the manifest records. An intact snapshot records the id
    /// that its path names.
    pub manifest_id: String,
    /// Revision the manifest records.
    pub revision_ulid: String,
    /// Epoch the manifest records.
    pub epoch: u64,
}

impl fmt::Display for OrchestrationManifestChainHop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (manifest_id {}, revision {}, epoch {})",
            self.path, self.manifest_id, self.revision_ulid, self.epoch
        )
    }
}

/// A predecessor link that revisits a manifest the chain walk already read.
///
/// [`OrchestrationReconciler`] checks and repairs fail with a storage error
/// whose source is this value; [`Self::from_error`] recovers it. The message
/// keeps the `cycle detected in orchestration manifest chain at <path>` prefix
/// that operators match on, then names the hops. Past 16 hops it names the
/// first and last eight and the revisited one, and counts the rest;
/// [`Self::hops`] always holds all of them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainCycle {
    /// Snapshot the manifest pointer selects, where the walk starts.
    pub current_manifest_path: String,
    /// Every manifest the walk read, in walk order from the current manifest.
    /// The last is the looping hop: its predecessor link is `revisited_path`.
    pub hops: Vec<OrchestrationManifestChainHop>,
    /// Path the looping link names, which an earlier hop already read.
    pub revisited_path: String,
}

impl OrchestrationManifestChainCycle {
    /// Returns the cycle an [`OrchestrationReconciler`] error carries, if any.
    #[must_use]
    pub fn from_error(error: &Error) -> Option<&Self> {
        storage_error_source(error)
    }

    /// Returns the index in [`Self::hops`] of the manifest the looping link
    /// revisits.
    #[must_use]
    pub fn revisited_hop_index(&self) -> Option<usize> {
        self.hops
            .iter()
            .position(|hop| hop.path == self.revisited_path)
    }
}

impl fmt::Display for OrchestrationManifestChainCycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let revisited = self.revisited_hop_index();
        write!(
            f,
            "cycle detected in orchestration manifest chain at {}: current manifest {}, {}:",
            self.revisited_path,
            self.current_manifest_path,
            counted(self.hops.len(), "hop", "hops"),
        )?;
        write_hops(f, &self.hops, revisited)?;
        match revisited {
            Some(index) => write!(f, " -> {}, which is hop {}", self.revisited_path, index + 1),
            None => write!(f, " -> {}", self.revisited_path),
        }
    }
}

impl std::error::Error for OrchestrationManifestChainCycle {}

/// A chain that ends at the retired legacy root manifest while storage lists
/// older manifest snapshots outside it.
///
/// Builds before v0.1.5 linked a snapshot to the legacy root only when they
/// published it while no pointer existed, so in an intact chain no snapshot
/// is older than the one that links to it. The module documentation
/// describes what an older one means. [`OrchestrationReconciler`] checks and repairs
/// fail with a storage error whose source is this value; [`Self::from_error`]
/// recovers it. The message starts with `orchestration manifest chain ends at
/// the legacy root manifest` and names the hops the way an
/// [`OrchestrationManifestChainCycle`] message does, then the eight newest
/// older snapshots, and counts the rest; [`Self::hops`] and
/// [`Self::older_snapshot_paths`] always hold all of them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainLegacyRootLink {
    /// Snapshot the manifest pointer selects, where the walk starts.
    pub current_manifest_path: String,
    /// Every manifest the walk read, in walk order from the current manifest.
    /// The last one links to the legacy root.
    pub hops: Vec<OrchestrationManifestChainHop>,
    /// Snapshots outside the chain whose path names a smaller manifest id
    /// than the path of the last hop, newest first. When that path is not a
    /// canonical snapshot path it bounds nothing, so this holds every
    /// snapshot outside the chain.
    pub older_snapshot_paths: Vec<String>,
}

impl OrchestrationManifestChainLegacyRootLink {
    /// Returns the legacy root link an [`OrchestrationReconciler`] error
    /// carries, if any.
    #[must_use]
    pub fn from_error(error: &Error) -> Option<&Self> {
        storage_error_source(error)
    }
}

impl fmt::Display for OrchestrationManifestChainLegacyRootLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let legacy_root = FlowPaths::orchestration_manifest_path();
        write!(
            f,
            "orchestration manifest chain ends at the legacy root manifest {legacy_root} while \
             older manifest snapshots exist: current manifest {}, {}:",
            self.current_manifest_path,
            counted(self.hops.len(), "hop", "hops"),
        )?;
        write_hops(f, &self.hops, None)?;
        write!(
            f,
            " -> {legacy_root}; {} outside the chain, newest first:",
            counted(
                self.older_snapshot_paths.len(),
                "older snapshot",
                "older snapshots"
            ),
        )?;
        write_paths(f, &self.older_snapshot_paths)
    }
}

impl std::error::Error for OrchestrationManifestChainLegacyRootLink {}

/// A missing manifest pointer while storage lists manifest snapshots.
///
/// Every publish creates the pointer right after its snapshot, so a snapshot
/// that has outlived the delete quarantine without a pointer means that the
/// pointer was lost, or that a first publish stopped before its pointer. The
/// module documentation describes why the reconciler fails closed then. A
/// repair with an aged report also fails with it over a younger snapshot,
/// which can be a first publish in flight; that repair succeeds once the
/// pointer lands.
/// [`OrchestrationReconciler`] checks and repairs fail with a storage error
/// whose source is this value; [`Self::from_error`] recovers it. The message
/// starts with `orchestration manifest pointer <path> is missing while
/// manifest snapshots exist`, then names the legacy root and the eight newest
/// snapshots, and counts the rest; [`Self::snapshot_paths`] always holds all
/// of them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestPointerMissing {
    /// What the retired legacy root manifest records, if it exists. Without
    /// a pointer the compactor bootstraps from it.
    pub legacy_root: Option<OrchestrationManifestChainHop>,
    /// Canonical manifest snapshots, newest first: every one storage lists
    /// for a check, or that the report or storage lists for a repair.
    pub snapshot_paths: Vec<String>,
}

impl OrchestrationManifestPointerMissing {
    /// Returns the missing pointer an [`OrchestrationReconciler`] error
    /// carries, if any.
    #[must_use]
    pub fn from_error(error: &Error) -> Option<&Self> {
        storage_error_source(error)
    }
}

impl fmt::Display for OrchestrationManifestPointerMissing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "orchestration manifest pointer {} is missing while manifest snapshots exist: ",
            orchestration_manifest_pointer_path(),
        )?;
        match &self.legacy_root {
            Some(legacy_root) => write!(f, "legacy root manifest {legacy_root}")?,
            None => write!(
                f,
                "legacy root manifest {} absent",
                FlowPaths::orchestration_manifest_path()
            )?,
        }
        write!(
            f,
            "; {}, newest first:",
            counted(self.snapshot_paths.len(), "snapshot", "snapshots"),
        )?;
        write_paths(f, &self.snapshot_paths)
    }
}

impl std::error::Error for OrchestrationManifestPointerMissing {}

/// Returns the `T` that a storage error carries as its source, if any.
fn storage_error_source<T: std::error::Error + 'static>(error: &Error) -> Option<&T> {
    match error {
        Error::Storage {
            source: Some(source),
            ..
        } => source.downcast_ref(),
        _ => None,
    }
}

/// Formats a count with the singular or plural noun.
fn counted(count: usize, singular: &str, plural: &str) -> String {
    format!("{count} {}", if count == 1 { singular } else { plural })
}

/// Writes `hops` in walk order, each as ` hop <n> <hop>` joined by ` -> `.
/// Past `2 * MESSAGE_EDGE_HOPS` hops it names the first and last
/// `MESSAGE_EDGE_HOPS` and the hop at `keep`, and counts the rest.
fn write_hops(
    f: &mut fmt::Formatter<'_>,
    hops: &[OrchestrationManifestChainHop],
    keep: Option<usize>,
) -> fmt::Result {
    let count = hops.len();
    let mut separator = " ";
    let mut omitted = 0_usize;
    for (index, hop) in hops.iter().enumerate() {
        if index >= MESSAGE_EDGE_HOPS && count - index > MESSAGE_EDGE_HOPS && Some(index) != keep {
            omitted += 1;
            continue;
        }
        if omitted > 0 {
            write!(f, " -> [{omitted} hops omitted]")?;
            omitted = 0;
        }
        write!(f, "{separator}hop {} {hop}", index + 1)?;
        separator = " -> ";
    }
    Ok(())
}

/// Writes ` <path>, <path>, ...`, naming the first `MESSAGE_SNAPSHOTS` paths
/// and counting the rest.
fn write_paths(f: &mut fmt::Formatter<'_>, paths: &[String]) -> fmt::Result {
    let mut separator = " ";
    for path in paths.iter().take(MESSAGE_SNAPSHOTS) {
        write!(f, "{separator}{path}")?;
        separator = ", ";
    }
    if paths.len() > MESSAGE_SNAPSHOTS {
        write!(f, " and {} more", paths.len() - MESSAGE_SNAPSHOTS)?;
    }
    Ok(())
}

/// Returns the manifest id that a canonical snapshot path names.
fn snapshot_path_manifest_id(path: &str) -> Option<u64> {
    let manifest_id = path
        .strip_prefix(ORCHESTRATION_MANIFEST_PREFIX)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    parse_manifest_id(manifest_id).ok()
}

/// Historical current-head legacy-manifest issue variants retained for report compatibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CurrentHeadLegacyManifestIssue {
    /// The legacy manifest path is absent.
    Missing,
    /// The legacy manifest path exists but does not match the current pointer target.
    Stale,
}

/// Reconciliation report for immutable orchestration artifacts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestrationReconciliationReport {
    /// When the report was generated. Repair uses this as the start of the delete quarantine.
    pub checked_at: DateTime<Utc>,
    /// Current immutable manifest snapshot protected by the pointer, when present.
    pub current_manifest_path: Option<String>,
    /// Legacy manifest mirror repair target for the current pointer-target head.
    pub missing_current_head_legacy_manifest_path: Option<String>,
    /// Why the current-head legacy manifest requires repair.
    pub current_head_legacy_manifest_issue: Option<CurrentHeadLegacyManifestIssue>,
    /// Immutable manifest snapshots not targeted by the current pointer.
    pub orphan_manifest_snapshots: Vec<String>,
    /// Base snapshot directories not referenced by the current manifest.
    pub orphan_base_dirs: Vec<String>,
    /// L0 delta directories not referenced by the current manifest.
    pub orphan_l0_dirs: Vec<String>,
}

impl OrchestrationReconciliationReport {
    /// Returns true when any orphaned storage was found.
    #[must_use]
    pub fn has_issues(&self) -> bool {
        self.current_head_legacy_manifest_issue.is_some()
            || !(self.orphan_manifest_snapshots.is_empty()
                && self.orphan_base_dirs.is_empty()
                && self.orphan_l0_dirs.is_empty())
    }
}

/// Result of deleting orphaned orchestration artifacts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrchestrationRepairResult {
    /// Number of repaired post-commit side-effect paths.
    pub repaired_paths: u64,
    /// Number of repair attempts that failed.
    pub failed_repairs: u64,
    /// Number of deleted objects.
    pub deleted_objects: u64,
    /// Number of skipped protected paths from a stale report.
    pub skipped_paths: u64,
    /// Number of orphan paths deferred until the report ages past the delete quarantine.
    pub deferred_paths: u64,
    /// Total deleted bytes.
    pub deleted_bytes: u64,
}

/// Scope of orchestration repair actions to apply from a reconciliation report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrchestrationRepairScope {
    /// Only repair current-head side effects for the visible pointer target.
    CurrentHeadOnly,
    /// Apply all repairable items, including generic cleanup work such as orphan deletion.
    Full,
}

impl OrchestrationRepairScope {
    const fn allows_generic_cleanup(self) -> bool {
        matches!(self, Self::Full)
    }
}

/// Policy controlling destructive orchestration reconciliation behavior.
#[derive(Debug, Clone)]
pub struct OrchestrationReconciliationPolicy {
    /// Minimum age of a reconciliation report before `repair()` deletes discovered orphan paths.
    pub minimum_report_age_before_delete: Duration,
}

impl Default for OrchestrationReconciliationPolicy {
    fn default() -> Self {
        Self {
            minimum_report_age_before_delete: Duration::seconds(
                DEFAULT_MINIMUM_REPORT_AGE_BEFORE_DELETE_SECS,
            ),
        }
    }
}

/// What the chain walk reached.
#[derive(Debug, Clone, Default)]
struct ProtectedReferences {
    current_manifest_path: Option<String>,
    /// The pointer version that the whole walk started from, if the workspace is
    /// protected. Nothing is deleted after it changed.
    pinned_pointer_version: Option<String>,
    pointer_missing: bool,
    /// Every path the walk read a manifest from, mapped to its index in
    /// `hops`. Each path is stored once, here, so the walk order is the
    /// index order.
    manifest_paths: HashMap<String, usize>,
    /// What each manifest the walk read records, in walk order.
    hops: Vec<HopRecord>,
    /// Set when the walk ended at the retired legacy root manifest.
    legacy_root_link: Option<LegacyRootLink>,
    /// What the retired legacy root manifest records, when the walk read it.
    legacy_root: Option<HopRecord>,
    base_dirs: BTreeSet<String>,
    l0_dirs: BTreeSet<String>,
}

/// What a manifest the walk read records, apart from its path.
#[derive(Debug, Clone)]
struct HopRecord {
    manifest_id: String,
    revision_ulid: String,
    epoch: u64,
}

impl HopRecord {
    fn of(manifest: &OrchestrationManifest) -> Self {
        Self {
            manifest_id: manifest.manifest_id.clone(),
            revision_ulid: manifest.revision_ulid.clone(),
            epoch: manifest.epoch,
        }
    }

    fn at(&self, path: &str) -> OrchestrationManifestChainHop {
        OrchestrationManifestChainHop {
            path: path.to_string(),
            manifest_id: self.manifest_id.clone(),
            revision_ulid: self.revision_ulid.clone(),
            epoch: self.epoch,
        }
    }
}

/// The snapshot whose link ended the walk at the legacy root.
#[derive(Debug, Clone, Copy)]
struct LegacyRootLink {
    /// Manifest id its path names, or `None` for a path that is not a
    /// canonical snapshot path.
    snapshot_id: Option<u64>,
}

impl ProtectedReferences {
    fn protects_manifest(&self, path: &str) -> bool {
        self.manifest_paths.contains_key(path)
    }

    /// Records the manifest the walk read at `path` and protects what it
    /// references.
    fn record_hop(&mut self, path: String, manifest: &OrchestrationManifest) {
        self.manifest_paths.insert(path, self.hops.len());
        self.hops.push(HopRecord::of(manifest));
        self.protect_artifacts(manifest);
    }

    fn protect_artifacts(&mut self, manifest: &OrchestrationManifest) {
        if let Some(snapshot_id) = &manifest.base_snapshot.snapshot_id {
            self.base_dirs
                .insert(orchestration_base_snapshot_dir(snapshot_id));
        }

        for delta in &manifest.l0_deltas {
            self.l0_dirs.insert(orchestration_l0_dir(&delta.delta_id));
        }
    }

    /// Returns every manifest the walk read, in walk order.
    fn chain_hops(&self) -> Vec<OrchestrationManifestChainHop> {
        let mut paths = vec![""; self.hops.len()];
        for (path, &index) in &self.manifest_paths {
            if let Some(slot) = paths.get_mut(index) {
                *slot = path.as_str();
            }
        }
        paths
            .into_iter()
            .zip(&self.hops)
            .map(|(path, hop)| hop.at(path))
            .collect()
    }

    /// Fails when no pointer selects a snapshot while `snapshots` lists a
    /// canonical snapshot that counts; the module documentation describes
    /// why. Each entry pairs a path with whether it counts: the check counts
    /// a snapshot that has settled past the delete quarantine, and an aged
    /// repair counts every one.
    fn missing_selected_snapshot<'a>(
        &self,
        snapshots: impl IntoIterator<Item = (&'a str, bool)>,
    ) -> Option<OrchestrationManifestPointerMissing> {
        if !self.pointer_missing {
            return None;
        }
        let mut settled = false;
        let mut listed: Vec<(u64, &str)> = Vec::new();
        for (path, has_settled) in snapshots {
            if let Some(id) = snapshot_path_manifest_id(path) {
                settled |= has_settled;
                listed.push((id, path));
            }
        }
        if !settled {
            return None;
        }
        listed.sort_unstable_by_key(|&entry| std::cmp::Reverse(entry));
        listed.dedup();
        Some(OrchestrationManifestPointerMissing {
            legacy_root: self
                .legacy_root
                .as_ref()
                .map(|record| record.at(FlowPaths::orchestration_manifest_path())),
            snapshot_paths: listed
                .into_iter()
                .map(|(_, path)| path.to_string())
                .collect(),
        })
    }

    /// Fails when the walk ended at the legacy root and `snapshot_paths`
    /// names a snapshot outside the chain that is older than the one linking
    /// to it; the module documentation describes why.
    fn ensure_legacy_root_ends_the_chain<'a>(
        &self,
        snapshot_paths: impl IntoIterator<Item = &'a str>,
    ) -> Result<()> {
        let Some(link) = self.legacy_root_link else {
            return Ok(());
        };
        let mut older: Vec<(u64, &str)> = snapshot_paths
            .into_iter()
            .filter(|path| !self.protects_manifest(path))
            .filter_map(|path| Some((snapshot_path_manifest_id(path)?, path)))
            .filter(|(id, _)| link.snapshot_id.is_none_or(|linked| *id < linked))
            .collect();
        if older.is_empty() {
            return Ok(());
        }
        older.sort_unstable_by_key(|&entry| std::cmp::Reverse(entry));
        older.dedup();
        let error = OrchestrationManifestChainLegacyRootLink {
            current_manifest_path: self.current_manifest_path.clone().unwrap_or_default(),
            hops: self.chain_hops(),
            older_snapshot_paths: older
                .into_iter()
                .map(|(_, path)| path.to_string())
                .collect(),
        };
        Err(Error::storage_with_source(error.to_string(), error))
    }
}

/// An object a listing returned.
#[derive(Debug, Clone)]
struct ListedObject {
    path: String,
    last_modified: Option<DateTime<Utc>>,
}

impl ListedObject {
    /// Returns whether the object was last modified at or before `cutoff`.
    /// An object whose backend reports no modification time counts as
    /// settled, so the check fails closed; with no cutoff nothing else does.
    fn settled_by(&self, cutoff: Option<DateTime<Utc>>) -> bool {
        match (self.last_modified, cutoff) {
            (None, _) => true,
            (Some(modified), Some(cutoff)) => modified <= cutoff,
            (Some(_), None) => false,
        }
    }
}

/// Reconciles immutable orchestration state against current manifest references.
#[derive(Clone)]
pub struct OrchestrationReconciler {
    storage: ScopedStorage,
    policy: OrchestrationReconciliationPolicy,
    /// Set by a component that serves protected workspaces.
    protected: Option<protected::ProtectedWalk>,
}

impl OrchestrationReconciler {
    /// Creates a new orchestration reconciler.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self::with_policy(storage, OrchestrationReconciliationPolicy::default())
    }

    /// Creates a new orchestration reconciler with an explicit repair policy.
    #[must_use]
    pub fn with_policy(
        storage: ScopedStorage,
        mut policy: OrchestrationReconciliationPolicy,
    ) -> Self {
        if policy.minimum_report_age_before_delete < Duration::zero() {
            policy.minimum_report_age_before_delete = Duration::zero();
        }

        Self {
            storage,
            policy,
            protected: None,
        }
    }

    /// Detects orphan immutable manifest snapshots and data directories.
    ///
    /// # Errors
    ///
    /// Returns an error if manifests or storage metadata cannot be read, if
    /// the legacy root manifest does not parse, if the pointer is missing
    /// while storage lists a snapshot older than the delete quarantine, if
    /// the manifest chain revisits a manifest, or if it ends at the legacy
    /// root while storage lists an older snapshot outside it. Those last
    /// three errors carry an [`OrchestrationManifestPointerMissing`], an
    /// [`OrchestrationManifestChainCycle`] or an
    /// [`OrchestrationManifestChainLegacyRootLink`]; see the module
    /// documentation.
    pub async fn check(&self) -> Result<OrchestrationReconciliationReport> {
        let protected = self.current_references(ReadPointer::Logical).await?;
        let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;
        let settled_before = self.settled_before();
        if let Some(error) = protected.missing_selected_snapshot(
            manifest_paths
                .iter()
                .map(|object| (object.path.as_str(), object.settled_by(settled_before))),
        ) {
            return Err(Error::storage_with_source(error.to_string(), error));
        }
        protected.ensure_legacy_root_ends_the_chain(
            manifest_paths.iter().map(|object| object.path.as_str()),
        )?;
        let base_dirs = self.list_top_level_dirs(ORCHESTRATION_BASE_PREFIX).await?;
        let l0_dirs = self.list_top_level_dirs(ORCHESTRATION_L0_PREFIX).await?;

        let mut orphan_manifest_snapshots: Vec<String> = manifest_paths
            .into_iter()
            .map(|object| object.path)
            .filter(|path| !protected.protects_manifest(path))
            .collect();
        let mut orphan_base_dirs: Vec<String> = base_dirs
            .into_iter()
            .filter(|path| !protected.base_dirs.contains(path))
            .collect();
        let mut orphan_l0_dirs: Vec<String> = l0_dirs
            .into_iter()
            .filter(|path| !protected.l0_dirs.contains(path))
            .collect();

        orphan_manifest_snapshots.sort();
        orphan_base_dirs.sort();
        orphan_l0_dirs.sort();

        counter!(
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            metric_labels::REASON => "manifest_snapshot".to_string(),
        )
        .increment(u64::try_from(orphan_manifest_snapshots.len()).unwrap_or(u64::MAX));
        counter!(
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            metric_labels::REASON => "base_dir".to_string(),
        )
        .increment(u64::try_from(orphan_base_dirs.len()).unwrap_or(u64::MAX));
        counter!(
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            metric_labels::REASON => "l0_dir".to_string(),
        )
        .increment(u64::try_from(orphan_l0_dirs.len()).unwrap_or(u64::MAX));

        Ok(OrchestrationReconciliationReport {
            checked_at: Utc::now(),
            current_manifest_path: protected.current_manifest_path,
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots,
            orphan_base_dirs,
            orphan_l0_dirs,
        })
    }

    /// Deletes orphan immutable manifest snapshots and data directories.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads or deletes fail, or if the manifest
    /// chain fails the walk (see [`Self::repair_with_scope`]).
    pub async fn repair(
        &self,
        report: &OrchestrationReconciliationReport,
    ) -> Result<OrchestrationRepairResult> {
        self.repair_with_scope(report, OrchestrationRepairScope::Full)
            .await
    }

    /// Repairs orchestration issues found in a reconciliation report using an explicit scope.
    ///
    /// Re-walks the manifest chain first, so it deletes nothing when the
    /// chain revisits a manifest, or ends at the legacy root while the report
    /// lists an older snapshot outside it. Without a pointer, a repair that
    /// would delete, under the full scope with a report aged past the delete
    /// quarantine, also deletes nothing when the report or storage lists any
    /// snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads, listings or deletes fail, if the
    /// legacy root manifest does not parse, if the pointer is missing while
    /// such a repair finds a snapshot, if the manifest chain revisits a
    /// manifest, or if it ends at the legacy root while the report lists an
    /// older snapshot outside it (see [`Self::check`]).
    ///
    /// For a protected workspace, also returns an error if its whole history cannot
    /// be read, or if its pointer changes meanwhile. It then deletes nothing more.
    #[allow(clippy::too_many_lines)]
    pub async fn repair_with_scope(
        &self,
        report: &OrchestrationReconciliationReport,
        scope: OrchestrationRepairScope,
    ) -> Result<OrchestrationRepairResult> {
        let protected = self.current_references(ReadPointer::LegacyEffects).await?;
        let report_ready_for_delete = self.report_ready_for_delete(report);
        // A report inside the quarantine, or a scope without generic cleanup,
        // deletes nothing, so a first publish whose pointer has not landed
        // yet does not fail it.
        if report_ready_for_delete && scope.allows_generic_cleanup() && protected.pointer_missing {
            // A snapshot published after the report was made is not in it.
            // Every snapshot storage lists counts, settled or not: a younger
            // one can be a first publish whose L0 directory, written before
            // the snapshot, the report lists as an orphan.
            let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;
            if let Some(missing) = protected.missing_selected_snapshot(
                report
                    .orphan_manifest_snapshots
                    .iter()
                    .chain(manifest_paths.iter().map(|object| &object.path))
                    .map(|path| (path.as_str(), true)),
            ) {
                return Err(Error::MissingManifestPointer {
                    reason: MissingPointerReason::CanonicalSnapshots(
                        missing.snapshot_paths.into_iter().rev().collect(),
                    ),
                });
            }
        }
        let report_paths = report.orphan_manifest_snapshots.iter().map(String::as_str);
        if report_ready_for_delete
            && scope.allows_generic_cleanup()
            && protected.legacy_root_link.is_some()
        {
            let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;
            protected.ensure_legacy_root_ends_the_chain(
                report_paths.chain(manifest_paths.iter().map(|object| object.path.as_str())),
            )?;
        } else {
            protected.ensure_legacy_root_ends_the_chain(report_paths)?;
        }
        if scope.allows_generic_cleanup()
            && protected.current_manifest_path.is_none()
            && !(report.orphan_manifest_snapshots.is_empty()
                && report.orphan_base_dirs.is_empty()
                && report.orphan_l0_dirs.is_empty())
        {
            if protected.pointer_missing {
                return Err(super::bootstrap::missing_pointer(&self.storage).await);
            }
            if report_ready_for_delete {
                return Err(Error::storage(
                    "refusing destructive repair without a selected orchestration pointer",
                ));
            }
        }
        let mut result = OrchestrationRepairResult::default();

        for manifest_path in &report.orphan_manifest_snapshots {
            if !scope.allows_generic_cleanup() {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_REPAIRS_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                    metric_labels::STATUS => "skipped".to_string(),
                )
                .increment(1);
                continue;
            }
            if !manifest_path
                .strip_prefix(ORCHESTRATION_MANIFEST_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('/'))
                || protected.protects_manifest(manifest_path)
            {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(1);
                continue;
            }
            if !report_ready_for_delete {
                result.deferred_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(1);
                continue;
            }

            self.require_pinned_pointer(&protected).await?;
            if let Some(meta) = self.storage.head_raw(manifest_path).await? {
                self.storage.delete(manifest_path).await?;
                result.deleted_objects += 1;
                result.deleted_bytes += meta.size;
                counter!(
                    metric_names::ORCH_RECONCILER_DELETES_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(1);
                counter!(
                    metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(meta.size);
            }
        }

        for prefix in &report.orphan_base_dirs {
            if !scope.allows_generic_cleanup() {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_REPAIRS_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                    metric_labels::STATUS => "skipped".to_string(),
                )
                .increment(1);
                continue;
            }
            if !prefix
                .strip_prefix(ORCHESTRATION_BASE_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('/'))
                || protected.base_dirs.contains(prefix)
            {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(1);
                continue;
            }
            if !report_ready_for_delete {
                result.deferred_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(1);
                continue;
            }

            self.require_pinned_pointer(&protected).await?;
            let (deleted_objects, deleted_bytes) = self.delete_prefix(prefix).await?;
            result.deleted_objects += deleted_objects;
            result.deleted_bytes += deleted_bytes;
            if deleted_objects > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETES_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(deleted_objects);
            }
            if deleted_bytes > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(deleted_bytes);
            }
        }

        for prefix in &report.orphan_l0_dirs {
            if !scope.allows_generic_cleanup() {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_REPAIRS_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                    metric_labels::STATUS => "skipped".to_string(),
                )
                .increment(1);
                continue;
            }
            if !prefix
                .strip_prefix(ORCHESTRATION_L0_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('/'))
                || protected.l0_dirs.contains(prefix)
            {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(1);
                continue;
            }
            if !report_ready_for_delete {
                result.deferred_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(1);
                continue;
            }

            self.require_pinned_pointer(&protected).await?;
            let (deleted_objects, deleted_bytes) = self.delete_prefix(prefix).await?;
            result.deleted_objects += deleted_objects;
            result.deleted_bytes += deleted_bytes;
            if deleted_objects > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETES_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(deleted_objects);
            }
            if deleted_bytes > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(deleted_bytes);
            }
        }

        Ok(result)
    }

    fn report_ready_for_delete(&self, report: &OrchestrationReconciliationReport) -> bool {
        Utc::now().signed_duration_since(report.checked_at)
            >= self.policy.minimum_report_age_before_delete
    }

    /// Returns the cutoff at or before which a listed object has settled past
    /// the delete quarantine, or `None` when the quarantine reaches past the
    /// earliest representable time.
    fn settled_before(&self) -> Option<DateTime<Utc>> {
        Utc::now().checked_sub_signed(self.policy.minimum_report_age_before_delete)
    }

    /// Walks the manifest chain; the module documentation describes the
    /// legacy root and cycle handling.
    async fn current_references(&self, mode: ReadPointer) -> Result<ProtectedReferences> {
        if let Some(walk) = &self.protected {
            return Box::pin(walk.references(mode)).await;
        }
        let mut protected = ProtectedReferences::default();
        let Some((current_manifest_path, mut manifest)) = self.read_current_manifest(mode).await?
        else {
            protected.pointer_missing = true;
            self.protect_legacy_root_manifest(&mut protected).await?;
            return Ok(protected);
        };
        let Some(current_manifest_path) = current_manifest_path else {
            self.protect_legacy_root_manifest(&mut protected).await?;
            return Ok(protected);
        };
        protected.current_manifest_path = Some(current_manifest_path.clone());

        let mut path = current_manifest_path;
        loop {
            let previous_path = manifest.previous_manifest_path.take();
            let links_to_legacy_root =
                previous_path.as_deref() == Some(FlowPaths::orchestration_manifest_path());
            if links_to_legacy_root {
                protected.legacy_root_link = Some(LegacyRootLink {
                    snapshot_id: snapshot_path_manifest_id(&path),
                });
            }
            protected.record_hop(path, &manifest);
            let Some(previous_path) = previous_path else {
                break;
            };
            if links_to_legacy_root {
                self.protect_legacy_root_manifest(&mut protected).await?;
                break;
            }
            if protected.protects_manifest(&previous_path) {
                let hops = protected.chain_hops();
                let cycle = OrchestrationManifestChainCycle {
                    current_manifest_path: protected.current_manifest_path.unwrap_or_default(),
                    hops,
                    revisited_path: previous_path,
                };
                return Err(Error::storage_with_source(cycle.to_string(), cycle));
            }

            manifest = self.read_manifest_at(&previous_path).await?;
            path = previous_path;
        }

        Ok(protected)
    }

    /// Protects what the retired legacy root manifest currently references.
    /// An absent object references nothing.
    async fn protect_legacy_root_manifest(
        &self,
        protected: &mut ProtectedReferences,
    ) -> Result<()> {
        let path = FlowPaths::orchestration_manifest_path();
        match self.storage.get_raw(path).await {
            Ok(bytes) => {
                let manifest = Self::parse_manifest(path, &bytes)?;
                protected.legacy_root = Some(HopRecord::of(&manifest));
                protected.protect_artifacts(&manifest);
                Ok(())
            }
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn read_manifest_at(&self, path: &str) -> Result<OrchestrationManifest> {
        let manifest_bytes = self.storage.get_raw(path).await?;
        Self::parse_manifest(path, &manifest_bytes)
    }

    fn parse_manifest(path: &str, bytes: &[u8]) -> Result<OrchestrationManifest> {
        protection::parse_manifest(bytes, |e| {
            Error::serialization(format!("failed to parse manifest at {path}: {e}"))
        })
    }

    /// Reads the selected snapshot as stored. A pending pointer selects no snapshot.
    async fn read_current_manifest(
        &self,
        mode: ReadPointer,
    ) -> Result<Option<(Option<String>, OrchestrationManifest)>> {
        let Some(pointer) = pointer::read_if_present(&self.storage, mode).await? else {
            return Ok(None);
        };
        let LogicalPointer::Selected(pointer) = pointer.decoded.logical else {
            return Ok(Some((
                None,
                OrchestrationManifest::new(ulid::Ulid::new().to_string()),
            )));
        };
        let manifest_bytes = self.storage.get_raw(&pointer.manifest_path).await?;
        let manifest = protection::parse_manifest(&manifest_bytes, |e| {
            Error::serialization(format!("failed to parse manifest: {e}"))
        })?;
        Ok(Some((Some(pointer.manifest_path), manifest)))
    }

    /// Lists every object under `prefix`, with its modification time.
    async fn list_paths(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let scoped_prefix = format!("{prefix}/");
        let metas = self.storage.list_meta(&scoped_prefix).await?;
        Ok(metas
            .into_iter()
            .map(|meta| ListedObject {
                path: meta.path.to_string(),
                last_modified: meta.last_modified,
            })
            .filter(|object| object.path.starts_with(&scoped_prefix))
            .collect())
    }

    async fn list_top_level_dirs(&self, prefix: &str) -> Result<Vec<String>> {
        let metas = self.storage.list_meta(prefix).await?;
        let mut dirs = BTreeSet::new();
        let scoped_prefix = format!("{prefix}/");

        for meta in metas {
            let path = meta.path.to_string();
            if let Some(rest) = path.strip_prefix(&scoped_prefix)
                && let Some((dir, _)) = rest.split_once('/')
            {
                dirs.insert(format!("{prefix}/{dir}"));
            }
        }

        Ok(dirs.into_iter().collect())
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<(u64, u64)> {
        let scoped_prefix = format!("{prefix}/");
        let entries = self.storage.list_meta(&scoped_prefix).await?;
        let mut deleted_objects = 0;
        let mut deleted_bytes = 0;

        for entry in entries {
            let path = entry.path.to_string();
            if !path.starts_with(&scoped_prefix) {
                continue;
            }
            self.storage.delete(&path).await?;
            deleted_objects += 1;
            deleted_bytes += entry.size;
        }

        Ok((deleted_objects, deleted_bytes))
    }
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::default_trait_access)]
mod tests {
    use super::super::manifest::OrchestrationManifestPointer;
    use super::*;

    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::OnceLock;

    use arco_core::WritePrecondition;
    use arco_core::storage::{MemoryBackend, ObjectMeta, StorageBackend, WriteResult};
    use async_trait::async_trait;
    use bytes::Bytes;
    use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};

    use crate::paths::orchestration_manifest_snapshot_path;

    use super::super::manifest::{BaseSnapshot, L0Delta, RowCounts, TableArtifact, TablePaths};

    const LEGACY_ROOT_MANIFEST_PATH: &str = "state/orchestration/manifest.json";

    fn artifact(path: &str) -> TableArtifact {
        TableArtifact::new(path, "sha256:abcd", 4)
    }

    async fn create_storage() -> Result<ScopedStorage> {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "prod").map_err(Error::from)
    }

    /// A memory backend whose listings report every object `listing_age`
    /// older than it is, and whose reads of `failing_get_path` fail with a
    /// storage error other than not found.
    #[derive(Debug, Default)]
    struct TestBackend {
        inner: MemoryBackend,
        listing_age: Duration,
        failing_get_path: Option<&'static str>,
    }

    #[async_trait]
    impl StorageBackend for TestBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            if self
                .failing_get_path
                .is_some_and(|failing| path.ends_with(failing))
            {
                return Err(arco_core::Error::storage(format!(
                    "injected read failure for {path}"
                )));
            }
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            let mut metas = self.inner.list(prefix).await?;
            for meta in &mut metas {
                meta.last_modified = meta
                    .last_modified
                    .map(|modified| modified - self.listing_age);
            }
            Ok(metas)
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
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

    /// Storage whose listings report every object two hours old, past the
    /// default one-hour delete quarantine.
    fn create_settled_storage() -> Result<ScopedStorage> {
        let backend = TestBackend {
            listing_age: Duration::hours(2),
            ..TestBackend::default()
        };
        ScopedStorage::new(Arc::new(backend), "acme", "prod").map_err(Error::from)
    }

    fn init_metrics() -> PrometheusHandle {
        static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

        PROMETHEUS_HANDLE
            .get_or_init(|| {
                PrometheusBuilder::new()
                    .install_recorder()
                    .expect("install prometheus recorder for reconciler tests")
            })
            .clone()
    }

    fn assert_metric_lines_contain(metrics: &str, name: &str, needle: &str) {
        let lines: Vec<&str> = metrics
            .lines()
            .filter(|line| line.starts_with(name))
            .collect();
        assert!(!lines.is_empty(), "missing metric {name} in {metrics}");
        assert!(
            lines.iter().any(|line| line.contains(needle)),
            "missing {needle} on metric {name} in {metrics}"
        );
    }

    /// Distinct per manifest so cycle reports can be checked hop by hop.
    fn revision_for(manifest_id: &str) -> String {
        format!("01HQXYZREV{manifest_id}")
    }

    async fn write_pointer(
        storage: &ScopedStorage,
        manifest_id: &str,
        manifest_path: &str,
    ) -> Result<()> {
        let pointer = OrchestrationManifestPointer {
            manifest_id: manifest_id.to_string(),
            manifest_path: manifest_path.to_string(),
            epoch: 1,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::None,
            )
            .await?;
        Ok(())
    }

    /// Seeds the chain a build before v0.1.5 leaves behind.
    ///
    /// Its first pointer-layout snapshot names the legacy root manifest as its
    /// predecessor, and every publish overwrote the legacy root with the head
    /// it had just published. `mirrored_head` is the 1-based snapshot the
    /// legacy root still copies; `None` means the object has been removed.
    async fn seed_pre_v0_1_5_chain(
        storage: &ScopedStorage,
        mirrored_head: Option<usize>,
    ) -> Result<Vec<(String, String, String)>> {
        let mut chain: Vec<(String, String, String)> = Vec::new();
        for index in 1..=3 {
            let previous = chain.last().map_or_else(
                || LEGACY_ROOT_MANIFEST_PATH.to_string(),
                |(path, _, _)| path.clone(),
            );
            chain.push(
                write_manifest_snapshot(
                    storage,
                    &format!("{index:020}"),
                    Some(previous),
                    &format!("base-legacy-{index}"),
                    &format!("delta-legacy-{index}"),
                    &format!("legacy-{index}"),
                )
                .await?,
            );
        }
        if let Some(head) = mirrored_head {
            let mirrored = storage.get_raw(&chain[head - 1].0).await?;
            storage
                .put_raw(LEGACY_ROOT_MANIFEST_PATH, mirrored, WritePrecondition::None)
                .await?;
        }
        write_pointer(storage, &format!("{:020}", chain.len()), &chain[2].0).await?;
        Ok(chain)
    }

    async fn write_manifest_snapshot(
        storage: &ScopedStorage,
        manifest_id: &str,
        previous_manifest_path: Option<String>,
        base_snapshot_id: &str,
        delta_id: &str,
        artifact_suffix: &str,
    ) -> Result<(String, String, String)> {
        write_manifest_at(
            storage,
            orchestration_manifest_snapshot_path(manifest_id),
            manifest_id,
            previous_manifest_path,
            base_snapshot_id,
            delta_id,
            artifact_suffix,
        )
        .await
    }

    async fn write_manifest_at(
        storage: &ScopedStorage,
        manifest_path: String,
        manifest_id: &str,
        previous_manifest_path: Option<String>,
        base_snapshot_id: &str,
        delta_id: &str,
        artifact_suffix: &str,
    ) -> Result<(String, String, String)> {
        let base_dir = orchestration_base_snapshot_dir(base_snapshot_id);
        let l0_dir = orchestration_l0_dir(delta_id);
        let base_path = format!("{base_dir}/runs.{artifact_suffix}.parquet");
        let l0_path = format!("{l0_dir}/runs.{artifact_suffix}.parquet");
        let manifest = OrchestrationManifest {
            manifest_id: manifest_id.to_string(),
            epoch: 1,
            previous_manifest_path,
            schema_version: 1,
            fold_capabilities: BTreeSet::default(),
            fold_capability_base_schema_version: None,
            revision_ulid: revision_for(manifest_id),
            published_at: Utc::now(),
            watermarks: Default::default(),
            base_snapshot: BaseSnapshot {
                snapshot_id: Some(base_snapshot_id.to_string()),
                published_at: Utc::now(),
                tables: TablePaths {
                    runs: Some(artifact(&base_path)),
                    ..Default::default()
                },
                delete_channel_version: 0,
            },
            l0_deltas: vec![L0Delta {
                delta_id: delta_id.to_string(),
                created_at: Utc::now(),
                event_range: super::super::manifest::EventRange {
                    from_event: "evt-01".to_string(),
                    to_event: "evt-01".to_string(),
                    event_count: 1,
                },
                tables: TablePaths {
                    runs: Some(artifact(&l0_path)),
                    ..Default::default()
                },
                row_counts: RowCounts {
                    runs: 1,
                    ..Default::default()
                },
                deletions: None,
                deletion_count: 0,
                task_acceptance_ordered: false,
            }],
            l0_count: 1,
            l0_limits: Default::default(),
            publication_witness: None,
            replay: None,
            worker_pull: None,
            protected_origin_id: None,
        };

        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&manifest).expect("serialize manifest")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        storage
            .put_raw(
                &base_path,
                Bytes::from_static(b"base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(&l0_path, Bytes::from_static(b"l0"), WritePrecondition::None)
            .await?;

        Ok((manifest_path, base_dir, l0_dir))
    }

    async fn seed_current_manifest(storage: &ScopedStorage) -> Result<(String, String, String)> {
        let (manifest_path, base_dir, l0_dir) = write_manifest_snapshot(
            storage,
            "00000000000000000001",
            None,
            "base-current",
            "delta-current",
            "current",
        )
        .await?;

        let pointer = OrchestrationManifestPointer {
            manifest_id: "00000000000000000001".to_string(),
            manifest_path: manifest_path.clone(),
            epoch: 1,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        Ok((manifest_path, base_dir, l0_dir))
    }

    async fn seed_manifest_history(
        storage: &ScopedStorage,
    ) -> Result<((String, String, String), (String, String, String))> {
        let history = write_manifest_snapshot(
            storage,
            "00000000000000000001",
            None,
            "base-history",
            "delta-history",
            "history",
        )
        .await?;
        let current = write_manifest_snapshot(
            storage,
            "00000000000000000002",
            Some(history.0.clone()),
            "base-current",
            "delta-current",
            "current",
        )
        .await?;

        let pointer = OrchestrationManifestPointer {
            manifest_id: "00000000000000000002".to_string(),
            manifest_path: current.0.clone(),
            epoch: 1,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        Ok((current, history))
    }

    #[tokio::test]
    async fn check_reports_only_orphaned_orchestration_artifacts() -> Result<()> {
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let orphan_base_dir = orchestration_base_snapshot_dir("base-orphan");
        storage
            .put_raw(
                &format!("{orphan_base_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;

        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        storage
            .put_raw(
                &format!("{orphan_l0_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let report = OrchestrationReconciler::new(storage).check().await?;

        assert_eq!(
            report.current_manifest_path,
            Some(current_manifest_path.clone())
        );
        assert_eq!(report.missing_current_head_legacy_manifest_path, None);
        assert_eq!(report.current_head_legacy_manifest_issue, None);
        assert_eq!(report.orphan_manifest_snapshots, vec![orphan_manifest_path]);
        assert_eq!(report.orphan_base_dirs, vec![orphan_base_dir]);
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir]);
        assert!(!report.orphan_base_dirs.contains(&current_base_dir));
        assert!(!report.orphan_l0_dirs.contains(&current_l0_dir));

        Ok(())
    }

    #[tokio::test]
    async fn check_ignores_manifest_sibling_prefixes() -> Result<()> {
        let storage = create_storage().await?;
        let (_current_manifest_path, _current_base_dir, _current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let sibling_manifest_path = "state/orchestration/manifests_backup/sibling.json";
        storage
            .put_raw(
                sibling_manifest_path,
                Bytes::from_static(b"must stay outside manifest reconciliation"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert!(
            !report
                .orphan_manifest_snapshots
                .contains(&sibling_manifest_path.to_string()),
            "sibling prefix must not be reported as an orphan manifest snapshot: {report:?}"
        );

        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 0);
        assert!(
            storage.head_raw(sibling_manifest_path).await?.is_some(),
            "repair must not delete sibling-prefix data"
        );

        Ok(())
    }

    #[tokio::test]
    async fn destructive_repair_refuses_missing_selection() -> Result<()> {
        let storage = create_storage().await?;
        let (manifest, _, _) = seed_current_manifest(&storage).await?;
        storage
            .delete(orchestration_manifest_pointer_path())
            .await?;
        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);
        assert!(report.orphan_manifest_snapshots.contains(&manifest));
        assert!(reconciler.repair(&report).await.is_err());
        assert!(storage.head_raw(&manifest).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn repair_defers_fresh_orphans_until_report_ages_out() -> Result<()> {
        let storage = create_storage().await?;
        let (_current_manifest_path, _current_base_dir, _current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan")
        );
        let orphan_l0_path = format!("{}/runs.old.parquet", orchestration_l0_dir("delta-orphan"));
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let report = reconciler.check().await?;
        let result = reconciler.repair(&report).await?;

        assert_eq!(result.deleted_objects, 0);
        assert_eq!(result.deferred_paths, 3);
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_some());
        assert!(storage.head_raw(&orphan_base_path).await?.is_some());
        assert!(storage.head_raw(&orphan_l0_path).await?.is_some());

        Ok(())
    }

    #[tokio::test]
    async fn repair_deletes_aged_orphans_without_touching_current_targets() -> Result<()> {
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan")
        );
        let orphan_l0_path = format!("{}/runs.old.parquet", orchestration_l0_dir("delta-orphan"));
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;

        assert!(result.deleted_objects >= 3);
        assert_eq!(result.deferred_paths, 0);
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_none());
        assert!(storage.head_raw(&orphan_base_path).await?.is_none());
        assert!(storage.head_raw(&orphan_l0_path).await?.is_none());
        assert!(storage.head_raw(&current_manifest_path).await?.is_some());
        assert!(
            storage
                .list_meta(&current_base_dir)
                .await?
                .iter()
                .any(|meta| meta.path.as_str().ends_with(".parquet"))
        );
        assert!(
            storage
                .list_meta(&current_l0_dir)
                .await?
                .iter()
                .any(|meta| meta.path.as_str().ends_with(".parquet"))
        );

        Ok(())
    }

    #[tokio::test]
    async fn repair_with_current_head_only_scope_skips_aged_generic_cleanup_items() -> Result<()> {
        let storage = create_storage().await?;
        let (_current_manifest_path, _current_base_dir, _current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);

        let result = reconciler
            .repair_with_scope(&report, OrchestrationRepairScope::CurrentHeadOnly)
            .await?;

        assert_eq!(result.deleted_objects, 0);
        assert_eq!(result.deferred_paths, 0);
        assert_eq!(result.skipped_paths, 1);
        assert!(
            storage.head_raw(&orphan_manifest_path).await?.is_some(),
            "current-head-only repair must not delete aged generic cleanup candidates"
        );

        Ok(())
    }

    #[tokio::test]
    async fn repair_skips_stale_report_for_current_pointer_targets() -> Result<()> {
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let report = OrchestrationReconciliationReport {
            checked_at: Utc::now(),
            current_manifest_path: Some(current_manifest_path.clone()),
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots: vec![current_manifest_path.clone()],
            orphan_base_dirs: vec![current_base_dir.clone()],
            orphan_l0_dirs: vec![current_l0_dir.clone()],
        };

        let result = OrchestrationReconciler::new(storage.clone())
            .repair(&report)
            .await?;

        assert_eq!(result.deleted_objects, 0);
        assert_eq!(result.skipped_paths, 3);
        assert_eq!(result.deferred_paths, 0);
        assert!(storage.head_raw(&current_manifest_path).await?.is_some());
        assert!(!storage.list_meta(&current_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&current_l0_dir).await?.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn check_preserves_reachable_manifest_history_and_artifacts() -> Result<()> {
        let storage = create_storage().await?;
        let (
            (_current_manifest_path, current_base_dir, current_l0_dir),
            (history_manifest_path, history_base_dir, history_l0_dir),
        ) = seed_manifest_history(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000003");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let orphan_base_dir = orchestration_base_snapshot_dir("base-orphan");
        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        storage
            .put_raw(
                &format!("{orphan_base_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &format!("{orphan_l0_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let report = OrchestrationReconciler::new(storage).check().await?;

        assert!(
            !report
                .orphan_manifest_snapshots
                .contains(&history_manifest_path),
            "reachable manifest history must stay protected"
        );
        assert!(
            !report.orphan_base_dirs.contains(&history_base_dir),
            "base dir referenced by reachable history must stay protected"
        );
        assert!(
            !report.orphan_l0_dirs.contains(&history_l0_dir),
            "l0 dir referenced by reachable history must stay protected"
        );
        assert!(
            !report.orphan_base_dirs.contains(&current_base_dir)
                && !report.orphan_l0_dirs.contains(&current_l0_dir),
            "reachable current artifacts must stay protected: {report:?}"
        );
        assert_eq!(report.orphan_manifest_snapshots, vec![orphan_manifest_path]);
        assert_eq!(report.orphan_base_dirs, vec![orphan_base_dir]);
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir]);

        Ok(())
    }

    #[tokio::test]
    async fn repair_keeps_reachable_manifest_history_and_artifacts() -> Result<()> {
        let storage = create_storage().await?;
        let (
            (_current_manifest_path, _current_base_dir, _current_l0_dir),
            (history_manifest_path, history_base_dir, history_l0_dir),
        ) = seed_manifest_history(&storage).await?;

        let history_base_path = format!("{history_base_dir}/runs.history.parquet");
        let history_l0_path = format!("{history_l0_dir}/runs.history.parquet");
        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan")
        );
        let orphan_l0_path = format!("{}/runs.old.parquet", orchestration_l0_dir("delta-orphan"));

        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;

        assert_eq!(result.deferred_paths, 0);
        assert!(storage.head_raw(&history_manifest_path).await?.is_some());
        assert!(storage.head_raw(&history_base_path).await?.is_some());
        assert!(storage.head_raw(&history_l0_path).await?.is_some());
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_none());
        assert!(storage.head_raw(&orphan_base_path).await?.is_none());
        assert!(storage.head_raw(&orphan_l0_path).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn repair_records_reconciliation_metrics() -> Result<()> {
        let handle = init_metrics();
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan-metrics")
        );
        let orphan_l0_path = format!(
            "{}/runs.old.parquet",
            orchestration_l0_dir("delta-orphan-metrics")
        );
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage);
        let report = reconciler.check().await?;
        let deferred_result = reconciler.repair(&report).await?;
        assert_eq!(deferred_result.deferred_paths, 3);

        let mut aged_report = report;
        aged_report.checked_at -= Duration::hours(2);
        let deleted_result = reconciler.repair(&aged_report).await?;
        assert!(deleted_result.deleted_objects >= 3);

        let stale_report = OrchestrationReconciliationReport {
            checked_at: Utc::now(),
            current_manifest_path: Some(current_manifest_path.clone()),
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots: vec![current_manifest_path],
            orphan_base_dirs: vec![current_base_dir],
            orphan_l0_dirs: vec![current_l0_dir],
        };
        let skipped_result = reconciler.repair(&stale_report).await?;
        assert_eq!(skipped_result.skipped_paths, 3);

        let metrics = handle.render();
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETES_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETES_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETES_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
            "reason=\"l0_dir\"",
        );

        Ok(())
    }

    /// Issue #500: a chain written by a build before v0.1.5 ends at the
    /// legacy root manifest, whose copied link points back into the chain.
    #[tokio::test]
    async fn check_ends_the_chain_at_the_retired_legacy_root_manifest() -> Result<()> {
        for (settled, mirrored_head) in [false, true]
            .into_iter()
            .flat_map(|settled| [Some(1), Some(2), Some(3), None].map(|head| (settled, head)))
        {
            let storage = if settled {
                create_settled_storage()?
            } else {
                create_storage().await?
            };
            let chain = seed_pre_v0_1_5_chain(&storage, mirrored_head).await?;
            let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000009");
            storage
                .put_raw(
                    &orphan_manifest_path,
                    Bytes::from_static(b"{}"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
            storage
                .put_raw(
                    &format!("{orphan_l0_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan-l0"),
                    WritePrecondition::None,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let mut report = reconciler.check().await.unwrap_or_else(|error| {
                panic!(
                    "settled={settled}, legacy root copying head {mirrored_head:?}: check \
                     failed: {error}"
                )
            });

            assert_eq!(report.current_manifest_path, Some(chain[2].0.clone()));
            assert_eq!(
                report.orphan_manifest_snapshots,
                vec![orphan_manifest_path.clone()],
                "every snapshot on the chain stays protected: {report:?}"
            );
            assert!(report.orphan_base_dirs.is_empty(), "{report:?}");
            assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir.clone()]);

            // The rest of the check runs: aged orphans are deleted and the
            // chain, its artifacts and the legacy root object are kept.
            report.checked_at -= Duration::hours(2);
            let result = reconciler.repair(&report).await?;
            assert_eq!(result.deleted_objects, 2, "{result:?}");
            assert!(storage.head_raw(&orphan_manifest_path).await?.is_none());
            for (manifest_path, base_dir, l0_dir) in &chain {
                assert!(storage.head_raw(manifest_path).await?.is_some());
                assert!(!storage.list_meta(base_dir).await?.is_empty());
                assert!(!storage.list_meta(l0_dir).await?.is_empty());
            }
            assert_eq!(
                storage.head_raw(LEGACY_ROOT_MANIFEST_PATH).await?.is_some(),
                mirrored_head.is_some()
            );
        }

        Ok(())
    }

    /// No writer links a snapshot to itself or to a later snapshot, so a
    /// revisit among snapshots means create-only history was rewritten. The
    /// check and the repair fail closed and name every hop.
    #[tokio::test]
    async fn check_and_repair_fail_closed_with_the_full_chain_on_a_snapshot_cycle() -> Result<()> {
        let storage = create_storage().await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            Some(head_path.clone()),
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        let second = write_manifest_snapshot(
            &storage,
            "00000000000000000002",
            Some(first.0.clone()),
            "base-2",
            "delta-2",
            "two",
        )
        .await?;
        let third = write_manifest_snapshot(
            &storage,
            "00000000000000000003",
            Some(second.0.clone()),
            "base-3",
            "delta-3",
            "three",
        )
        .await?;
        assert_eq!(third.0, head_path);
        write_pointer(&storage, "00000000000000000003", &head_path).await?;
        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000009");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let error = reconciler
            .check()
            .await
            .expect_err("a snapshot cycle must fail the check");
        let message = error.to_string();
        assert!(
            message.starts_with(&format!(
                "storage error: cycle detected in orchestration manifest chain at {head_path}"
            )),
            "the operator-facing prefix stays stable: {message}"
        );
        assert!(
            message.contains(&format!("current manifest {head_path}")),
            "{message}"
        );
        let mut cursor = 0;
        for (path, manifest_id) in [
            (&third.0, "00000000000000000003"),
            (&second.0, "00000000000000000002"),
            (&first.0, "00000000000000000001"),
        ] {
            let hop = format!(
                "{path} (manifest_id {manifest_id}, revision {}, epoch 1)",
                revision_for(manifest_id)
            );
            let position = message[cursor..]
                .find(&hop)
                .unwrap_or_else(|| panic!("missing hop {hop} in walk order: {message}"));
            cursor += position + hop.len();
        }
        assert!(
            message[cursor..].contains(&format!("-> {head_path}, which is hop 1")),
            "the looping hop names the manifest it revisits: {message}"
        );

        let cycle = OrchestrationManifestChainCycle::from_error(&error)
            .expect("the check error carries the structured cycle");
        let expected_hop = |path: &str, manifest_id: &str| OrchestrationManifestChainHop {
            path: path.to_string(),
            manifest_id: manifest_id.to_string(),
            revision_ulid: revision_for(manifest_id),
            epoch: 1,
        };
        assert_eq!(cycle.current_manifest_path, head_path);
        assert_eq!(
            cycle.hops,
            vec![
                expected_hop(&third.0, "00000000000000000003"),
                expected_hop(&second.0, "00000000000000000002"),
                expected_hop(&first.0, "00000000000000000001"),
            ]
        );
        assert_eq!(cycle.revisited_path, head_path);
        assert_eq!(cycle.revisited_hop_index(), Some(0));

        let stale_report = OrchestrationReconciliationReport {
            checked_at: Utc::now() - Duration::hours(2),
            current_manifest_path: Some(head_path.clone()),
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots: vec![orphan_manifest_path.clone()],
            orphan_base_dirs: Vec::new(),
            orphan_l0_dirs: Vec::new(),
        };
        let repair_error = reconciler
            .repair(&stale_report)
            .await
            .expect_err("repair must not delete against a cyclic chain");
        assert_eq!(
            OrchestrationManifestChainCycle::from_error(&repair_error),
            Some(cycle),
            "{repair_error}"
        );
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_some());

        Ok(())
    }

    #[test]
    fn cycle_message_names_both_ends_of_a_long_chain_and_counts_the_rest() {
        let hop = |index: usize| {
            let manifest_id = format!("{index:020}");
            OrchestrationManifestChainHop {
                path: orchestration_manifest_snapshot_path(&manifest_id),
                revision_ulid: revision_for(&manifest_id),
                manifest_id,
                epoch: 1,
            }
        };
        // The walk reads 40 down to 1, and the link out of 1 revisits hop 20.
        let hops: Vec<_> = (1..=40).rev().map(hop).collect();
        let cycle = OrchestrationManifestChainCycle {
            current_manifest_path: hops[0].path.clone(),
            revisited_path: hops[19].path.clone(),
            hops,
        };
        assert_eq!(cycle.revisited_hop_index(), Some(19));

        let message = cycle.to_string();
        let hops = &cycle.hops;
        assert!(
            message.starts_with(&format!(
                "cycle detected in orchestration manifest chain at {}: current manifest {}, \
                 40 hops: hop 1 {}",
                hops[19].path, hops[0].path, hops[0]
            )),
            "{message}"
        );
        assert!(
            message.contains(&format!(
                "hop 8 {} -> [11 hops omitted] -> hop 20 {} -> [12 hops omitted] -> hop 33 {}",
                hops[7], hops[19], hops[32]
            )),
            "{message}"
        );
        assert!(
            message.ends_with(&format!(
                "hop 40 {} -> {}, which is hop 20",
                hops[39], hops[19].path
            )),
            "{message}"
        );
        for omitted in [9, 19, 21, 32] {
            assert!(!message.contains(&format!("hop {omitted} ")), "{message}");
        }
        assert!(message.len() < 4_096, "{} bytes", message.len());

        let other = Error::storage("unrelated storage failure");
        assert_eq!(OrchestrationManifestChainCycle::from_error(&other), None);
    }

    #[test]
    fn legacy_root_link_message_names_the_newest_older_snapshots_and_counts_the_rest() {
        let manifest_id = format!("{:020}", 12);
        let hop = OrchestrationManifestChainHop {
            path: orchestration_manifest_snapshot_path(&manifest_id),
            revision_ulid: revision_for(&manifest_id),
            manifest_id,
            epoch: 1,
        };
        let older: Vec<String> = (1..=10)
            .rev()
            .map(|index| orchestration_manifest_snapshot_path(&format!("{index:020}")))
            .collect();
        let link = OrchestrationManifestChainLegacyRootLink {
            current_manifest_path: hop.path.clone(),
            hops: vec![hop.clone()],
            older_snapshot_paths: older.clone(),
        };

        assert_eq!(
            link.to_string(),
            format!(
                "orchestration manifest chain ends at the legacy root manifest \
                 {LEGACY_ROOT_MANIFEST_PATH} while older manifest snapshots exist: current \
                 manifest {}, 1 hop: hop 1 {hop} -> {LEGACY_ROOT_MANIFEST_PATH}; 10 older \
                 snapshots outside the chain, newest first: {} and 2 more",
                hop.path,
                older[..8].join(", ")
            )
        );
        let error = Error::storage_with_source(link.to_string(), link.clone());
        assert_eq!(
            OrchestrationManifestChainLegacyRootLink::from_error(&error),
            Some(&link)
        );
        assert_eq!(OrchestrationManifestChainCycle::from_error(&error), None);
    }

    #[tokio::test]
    async fn check_reports_a_self_linked_manifest_as_a_one_hop_cycle() -> Result<()> {
        let storage = create_storage().await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000001");
        write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            Some(head_path.clone()),
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        write_pointer(&storage, "00000000000000000001", &head_path).await?;

        let error = OrchestrationReconciler::new(storage)
            .check()
            .await
            .expect_err("a self-linked manifest must fail the check");
        let message = error.to_string();
        assert!(
            message.contains(&format!(
                "current manifest {head_path}, 1 hop: hop 1 {head_path} (manifest_id \
                 00000000000000000001, revision {}, epoch 1) -> {head_path}, which is hop 1",
                revision_for("00000000000000000001")
            )),
            "{message}"
        );

        Ok(())
    }

    /// Each hop records what the manifest at its path says. For the current
    /// manifest that can differ from what the pointer records, and an
    /// operator needs the snapshot's own values to spot an overwritten one.
    #[tokio::test]
    async fn cycle_hops_record_what_each_manifest_says() -> Result<()> {
        let storage = create_storage().await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000002");
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            Some(head_path.clone()),
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        write_manifest_snapshot(
            &storage,
            "00000000000000000002",
            Some(first.0.clone()),
            "base-2",
            "delta-2",
            "two",
        )
        .await?;
        let pointer = OrchestrationManifestPointer {
            manifest_id: "00000000000000000007".to_string(),
            manifest_path: head_path.clone(),
            epoch: 9,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let error = OrchestrationReconciler::new(storage)
            .check()
            .await
            .expect_err("a snapshot cycle must fail the check");
        let cycle = OrchestrationManifestChainCycle::from_error(&error)
            .expect("the check error carries the structured cycle");
        assert_eq!(
            cycle.hops.first(),
            Some(&OrchestrationManifestChainHop {
                path: head_path,
                manifest_id: "00000000000000000002".to_string(),
                revision_ulid: revision_for("00000000000000000002"),
                epoch: 1,
            }),
            "{error}"
        );

        Ok(())
    }

    /// Only the oldest snapshot a build before v0.1.5 published links to the
    /// legacy root. A later snapshot that names it cuts older history off the
    /// chain, so the check and the repair fail closed instead of reporting
    /// that history as orphans and deleting it.
    #[tokio::test]
    async fn check_and_repair_fail_closed_on_a_later_snapshot_linked_to_the_legacy_root()
    -> Result<()> {
        for legacy_root_copies_head in [false, true] {
            let storage = create_storage().await?;
            let first = write_manifest_snapshot(
                &storage,
                "00000000000000000001",
                None,
                "base-1",
                "delta-1",
                "one",
            )
            .await?;
            let second = write_manifest_snapshot(
                &storage,
                "00000000000000000002",
                Some(first.0.clone()),
                "base-2",
                "delta-2",
                "two",
            )
            .await?;
            // As if rewritten: the third snapshot names the legacy root
            // instead of the second.
            let third = write_manifest_snapshot(
                &storage,
                "00000000000000000003",
                Some(LEGACY_ROOT_MANIFEST_PATH.to_string()),
                "base-3",
                "delta-3",
                "three",
            )
            .await?;
            let fourth = write_manifest_snapshot(
                &storage,
                "00000000000000000004",
                Some(third.0.clone()),
                "base-4",
                "delta-4",
                "four",
            )
            .await?;
            let fifth = write_manifest_snapshot(
                &storage,
                "00000000000000000005",
                Some(fourth.0.clone()),
                "base-5",
                "delta-5",
                "five",
            )
            .await?;
            write_pointer(&storage, "00000000000000000005", &fifth.0).await?;
            if legacy_root_copies_head {
                let head = storage.get_raw(&fifth.0).await?;
                storage
                    .put_raw(LEGACY_ROOT_MANIFEST_PATH, head, WritePrecondition::None)
                    .await?;
            }
            // No writer creates this name, so it is not older history.
            let stray_path = format!("{ORCHESTRATION_MANIFEST_PREFIX}/stray.json");
            storage
                .put_raw(
                    &stray_path,
                    Bytes::from_static(b"{}"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let check = reconciler.check().await;
            assert!(
                check.is_err(),
                "legacy_root_copies_head={legacy_root_copies_head}: a later snapshot linked to \
                 the legacy root must fail the check: {check:?}"
            );
            let error = check.expect_err("checked above");
            let message = error.to_string();
            let hop = |path: &str, manifest_id: &str| {
                format!(
                    "{path} (manifest_id {manifest_id}, revision {}, epoch 1)",
                    revision_for(manifest_id)
                )
            };
            assert_eq!(
                message,
                format!(
                    "storage error: orchestration manifest chain ends at the legacy root \
                     manifest {LEGACY_ROOT_MANIFEST_PATH} while older manifest snapshots exist: \
                     current manifest {}, 3 hops: hop 1 {} -> hop 2 {} -> hop 3 {} -> \
                     {LEGACY_ROOT_MANIFEST_PATH}; 2 older snapshots outside the chain, newest \
                     first: {}, {}",
                    fifth.0,
                    hop(&fifth.0, "00000000000000000005"),
                    hop(&fourth.0, "00000000000000000004"),
                    hop(&third.0, "00000000000000000003"),
                    second.0,
                    first.0,
                )
            );
            let link = OrchestrationManifestChainLegacyRootLink::from_error(&error)
                .expect("the check error carries the structured legacy root link");
            assert_eq!(link.current_manifest_path, fifth.0);
            assert_eq!(
                link.hops
                    .iter()
                    .map(|hop| (hop.path.as_str(), hop.manifest_id.as_str()))
                    .collect::<Vec<_>>(),
                vec![
                    (fifth.0.as_str(), "00000000000000000005"),
                    (fourth.0.as_str(), "00000000000000000004"),
                    (third.0.as_str(), "00000000000000000003"),
                ]
            );
            assert_eq!(
                link.older_snapshot_paths,
                vec![second.0.clone(), first.0.clone()]
            );
            assert_eq!(OrchestrationManifestChainCycle::from_error(&error), None);

            let report = OrchestrationReconciliationReport {
                checked_at: Utc::now() - Duration::hours(2),
                current_manifest_path: Some(fifth.0.clone()),
                missing_current_head_legacy_manifest_path: None,
                current_head_legacy_manifest_issue: None,
                orphan_manifest_snapshots: vec![first.0.clone(), second.0.clone()],
                orphan_base_dirs: vec![first.1.clone(), second.1.clone()],
                orphan_l0_dirs: vec![first.2.clone(), second.2.clone()],
            };
            let repair = reconciler.repair(&report).await;
            assert!(
                repair.is_err(),
                "legacy_root_copies_head={legacy_root_copies_head}: repair must not delete the \
                 history the link cut off: {repair:?}"
            );
            let repair_error = repair.expect_err("checked above");
            assert_eq!(
                OrchestrationManifestChainLegacyRootLink::from_error(&repair_error),
                Some(link),
                "{repair_error}"
            );
            let stale_report = OrchestrationReconciliationReport {
                orphan_manifest_snapshots: Vec::new(),
                ..report
            };
            let error = reconciler
                .repair(&stale_report)
                .await
                .expect_err("current older snapshots still protect their directories");
            assert_eq!(
                OrchestrationManifestChainLegacyRootLink::from_error(&error),
                Some(link)
            );
            for (manifest_path, base_dir, l0_dir) in [&first, &second, &third, &fourth, &fifth] {
                assert!(storage.head_raw(manifest_path).await?.is_some());
                assert!(!storage.list_meta(base_dir).await?.is_empty());
                assert!(!storage.list_meta(l0_dir).await?.is_empty());
            }
        }

        Ok(())
    }

    /// The walk keeps what the legacy root references even when no snapshot
    /// on the chain does, as when that object still holds the manifest from
    /// before the first pointer-layout publish.
    #[tokio::test]
    async fn check_and_repair_keep_what_only_the_legacy_root_references() -> Result<()> {
        let storage = create_storage().await?;
        let chain = seed_pre_v0_1_5_chain(&storage, None).await?;
        let (pre_pointer_path, pre_pointer_base_dir, pre_pointer_l0_dir) = write_manifest_snapshot(
            &storage,
            "00000000000000000000",
            None,
            "base-pre-pointer",
            "delta-pre-pointer",
            "pre-pointer",
        )
        .await?;
        let pre_pointer = storage.get_raw(&pre_pointer_path).await?;
        storage
            .put_raw(
                LEGACY_ROOT_MANIFEST_PATH,
                pre_pointer,
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage.delete(&pre_pointer_path).await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, Some(chain[2].0.clone()));
        assert!(report.orphan_manifest_snapshots.is_empty(), "{report:?}");
        assert!(report.orphan_base_dirs.is_empty(), "{report:?}");
        assert!(report.orphan_l0_dirs.is_empty(), "{report:?}");

        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 0, "{result:?}");
        assert!(!storage.list_meta(&pre_pointer_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&pre_pointer_l0_dir).await?.is_empty());

        Ok(())
    }

    /// The check keeps what the legacy root references after pointer loss.
    #[tokio::test]
    async fn check_and_repair_keep_the_legacy_root_references_without_a_pointer() -> Result<()> {
        let storage = create_storage().await?;
        let (legacy_path, legacy_base_dir, legacy_l0_dir) = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-legacy",
            "delta-legacy",
            "legacy",
        )
        .await?;
        let legacy = storage.get_raw(&legacy_path).await?;
        storage
            .put_raw(
                LEGACY_ROOT_MANIFEST_PATH,
                legacy,
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage.delete(&legacy_path).await?;
        let orphan_base_dir = orchestration_base_snapshot_dir("base-orphan");
        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        for orphan_dir in [&orphan_base_dir, &orphan_l0_dir] {
            storage
                .put_raw(
                    &format!("{orphan_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan"),
                    WritePrecondition::None,
                )
                .await?;
        }

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, None);
        assert!(report.orphan_manifest_snapshots.is_empty(), "{report:?}");
        assert_eq!(report.orphan_base_dirs, vec![orphan_base_dir.clone()]);
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir.clone()]);

        report.checked_at -= Duration::hours(2);
        let error = reconciler
            .repair(&report)
            .await
            .expect_err("a retired legacy root is not a selected pointer");
        assert!(matches!(error, Error::MissingManifestPointer { .. }));
        assert!(!storage.list_meta(&legacy_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&legacy_l0_dir).await?.is_empty());
        assert!(!storage.list_meta(&orphan_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&orphan_l0_dir).await?.is_empty());
        assert!(storage.head_raw(LEGACY_ROOT_MANIFEST_PATH).await?.is_some());

        Ok(())
    }

    /// The walk cannot tell what a legacy root that does not parse references,
    /// so the check and the repair fail closed, with or without a pointer.
    #[tokio::test]
    async fn check_and_repair_fail_closed_on_a_legacy_root_that_does_not_parse() -> Result<()> {
        for with_pointer in [true, false] {
            let storage = create_storage().await?;
            if with_pointer {
                seed_pre_v0_1_5_chain(&storage, None).await?;
            }
            storage
                .put_raw(
                    LEGACY_ROOT_MANIFEST_PATH,
                    Bytes::from_static(b"{\"not\": \"a manifest\"}"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
            storage
                .put_raw(
                    &format!("{orphan_l0_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan-l0"),
                    WritePrecondition::None,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let check = reconciler.check().await;
            assert!(
                matches!(
                    &check,
                    Err(error) if error.to_string().contains(&format!(
                        "failed to parse manifest at {LEGACY_ROOT_MANIFEST_PATH}"
                    ))
                ),
                "with_pointer={with_pointer}: {check:?}"
            );

            let report = OrchestrationReconciliationReport {
                checked_at: Utc::now() - Duration::hours(2),
                current_manifest_path: None,
                missing_current_head_legacy_manifest_path: None,
                current_head_legacy_manifest_issue: None,
                orphan_manifest_snapshots: Vec::new(),
                orphan_base_dirs: Vec::new(),
                orphan_l0_dirs: vec![orphan_l0_dir.clone()],
            };
            let repair = reconciler.repair(&report).await;
            assert!(repair.is_err(), "with_pointer={with_pointer}: {repair:?}");
            assert!(!storage.list_meta(&orphan_l0_dir).await?.is_empty());
        }

        Ok(())
    }

    /// The walk cannot tell what a legacy root it cannot read references, so
    /// the check and the repair fail closed, with or without a pointer,
    /// instead of treating the object as absent.
    #[tokio::test]
    async fn check_and_repair_fail_closed_when_the_legacy_root_cannot_be_read() -> Result<()> {
        for with_pointer in [true, false] {
            let backend = TestBackend {
                failing_get_path: Some(LEGACY_ROOT_MANIFEST_PATH),
                ..TestBackend::default()
            };
            let storage = ScopedStorage::new(Arc::new(backend), "acme", "prod")?;
            let (legacy_path, legacy_base_dir, legacy_l0_dir) = write_manifest_snapshot(
                &storage,
                "00000000000000000000",
                None,
                "base-legacy",
                "delta-legacy",
                "legacy",
            )
            .await?;
            let legacy = storage.get_raw(&legacy_path).await?;
            storage
                .put_raw(
                    LEGACY_ROOT_MANIFEST_PATH,
                    legacy,
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            storage.delete(&legacy_path).await?;
            if with_pointer {
                seed_pre_v0_1_5_chain(&storage, None).await?;
            }
            let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
            storage
                .put_raw(
                    &format!("{orphan_l0_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan-l0"),
                    WritePrecondition::None,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let check = reconciler.check().await;
            assert!(
                matches!(
                    &check,
                    Err(error) if error.to_string().contains("injected read failure")
                ),
                "with_pointer={with_pointer}: {check:?}"
            );

            // What a report from before the read failures could list.
            let report = OrchestrationReconciliationReport {
                checked_at: Utc::now() - Duration::hours(2),
                current_manifest_path: None,
                missing_current_head_legacy_manifest_path: None,
                current_head_legacy_manifest_issue: None,
                orphan_manifest_snapshots: Vec::new(),
                orphan_base_dirs: vec![legacy_base_dir.clone()],
                orphan_l0_dirs: vec![legacy_l0_dir.clone(), orphan_l0_dir.clone()],
            };
            let repair = reconciler
                .repair_with_scope(&report, OrchestrationRepairScope::Full)
                .await;
            assert!(
                matches!(
                    &repair,
                    Err(error) if error.to_string().contains("injected read failure")
                ),
                "with_pointer={with_pointer}: {repair:?}"
            );
            for dir in [&legacy_base_dir, &legacy_l0_dir, &orphan_l0_dir] {
                assert!(
                    !storage.list_meta(dir).await?.is_empty(),
                    "with_pointer={with_pointer}: {dir} was deleted"
                );
            }
        }

        Ok(())
    }

    /// Without a pointer, snapshots that have settled past the delete
    /// quarantine mean that the pointer was lost. The legacy root, if any,
    /// can predate every one of them, so the check and an aged repair fail
    /// closed instead of reporting the snapshots and the directories only
    /// they reference as orphans.
    #[tokio::test]
    async fn check_and_repair_fail_closed_without_a_pointer_over_settled_snapshots() -> Result<()> {
        for legacy_root_copies_first in [false, true] {
            let storage = create_settled_storage()?;
            let first = write_manifest_snapshot(
                &storage,
                "00000000000000000001",
                None,
                "base-1",
                "delta-1",
                "one",
            )
            .await?;
            let second = write_manifest_snapshot(
                &storage,
                "00000000000000000002",
                Some(first.0.clone()),
                "base-2",
                "delta-2",
                "two",
            )
            .await?;
            let third = write_manifest_snapshot(
                &storage,
                "00000000000000000003",
                Some(second.0.clone()),
                "base-3",
                "delta-3",
                "three",
            )
            .await?;
            if legacy_root_copies_first {
                // Builds since v0.1.5 no longer update the legacy root, so it
                // still copies a head that predates the later snapshots.
                let mirrored = storage.get_raw(&first.0).await?;
                storage
                    .put_raw(
                        LEGACY_ROOT_MANIFEST_PATH,
                        mirrored,
                        WritePrecondition::DoesNotExist,
                    )
                    .await?;
            }

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let check = reconciler.check().await;
            assert!(
                check.is_err(),
                "legacy_root_copies_first={legacy_root_copies_first}: settled snapshots without \
                 a pointer must fail the check: {check:?}"
            );
            let error = check.expect_err("checked above");
            let legacy_root = if legacy_root_copies_first {
                format!(
                    "{LEGACY_ROOT_MANIFEST_PATH} (manifest_id 00000000000000000001, revision {}, \
                     epoch 1)",
                    revision_for("00000000000000000001")
                )
            } else {
                format!("{LEGACY_ROOT_MANIFEST_PATH} absent")
            };
            assert_eq!(
                error.to_string(),
                format!(
                    "storage error: orchestration manifest pointer \
                     state/orchestration/manifest.pointer.json is missing while manifest \
                     snapshots exist: legacy root manifest {legacy_root}; 3 snapshots, newest \
                     first: {}, {}, {}",
                    third.0, second.0, first.0
                )
            );
            let missing = OrchestrationManifestPointerMissing::from_error(&error)
                .expect("the check error carries the structured missing pointer");
            assert_eq!(
                missing
                    .legacy_root
                    .as_ref()
                    .map(|hop| (hop.path.as_str(), hop.manifest_id.as_str())),
                legacy_root_copies_first
                    .then_some((LEGACY_ROOT_MANIFEST_PATH, "00000000000000000001"))
            );
            assert_eq!(
                missing.snapshot_paths,
                vec![third.0.clone(), second.0.clone(), first.0.clone()]
            );
            assert_eq!(OrchestrationManifestChainCycle::from_error(&error), None);

            // What a check from before the pointer was lost, or before the
            // snapshots settled, could report.
            let report = OrchestrationReconciliationReport {
                checked_at: Utc::now() - Duration::hours(2),
                current_manifest_path: None,
                missing_current_head_legacy_manifest_path: None,
                current_head_legacy_manifest_issue: None,
                orphan_manifest_snapshots: vec![first.0.clone(), second.0.clone(), third.0.clone()],
                orphan_base_dirs: vec![first.1.clone(), second.1.clone(), third.1.clone()],
                orphan_l0_dirs: vec![first.2.clone(), second.2.clone(), third.2.clone()],
            };
            let repair = reconciler.repair(&report).await;
            assert!(
                repair.is_err(),
                "legacy_root_copies_first={legacy_root_copies_first}: an aged repair without a \
                 pointer must not delete the snapshots: {repair:?}"
            );
            let repair_error = repair.expect_err("checked above");
            assert!(
                matches!(&repair_error, Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(paths) } if paths == &[first.0.clone(), second.0.clone(), third.0.clone()]),
                "{repair_error}"
            );

            // Report-only scope still runs. Full cleanup requires a pointer,
            // even when the requested candidates are still quarantined.
            let skipped = reconciler
                .repair_with_scope(&report, OrchestrationRepairScope::CurrentHeadOnly)
                .await?;
            assert_eq!(skipped.deleted_objects, 0, "{skipped:?}");
            let fresh_report = OrchestrationReconciliationReport {
                checked_at: Utc::now(),
                ..report.clone()
            };
            let error = reconciler
                .repair(&fresh_report)
                .await
                .expect_err("full repair requires a pointer");
            assert!(matches!(error, Error::MissingManifestPointer { .. }));
            for (manifest_path, base_dir, l0_dir) in [&first, &second, &third] {
                assert!(storage.head_raw(manifest_path).await?.is_some());
                assert!(!storage.list_meta(base_dir).await?.is_empty());
                assert!(!storage.list_meta(l0_dir).await?.is_empty());
            }
        }

        Ok(())
    }

    /// A first publish writes its snapshot before its pointer. A check in
    /// between reports a snapshot inside the delete quarantine as an orphan,
    /// which the quarantine defers, instead of failing; once the pointer
    /// lands the snapshot is protected.
    #[tokio::test]
    async fn check_reports_an_unsettled_snapshot_without_a_pointer_as_an_orphan() -> Result<()> {
        let storage = create_storage().await?;
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-1",
            "delta-1",
            "one",
        )
        .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, None);
        assert_eq!(report.orphan_manifest_snapshots, vec![first.0.clone()]);
        assert_eq!(report.orphan_base_dirs, vec![first.1.clone()]);
        assert_eq!(report.orphan_l0_dirs, vec![first.2.clone()]);
        let error = reconciler
            .repair(&report)
            .await
            .expect_err("full repair requires a pointer");
        assert!(matches!(error, Error::MissingManifestPointer { .. }));

        // Should the pointer never land, the report fails closed once aged.
        let mut aged_report = report.clone();
        aged_report.checked_at -= Duration::hours(2);
        let repair = reconciler.repair(&aged_report).await;
        assert!(
            repair.is_err(),
            "an aged repair without a pointer must not delete the snapshot: {repair:?}"
        );
        let repair_error = repair.expect_err("checked above");
        assert!(
            matches!(&repair_error, Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(paths) } if paths.as_slice() == std::slice::from_ref(&first.0)),
            "{repair_error}"
        );
        assert!(storage.head_raw(&first.0).await?.is_some());
        assert!(!storage.list_meta(&first.2).await?.is_empty());

        write_pointer(&storage, "00000000000000000001", &first.0).await?;
        let report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, Some(first.0.clone()));
        assert!(!report.has_issues(), "{report:?}");

        Ok(())
    }

    /// A report made before a snapshot existed cannot list it. When that
    /// snapshot has no pointer, an aged repair must still keep what it
    /// references, settled or not, so the repair also looks for snapshots in
    /// storage. An unsettled one is a first publish whose pointer has not
    /// landed yet, or one that stopped before it.
    #[tokio::test]
    async fn aged_repair_without_a_pointer_keeps_what_a_later_snapshot_references() -> Result<()> {
        for settled in [true, false] {
            aged_repair_without_a_pointer_keeps_what_a_later_snapshot_references_on(settled)
                .await?;
        }
        Ok(())
    }

    async fn aged_repair_without_a_pointer_keeps_what_a_later_snapshot_references_on(
        settled: bool,
    ) -> Result<()> {
        let storage = if settled {
            create_settled_storage()?
        } else {
            create_storage().await?
        };
        // The first compaction has written its L0 directory, but not yet its
        // snapshot, when the check runs.
        let l0_dir = orchestration_l0_dir("delta-1");
        storage
            .put_raw(
                &format!("{l0_dir}/runs.one.parquet"),
                Bytes::from_static(b"l0"),
                WritePrecondition::None,
            )
            .await?;
        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert!(report.orphan_manifest_snapshots.is_empty(), "{report:?}");
        assert_eq!(report.orphan_l0_dirs, vec![l0_dir.clone()]);

        // The snapshot is published; its pointer is lost or never lands.
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        assert_eq!(first.2, l0_dir);

        report.checked_at -= Duration::hours(2);
        let repair = reconciler.repair(&report).await;
        assert!(
            repair.is_err(),
            "settled={settled}: an aged repair without a pointer must keep what a snapshot \
             references: {repair:?}"
        );
        let repair_error = repair.expect_err("checked above");
        assert!(
            matches!(&repair_error, Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(paths) } if paths.as_slice() == std::slice::from_ref(&first.0)),
            "{repair_error}"
        );
        assert!(
            !storage.list_meta(&l0_dir).await?.is_empty(),
            "settled={settled}"
        );

        // Once the pointer lands, the snapshot's directories are current and
        // the check passes.
        write_pointer(&storage, "00000000000000000001", &first.0).await?;
        let report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, Some(first.0.clone()));
        assert!(!report.has_issues(), "settled={settled}: {report:?}");

        Ok(())
    }

    /// A snapshot inside the quarantine that the report does not list may be
    /// a first publish in flight, whose directories the report can list as
    /// orphans, so it fails an aged repair closed too: nothing is deleted
    /// until the pointer lands.
    #[tokio::test]
    async fn aged_repair_without_a_pointer_fails_closed_on_an_unsettled_snapshot_it_does_not_list()
    -> Result<()> {
        let storage = create_storage().await?;
        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        storage
            .put_raw(
                &format!("{orphan_l0_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;
        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir.clone()]);

        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        report.checked_at -= Duration::hours(2);
        let repair_error = reconciler
            .repair(&report)
            .await
            .expect_err("an aged repair without a pointer must not delete while a snapshot exists");
        assert!(
            matches!(&repair_error, Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(paths) } if paths.as_slice() == std::slice::from_ref(&first.0)),
            "{repair_error}"
        );
        assert!(!storage.list_meta(&orphan_l0_dir).await?.is_empty());
        assert!(storage.head_raw(&first.0).await?.is_some());
        assert!(!storage.list_meta(&first.2).await?.is_empty());

        // Once the pointer lands, the same aged report deletes the orphan and
        // keeps the snapshot's directories.
        write_pointer(&storage, "00000000000000000001", &first.0).await?;
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 1, "{result:?}");
        assert!(storage.list_meta(&orphan_l0_dir).await?.is_empty());
        assert!(storage.head_raw(&first.0).await?.is_some());
        assert!(!storage.list_meta(&first.2).await?.is_empty());

        Ok(())
    }

    /// The report counts too: a snapshot the report lists that storage no
    /// longer lists, for example one moved out after the check, still fails an
    /// aged repair without a pointer closed, and its directories are kept.
    #[tokio::test]
    async fn aged_repair_without_a_pointer_fails_closed_on_a_reported_snapshot_storage_lost()
    -> Result<()> {
        let storage = create_storage().await?;
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.orphan_manifest_snapshots, vec![first.0.clone()]);
        assert_eq!(report.orphan_l0_dirs, vec![first.2.clone()]);

        storage.delete(&first.0).await?;
        assert!(storage.head_raw(&first.0).await?.is_none());
        report.checked_at -= Duration::hours(2);
        let repair_error = reconciler
            .repair(&report)
            .await
            .expect_err("an aged repair without a pointer must not delete what a report lists");
        assert!(
            matches!(&repair_error, Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(paths) } if paths.as_slice() == std::slice::from_ref(&first.0)),
            "{repair_error}"
        );
        assert!(!storage.list_meta(&first.1).await?.is_empty());
        assert!(!storage.list_meta(&first.2).await?.is_empty());

        Ok(())
    }

    /// With a pointer, snapshots older than the quarantine are ordinary
    /// history, so the missing-pointer guard must stay out of the way. A
    /// regression there would fail the check on every workspace that has a
    /// pointer and a snapshot older than an hour.
    #[tokio::test]
    async fn check_and_aged_repair_pass_with_a_pointer_over_settled_snapshots() -> Result<()> {
        let storage = create_settled_storage()?;
        let (current, base_dir, l0_dir) = seed_current_manifest(&storage).await?;
        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, Some(current.clone()));
        assert!(!report.has_issues(), "{report:?}");

        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 0, "{result:?}");
        assert!(storage.head_raw(&current).await?.is_some());
        assert!(!storage.list_meta(&base_dir).await?.is_empty());
        assert!(!storage.list_meta(&l0_dir).await?.is_empty());

        Ok(())
    }

    #[test]
    fn a_listed_object_without_a_modification_time_counts_as_settled() {
        let cutoff = Utc::now();
        let object = |last_modified| ListedObject {
            path: String::new(),
            last_modified,
        };
        assert!(object(None).settled_by(Some(cutoff)));
        assert!(object(None).settled_by(None));
        assert!(object(Some(cutoff)).settled_by(Some(cutoff)));
        assert!(!object(Some(cutoff + Duration::seconds(1))).settled_by(Some(cutoff)));
        assert!(!object(Some(cutoff)).settled_by(None));
    }

    /// A hop whose path names no manifest id bounds nothing, so when it links
    /// to the legacy root every canonical snapshot outside the chain may be
    /// older history.
    #[tokio::test]
    async fn check_fails_closed_when_a_non_canonical_hop_links_to_the_legacy_root() -> Result<()> {
        let storage = create_storage().await?;
        let outside = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        let later_outside = write_manifest_snapshot(
            &storage,
            "00000000000000000009",
            None,
            "base-9",
            "delta-9",
            "nine",
        )
        .await?;
        let custom_path = format!("{ORCHESTRATION_MANIFEST_PREFIX}/custom.json");
        let custom = write_manifest_at(
            &storage,
            custom_path.clone(),
            "00000000000000000002",
            Some(LEGACY_ROOT_MANIFEST_PATH.to_string()),
            "base-2",
            "delta-2",
            "two",
        )
        .await?;
        let head = write_manifest_snapshot(
            &storage,
            "00000000000000000003",
            Some(custom.0.clone()),
            "base-3",
            "delta-3",
            "three",
        )
        .await?;
        write_pointer(&storage, "00000000000000000003", &head.0).await?;

        let error = OrchestrationReconciler::new(storage)
            .check()
            .await
            .expect_err("a non-canonical hop linked to the legacy root must fail the check");
        let link = OrchestrationManifestChainLegacyRootLink::from_error(&error)
            .expect("the check error carries the structured legacy root link");
        assert_eq!(
            link.hops
                .iter()
                .map(|hop| hop.path.as_str())
                .collect::<Vec<_>>(),
            vec![head.0.as_str(), custom_path.as_str()]
        );
        assert_eq!(
            link.older_snapshot_paths,
            vec![later_outside.0.clone(), outside.0.clone()]
        );

        Ok(())
    }

    /// The chain protects its own members, so a member with a smaller id
    /// than the snapshot that links to the legacy root is not older history.
    #[tokio::test]
    async fn legacy_root_link_does_not_list_chain_members_as_older_snapshots() -> Result<()> {
        let storage = create_storage().await?;
        let outside = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        let linked = write_manifest_snapshot(
            &storage,
            "00000000000000000003",
            Some(LEGACY_ROOT_MANIFEST_PATH.to_string()),
            "base-3",
            "delta-3",
            "three",
        )
        .await?;
        // As if rewritten: the second snapshot links up to the third.
        let member = write_manifest_snapshot(
            &storage,
            "00000000000000000002",
            Some(linked.0.clone()),
            "base-2",
            "delta-2",
            "two",
        )
        .await?;
        let head = write_manifest_snapshot(
            &storage,
            "00000000000000000005",
            Some(member.0.clone()),
            "base-5",
            "delta-5",
            "five",
        )
        .await?;
        write_pointer(&storage, "00000000000000000005", &head.0).await?;

        let error = OrchestrationReconciler::new(storage)
            .check()
            .await
            .expect_err("an older snapshot outside the chain must fail the check");
        let link = OrchestrationManifestChainLegacyRootLink::from_error(&error)
            .expect("the check error carries the structured legacy root link");
        assert_eq!(
            link.hops
                .iter()
                .map(|hop| hop.path.as_str())
                .collect::<Vec<_>>(),
            vec![head.0.as_str(), member.0.as_str(), linked.0.as_str()]
        );
        assert_eq!(link.older_snapshot_paths, vec![outside.0.clone()]);

        Ok(())
    }

    #[test]
    fn snapshot_lists_name_eight_paths_before_counting_the_rest() {
        let paths = |count: usize| -> Vec<String> {
            (1..=count)
                .rev()
                .map(|index| orchestration_manifest_snapshot_path(&format!("{index:020}")))
                .collect()
        };
        let manifest_id = format!("{:020}", 12);
        let hop = OrchestrationManifestChainHop {
            path: orchestration_manifest_snapshot_path(&manifest_id),
            revision_ulid: revision_for(&manifest_id),
            manifest_id,
            epoch: 1,
        };
        for (count, rest) in [(8, ""), (9, " and 1 more")] {
            let link = OrchestrationManifestChainLegacyRootLink {
                current_manifest_path: hop.path.clone(),
                hops: vec![hop.clone()],
                older_snapshot_paths: paths(count),
            };
            let missing = OrchestrationManifestPointerMissing {
                legacy_root: None,
                snapshot_paths: paths(count),
            };
            let named = paths(count)[..8].join(", ");
            for message in [link.to_string(), missing.to_string()] {
                assert!(
                    message.ends_with(&format!("newest first: {named}{rest}")),
                    "{count} snapshots: {message}"
                );
            }
        }
    }
}
