//! The hot-cell projection of one schema's table-name lookup and the read
//! router that serves from it or falls back to the exact Arco read.
//!
//! Layout (identical for both backends):
//! - authority name-index key (tag 2) -> stable table id, copied byte-exact;
//! - authority object key (tag 1) -> authority row bytes, copied byte-exact;
//! - `0xF0 'w'` -> [`Watermark`] JSON: the exact revision the data reflects;
//! - `0xF0 'l' <seq>` -> manifest id of every revision applied since the last
//!   rebuild (the lineage used to admit `AtLeast` reads).
//!
//! Every change (seed, rebuild, advance, the needs-rebuild mark) is one
//! atomic batch that includes the watermark, and every lookup reads the
//! watermark, lineage, index entry and row from one snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

use arco_catalog::{StateScope, StateToken};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::ProbeError;
use crate::backend::{KvBackend, KvOp, KvSnapshot};
use crate::keys::{
    TableRow, decode_index_id, decode_table_name, lineage_key, lineage_prefix, meta_prefix,
    table_name_index_key, table_name_index_prefix, table_object_key, table_object_prefix,
    watermark_key,
};
use crate::oracle::{ArcoOracle, RevisionAdvance, lookup_with, scan_tables_with};

/// Stable string identity of a [`StateScope`].
pub fn scope_key(scope: &StateScope) -> String {
    let root = match (scope.workspace_id(), scope.metastore_id()) {
        (Some(workspace), _) => format!("workspace:{workspace}"),
        (None, Some(metastore)) => format!("metastore:{metastore}"),
        (None, None) => format!("{:?}", scope.root()),
    };
    format!("{}|{root}|{}", scope.tenant_id(), scope.domain())
}

/// The exact authority revision a [`StateToken`] names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    /// [`scope_key`] of the token's scope.
    pub scope: String,
    /// Logical authority sequence.
    pub logical_sequence: u64,
    /// Authority manifest id.
    pub manifest_id: String,
}

impl Revision {
    /// Revision named by `token`.
    pub fn of(token: &StateToken) -> Self {
        Self {
            scope: scope_key(token.scope()),
            logical_sequence: token.logical_sequence(),
            manifest_id: token.authority_manifest_id().to_string(),
        }
    }
}

/// Durable projection watermark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    /// Exact revision the projected rows reflect.
    pub revision: Revision,
    /// The one schema whose table names are projected.
    pub schema_id: String,
    /// Logical sequence of the last seed or rebuild; lineage starts here.
    pub base_sequence: u64,
    /// Set when an advance observed a gap; every read falls back and every
    /// advance is refused until an atomic rebuild clears it.
    pub needs_rebuild: bool,
}

impl Watermark {
    fn encode(&self) -> Result<Bytes, ProbeError> {
        serde_json::to_vec(self)
            .map(Bytes::from)
            .map_err(|error| ProbeError::Invariant(format!("watermark encode: {error}")))
    }

    fn decode(bytes: &[u8]) -> Result<Self, ProbeError> {
        serde_json::from_slice(bytes)
            .map_err(|error| ProbeError::Invariant(format!("watermark decode: {error}")))
    }
}

/// Read freshness requested by a caller.
#[derive(Debug, Clone)]
pub enum Freshness {
    /// The state at exactly this token.
    Exact(StateToken),
    /// Any state of the same lineage at or after this token.
    AtLeast(StateToken),
}

impl Freshness {
    /// The token the requirement names.
    pub const fn token(&self) -> &StateToken {
        match self {
            Self::Exact(token) | Self::AtLeast(token) => token,
        }
    }

    /// The read mode.
    pub const fn mode(&self) -> Mode {
        match self {
            Self::Exact(_) => Mode::Exact,
            Self::AtLeast(_) => Mode::AtLeast,
        }
    }
}

/// Why a lookup was not served from the projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FallbackReason {
    /// The requested token belongs to another state scope.
    ScopeMismatch,
    /// The lookup is for a schema the projection does not cover.
    OutOfCoverage,
    /// The projection has no watermark yet.
    Unseeded,
    /// An observed gap marked the projection for rebuild.
    NeedsRebuild,
    /// The watermark is older than the requested revision.
    WatermarkBehind,
    /// `Exact`: the watermark is a different revision (newer, or the same
    /// sequence under another manifest id). A newer watermark never answers
    /// an exact read.
    ExactMismatch,
    /// `AtLeast`: the requested revision is not in the applied lineage, so
    /// the newer watermark cannot be proven to descend from it.
    LineageUnknown,
    /// Projected data failed validation.
    Corrupt,
    /// The projection backend could not open a snapshot or read from it.
    ProjectionUnavailable,
}

impl FallbackReason {
    /// Every reason, in report order.
    pub const ALL: [Self; 9] = [
        Self::ScopeMismatch,
        Self::OutOfCoverage,
        Self::Unseeded,
        Self::NeedsRebuild,
        Self::WatermarkBehind,
        Self::ExactMismatch,
        Self::LineageUnknown,
        Self::Corrupt,
        Self::ProjectionUnavailable,
    ];

    /// Report label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::ScopeMismatch => "scope_mismatch",
            Self::OutOfCoverage => "out_of_coverage",
            Self::Unseeded => "unseeded",
            Self::NeedsRebuild => "needs_rebuild",
            Self::WatermarkBehind => "watermark_behind",
            Self::ExactMismatch => "exact_mismatch",
            Self::LineageUnknown => "lineage_unknown",
            Self::Corrupt => "corrupt",
            Self::ProjectionUnavailable => "projection_unavailable",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::ScopeMismatch => 0,
            Self::OutOfCoverage => 1,
            Self::Unseeded => 2,
            Self::NeedsRebuild => 3,
            Self::WatermarkBehind => 4,
            Self::ExactMismatch => 5,
            Self::LineageUnknown => 6,
            Self::Corrupt => 7,
            Self::ProjectionUnavailable => 8,
        }
    }
}

/// Read mode of a [`Freshness`] requirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Exactly the named revision.
    Exact,
    /// The named revision or a later one of the same lineage.
    AtLeast,
}

/// Admission decision for one lookup, from one snapshot's metadata.
///
/// `lineage_manifest` is the manifest id the projection recorded for
/// `required.logical_sequence`, if any (only consulted for [`Mode::AtLeast`]).
///
/// # Errors
///
/// Returns the fallback reason when the projection may not answer.
pub fn admit(
    watermark: Option<&Watermark>,
    lineage_manifest: Option<&str>,
    required: &Revision,
    mode: Mode,
) -> Result<(), FallbackReason> {
    let Some(watermark) = watermark else {
        return Err(FallbackReason::Unseeded);
    };
    if watermark.needs_rebuild {
        return Err(FallbackReason::NeedsRebuild);
    }
    let have = &watermark.revision;
    if have.scope != required.scope {
        return Err(FallbackReason::ScopeMismatch);
    }
    if have.logical_sequence < required.logical_sequence {
        return Err(FallbackReason::WatermarkBehind);
    }
    match mode {
        Mode::Exact if have == required => Ok(()),
        Mode::Exact => Err(FallbackReason::ExactMismatch),
        Mode::AtLeast if lineage_manifest == Some(required.manifest_id.as_str()) => Ok(()),
        Mode::AtLeast => Err(FallbackReason::LineageUnknown),
    }
}

/// Outcome of [`HotCellProjection::apply`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// The advance was applied in one batch.
    Applied {
        /// Ops in the batch (data plus watermark and lineage).
        ops: usize,
    },
    /// The watermark already equals the advance's post revision.
    AlreadyApplied,
    /// The advance's post sequence is older than the watermark; nothing is
    /// written and the projection is not marked.
    Superseded,
}

/// Outcome of [`ReadRouter::catch_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUp {
    /// Applied as a contiguous advance.
    Applied {
        /// Ops in the batch.
        ops: usize,
    },
    /// Already at the advance's post revision.
    AlreadyApplied,
    /// Older than the watermark; ignored.
    Superseded,
    /// Not a contiguous successor of the watermark (a gap, a layout
    /// maintenance republish, or an earlier unresolved gap): rebuilt
    /// atomically at exactly the advance's post token.
    Rebuilt {
        /// Tables projected.
        tables: usize,
        /// Ops in the single atomic batch.
        ops: usize,
    },
}

/// Outcome of [`HotCellProjection::rebuild_at`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildReport {
    /// Tables projected.
    pub tables: usize,
    /// Ops in the single atomic batch.
    pub ops: usize,
}

/// A projected lookup answer from one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedRead {
    /// Watermark revision the answer reflects.
    pub revision: Revision,
    /// Row, or `None` for an authoritative negative at that revision.
    pub row: Option<TableRow>,
}

/// One schema's table-name lookup projected into a [`KvBackend`].
pub struct HotCellProjection<B: KvBackend> {
    backend: B,
    scope: String,
    schema_id: String,
    writer: Mutex<()>,
}

impl<B: KvBackend> HotCellProjection<B> {
    /// Binds a backend to one state scope and schema. The backend may already
    /// hold a projection (a reopen); its watermark is validated on use.
    pub fn new(backend: B, scope: &StateScope, schema_id: &str) -> Self {
        Self {
            backend,
            scope: scope_key(scope),
            schema_id: schema_id.to_string(),
            writer: Mutex::new(()),
        }
    }

    /// The backend.
    pub const fn backend(&self) -> &B {
        &self.backend
    }

    /// Projected schema id.
    pub fn schema_id(&self) -> &str {
        &self.schema_id
    }

    /// Current watermark.
    ///
    /// # Errors
    ///
    /// Returns backend or decode errors.
    pub async fn watermark(&self) -> Result<Option<Watermark>, ProbeError> {
        let snapshot = self.backend.snapshot().await?;
        read_watermark(&snapshot, &self.schema_id).await
    }

    /// Atomically replaces the whole projection with the authority state at
    /// exactly `token` and clears any needs-rebuild mark. Seeding is a
    /// rebuild of an empty backend.
    ///
    /// # Errors
    ///
    /// Returns scope, authority, validation or backend errors. On error the
    /// backend is unchanged.
    pub async fn rebuild_at(
        &self,
        oracle: &ArcoOracle,
        token: &StateToken,
    ) -> Result<RebuildReport, ProbeError> {
        let revision = Revision::of(token);
        self.require_scope(&revision)?;
        let _writer = self.writer.lock().await;
        let reader = oracle.reader_at(token).await?;
        let tables = scan_tables_with(reader.as_ref(), &self.schema_id).await?;
        let mut puts = BTreeMap::new();
        for table in &tables {
            puts.insert(table.index_key.clone(), Bytes::from(table.row.id.clone()));
            puts.insert(table_object_key(&table.row.id), table.row.bytes.clone());
        }
        puts.insert(
            lineage_key(revision.logical_sequence),
            Bytes::from(revision.manifest_id.clone()),
        );
        puts.insert(
            watermark_key(),
            Watermark {
                revision: revision.clone(),
                schema_id: self.schema_id.clone(),
                base_sequence: revision.logical_sequence,
                needs_rebuild: false,
            }
            .encode()?,
        );
        let mut ops = Vec::with_capacity(puts.len());
        {
            let snapshot = self.backend.snapshot().await?;
            for prefix in [
                table_name_index_prefix(&self.schema_id),
                table_object_prefix(),
                meta_prefix(),
            ] {
                for (key, _) in snapshot.scan_prefix(&prefix).await? {
                    if !puts.contains_key(key.as_ref()) {
                        ops.push(KvOp::Delete(key.to_vec()));
                    }
                }
            }
        }
        ops.extend(puts.into_iter().map(|(key, value)| KvOp::Put(key, value)));
        let report = RebuildReport {
            tables: tables.len(),
            ops: ops.len(),
        };
        self.backend.write(ops).await?;
        Ok(report)
    }

    /// Applies one contiguous authority advance from its pinned snapshots.
    ///
    /// An advance whose `post` is the watermark is `AlreadyApplied`; one whose
    /// `post` sequence is older than the watermark is `Superseded`. Otherwise
    /// it is admitted only if the watermark is exactly `pre` (scope, sequence
    /// and manifest id), `post` is the next logical sequence, and the
    /// projection is not marked for rebuild. Values come from the authority at exactly
    /// `post`: each touched name's index entry is inserted or deleted and
    /// every affected row is rewritten or deleted, all in one batch with the
    /// new watermark and lineage entry.
    ///
    /// # Errors
    ///
    /// - [`ProbeError::Gap`] when the advance is not contiguous with the
    ///   watermark; the projection is durably marked `needs_rebuild` first.
    /// - [`ProbeError::NeedsRebuild`] while a previous gap is unresolved.
    /// - [`ProbeError::Invariant`] for a scope mismatch, or when the
    ///   authority rows at `post` show the touched-name hint was incomplete
    ///   (the projection is marked `needs_rebuild`).
    /// - authority and backend errors (the projection is unchanged).
    pub async fn apply(
        &self,
        oracle: &ArcoOracle,
        advance: &RevisionAdvance,
    ) -> Result<ApplyOutcome, ProbeError> {
        let pre = Revision::of(advance.pre());
        let post = Revision::of(advance.post());
        self.require_scope(&pre)?;
        self.require_scope(&post)?;
        let _writer = self.writer.lock().await;
        let snapshot = self.backend.snapshot().await?;
        let watermark = read_watermark(&snapshot, &self.schema_id)
            .await?
            .ok_or_else(|| ProbeError::Invariant("projection is not seeded".to_string()))?;
        if watermark.revision == post {
            return Ok(ApplyOutcome::AlreadyApplied);
        }
        if post.logical_sequence < watermark.revision.logical_sequence {
            return Ok(ApplyOutcome::Superseded);
        }
        if watermark.needs_rebuild {
            return Err(ProbeError::NeedsRebuild);
        }
        // Exact pre identity (scope, sequence and manifest id). The one-step
        // sequence check is a sanity check, not evidence of ancestry. That
        // `post` descends from `pre` is an assumption of the single-writer
        // fixture that issued the advance (see `oracle`), not something
        // checked here.
        if watermark.revision != pre || post.logical_sequence != pre.logical_sequence + 1 {
            drop(snapshot);
            self.mark_needs_rebuild(watermark.clone()).await?;
            return Err(ProbeError::Gap(format!(
                "watermark {}@{} cannot advance by {}@{} -> {}@{}",
                watermark.revision.logical_sequence,
                watermark.revision.manifest_id,
                pre.logical_sequence,
                pre.manifest_id,
                post.logical_sequence,
                post.manifest_id
            )));
        }

        let reader = oracle.reader_at(advance.post()).await?;
        let mut ops = Vec::new();
        let mut affected_ids = BTreeSet::new();
        let mut indexed_at_post = BTreeMap::new();
        for name in advance.touched_names() {
            let key = table_name_index_key(&self.schema_id, name);
            if let Some(prior) = snapshot.get(&key).await? {
                affected_ids.insert(decode_index_id(&prior)?);
            }
            match lookup_with(reader.as_ref(), &self.schema_id, name).await? {
                Some(row) => {
                    affected_ids.insert(row.id.clone());
                    indexed_at_post.insert(row.id.clone(), name.to_string());
                    ops.push(KvOp::Put(key, Bytes::from(row.id)));
                }
                None => ops.push(KvOp::Delete(key)),
            }
        }
        drop(snapshot);
        for id in affected_ids {
            let key = table_object_key(&id);
            match reader.get(&key).await? {
                Some(bytes) => {
                    let row = TableRow::decode(bytes)?;
                    let consistent = row.id == id
                        && row.schema_id == self.schema_id
                        && indexed_at_post.get(&id) == Some(&row.name);
                    if !consistent {
                        self.mark_needs_rebuild(watermark).await?;
                        return Err(ProbeError::Invariant(format!(
                            "advance to {} left table {id} named {} outside the touched names",
                            post.logical_sequence, row.name
                        )));
                    }
                    ops.push(KvOp::Put(key, row.bytes));
                }
                None => ops.push(KvOp::Delete(key)),
            }
        }
        ops.push(KvOp::Put(
            lineage_key(post.logical_sequence),
            Bytes::from(post.manifest_id.clone()),
        ));
        ops.push(KvOp::Put(
            watermark_key(),
            Watermark {
                revision: post,
                needs_rebuild: false,
                ..watermark
            }
            .encode()?,
        ));
        let applied = ops.len();
        self.backend.write(ops).await?;
        Ok(ApplyOutcome::Applied { ops: applied })
    }

    /// Reads one lookup from a single snapshot if [`admit`] allows it.
    ///
    /// Never returns a projection error: when the backend cannot open a
    /// snapshot or read from it the result is
    /// [`FallbackReason::ProjectionUnavailable`], so the caller can answer
    /// from Arco. Undecodable or inconsistent projected data is
    /// [`FallbackReason::Corrupt`].
    ///
    /// # Errors
    ///
    /// Returns the reason the projection may not, or cannot, answer.
    pub async fn read(
        &self,
        schema_id: &str,
        name: &str,
        freshness: &Freshness,
    ) -> Result<ProjectedRead, FallbackReason> {
        let required = Revision::of(freshness.token());
        if required.scope != self.scope {
            return Err(FallbackReason::ScopeMismatch);
        }
        if schema_id != self.schema_id {
            return Err(FallbackReason::OutOfCoverage);
        }
        self.read_snapshot(schema_id, name, freshness, &required)
            .await
            .unwrap_or(Err(FallbackReason::ProjectionUnavailable))
    }

    async fn read_snapshot(
        &self,
        schema_id: &str,
        name: &str,
        freshness: &Freshness,
        required: &Revision,
    ) -> Result<Result<ProjectedRead, FallbackReason>, ProbeError> {
        let snapshot = self.backend.snapshot().await?;
        // Backend errors surface to `read` as `ProjectionUnavailable`;
        // undecodable or foreign metadata is `Corrupt`.
        let watermark = match snapshot.get(&watermark_key()).await? {
            None => None,
            Some(bytes) => match Watermark::decode(&bytes) {
                Ok(watermark) if watermark.schema_id == self.schema_id => Some(watermark),
                _ => return Ok(Err(FallbackReason::Corrupt)),
            },
        };
        let mode = freshness.mode();
        let lineage = match mode {
            Mode::Exact => None,
            Mode::AtLeast => snapshot
                .get(&lineage_key(required.logical_sequence))
                .await?
                .map(|bytes| String::from_utf8_lossy(&bytes).into_owned()),
        };
        if let Err(reason) = admit(watermark.as_ref(), lineage.as_deref(), required, mode) {
            return Ok(Err(reason));
        }
        let Some(watermark) = watermark else {
            return Ok(Err(FallbackReason::Unseeded));
        };
        let Some(id) = snapshot.get(&table_name_index_key(schema_id, name)).await? else {
            return Ok(Ok(ProjectedRead {
                revision: watermark.revision,
                row: None,
            }));
        };
        let row = match decode_index_id(&id) {
            Ok(id) => match snapshot.get(&table_object_key(&id)).await? {
                Some(bytes) => TableRow::decode_for(bytes, schema_id, name, &id).ok(),
                None => None,
            },
            Err(_) => None,
        };
        Ok(row.map_or(Err(FallbackReason::Corrupt), |row| {
            Ok(ProjectedRead {
                revision: watermark.revision,
                row: Some(row),
            })
        }))
    }

    /// Every projected table (`name -> row`) and the watermark, from one
    /// snapshot. For equality checks against [`ArcoOracle::scan_tables_at`].
    ///
    /// # Errors
    ///
    /// Returns backend errors or projected keys/rows that fail validation.
    pub async fn materialized(
        &self,
    ) -> Result<(Option<Watermark>, BTreeMap<String, TableRow>), ProbeError> {
        let snapshot = self.backend.snapshot().await?;
        let watermark = read_watermark(&snapshot, &self.schema_id).await?;
        let mut tables = BTreeMap::new();
        for (key, id) in snapshot
            .scan_prefix(&table_name_index_prefix(&self.schema_id))
            .await?
        {
            let name = decode_table_name(&self.schema_id, &key).ok_or_else(|| {
                ProbeError::Invariant(format!("projected key does not round-trip: {key:?}"))
            })?;
            let id = decode_index_id(&id)?;
            let row = snapshot
                .get(&table_object_key(&id))
                .await?
                .ok_or_else(|| ProbeError::Invariant(format!("projected {name} has no row")))?;
            tables.insert(
                name.clone(),
                TableRow::decode_for(row, &self.schema_id, &name, &id)?,
            );
        }
        let projected_rows = snapshot.scan_prefix(&table_object_prefix()).await?.len();
        if projected_rows != tables.len() {
            return Err(ProbeError::Invariant(format!(
                "{projected_rows} projected rows for {} index entries",
                tables.len()
            )));
        }
        let lineage = snapshot.scan_prefix(&lineage_prefix()).await?;
        if let Some(watermark) = &watermark {
            let expected = watermark.revision.logical_sequence - watermark.base_sequence + 1;
            if u64::try_from(lineage.len()).ok() != Some(expected) {
                return Err(ProbeError::Invariant(format!(
                    "{} lineage entries for base {} .. watermark {}",
                    lineage.len(),
                    watermark.base_sequence,
                    watermark.revision.logical_sequence
                )));
            }
        }
        Ok((watermark, tables))
    }

    fn require_scope(&self, revision: &Revision) -> Result<(), ProbeError> {
        if revision.scope == self.scope {
            Ok(())
        } else {
            Err(ProbeError::Invariant(format!(
                "token scope {} is not the projection scope {}",
                revision.scope, self.scope
            )))
        }
    }

    async fn mark_needs_rebuild(&self, watermark: Watermark) -> Result<(), ProbeError> {
        let marked = Watermark {
            needs_rebuild: true,
            ..watermark
        };
        self.backend
            .write(vec![KvOp::Put(watermark_key(), marked.encode()?)])
            .await
    }
}

async fn read_watermark<S: KvSnapshot>(
    snapshot: &S,
    schema_id: &str,
) -> Result<Option<Watermark>, ProbeError> {
    let Some(bytes) = snapshot.get(&watermark_key()).await? else {
        return Ok(None);
    };
    let watermark = Watermark::decode(&bytes)?;
    if watermark.schema_id != schema_id {
        return Err(ProbeError::Invariant(format!(
            "backend projects schema {}, not {schema_id}",
            watermark.schema_id
        )));
    }
    Ok(Some(watermark))
}

/// Where a lookup was answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Served {
    /// From the projection.
    Projection,
    /// From the exact Arco read, with the reason.
    Arco(FallbackReason),
}

/// One routed lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lookup {
    /// Row, or `None` for an authoritative negative.
    pub row: Option<TableRow>,
    /// The revision that answered (the watermark on a projection hit, the
    /// requested token on a fallback).
    pub revision: Revision,
    /// Path taken.
    pub served: Served,
}

/// Hit and per-reason fallback counters.
#[derive(Debug, Default)]
pub struct RouterStats {
    hits: AtomicU64,
    fallbacks: [AtomicU64; 9],
}

impl RouterStats {
    /// Projection hits.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Fallbacks for one reason.
    pub fn fallbacks(&self, reason: FallbackReason) -> u64 {
        self.fallbacks
            .get(reason.index())
            .map_or(0, |counter| counter.load(Ordering::Relaxed))
    }

    /// Non-zero fallback counts by label.
    pub fn fallback_counts(&self) -> BTreeMap<&'static str, u64> {
        FallbackReason::ALL
            .iter()
            .map(|reason| (reason.label(), self.fallbacks(*reason)))
            .filter(|(_, count)| *count > 0)
            .collect()
    }

    /// Total fallbacks.
    pub fn total_fallbacks(&self) -> u64 {
        FallbackReason::ALL
            .iter()
            .map(|reason| self.fallbacks(*reason))
            .sum()
    }

    /// Resets every counter.
    pub fn reset(&self) {
        self.hits.store(0, Ordering::Relaxed);
        for counter in &self.fallbacks {
            counter.store(0, Ordering::Relaxed);
        }
    }

    fn record(&self, served: Served) {
        match served {
            Served::Projection => {
                self.hits.fetch_add(1, Ordering::Relaxed);
            }
            Served::Arco(reason) => {
                if let Some(counter) = self.fallbacks.get(reason.index()) {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

/// Serves lookups from a projection, falling back to the exact Arco read at
/// the requested token whenever the projection may not answer.
pub struct ReadRouter<B: KvBackend> {
    projection: HotCellProjection<B>,
    oracle: ArcoOracle,
    stats: RouterStats,
}

impl<B: KvBackend> ReadRouter<B> {
    /// Creates a router.
    pub fn new(projection: HotCellProjection<B>, oracle: ArcoOracle) -> Self {
        Self {
            projection,
            oracle,
            stats: RouterStats::default(),
        }
    }

    /// The projection.
    pub const fn projection(&self) -> &HotCellProjection<B> {
        &self.projection
    }

    /// The oracle used for rebuilds, advances and fallbacks.
    pub const fn oracle(&self) -> &ArcoOracle {
        &self.oracle
    }

    /// Counters.
    pub const fn stats(&self) -> &RouterStats {
        &self.stats
    }

    /// Atomic rebuild at `token`.
    ///
    /// # Errors
    ///
    /// See [`HotCellProjection::rebuild_at`].
    pub async fn rebuild_at(&self, token: &StateToken) -> Result<RebuildReport, ProbeError> {
        self.projection.rebuild_at(&self.oracle, token).await
    }

    /// Applies one advance.
    ///
    /// # Errors
    ///
    /// See [`HotCellProjection::apply`].
    pub async fn apply(&self, advance: &RevisionAdvance) -> Result<ApplyOutcome, ProbeError> {
        self.projection.apply(&self.oracle, advance).await
    }

    /// Applies one advance, or rebuilds atomically at exactly its post token
    /// when it is not a contiguous successor of the watermark (a gap, a
    /// layout-maintenance republish of the watermark's sequence, or an
    /// earlier unresolved gap). Older advances are ignored.
    ///
    /// # Errors
    ///
    /// Returns apply errors other than a gap, and rebuild errors.
    pub async fn catch_up(&self, advance: &RevisionAdvance) -> Result<CatchUp, ProbeError> {
        match self.projection.apply(&self.oracle, advance).await {
            Ok(ApplyOutcome::Applied { ops }) => Ok(CatchUp::Applied { ops }),
            Ok(ApplyOutcome::AlreadyApplied) => Ok(CatchUp::AlreadyApplied),
            Ok(ApplyOutcome::Superseded) => Ok(CatchUp::Superseded),
            Err(ProbeError::Gap(_) | ProbeError::NeedsRebuild) => {
                let report = self
                    .projection
                    .rebuild_at(&self.oracle, advance.post())
                    .await?;
                Ok(CatchUp::Rebuilt {
                    tables: report.tables,
                    ops: report.ops,
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Looks up `name` under `schema_id` at `freshness`.
    ///
    /// # Errors
    ///
    /// A projection that cannot answer, including one whose backend failed,
    /// is a counted fallback to the exact Arco read. Errors of that Arco
    /// read are returned, never masked as an empty answer; that includes
    /// Arco's rejection of a token from another scope.
    pub async fn lookup(
        &self,
        schema_id: &str,
        name: &str,
        freshness: &Freshness,
    ) -> Result<Lookup, ProbeError> {
        let reason = match self.projection.read(schema_id, name, freshness).await {
            Ok(read) => {
                self.stats.record(Served::Projection);
                return Ok(Lookup {
                    row: read.row,
                    revision: read.revision,
                    served: Served::Projection,
                });
            }
            Err(reason) => reason,
        };
        self.stats.record(Served::Arco(reason));
        let token = freshness.token();
        let row = self.oracle.lookup_at(token, schema_id, name).await?;
        Ok(Lookup {
            row,
            revision: Revision::of(token),
            served: Served::Arco(reason),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn revision(sequence: u64, manifest: &str) -> Revision {
        Revision {
            scope: "t|workspace:w|catalog".to_string(),
            logical_sequence: sequence,
            manifest_id: manifest.to_string(),
        }
    }

    fn watermark(sequence: u64, manifest: &str) -> Watermark {
        Watermark {
            revision: revision(sequence, manifest),
            schema_id: "s".to_string(),
            base_sequence: 3,
            needs_rebuild: false,
        }
    }

    #[test]
    fn exact_reads_require_the_identical_revision() {
        let have = watermark(5, "m5");
        assert_eq!(
            admit(Some(&have), None, &revision(5, "m5"), Mode::Exact),
            Ok(())
        );
        // Newer watermark never answers an exact read of an older revision.
        assert_eq!(
            admit(Some(&have), None, &revision(4, "m4"), Mode::Exact),
            Err(FallbackReason::ExactMismatch)
        );
        // Same sequence, different manifest (a layout-maintenance republish).
        assert_eq!(
            admit(Some(&have), None, &revision(5, "m5-maint"), Mode::Exact),
            Err(FallbackReason::ExactMismatch)
        );
        assert_eq!(
            admit(Some(&have), None, &revision(6, "m6"), Mode::Exact),
            Err(FallbackReason::WatermarkBehind)
        );
    }

    #[test]
    fn at_least_reads_require_the_minimum_in_the_applied_lineage() {
        let have = watermark(5, "m5");
        assert_eq!(
            admit(Some(&have), Some("m4"), &revision(4, "m4"), Mode::AtLeast),
            Ok(())
        );
        assert_eq!(
            admit(Some(&have), Some("m5"), &revision(5, "m5"), Mode::AtLeast),
            Ok(())
        );
        assert_eq!(
            admit(Some(&have), Some("m4"), &revision(4, "fork"), Mode::AtLeast),
            Err(FallbackReason::LineageUnknown)
        );
        // Before the rebuild base there is no lineage entry.
        assert_eq!(
            admit(Some(&have), None, &revision(2, "m2"), Mode::AtLeast),
            Err(FallbackReason::LineageUnknown)
        );
        assert_eq!(
            admit(Some(&have), Some("m6"), &revision(6, "m6"), Mode::AtLeast),
            Err(FallbackReason::WatermarkBehind)
        );
    }

    #[test]
    fn unseeded_marked_and_foreign_scope_projections_never_answer() {
        assert_eq!(
            admit(None, None, &revision(1, "m1"), Mode::Exact),
            Err(FallbackReason::Unseeded)
        );
        let mut marked = watermark(5, "m5");
        marked.needs_rebuild = true;
        for mode in [Mode::Exact, Mode::AtLeast] {
            assert_eq!(
                admit(Some(&marked), Some("m5"), &revision(5, "m5"), mode),
                Err(FallbackReason::NeedsRebuild)
            );
        }
        let mut foreign = revision(5, "m5");
        foreign.scope = "t|workspace:other|catalog".to_string();
        assert_eq!(
            admit(Some(&watermark(5, "m5")), Some("m5"), &foreign, Mode::Exact),
            Err(FallbackReason::ScopeMismatch)
        );
    }

    #[test]
    fn watermark_round_trips() {
        let marked = Watermark {
            needs_rebuild: true,
            ..watermark(9, "m9")
        };
        let bytes = marked.encode().unwrap();
        assert_eq!(Watermark::decode(&bytes).unwrap(), marked);
    }
}
