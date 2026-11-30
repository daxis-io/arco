//! Physical leaf interpretation for explicitly selected authority-8 roots.
pub(super) mod restore_io;

use super::{
    ControlMvpBlock, ControlMvpSegmentIndex, ControlMvpSegmentLevel, ControlMvpSegmentRef,
    ControlMvpSegmentRow, ControlMvpStateStore, MAX_CONTROL_JSON_BYTES, MAX_SEGMENT_INDEX_BYTES,
    Result, SEGMENT_FORMAT_VERSION, SEGMENT_RECORD_KV, StateScope, block_key_bounds,
    decode_block_rows, decode_json, directory, invariant_violation, read_cache, retained,
    validate_raw_checksum, validate_segment_index_identity, validate_segment_index_key_metadata,
    validate_version_header,
};
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;

/// Concurrent HEADs in one deferred version check.
const DEFERRED_CHECK_CONCURRENCY: usize = 16;

tokio::task_local! {
    static DEFERRED_VERSIONS: DeferredVersions;
    static CHECKED_VERSIONS: Arc<CheckedVersions>;
}

/// Exact endpoint versions an open authority-8 commit has bound but not yet checked.
///
/// Inside [`defer_version_checks`], [`ControlMvpStateStore::resolve_physical_block`]
/// binds its two endpoints here instead of issuing HEADs. The commit then checks
/// each distinct object once, after all of its reads and before writing any
/// candidate artifact, with [`ControlMvpStateStore::check_deferred_versions`].
/// That rejects every commit that per-resolve checks would reject: a version is
/// never reassigned, so an object present at its bound version at the final
/// check was present at that version after every earlier read. Once checked,
/// the set is closed and any later resolve checks its own versions again.
/// Without an open scope every resolve checks immediately, so a missing scope
/// costs HEADs, never a check.
#[derive(Debug)]
pub(super) struct DeferredVersions {
    bound: Mutex<Option<BTreeMap<String, (u64, String)>>>,
}

impl DeferredVersions {
    fn open() -> Self {
        Self {
            bound: Mutex::new(Some(BTreeMap::new())),
        }
    }

    /// Binds `objects`, or returns `false` once the set is closed.
    fn bind(&self, objects: &[(String, u64, &str)]) -> Result<bool> {
        let mut guard = self.bound.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(bound) = guard.as_mut() else {
            return Ok(false);
        };
        let bound = objects.iter().try_for_each(|(path, size, version)| {
            match bound.get(path) {
                Some((bound_size, bound_version))
                    if bound_size == size && bound_version == version => {}
                Some(_) => {
                    return Err(invariant_violation(
                        "one commit binds two versions of a physical object",
                    ));
                }
                None => {
                    bound.insert(path.clone(), (*size, (*version).to_owned()));
                }
            }
            Ok(())
        });
        drop(guard);
        bound.map(|()| true)
    }

    fn close(&self) -> BTreeMap<String, (u64, String)> {
        self.bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_default()
    }

    fn is_open(&self) -> bool {
        self.bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }
}

/// Exact endpoint versions one transaction's reads have already HEAD-checked.
///
/// Inside [`memoize_version_checks`], a resolve HEADs only the endpoints this
/// transaction has not yet checked at the same size and version. This relaxes the
/// per-resolve guarantee for transaction reads: a later read of an object the
/// transaction already checked is not re-proven after its own read. The bytes it
/// returns are still digest-authenticated against the transaction's pinned base.
/// The memo never relaxes a commit: the commit's deferred check re-HEADs every
/// object the commit reads, including each precondition re-read. It lives on the
/// transaction, never on a [`super::bounded::Base`], which can outlive a request.
#[derive(Debug, Default)]
pub(super) struct CheckedVersions {
    checked: Mutex<BTreeMap<String, (u64, String)>>,
}

impl CheckedVersions {
    /// Returns the endpoints not yet checked, failing on a second version of a path.
    fn unchecked<'a>(
        &self,
        objects: &[(String, u64, &'a str)],
    ) -> Result<Vec<(String, u64, &'a str)>> {
        let checked = self.checked.lock().unwrap_or_else(PoisonError::into_inner);
        let mut unchecked = Vec::with_capacity(objects.len());
        for (path, size, version) in objects {
            match checked.get(path) {
                Some((checked_size, checked_version))
                    if checked_size == size && checked_version == version => {}
                Some(_) => {
                    return Err(invariant_violation(
                        "one transaction binds two versions of a physical object",
                    ));
                }
                None => unchecked.push((path.clone(), *size, *version)),
            }
        }
        drop(checked);
        Ok(unchecked)
    }

    fn record(&self, objects: &[(String, u64, &str)]) {
        let mut checked = self.checked.lock().unwrap_or_else(PoisonError::into_inner);
        for (path, size, version) in objects {
            checked.insert(path.clone(), (*size, (*version).to_owned()));
        }
    }
}

/// Runs one transaction read with its version checks memoized; see [`CheckedVersions`].
///
/// The read is boxed so the scope adds a pointer, not the read's state, to its caller.
pub(super) fn memoize_version_checks<F: Future>(
    checked: &Arc<CheckedVersions>,
    read: F,
) -> impl Future<Output = F::Output> + use<F> {
    CHECKED_VERSIONS.scope(Arc::clone(checked), Box::pin(read))
}

/// Runs one authority-8 commit with its exact-version checks deferred; see [`DeferredVersions`].
pub(super) async fn defer_version_checks<F: Future>(commit: F) -> F::Output {
    DEFERRED_VERSIONS
        .scope(DeferredVersions::open(), commit)
        .await
}

/// Fails while the open commit still holds unchecked endpoint versions.
pub(super) fn ensure_versions_checked() -> Result<()> {
    if DEFERRED_VERSIONS
        .try_with(DeferredVersions::is_open)
        .unwrap_or(false)
    {
        return Err(invariant_violation(
            "authority-8 candidate precedes its deferred version check",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Role {
    Kv,
    ActiveId,
    DeliveryOrder,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Descriptor {
    pub encoding_version: u32,
    pub scope: StateScope,
    pub role: Role,
    pub segment: ControlMvpSegmentRef,
    pub segment_version: String,
    pub index_version: String,
    pub block: ControlMvpBlock,
}

#[cfg(any(test, feature = "test-utils"))]
pub(super) type GcIndexCache =
    BTreeMap<String, (ControlMvpSegmentRef, String, String, ControlMvpSegmentIndex)>;

#[cfg(any(test, feature = "test-utils"))]
pub(super) const GC_PROBE_WIDTH: usize = directory::GcWalk::PENDING_LIMIT;
#[cfg(any(test, feature = "test-utils"))]
const GC_DESCRIPTOR_PROBE: usize = 4096;

impl ControlMvpStateStore {
    pub(super) async fn resolve_physical_block(
        &self,
        role: Role,
        leaf: &directory::Leaf,
    ) -> Result<Vec<ControlMvpSegmentRow>> {
        let bytes = self.read_descriptor(leaf).await?;
        let descriptor: Descriptor = decode_json(&bytes, "physical descriptor")?;
        if descriptor.encoding_version != 1
            || descriptor.scope != self.scope
            || descriptor.role != role
            || descriptor.segment.level != ControlMvpSegmentLevel::L1
            || descriptor.segment_version.is_empty()
            || descriptor.index_version.is_empty()
            || descriptor.block.row_count == 0
            || descriptor.block.row_count != leaf.rows
            || descriptor.block.length != u64::from(leaf.bytes)
            || block_key_bounds(&descriptor.block)?.as_ref()
                != Some(&(leaf.first.clone(), leaf.last.clone()))
        {
            return Err(invariant_violation(
                "physical descriptor differs from its owning leaf",
            ));
        }
        read_cache::validate_owner(&descriptor.segment)?;
        let objects = [
            (
                self.paths.state_object(&descriptor.segment.segment_id),
                descriptor.segment.segment_size_bytes,
                descriptor.segment_version.as_str(),
            ),
            (
                self.paths.segment_index(&descriptor.segment.segment_id),
                descriptor.segment.index_size_bytes,
                descriptor.index_version.as_str(),
            ),
        ];
        // One exact-version check after the reads, not one before and one after:
        // index and block bytes are digest-authenticated as they are read, and a
        // replaced or deleted object never regains its bound version, so a pre-read
        // check cannot reject anything the post-read check accepts. The post-read
        // check is what still rejects a warm cache entry whose object changed, so
        // the cache is keyed by the descriptor's bound versions without probing.
        // Inside a commit the check moves to the commit's single deferred check.
        let (_, index) = self
            .load_segment_index_at_version(&descriptor.segment, &descriptor.index_version)
            .await?;
        if index
            .blocks
            .iter()
            .filter(|block| **block == descriptor.block)
            .count()
            != 1
        {
            return Err(invariant_violation(
                "descriptor block is absent from authenticated index",
            ));
        }
        let rows = self
            .load_block_at_version(
                &descriptor.segment,
                &descriptor.block,
                &descriptor.segment_version,
            )
            .await?;
        let deferred = DEFERRED_VERSIONS
            .try_with(|deferred| deferred.bind(&objects))
            .unwrap_or(Ok(false))?;
        if !deferred {
            if let Ok(checked) = CHECKED_VERSIONS.try_with(Arc::clone) {
                let unchecked = checked.unchecked(&objects)?;
                self.validate_physical_versions(&unchecked).await?;
                checked.record(&unchecked);
            } else {
                self.validate_physical_versions(&objects).await?;
            }
        }
        read_cache::validate_rows(&descriptor.segment, &rows)?;
        if role != Role::Kv {
            for row in &rows {
                super::bounded::validate_outbox_row(role, row, &self.scope)?;
            }
            return Ok(rows);
        }
        if rows.iter().any(|row| row.record_kind != SEGMENT_RECORD_KV)
            || rows.windows(2).any(|pair| match pair {
                [first, second] => {
                    first.logical_ordinal.checked_add(1) != Some(second.logical_ordinal)
                }
                _ => true,
            })
        {
            return Err(invariant_violation(
                "invalid physical KV kind or ordinal sequence",
            ));
        }
        Ok(rows)
    }

    /// Reads and authenticates one leaf's descriptor. Descriptors are named by
    /// their digest, so a request reuses the bytes it already authenticated;
    /// recovery reads keep their evidence accounting and always read storage.
    async fn read_descriptor(&self, leaf: &directory::Leaf) -> Result<Bytes> {
        let path = format!(
            "{}/physical/descriptors/{}.json",
            self.paths.base_prefix(),
            hex::encode(leaf.digest)
        );
        let memoize = self.bounded_recovery_bytes.is_none();
        let memoized = memoize.then(|| super::object_memo::get(&path)).flatten();
        let bytes = match memoized {
            Some(bytes) => bytes,
            None => self.get_json(&path, MAX_CONTROL_JSON_BYTES).await?,
        };
        validate_raw_checksum(
            &bytes,
            Some(&hex::encode(leaf.digest)),
            "physical descriptor",
        )?;
        if memoize {
            super::object_memo::retain(&path, &bytes);
        }
        Ok(bytes)
    }

    fn decode_physical_descriptor(
        &self,
        role: Role,
        leaf: &directory::Leaf,
        bytes: &[u8],
    ) -> Result<Descriptor> {
        validate_raw_checksum(
            bytes,
            Some(&hex::encode(leaf.digest)),
            "bounded transition physical descriptor",
        )?;
        let descriptor: Descriptor = decode_json(bytes, "bounded transition physical descriptor")?;
        if descriptor.encoding_version != 1
            || descriptor.scope != self.scope
            || descriptor.role != role
            || descriptor.segment.level != ControlMvpSegmentLevel::L1
            || descriptor.segment_version.is_empty()
            || descriptor.index_version.is_empty()
            || descriptor.block.row_count == 0
            || descriptor.block.row_count != leaf.rows
            || descriptor.block.length != u64::from(leaf.bytes)
            || block_key_bounds(&descriptor.block)?.as_ref()
                != Some(&(leaf.first.clone(), leaf.last.clone()))
        {
            return Err(invariant_violation(
                "bounded transition physical descriptor differs from its owning leaf",
            ));
        }
        read_cache::validate_owner(&descriptor.segment)?;
        Ok(descriptor)
    }

    async fn load_physical_descriptor_bounded(
        &self,
        role: Role,
        leaf: &directory::Leaf,
        budget: &mut retained::ReadBudget<'_>,
    ) -> Result<Descriptor> {
        let path = format!(
            "{}/physical/descriptors/{}.json",
            self.paths.base_prefix(),
            hex::encode(leaf.digest)
        );
        let bytes = retained::read_bounded_json(
            self,
            budget,
            &path,
            MAX_CONTROL_JSON_BYTES,
            "bounded transition physical descriptor",
        )
        .await?;
        let descriptor = self.decode_physical_descriptor(role, leaf, &bytes)?;
        // The caller checks exact versions once, after the block read; see
        // `resolve_physical_block` for why no pre-read check is needed.
        let index = self
            .load_segment_index_bounded(&descriptor.segment, budget)
            .await?;
        if index
            .blocks
            .iter()
            .filter(|block| **block == descriptor.block)
            .count()
            != 1
        {
            return Err(invariant_violation(
                "bounded transition descriptor block is absent from authenticated index",
            ));
        }
        Ok(descriptor)
    }

    /// Authenticates object edges for conservative GC protection, without value equivalence.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) async fn resolve_physical_mark_edge_bounded(
        &self,
        role: Role,
        leaf: &directory::Leaf,
        budget: &mut retained::ReadBudget<'_>,
    ) -> Result<Descriptor> {
        self.gc_mark_edge(role, leaf, budget, &mut GcIndexCache::new())
            .await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(super) async fn gc_mark_edge(
        &self,
        role: Role,
        leaf: &directory::Leaf,
        budget: &mut retained::ReadBudget<'_>,
        indexes: &mut GcIndexCache,
    ) -> Result<Descriptor> {
        self.gc_mark_edges_bounded(role, std::slice::from_ref(leaf), budget, indexes)
            .await?
            .pop()
            .ok_or_else(|| invariant_violation("missing GC descriptor"))
    }

    /// All probes are prepaid; no asynchronous child owns an independent invoice.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) async fn gc_mark_edges_bounded(
        &self,
        role: Role,
        leaves: &[directory::Leaf],
        budget: &mut retained::ReadBudget<'_>,
        indexes: &mut GcIndexCache,
    ) -> Result<Vec<Descriptor>> {
        if leaves.is_empty() || leaves.len() > GC_PROBE_WIDTH {
            return Err(invariant_violation("invalid GC probe batch width"));
        }
        budget.reserve(0, leaves.len().saturating_mul(size_of::<Descriptor>()))?;
        for _ in leaves {
            budget.reserve(1, 3 * (GC_DESCRIPTOR_PROBE + 1))?;
            budget.operation()?;
        }
        super::cost::bounded_work(super::cost::BoundedWork {
            gc_probe_batches: 1,
            ..Default::default()
        });
        let probes = futures::future::try_join_all(leaves.iter().map(|leaf| async move {
            let path = format!(
                "{}/physical/descriptors/{}.json",
                self.paths.base_prefix(),
                hex::encode(leaf.digest)
            );
            super::cost::bounded_work(super::cost::BoundedWork {
                gc_probe_requests: 1,
                ..Default::default()
            });
            let probe_length = (GC_DESCRIPTOR_PROBE + 1) as u64;
            self.storage.get_range(&path, 0..probe_length).await
        }))
        .await?;
        let mut descriptors = Vec::with_capacity(leaves.len());
        for (leaf, bytes) in leaves.iter().zip(probes) {
            descriptors.push(
                self.gc_mark_edge_probed(role, leaf, bytes, budget, indexes)
                    .await?,
            );
            if budget.gc_should_yield() {
                break;
            }
        }
        Ok(descriptors)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[allow(
        clippy::too_many_lines,
        reason = "one authenticated edge owns index reuse and exact endpoint versions"
    )]
    async fn gc_mark_edge_probed(
        &self,
        role: Role,
        leaf: &directory::Leaf,
        mut bytes: Bytes,
        budget: &mut retained::ReadBudget<'_>,
        indexes: &mut GcIndexCache,
    ) -> Result<Descriptor> {
        if bytes.len() > GC_DESCRIPTOR_PROBE {
            let path = format!(
                "{}/physical/descriptors/{}.json",
                self.paths.base_prefix(),
                hex::encode(leaf.digest)
            );
            bytes = retained::read_bounded_json(
                self,
                budget,
                &path,
                MAX_CONTROL_JSON_BYTES,
                "large GC descriptor",
            )
            .await?;
            budget.reserve(0, bytes.len().saturating_mul(2))?;
        }
        budget.operation()?;
        let descriptor = self.decode_physical_descriptor(role, leaf, &bytes)?;
        let reference = &descriptor.segment;
        if reference.index_size_bytes == 0
            || reference.index_size_bytes > MAX_SEGMENT_INDEX_BYTES as u64
        {
            return Err(invariant_violation("invalid GC index length"));
        }
        if let Some((previous, segment_version, index_version, index)) =
            indexes.get(&reference.segment_id)
        {
            if previous != reference
                || segment_version != &descriptor.segment_version
                || index_version != &descriptor.index_version
            {
                return Err(invariant_violation("conflicting GC segment witnesses"));
            }
            if index
                .blocks
                .iter()
                .filter(|block| **block == descriptor.block)
                .count()
                != 1
            {
                return Err(invariant_violation(
                    "GC block is absent from authenticated index",
                ));
            }
            return Ok(descriptor);
        }
        let length = usize::try_from(reference.index_size_bytes)
            .map_err(|_| invariant_violation("GC index size overflow"))?;
        budget.reserve(1, length.saturating_mul(4).saturating_add(1024))?;
        budget.operation()?;
        let probe_end = reference.index_size_bytes + 1;
        let bytes = self
            .storage
            .get_range(
                &self.paths.segment_index(&reference.segment_id),
                0..probe_end,
            )
            .await?;
        if bytes.len() != length {
            return Err(invariant_violation("GC index length differs"));
        }
        budget.operation()?;
        validate_raw_checksum(&bytes, Some(&reference.index_checksum_sha256), "GC index")?;
        validate_version_header(&bytes, SEGMENT_FORMAT_VERSION, "GC index")?;
        let index: ControlMvpSegmentIndex = decode_json(&bytes, "GC index")?;
        validate_segment_index_identity(&index, reference, &self.scope)?;
        validate_segment_index_key_metadata(&index)?;
        if index
            .blocks
            .iter()
            .filter(|block| **block == descriptor.block)
            .count()
            != 1
        {
            return Err(invariant_violation(
                "GC block is absent from authenticated index",
            ));
        }
        // Both identities are checked after the authenticated read, once per invocation/segment.
        self.validate_gc_endpoint_versions(
            &[
                (
                    self.paths.state_object(&reference.segment_id),
                    reference.segment_size_bytes,
                    &descriptor.segment_version,
                ),
                (
                    self.paths.segment_index(&reference.segment_id),
                    reference.index_size_bytes,
                    &descriptor.index_version,
                ),
            ],
            budget,
        )
        .await?;
        indexes.insert(
            reference.segment_id.clone(),
            (
                reference.clone(),
                descriptor.segment_version.clone(),
                descriptor.index_version.clone(),
                index,
            ),
        );
        Ok(descriptor)
    }

    /// Opens one transition-proof physical leaf under the shared retained-source invoice.
    pub(super) async fn resolve_physical_block_bounded(
        &self,
        role: Role,
        leaf: &directory::Leaf,
        budget: &mut retained::ReadBudget<'_>,
    ) -> Result<Vec<ControlMvpSegmentRow>> {
        let descriptor = self
            .load_physical_descriptor_bounded(role, leaf, budget)
            .await?;
        let objects = [
            (
                self.paths.state_object(&descriptor.segment.segment_id),
                descriptor.segment.segment_size_bytes,
                descriptor.segment_version.as_str(),
            ),
            (
                self.paths.segment_index(&descriptor.segment.segment_id),
                descriptor.segment.index_size_bytes,
                descriptor.index_version.as_str(),
            ),
        ];
        let end = descriptor
            .block
            .offset
            .checked_add(descriptor.block.length)
            .ok_or_else(|| invariant_violation("bounded transition block range overflows"))?;
        let length = usize::try_from(descriptor.block.length).map_err(|_| {
            invariant_violation("bounded transition block length does not fit usize")
        })?;
        budget.reserve(1, length)?;
        budget.operation()?;
        let bytes = self
            .storage
            .get_range(
                &self.paths.state_object(&descriptor.segment.segment_id),
                descriptor.block.offset..end,
            )
            .await?;
        if bytes.len() != length {
            return Err(invariant_violation(
                "bounded transition physical block length differs from descriptor",
            ));
        }
        let rows = decode_block_rows(&bytes, &descriptor.block, self.scope.domain())?;
        for row in &rows {
            if row.logical_sequence != descriptor.segment.logical_sequence {
                return Err(invariant_violation(
                    "bounded transition physical block sequence differs from descriptor",
                ));
            }
        }
        self.validate_physical_versions_bounded(&objects, budget)
            .await?;
        read_cache::validate_rows(&descriptor.segment, &rows)?;
        if role != Role::Kv {
            for row in &rows {
                super::bounded::validate_outbox_row(role, row, &self.scope)?;
            }
            return Ok(rows);
        }
        if rows.iter().any(|row| row.record_kind != SEGMENT_RECORD_KV)
            || rows.windows(2).any(|pair| match pair {
                [first, second] => {
                    first.logical_ordinal.checked_add(1) != Some(second.logical_ordinal)
                }
                _ => true,
            })
        {
            return Err(invariant_violation(
                "bounded transition physical KV rows differ from descriptor",
            ));
        }
        Ok(rows)
    }

    async fn load_segment_index_bounded(
        &self,
        reference: &ControlMvpSegmentRef,
        budget: &mut retained::ReadBudget<'_>,
    ) -> Result<ControlMvpSegmentIndex> {
        if reference.index_size_bytes == 0
            || reference.index_size_bytes > MAX_SEGMENT_INDEX_BYTES as u64
        {
            return Err(invariant_violation(
                "invalid bounded transition index length",
            ));
        }
        let bytes = retained::read_bounded_json(
            self,
            budget,
            &self.paths.segment_index(&reference.segment_id),
            MAX_SEGMENT_INDEX_BYTES,
            "bounded transition segment index",
        )
        .await?;
        if bytes.len() as u64 != reference.index_size_bytes {
            return Err(invariant_violation(
                "bounded transition index length differs from owning reference",
            ));
        }
        validate_raw_checksum(
            &bytes,
            Some(&reference.index_checksum_sha256),
            "bounded transition segment index checksum",
        )?;
        validate_version_header(
            &bytes,
            SEGMENT_FORMAT_VERSION,
            "bounded transition segment index",
        )?;
        let index: ControlMvpSegmentIndex =
            decode_json(&bytes, "bounded transition segment index")?;
        validate_segment_index_identity(&index, reference, &self.scope)?;
        validate_segment_index_key_metadata(&index)?;
        Ok(index)
    }

    #[cfg(any(test, feature = "test-utils"))]
    async fn validate_gc_endpoint_versions(
        &self,
        objects: &[(String, u64, &str)],
        budget: &mut retained::ReadBudget<'_>,
    ) -> Result<()> {
        let [first, second] = objects else {
            return Err(invariant_violation("GC requires two physical endpoints"));
        };
        budget.reserve(
            0,
            1024 + first.0.len() + first.2.len() + second.0.len() + second.2.len(),
        )?;
        budget.operation()?;
        budget.operation()?;
        super::cost::bounded_work(super::cost::BoundedWork {
            gc_head_batches: 1,
            ..Default::default()
        });
        let head = |path| async move {
            super::cost::bounded_work(super::cost::BoundedWork {
                gc_head_requests: 1,
                ..Default::default()
            });
            self.storage.head(path).await
        };
        let results: [_; 2] = futures::join!(head(&first.0), head(&second.0)).into();
        // Both responses have arrived; account both before propagating a charge failure.
        let charges = results.each_ref().map(|result| {
            result
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .map_or(Ok(()), |meta| budget.charge_head(meta))
        });
        for charge in charges {
            charge?;
        }
        for (result, (_, size, version)) in results.into_iter().zip(objects) {
            let meta = result?.ok_or_else(|| {
                invariant_violation("bounded transition physical object is missing")
            })?;
            if meta.version.is_empty() || meta.version != *version || meta.size != *size {
                return Err(invariant_violation(
                    "bounded transition physical object version or size changed",
                ));
            }
        }
        Ok(())
    }

    async fn validate_physical_versions_bounded(
        &self,
        objects: &[(String, u64, &str)],
        budget: &mut retained::ReadBudget<'_>,
    ) -> Result<()> {
        for (path, size, version) in objects {
            budget.operation()?;
            let meta = self.storage.head(path).await?.ok_or_else(|| {
                invariant_violation("bounded transition physical object is missing")
            })?;
            budget.charge_head(&meta)?;
            if meta.version.is_empty() || meta.version != *version || meta.size != *size {
                return Err(invariant_violation(
                    "bounded transition physical object version or size changed",
                ));
            }
        }
        Ok(())
    }

    async fn validate_physical_versions(&self, objects: &[(String, u64, &str)]) -> Result<()> {
        for (path, size, version) in objects {
            self.validate_physical_version(path, *size, version).await?;
        }
        Ok(())
    }

    async fn validate_physical_version(&self, path: &str, size: u64, version: &str) -> Result<()> {
        let meta = self
            .storage
            .head(path)
            .await?
            .ok_or_else(|| invariant_violation("selected physical object is missing"))?;
        if meta.version.is_empty() || meta.version != version || meta.size != size {
            return Err(invariant_violation(
                "selected physical object version or size changed",
            ));
        }
        Ok(())
    }

    /// Checks each endpoint the open commit bound, once, then closes the set.
    pub(super) async fn check_deferred_versions(&self) -> Result<()> {
        let bound = DEFERRED_VERSIONS
            .try_with(DeferredVersions::close)
            .unwrap_or_default();
        let checks = bound
            .iter()
            .map(|(path, (size, version))| self.validate_physical_version(path, *size, version))
            .collect::<Vec<_>>();
        futures::stream::iter(checks)
            .buffer_unordered(DEFERRED_CHECK_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::super::*;
    use super::*;
    use arco_core::{MemoryBackend, storage::WritePrecondition};

    pub(super) async fn fixture_with_rows(
        rows: Vec<ControlMvpSegmentRow>,
    ) -> (ControlMvpStateStore, Descriptor, directory::Leaf) {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let store = ControlMvpStateStore::new(
            storage.clone(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let (segment, index, reference) = encode_segment(
            "physical-test",
            ControlMvpSegmentLevel::L1,
            2,
            &store.scope,
            &rows,
            PRODUCTION_SEGMENT_LIMITS,
        )
        .unwrap();
        let decoded: ControlMvpSegmentIndex = decode_json(&index, "test index").unwrap();
        let segment_path = store.paths.state_object(&reference.segment_id);
        let index_path = store.paths.segment_index(&reference.segment_id);
        for (path, bytes) in [(&segment_path, segment), (&index_path, index)] {
            storage
                .put_raw(path, bytes, WritePrecondition::DoesNotExist)
                .await
                .unwrap();
        }
        let descriptor = Descriptor {
            encoding_version: 1,
            scope: store.scope.clone(),
            role: Role::Kv,
            segment: reference,
            segment_version: storage
                .head_raw(&segment_path)
                .await
                .unwrap()
                .unwrap()
                .version,
            index_version: storage
                .head_raw(&index_path)
                .await
                .unwrap()
                .unwrap()
                .version,
            block: decoded.blocks[0].clone(),
        };
        let leaf = persist(&store, &descriptor).await;
        (store, descriptor, leaf)
    }

    pub(super) async fn fixture() -> (ControlMvpStateStore, Descriptor, directory::Leaf) {
        fixture_with_rows(vec![ControlMvpSegmentRow {
            record_kind: SEGMENT_RECORD_KV,
            key: b"key".to_vec(),
            value: Some(vec![42; 1024]),
            generation: 1,
            tombstone: false,
            logical_sequence: 2,
            logical_ordinal: 0,
            origin_sequence: None,
            expires_at_ms: None,
        }])
        .await
    }

    pub(super) async fn persist(
        store: &ControlMvpStateStore,
        descriptor: &Descriptor,
    ) -> directory::Leaf {
        let bytes = encode_json(descriptor, "test descriptor").unwrap();
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        let path = format!(
            "{}/physical/descriptors/{}.json",
            store.paths.base_prefix(),
            hex::encode(digest)
        );
        store
            .retention
            .put_raw(&path, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        directory::Leaf {
            first: hex::decode(descriptor.block.min_key_hex.as_ref().unwrap()).unwrap(),
            last: hex::decode(descriptor.block.max_key_hex.as_ref().unwrap()).unwrap(),
            rows: descriptor.block.row_count,
            bytes: u32::try_from(descriptor.block.length).unwrap(),
            digest,
        }
    }

    #[tokio::test]
    async fn gc_prefetch_yields_a_processed_prefix_before_budget_exhaustion() {
        let (store, _, leaf) = fixture().await;
        let leaves = vec![leaf; GC_PROBE_WIDTH];
        let mut io = crate::workspace_io_budget::WorkspaceIoBudget::for_control_gc();
        io.charge_operations(2490).unwrap();
        let processed = store
            .gc_mark_edges_bounded(
                Role::Kv,
                &leaves,
                &mut retained::ReadBudget::for_gc(&mut io),
                &mut GcIndexCache::new(),
            )
            .await
            .unwrap();
        assert!(
            !processed.is_empty() && processed.len() < leaves.len(),
            "a prepaid batch must yield at a safe prefix rather than force all leaves: {}",
            processed.len()
        );
        assert!(io.test_accounting().1 <= 4096);
        let directory = directory::Directory::new(store.retention.clone(), &store.scope).unwrap();
        let root = directory.empty_root().await.unwrap();
        let mut walk = directory::GcWalk::new(&root);
        let mut fresh = crate::workspace_io_budget::WorkspaceIoBudget::for_control_gc();
        while !walk.is_complete() {
            walk.step(&directory, &mut retained::ReadBudget::for_gc(&mut fresh))
                .await
                .unwrap();
        }
        walk.defer_leaves(leaves.into_iter().skip(processed.len()))
            .unwrap();
        assert!(
            !walk.is_complete(),
            "pending authenticated leaves must prevent completion"
        );
        for _ in processed.len()..GC_PROBE_WIDTH {
            assert!(
                walk.step(&directory, &mut retained::ReadBudget::for_gc(&mut fresh))
                    .await
                    .unwrap()
                    .0
                    .is_some()
            );
        }
        assert!(walk.is_complete());
    }

    #[tokio::test]
    async fn physical_descriptor_rejects_forged_bindings() {
        let mut accepted = Vec::new();
        for mutation in 0..7 {
            let (store, mut descriptor, mut leaf) = fixture().await;
            assert_eq!(
                store
                    .resolve_physical_block(Role::Kv, &leaf)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            match mutation {
                0 => descriptor.role = Role::ActiveId,
                1 => descriptor.scope.domain = "other".into(),
                2 => descriptor.segment_version.push_str("different"),
                3 => descriptor.index_version.push_str("different"),
                4 => descriptor.encoding_version = 2,
                5 => {
                    leaf.rows += 1;
                }
                6 => {
                    leaf.first = b"before".to_vec();
                }
                _ => unreachable!(),
            }
            if mutation < 5 {
                leaf = persist(&store, &descriptor).await;
            }
            if store.resolve_physical_block(Role::Kv, &leaf).await.is_ok() {
                accepted.push(mutation);
            }
        }
        assert!(accepted.is_empty(), "accepted forged bindings {accepted:?}");
    }

    #[tokio::test]
    async fn physical_descriptor_rejects_changed_raw_bytes() {
        let (store, descriptor, leaf) = fixture().await;
        let path = format!(
            "{}/physical/descriptors/{}.json",
            store.paths.base_prefix(),
            hex::encode(leaf.digest)
        );
        let mut bytes = encode_json(&descriptor, "descriptor").unwrap().to_vec();
        bytes.push(b' ');
        store
            .retention
            .put_raw(&path, bytes.into(), WritePrecondition::None)
            .await
            .unwrap();
        assert!(store.resolve_physical_block(Role::Kv, &leaf).await.is_err());
    }

    #[tokio::test]
    async fn physical_descriptor_rejects_missing_index() {
        let (store, descriptor, leaf) = fixture().await;
        store
            .retention
            .delete(&store.paths.segment_index(&descriptor.segment.segment_id))
            .await
            .unwrap();
        assert!(store.resolve_physical_block(Role::Kv, &leaf).await.is_err());
    }

    #[tokio::test]
    async fn physical_resolver_rejects_warm_changed_or_deleted_objects() {
        for delete in [false, true] {
            for index in [false, true] {
                let (store, descriptor, leaf) = fixture().await;
                let store = store
                    .with_read_cache_config(ControlMvpReadCacheConfig::default())
                    .unwrap();
                assert!(store.resolve_physical_block(Role::Kv, &leaf).await.is_ok());
                assert!(store.read_cache().unwrap().statistics().loads >= 2);
                let path = if index {
                    store.paths.segment_index(&descriptor.segment.segment_id)
                } else {
                    store.paths.state_object(&descriptor.segment.segment_id)
                };
                if delete {
                    store.retention.delete(&path).await.unwrap();
                } else {
                    let bytes = store.retention.get_raw(&path).await.unwrap();
                    store
                        .retention
                        .put_raw(&path, bytes, WritePrecondition::None)
                        .await
                        .unwrap();
                }
                assert!(store.resolve_physical_block(Role::Kv, &leaf).await.is_err());
            }
        }
    }

    #[tokio::test]
    async fn physical_descriptor_rejects_incomplete_authenticated_index() {
        let (store, mut descriptor, _) = fixture().await;
        let path = store.paths.segment_index(&descriptor.segment.segment_id);
        let bytes = store.retention.get_raw(&path).await.unwrap();
        let mut index: ControlMvpSegmentIndex = decode_json(&bytes, "test index").unwrap();
        index.blocks.clear();
        let bytes = encode_json(&index, "test index").unwrap();
        descriptor.segment.index_size_bytes = u64::try_from(bytes.len()).unwrap();
        descriptor.segment.index_checksum_sha256 = sha256_hex(&bytes);
        store
            .retention
            .put_raw(&path, bytes, WritePrecondition::None)
            .await
            .unwrap();
        descriptor.index_version = store
            .retention
            .head_raw(&path)
            .await
            .unwrap()
            .unwrap()
            .version;
        let leaf = persist(&store, &descriptor).await;
        assert!(store.resolve_physical_block(Role::Kv, &leaf).await.is_err());
    }

    #[tokio::test]
    async fn physical_resolver_handles_oversized_singleton_in_each_cache_mode() {
        for cache in [
            None,
            Some(ControlMvpReadCacheConfig::default()),
            Some(ControlMvpReadCacheConfig {
                metadata_bytes: 1024 * 1024,
                decoded_bytes: 1,
            }),
        ] {
            let row = ControlMvpSegmentRow {
                record_kind: SEGMENT_RECORD_KV,
                key: b"singleton".to_vec(),
                value: Some(vec![7; 300 * 1024]),
                generation: 1,
                tombstone: false,
                logical_sequence: 2,
                logical_ordinal: 0,
                origin_sequence: None,
                expires_at_ms: None,
            };
            let (store, _, leaf) = fixture_with_rows(vec![row.clone()]).await;
            assert!(leaf.bytes as usize > MAX_BLOCK_BYTES);
            let pressure = cache.is_some_and(|config| config.decoded_bytes == 1);
            let store = match cache {
                Some(config) => store.with_read_cache_config(config).unwrap(),
                None => store,
            };
            assert_eq!(
                store.resolve_physical_block(Role::Kv, &leaf).await.unwrap(),
                vec![row]
            );
            if pressure {
                assert!(store.read_cache().unwrap().statistics().fallbacks > 0);
            }
        }
    }

    #[test]
    fn deferred_versions_reject_two_versions_of_one_object() {
        let deferred = DeferredVersions::open();
        let path = "segments/l1/a.arrow".to_string();
        assert!(deferred.bind(&[(path.clone(), 8, "v1")]).unwrap());
        assert!(deferred.bind(&[(path.clone(), 8, "v1")]).unwrap());
        assert!(deferred.bind(&[(path.clone(), 8, "v2")]).is_err());
        assert!(deferred.bind(&[(path.clone(), 9, "v1")]).is_err());
        assert_eq!(deferred.close().len(), 1);
        // A closed set binds nothing, so later resolves check their own versions.
        assert!(!deferred.bind(&[(path, 8, "v2")]).unwrap());
    }

    #[tokio::test]
    async fn deferred_resolves_are_checked_once_before_publication_is_allowed() {
        let (store, descriptor, leaf) = fixture().await;
        assert!(ensure_versions_checked().is_ok());
        defer_version_checks(async {
            assert!(ensure_versions_checked().is_err());
            store.resolve_physical_block(Role::Kv, &leaf).await.unwrap();
            store.resolve_physical_block(Role::Kv, &leaf).await.unwrap();
            let bound = DEFERRED_VERSIONS.with(|deferred| {
                deferred
                    .bound
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("open deferred set")
            });
            assert_eq!(
                bound,
                BTreeMap::from([
                    (
                        store.paths.segment_index(&descriptor.segment.segment_id),
                        (
                            descriptor.segment.index_size_bytes,
                            descriptor.index_version.clone()
                        ),
                    ),
                    (
                        store.paths.state_object(&descriptor.segment.segment_id),
                        (
                            descriptor.segment.segment_size_bytes,
                            descriptor.segment_version.clone()
                        ),
                    ),
                ])
            );
            assert!(ensure_versions_checked().is_err());
            store.check_deferred_versions().await.unwrap();
            assert!(ensure_versions_checked().is_ok());
        })
        .await;
    }
}
