//! Retained push cuts keep original receipt identities. Replay runs against a
//! private pointer and compares the cold projection before installing any head.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arco_core::storage::MemoryBackend;
use arco_core::{FlowPaths, ScopedStorage, WritePrecondition, WriteResult};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    CompactionResult, CompactionVisibility, DeltaTombstoneMode, DurabilityMode, FoldState,
    MicroCompactor, OrchestrationManifest, PublicationMode, PublicationOrigin, PublicationReplay,
    Redacted, RetentionLimits, StorageAccess, TableArtifact, TablePaths,
    catalog_run_index_org_file, hash_suffixed_artifact_path, sha256_prefixed,
};
use crate::error::{Error, PROTECTED_STATE_DAMAGED, Result};
use crate::orchestration::compactor::bootstrap;
use crate::orchestration::compactor::pointer::{self, DecodedPointer, LogicalPointer, ReadPointer};
use crate::orchestration::compactor::protection::{
    damaged_state, encode_pointer, missing_capability, requires_recreation,
};
use crate::orchestration::compactor::{LEASE_EXPIRY_V1, manifest_supports};
use crate::orchestration::events::OrchestrationEvent;
use crate::orchestration::fold_capabilities::{
    PARTITION_MATERIALIZATION_ORDER_V1, WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1,
};
use crate::orchestration::ledger::LedgerWriter;
use crate::orchestration::state::{OrchestrationPublicationWitness, SelectedAncestry};
use crate::paths::{
    orchestration_base_snapshot_dir, orchestration_l0_dir, orchestration_manifest_pointer_path,
    orchestration_manifest_snapshot_path,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedCut {
    format_version: u32,
    profile: String,
    tenant_id: String,
    workspace_id: String,
    pointer: String,
    objects: BTreeMap<String, String>,
    projection_sha256: String,
}

fn invalid(error: impl std::fmt::Display) -> Error {
    Error::from(arco_core::Error::InvalidInput(format!(
        "invalid selected cut: {error}"
    )))
}

/// Blames the cut, and not the destination, for a protected form that is wrong in
/// the cut.
fn in_cut(error: Error) -> Error {
    match error {
        Error::ProtectedWorkspaceDamaged { message } => invalid(
            message
                .strip_prefix(PROTECTED_STATE_DAMAGED)
                .map_or(message.as_str(), |why| why.trim_start_matches(": ")),
        ),
        error => error,
    }
}

/// Refuses to change the selection of a protected destination that is not already
/// that of the cut, unless the cut continues exactly its history.
///
/// A record that was saved under the history ID of the destination can contradict a
/// continuation under another ID. Then the saved result would be lost silently.
fn require_same_history(
    destination: &DecodedPointer,
    cut: &DecodedPointer,
    extends: bool,
) -> Result<()> {
    let (Some(ids), Some(cut_ids)) = (destination.protected, cut.protected) else {
        return Ok(());
    };
    if !extends {
        return Err(invalid(
            "the destination selects the same publication with another pointer",
        ));
    }
    if ids != cut_ids {
        return Err(invalid(
            "the cut continues another history than the destination has; it can be restored \
             only into a fresh, empty destination",
        ));
    }
    Ok(())
}

/// Refuses a history whose projection holds a time that only the original fold knew.
///
/// The recorded processing time is a later clock read and the event's own
/// timestamp an earlier one. The value survives only in the projection that
/// replay has to verify, so copying it from there would verify nothing.
pub(super) fn clock_timer(timer_id: &str) -> Error {
    invalid(format!(
        "unsupported history: the fire time of timer {timer_id:?} came from the clock of the \
         original fold, and no recorded input has it"
    ))
}

impl MicroCompactor {
    /// Supplies an earlier tenant key for batches recorded before key rotation.
    #[must_use]
    pub fn with_historical_replay_key(mut self, key: Vec<u8>) -> Self {
        self.historical_replay_keys
            .insert(sha256_prefixed(&key), key.into());
        self
    }

    /// Pins the selected push pointer and exports its entire witnessed ancestry.
    /// Retain the bytes and their SHA-256 in an independent failure domain.
    ///
    /// # Errors
    ///
    /// Fails if selection, genesis, a replay policy or any referenced data is missing.
    pub async fn export_selected_cut(&self) -> Result<Vec<u8>> {
        let pointer = pointer::read_as(&self.storage, self.workspace, ReadPointer::Logical)
            .await?
            .decoded;
        let (chain, objects) = self.cut_inventory(&pointer).await?;
        let head = chain.last().ok_or_else(|| invalid("empty history"))?;
        let projection_sha256 = self.cold_digest(head).await?;
        serde_json::to_vec(&RetainedCut {
            format_version: 1,
            profile: "push".into(),
            tenant_id: self.storage.tenant_id().into(),
            workspace_id: self.storage.workspace_id().into(),
            pointer: STANDARD.encode(pointer.logical_bytes),
            objects: objects
                .into_iter()
                .map(|(path, bytes)| (path, STANDARD.encode(bytes)))
                .collect(),
            projection_sha256,
        })
        .map_err(invalid)
    }

    /// Returns the publications that `pointer` selects, oldest first, and every
    /// object that they refer to.
    ///
    /// Every manifest has the origin of a protected `pointer` and both capabilities,
    /// back to the first publication. Below an ordinary one, no manifest has an
    /// origin. So a mixed history is refused, and the pointer names the origin of
    /// the whole history.
    async fn cut_inventory(
        &self,
        pointer: &DecodedPointer,
    ) -> Result<(Vec<OrchestrationManifest>, BTreeMap<String, Bytes>)> {
        let mut ancestry = SelectedAncestry::new(&self.storage, pointer)?;
        let mut objects = BTreeMap::new();
        let mut chain = Vec::new();
        while let Some((path, bytes, manifest)) = ancestry.next().await? {
            manifest.validate_delete_channel().map_err(invalid)?;
            if manifest.uses_worker_pull() {
                return Err(invalid("worker pull owns this workspace"));
            }
            if pointer.protected.is_some()
                && let Some(capability) = missing_capability(&manifest)
            {
                return Err(damaged_state(format!(
                    "a manifest of its history does not record '{capability}'"
                )));
            }
            let inputs = manifest
                .replay
                .as_ref()
                .ok_or_else(|| invalid("missing replay inputs"))?;
            match inputs.origin {
                Some(PublicationOrigin::Live) => {}
                Some(PublicationOrigin::LedgerSalvage) => {
                    return Err(invalid(
                        "selected history contains a legacy salvage publication",
                    ));
                }
                None => return Err(invalid("publication origin is unknown")),
            }
            if inputs.tenant_id != self.storage.tenant_id()
                || inputs.workspace_id != self.storage.workspace_id()
            {
                return Err(invalid("publication scope mismatch"));
            }
            if inputs.fold_version != 1
                || inputs.format_version != 1
                || inputs.from_genesis != manifest.previous_manifest_path.is_none()
            {
                return Err(invalid("unsupported replay policy or unverified genesis"));
            }
            let witness = manifest
                .publication_witness
                .as_ref()
                .ok_or_else(|| invalid("missing publication witness"))?;
            let mut events = Vec::with_capacity(witness.events.len());
            let mut event_ids = BTreeSet::new();
            for item in &witness.events {
                if !item
                    .path
                    .starts_with(&format!("{}/", FlowPaths::ORCHESTRATION_LEDGER_PREFIX))
                {
                    return Err(invalid("non-canonical ledger path"));
                }
                let bytes = read_object(&self.storage, &mut objects, &item.path).await?;
                let event: OrchestrationEvent = serde_json::from_slice(bytes)
                    .map_err(|e| invalid(format!("corrupt event at {}: {e}", item.path)))?;
                self.validate_event_scope(&item.path, &event)?;
                if item.path != LedgerWriter::event_path(&event)
                    || !event_ids.insert(event.event_id.clone())
                {
                    return Err(invalid("non-canonical or ambiguous event identity"));
                }
                events.push(event);
            }
            if &OrchestrationPublicationWitness::for_events(&events).map_err(invalid)? != witness {
                return Err(invalid("event witness mismatch"));
            }
            for (artifact, hash) in bound_artifacts(&manifest)? {
                let bytes = read_object(&self.storage, &mut objects, artifact.path()).await?;
                if artifact.byte_size() != Some(bytes.len() as u64)
                    || sha256_prefixed(bytes) != hash
                {
                    return Err(invalid("projection artifact digest or length mismatch"));
                }
            }
            objects.insert(path, bytes);
            chain.push(manifest);
        }
        chain.reverse();
        Ok((chain, objects))
    }

    fn offline_stage(&self) -> Result<Self> {
        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            self.storage.tenant_id(),
            self.storage.workspace_id(),
        )?;
        Ok(Self {
            storage,
            ..self.clone()
        })
    }

    /// Builds the compactor that folds one recorded publication again.
    ///
    /// Every setting comes from that publication. The literal names each field
    /// instead of copying the live compactor, so a new live setting does not
    /// compile until its recorded value is chosen here.
    fn for_recorded_publication(
        &self,
        stage: &ScopedStorage,
        tenant_secret: &Redacted<Vec<u8>>,
        selected: &OrchestrationManifest,
        inputs: &PublicationReplay,
    ) -> Self {
        Self {
            storage: stage.clone(),
            tenant_secret: tenant_secret.clone(),
            historical_replay_keys: BTreeMap::new(),
            durability_mode: if inputs.visible_durability {
                DurabilityMode::Visible
            } else {
                DurabilityMode::Persisted
            },
            retention_limits: RetentionLimits {
                terminal_run_days: inputs.terminal_run_days,
            },
            tombstone_mode: if inputs.emit_tombstones {
                DeltaTombstoneMode::Emit
            } else {
                DeltaTombstoneMode::Understand
            },
            lease_expiry_fold_supported: manifest_supports(selected, LEASE_EXPIRY_V1),
            partition_materialization_order_ready: manifest_supports(
                selected,
                PARTITION_MATERIALIZATION_ORDER_V1,
            ),
            wake_acknowledgement_ready: manifest_supports(
                selected,
                WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1,
            ),
            // The mode is never recorded. The cut already has the kind that it serves.
            workspace: self.workspace,
            access: StorageAccess::PrivateStage,
        }
    }

    /// Verifies a trusted, externally pinned backup offline and installs the
    /// selected immutable history using a single fenced destination pointer CAS.
    /// Supply the destination pointer version, or `None` for an empty destination.
    ///
    /// A protected cut stays protected with the same origin, and an ordinary cut
    /// never becomes protected. Each kind needs a component that serves it.
    ///
    /// # Errors
    ///
    /// Fails before installation on unsupported inputs, corruption, an unrelated
    /// destination, occupied immutable names with different bytes, or a lost fence.
    #[allow(clippy::too_many_lines)]
    pub async fn restore_selected_cut(
        &self,
        bytes: &[u8],
        expected_pointer_version: Option<&str>,
        fence: u64,
        lock_path: &str,
    ) -> Result<CompactionResult> {
        self.validate_fencing_lock(Some(fence), Some(lock_path))
            .await?;
        let cut: RetainedCut = serde_json::from_slice(bytes).map_err(invalid)?;
        if cut.profile != "push" {
            return Err(invalid("unsupported recovery profile"));
        }
        if cut.format_version != 1
            || cut.tenant_id != self.storage.tenant_id()
            || cut.workspace_id != self.storage.workspace_id()
        {
            return Err(invalid("unsupported format or wrong scope"));
        }
        let pointer_path = orchestration_manifest_pointer_path();
        let pointer = Bytes::from(STANDARD.decode(&cut.pointer).map_err(invalid)?);
        let input = pointer::decode_as(self.workspace, pointer).map_err(in_cut)?;
        input.require_unclaimed()?;
        if self.workspace.is_protected() && input.protected.is_none() {
            return Err(requires_recreation(
                "the retained cut has an ordinary history, which cannot become protected",
            ));
        }
        input.selected()?;
        let originals = self.offline_stage()?;
        let inventory_len = cut.objects.len();
        for (path, encoded) in cut.objects {
            let data = Bytes::from(STANDARD.decode(encoded).map_err(invalid)?);
            put_immutable(&originals.storage, &path, data).await?;
        }
        let (chain, mut objects) = originals.cut_inventory(&input).await.map_err(in_cut)?;
        if objects.len() != inventory_len {
            return Err(invalid("unselected objects in inventory"));
        }
        let head = chain.last().ok_or_else(|| invalid("empty history"))?;
        if fence < head.epoch {
            return Err(Error::from(arco_core::Error::PreconditionFailed {
                message: format!(
                    "destination fence {fence} is behind selected epoch {}; restore the compaction lock sequence before installing the cut",
                    head.epoch
                ),
            }));
        }
        if originals.cold_digest(head).await? != cut.projection_sha256 {
            return Err(invalid("sealed projection digest mismatch"));
        }
        let destination =
            pointer::read_if_present_as(&self.storage, self.workspace, ReadPointer::LegacyWrite)
                .await?;
        let target = match input.protected {
            Some(ids) => {
                let found = destination.as_ref().map(|head| &head.decoded);
                let origin_id = ids.origin_id;
                Some(bootstrap::judge_protected_restore(&self.storage, origin_id, found).await?)
            }
            None => None,
        };
        let pointer = match &target {
            Some(target) => encode_pointer(target.ids, input.selected()?)?.into(),
            None => input.logical_bytes.clone(),
        };
        let physical_version = destination
            .as_ref()
            .and_then(|head| head.physical_version.as_deref());
        let selected = destination
            .as_ref()
            .and_then(|head| match &head.decoded.logical {
                LogicalPointer::Pending => None,
                LogicalPointer::Selected(_) => Some((&head.decoded, &head.decoded.logical_bytes)),
            });
        let observed = selected.and(physical_version);
        let stage = self.offline_stage()?.storage;

        let mut start = 0;
        let mut installed = false;
        if let Some((cursor, current)) = selected {
            let (prefix_chain, prefix) = self.cut_inventory(cursor).await?;
            let selected = prefix_chain
                .last()
                .ok_or_else(|| invalid("missing destination cursor"))?;
            start = prefix_chain.len();
            if chain
                .get(start - 1)
                .is_none_or(|revision| revision.manifest_id != selected.manifest_id)
            {
                return Err(invalid(
                    "destination cursor is outside the selected ancestry",
                ));
            }
            for (path, data) in &prefix {
                if objects.get(path) != Some(data) {
                    return Err(invalid("destination prefix diverges from retained cut"));
                }
            }
            installed = start == chain.len() && cursor.same_selection(&input);
            if !installed {
                require_same_history(cursor, &input, start < chain.len())?;
            }
            if start < chain.len() {
                for (_, _, artifact) in projection_artifacts(selected)? {
                    let data = objects
                        .get(artifact.path())
                        .ok_or_else(|| invalid("missing prefix artifact"))?;
                    put_immutable(&stage, artifact.path(), data.clone()).await?;
                }
                let path = orchestration_manifest_snapshot_path(&selected.manifest_id);
                let manifest_bytes = prefix
                    .get(&path)
                    .ok_or_else(|| invalid("missing prefix manifest"))?;
                put_immutable(&stage, &path, manifest_bytes.clone()).await?;
                put_immutable(&stage, pointer_path, current.clone()).await?;
            }
            // Preserve selected prefix objects in place, including the historical receipts.
            objects.retain(|path, _| !prefix.contains_key(path));
        } else if self
            .storage
            .head_raw(FlowPaths::orchestration_manifest_path())
            .await?
            .is_some()
        {
            return Err(invalid("destination has legacy manifest authority"));
        }
        if !installed && observed != expected_pointer_version {
            return Err(Error::from(arco_core::Error::PreconditionFailed {
                message: "destination head changed".into(),
            }));
        }
        if let Some(target) = &target {
            target.stage(&stage, start == 0).await?;
        } else if start == 0 {
            Self::provision_workspace(&stage).await?;
        }
        let current_key = sha256_prefixed(self.tenant_secret.expose());
        let mut events_processed = 0u32;
        for selected in chain.iter().skip(start) {
            let inputs = selected
                .replay
                .as_ref()
                .ok_or_else(|| invalid("missing replay inputs"))?;
            let key = if inputs.tenant_key_version == current_key {
                &self.tenant_secret
            } else {
                self.historical_replay_keys
                    .get(&inputs.tenant_key_version)
                    .ok_or_else(|| invalid("unavailable tenant key version"))?
            };
            let replay = self.for_recorded_publication(&stage, key, selected, inputs);
            let witness = selected
                .publication_witness
                .as_ref()
                .ok_or_else(|| invalid("missing publication witness"))?;
            let mut paths = Vec::new();
            for event in &witness.events {
                let data = originals.storage.get_raw(&event.path).await?;
                put_immutable(&stage, &event.path, data).await?;
                paths.push(event.path.clone());
            }
            let result = Box::pin(replay.compact_events_internal(
                paths,
                None,
                None,
                None,
                None,
                PublicationMode::Replay(selected),
            ))
            .await?;
            events_processed = events_processed.saturating_add(result.events_processed);
            let staged = replay.load_current_manifest_only().await?;
            let expected_digest = originals.cold_digest(selected).await?;
            if staged.publication_witness != selected.publication_witness
                || replay.cold_digest(&staged).await? != expected_digest
            {
                return Err(invalid(format!(
                    "replay diverged at manifest {}",
                    selected.manifest_id
                )));
            }
        }
        self.validate_fencing_lock(Some(fence), Some(lock_path))
            .await?;
        if installed {
            // A reply may have been lost after the CAS. Recheck the observed head
            // after verification before acknowledging the existing publication.
            let current = pointer::read_if_present_as(
                &self.storage,
                self.workspace,
                ReadPointer::LegacyWrite,
            )
            .await?;
            if !current.is_some_and(|head| {
                head.physical_version.as_deref() == observed && head.decoded.same_selection(&input)
            }) {
                return Err(Error::from(arco_core::Error::PreconditionFailed {
                    message: "destination head changed".into(),
                }));
            }
            return Ok(restored(head, observed.unwrap_or_default().into(), 0));
        }
        if let Some(target) = &target {
            target.reserve(&self.storage).await?;
        } else if destination.is_none() {
            // A verified, fenced cut can restore a lost head even if its permanent reservation survived,
            // unless that reservation makes the scope protected.
            bootstrap::reserve_for_restore(&self.storage).await?;
        }
        for (path, data) in objects {
            put_immutable(&self.storage, &path, data).await?;
        }
        self.validate_fencing_lock(Some(fence), Some(lock_path))
            .await?;
        let condition = physical_version.map_or(WritePrecondition::DoesNotExist, |v| {
            WritePrecondition::MatchesVersion(v.into())
        });
        match self
            .storage
            .put_raw(pointer_path, pointer, condition)
            .await?
        {
            WriteResult::Success { version } => Ok(restored(head, version, events_processed)),
            WriteResult::PreconditionFailed { .. } => {
                Err(Error::from(arco_core::Error::PreconditionFailed {
                    message: "destination head changed".into(),
                }))
            }
        }
    }

    async fn cold_digest(&self, manifest: &OrchestrationManifest) -> Result<String> {
        let state = self.load_current_state(manifest).await?;
        projection_digest(&state, manifest)
    }
}

async fn put_immutable(storage: &ScopedStorage, path: &str, data: Bytes) -> Result<()> {
    if let WriteResult::PreconditionFailed { .. } = storage
        .put_raw(path, data.clone(), WritePrecondition::DoesNotExist)
        .await?
        && storage.get_raw(path).await? != data
    {
        return Err(invalid(format!("occupied immutable path: {path}")));
    }
    Ok(())
}

async fn read_object<'a>(
    storage: &ScopedStorage,
    objects: &'a mut BTreeMap<String, Bytes>,
    path: &str,
) -> Result<&'a Bytes> {
    Ok(match objects.entry(path.into()) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(storage.get_raw(path).await?)
        }
    })
}

fn restored(
    manifest: &OrchestrationManifest,
    pointer_version: String,
    events_processed: u32,
) -> CompactionResult {
    CompactionResult {
        events_processed,
        delta_id: None,
        manifest_id: manifest.manifest_id.clone(),
        manifest_revision: manifest.revision_ulid.clone(),
        pointer_version,
        visibility_status: CompactionVisibility::Visible,
        repair_pending: false,
        published: false,
    }
}

/// Returns every artifact of a manifest with its hash, and requires that its path is
/// the one which the ID of its directory and the hash give.
///
/// Readers follow the path. Whoever keeps or reports directories goes by the ID.
pub(in crate::orchestration::compactor) fn bound_artifacts(
    manifest: &OrchestrationManifest,
) -> Result<Vec<(&TableArtifact, &str)>> {
    projection_artifacts(manifest)?
        .into_iter()
        .map(|(directory, file, artifact)| {
            let hash = artifact
                .checksum_sha256()
                .ok_or_else(|| invalid("missing artifact checksum"))?;
            if !hash
                .strip_prefix("sha256:")
                .is_some_and(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err(invalid("invalid artifact SHA-256"));
            }
            if hash_suffixed_artifact_path(&directory, &file, hash) != artifact.path() {
                return Err(invalid("non-canonical projection artifact path"));
            }
            Ok((artifact, hash))
        })
        .collect()
}

fn projection_artifacts(
    manifest: &OrchestrationManifest,
) -> Result<Vec<(String, String, &TableArtifact)>> {
    fn tables<'a>(
        out: &mut Vec<(String, String, &'a TableArtifact)>,
        dir: &str,
        tables: &'a TablePaths,
    ) {
        out.extend(tables.artifacts().into_iter().map(|(name, artifact)| {
            let file = name
                .strip_prefix("catalog_run_index:")
                .map_or_else(|| format!("{name}.parquet"), catalog_run_index_org_file);
            (dir.into(), file, artifact)
        }));
    }
    let mut out = Vec::new();
    if let Some(id) = &manifest.base_snapshot.snapshot_id {
        ulid::Ulid::from_string(id).map_err(invalid)?;
        tables(
            &mut out,
            &orchestration_base_snapshot_dir(id),
            &manifest.base_snapshot.tables,
        );
    } else if !manifest.base_snapshot.tables.all().is_empty() {
        return Err(invalid("base artifacts without a snapshot"));
    }
    for delta in &manifest.l0_deltas {
        ulid::Ulid::from_string(&delta.delta_id).map_err(invalid)?;
        let dir = orchestration_l0_dir(&delta.delta_id);
        tables(&mut out, &dir, &delta.tables);
        if let Some(deletions) = &delta.deletions {
            out.push((dir, "deletions.json".into(), deletions));
        }
    }
    Ok(out)
}

pub(super) fn projection_digest(state: &FoldState, m: &OrchestrationManifest) -> Result<String> {
    use arco_core::canonical_json::to_canonical_bytes;
    let mut digest = Sha256::new();
    macro_rules! rows {
        ($($table:ident),+) => { $(
            digest.update(stringify!($table));
            let mut rows = state.$table.values().map(to_canonical_bytes).collect::<std::result::Result<Vec<_>,_>>().map_err(invalid)?;
            rows.sort_unstable();
            digest.update((rows.len() as u64).to_be_bytes());
            for row in rows {
                digest.update((row.len() as u64).to_be_bytes());
                digest.update(row);
            }
        )+ };
    }
    rows!(
        runs,
        tasks,
        catalog_run_index,
        dep_satisfaction,
        timers,
        dispatch_outbox,
        sensor_state,
        sensor_evals,
        backfills,
        backfill_chunks,
        run_key_index,
        run_key_conflicts,
        partition_status,
        idempotency_keys,
        schedule_definitions,
        schedule_state,
        schedule_ticks
    );
    let merge_rules = m
        .l0_deltas
        .iter()
        .map(|d| (d.task_acceptance_ordered, d.deletions.is_some()))
        .collect::<Vec<_>>();
    digest.update(
        to_canonical_bytes(&(
            &m.watermarks,
            m.schema_version,
            &m.fold_capabilities,
            m.fold_capability_base_schema_version,
            m.base_snapshot.snapshot_id.is_some(),
            m.base_snapshot.delete_channel_version,
            m.l0_count,
            merge_rules,
        ))
        .map_err(invalid)?,
    );
    Ok(format!("sha256:{}", hex::encode(digest.finalize())))
}
