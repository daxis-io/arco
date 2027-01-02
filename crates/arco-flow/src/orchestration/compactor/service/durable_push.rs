//! One CAS-protected journal per dedicated push workspace. See the public
//! entry points for the retention and recovery contract.

use std::{any::TypeId, collections::BTreeSet};

use arco_core::{
    DistributedLock, MemoryBackend, ScopedStorage, StorageBackend, WritePrecondition, WriteResult,
    lock::{DEFAULT_LOCK_TTL, LockGuard},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use super::push_recovery::{MAX_PREDECESSOR_EVENTS, release_failed_push};
use super::{
    ClaimedPointer, CompactionResult, CompactionVisibility, Error, LogicalPointer, MicroCompactor,
    OrchestrationEvent, OrchestrationManifest, PushCapture, PushCaptureTarget, ReadPointer, Result,
    pointer, sha256_prefixed,
};
use crate::orchestration::compactor::pointer::{DecodedPointer, claim};
use crate::paths::{orchestration_compaction_lock_path, orchestration_manifest_snapshot_path};

pub(super) const JOURNAL_PATH: &str = "state/orchestration/push-attempt.json";
/// Names the operation in the refusal of protected mode.
pub(super) const DURABLE_PUSH: &str = "durable push";
const JOURNAL_LIMIT: usize = 256 * 1024;
const MAX_SEAL_CLAIMS: usize = 64;
pub(super) const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;
pub(super) const MAX_EVENT_BYTES: usize = 64 * 1024;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    format: u32,
    tenant: String,
    workspace: String,
    operation: String,
    owner: (u64, String),
    seal_claims: Vec<(u64, String)>,
    original: Option<PreparedPut>,
    replacement: Option<PreparedPut>,
    receipt_version: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    abandoned: bool,
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct SnapshotEvidence {
    bytes: usize,
    checksum: String,
}

impl SnapshotEvidence {
    fn new(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(refused("push snapshot exceeds the evidence limit"));
        }
        Ok(Self {
            bytes: bytes.len(),
            checksum: sha256_prefixed(bytes),
        })
    }

    async fn read(&self, storage: &ScopedStorage, path: &str) -> Result<Bytes> {
        if self.bytes > MAX_SNAPSHOT_BYTES {
            return Err(refused("recorded push snapshot exceeds the evidence limit"));
        }
        let (bytes, meta) = storage.get_bounded_with_meta(path, self.bytes).await?;
        if meta.size != bytes.len() as u64 || *self != Self::new(&bytes)? {
            return Err(refused("push snapshot differs from recorded evidence"));
        }
        Ok(bytes)
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreparedPut {
    acquisition: (u64, String),
    matches_version: String,
    predecessor: String,
    predecessor_snapshot: Option<SnapshotEvidence>,
    candidate: String,
    candidate_snapshot: SnapshotEvidence,
    delta_id: Option<String>,
}

pub(super) struct StoredJournal {
    record: Journal,
    version: String,
}

#[derive(Clone, Copy)]
pub(super) enum DurableAdmission<'a> {
    Original(&'a StoredJournal),
    Replacement(&'a StoredJournal),
}

#[derive(Clone, Copy)]
enum JournalWrite {
    Reserve,
    Confirm,
    Abandon,
}

impl MicroCompactor {
    /// Starts a new crash-recoverable push operation in an explicitly dedicated test workspace.
    ///
    /// Keep the operation ID outside the compactor and call
    /// [`Self::recover_durable_claimed_push`] with it after interruption or an uncertain reply.
    /// Start new work with an increasing ULID after obtaining the prior operation's receipt
    /// or confirming its abandonment with [`Self::abandon_durable_claimed_push`].
    /// Keep the workspace exclusive to this API, including in-flight effects and handles
    /// that wrap the same backend. Retain the journal, ledger, snapshots and projection
    /// artifacts for the life of the workspace. Replay follows selected ancestry. The fixed
    /// journal retains the latest operation through acknowledgment.
    ///
    /// # Errors
    ///
    /// [`Error::DurablePushNotStarted`] confirms that this request did not reserve an attempt.
    /// It does not resolve an earlier request with a lost reply. An unresolved incumbent,
    /// unavailable evidence, or an uncertain reservation or publication yields
    /// [`Error::DurablePushIndeterminate`]. The API admits only workspace-scoped memory storage.
    pub async fn start_durable_claimed_push(
        &self,
        operation: Ulid,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
    ) -> Result<CompactionResult> {
        self.validate_durable_push_mode()?;
        let lease = self
            .acquire_durable_push_lease()
            .await
            .map_err(indeterminate)?;
        let result = self
            .start_durable_with_lease(operation, event_paths, capabilities, &lease)
            .await;
        finish(lease, result).await
    }

    /// Resolves the latest operation under a fresh lease, using only stored evidence.
    ///
    /// Returns the exact pointer CAS version and logical receipt while the candidate is still
    /// selected. One replacement is permitted after a claim seals the original CAS. A staged
    /// snapshot without recorded original admission can be handled by
    /// [`Self::abandon_durable_claimed_push`]. An occupied replacement snapshot key or a spent
    /// replacement without exact selection may require the workspace to stop.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DurablePushIndeterminate`] when the requested operation, lease,
    /// selection, or replacement admission cannot be verified.
    pub async fn recover_durable_claimed_push(&self, operation: Ulid) -> Result<CompactionResult> {
        self.validate_durable_push_mode()?;
        let lease = self
            .acquire_durable_push_lease()
            .await
            .map_err(indeterminate)?;
        let result = self.recover_durable_with_lease(operation, &lease).await;
        finish(lease, result).await
    }

    /// Abandons an exact, retained pre-admission reservation under a fresh workspace lease.
    ///
    /// Success confirms a terminal journal record for this operation. Repeating the call while
    /// that record is retained also succeeds. The selected pointer and staged artifacts stay
    /// in place. A later start must use a strictly greater operation ULID.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DurablePushIndeterminate`] if abandonment cannot be confirmed, including
    /// for an absent or displaced reservation. If original admission wins, use
    /// [`Self::recover_durable_claimed_push`] with the same operation ID.
    pub async fn abandon_durable_claimed_push(&self, operation: Ulid) -> Result<()> {
        self.validate_durable_push_mode()?;
        let lease = self
            .acquire_durable_push_lease()
            .await
            .map_err(indeterminate)?;
        let result = self.abandon_durable_with_lease(operation, &lease).await;
        finish(lease, result).await
    }

    async fn abandon_durable_with_lease(
        &self,
        operation: Ulid,
        lease: &LockGuard<dyn StorageBackend>,
    ) -> Result<()> {
        let StoredJournal {
            mut record,
            version,
        } = read_operation(&self.storage, &operation.to_string()).await?;
        let identity = lease_identity(lease)?;
        if identity.0 <= record.owner.0 || identity.1 == record.owner.1 {
            return Err(refused(
                "abandonment lease did not advance the journal owner",
            ));
        }
        claim::validate_lock(&self.storage, lease).await?;
        if record.original.is_some() {
            return Err(refused("original PUT was admitted; recover the operation"));
        }
        if !record.abandoned {
            // Original admission and abandonment compete for this same journal version.
            record.owner = identity;
            record.abandoned = true;
            write_journal(
                &self.storage,
                record,
                WritePrecondition::MatchesVersion(version),
                JournalWrite::Abandon,
            )
            .await?;
            claim::validate_lock(&self.storage, lease).await?;
        }
        Ok(())
    }

    fn validate_durable_push_mode(&self) -> Result<()> {
        // The journal has no place for the IDs of a protected workspace.
        self.require_unprotected_mode(DURABLE_PUSH)?;
        self.validate_claimed_push_mode()?;
        if !durable_backend(&self.storage) {
            return Err(Error::configuration(
                "durable push requires workspace-scoped memory CAS",
            ));
        }
        Ok(())
    }

    async fn acquire_durable_push_lease(&self) -> Result<LockGuard<dyn StorageBackend>> {
        pointer::read(&self.storage, ReadPointer::DurableClaim).await?;
        let floor = read_journal(&self.storage)
            .await?
            .map_or(0, |j| j.record.owner.0);
        let lock = DistributedLock::new(
            self.storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id())
        .with_acquisition_identity();
        if let Some(floor) =
            claim::prepare_lock_floor_at_least(&self.storage, self.workspace, floor, async |_| {
                Ok(())
            })
            .await?
        {
            return lock
                .try_acquire_after(DEFAULT_LOCK_TTL, floor)
                .await?
                .ok_or_else(|| refused("lock changed after durable push floor recovery"));
        }
        Ok(lock.acquire(DEFAULT_LOCK_TTL, 10).await?)
    }

    async fn start_durable_with_lease(
        &self,
        operation: Ulid,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        lease: &LockGuard<dyn StorageBackend>,
    ) -> Result<CompactionResult> {
        let operation = operation.to_string();
        let prior = read_journal(&self.storage).await?;
        let identity = lease_identity(lease)?;
        let observed = pointer::read(&self.storage, ReadPointer::DurableClaim).await?;
        if let Some(prior) = &prior {
            if (!prior.record.abandoned && prior.record.receipt_version.is_none())
                || identity.0 <= prior.record.owner.0
            {
                return Err(refused(
                    "workspace journal requires recovery of its current operation",
                ));
            }
            if operation <= prior.record.operation {
                return Err(refused("new operation must advance the durable push ULID"));
            }
        } else if observed.decoded.claim().is_some() {
            return Err(refused("claimed workspace has no durable push journal"));
        }
        if event_paths.len() > MAX_PREDECESSOR_EVENTS {
            return Err(not_started(refused(
                "push batch exceeds the recovery budget",
            )));
        }
        if event_paths.is_empty() && matches!(observed.decoded.logical, LogicalPointer::Selected(_))
        {
            return Err(not_started(refused(
                "durable push on a selected workspace requires events",
            )));
        }
        super::validate_requested_compaction_capabilities(capabilities).map_err(not_started)?;
        let events = self
            .load_compaction_events_with_limit(&event_paths, None, Some(MAX_EVENT_BYTES))
            .await
            .map_err(not_started)?;
        self.check_durable_predecessor(&observed.decoded, &events)
            .await?;
        let manifest = self.validate_push_predecessor(&observed.decoded).await?;
        self.compaction_requirements(&manifest, &events, capabilities)
            .map_err(not_started)?;
        let record = Journal {
            format: 1,
            tenant: self.storage.tenant_id().into(),
            workspace: self.storage.workspace_id().into(),
            operation,
            owner: identity,
            seal_claims: Vec::new(),
            original: None,
            replacement: None,
            receipt_version: None,
            abandoned: false,
        };
        claim::validate_lock(&self.storage, lease)
            .await
            .map_err(not_started)?;
        let condition = prior.map_or(WritePrecondition::DoesNotExist, |j| {
            WritePrecondition::MatchesVersion(j.version)
        });
        let reserved =
            write_journal(&self.storage, record, condition, JournalWrite::Reserve).await?;
        let result = self
            .compact_claimed(
                event_paths,
                capabilities,
                lease,
                Some(PushCaptureTarget::Durable(DurableAdmission::Original(
                    &reserved,
                ))),
            )
            .await?;
        self.complete_durable_put(&reserved.record.operation, result, lease)
            .await
    }

    pub(super) async fn check_durable_predecessor(
        &self,
        predecessor: &DecodedPointer,
        events: &[(String, OrchestrationEvent)],
    ) -> Result<()> {
        match &predecessor.logical {
            LogicalPointer::Pending => {
                if self
                    .storage
                    .head_raw(arco_core::FlowPaths::orchestration_manifest_path())
                    .await?
                    .is_some()
                {
                    return Err(refused("durable push requires an independent bootstrap"));
                }
            }
            LogicalPointer::Selected(_) => {
                let ids = events
                    .iter()
                    .map(|(_, event)| event.event_id.clone())
                    .collect();
                self.prove_batch_fresh(predecessor, None, &ids, true)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn admit_durable_put(
        &self,
        admission: DurableAdmission<'_>,
        claim: &ClaimedPointer<'_>,
        capture: PushCapture<'_>,
        logical: &Bytes,
        snapshot: &Bytes,
    ) -> Result<()> {
        let (sequence, acquisition) = claim
            .decoded
            .claim()
            .ok_or_else(|| refused("durable push has no pointer acquisition identity"))?;
        let put = PreparedPut {
            acquisition: (sequence.get(), acquisition.into()),
            matches_version: claim.version.clone(),
            predecessor: as_json(&claim.decoded.logical_bytes)?,
            predecessor_snapshot: capture
                .predecessor_snapshot
                .map(|b| SnapshotEvidence::new(b))
                .transpose()?,
            candidate: as_json(logical)?,
            candidate_snapshot: SnapshotEvidence::new(snapshot)?,
            delta_id: capture.delta_id.map(str::to_owned),
        };
        let mut record = match admission {
            DurableAdmission::Original(journal) | DurableAdmission::Replacement(journal) => {
                journal.record.clone()
            }
        };
        if record.owner != put.acquisition || record.receipt_version.is_some() || record.abandoned {
            return Err(refused("durable admission does not own the journal"));
        }
        let reserved = match admission {
            DurableAdmission::Original(journal) if record.original.is_none() => {
                record.original = Some(put);
                journal
            }
            DurableAdmission::Replacement(journal)
                if record.original.is_some() && record.replacement.is_none() =>
            {
                record.replacement = Some(put);
                journal
            }
            _ => return Err(refused("durable admission budget is spent")),
        };
        write_journal(
            &self.storage,
            record,
            WritePrecondition::MatchesVersion(reserved.version.clone()),
            JournalWrite::Confirm,
        )
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_lines)] // Keep journal fencing and pointer CAS ordering together.
    async fn recover_durable_with_lease(
        &self,
        operation: Ulid,
        lease: &LockGuard<dyn StorageBackend>,
    ) -> Result<CompactionResult> {
        let operation = operation.to_string();
        let journal = read_operation(&self.storage, &operation).await?;
        let identity = lease_identity(lease)?;
        if identity.0 <= journal.record.owner.0 {
            return Err(refused("recovery lease did not advance the journal owner"));
        }
        claim::validate_lock(&self.storage, lease).await?;
        let original = journal
            .record
            .original
            .as_ref()
            .ok_or_else(|| refused("original PUT admission is missing"))?;
        let active = journal.record.replacement.as_ref().unwrap_or(original);
        let observed = pointer::read(&self.storage, ReadPointer::DurableClaim).await?;
        let version = observed
            .physical_version
            .as_deref()
            .ok_or_else(|| refused("selected physical version is missing"))?;
        if observed.decoded.logical_bytes == active.candidate.as_bytes()
            && observed.decoded.claim().is_some_and(|(seq, id)| {
                (seq.get(), id) == (active.acquisition.0, active.acquisition.1.as_str())
            })
            && version != active.matches_version
        {
            let manifest = self.read_durable_candidate(active).await?;
            self.verify_durable_witness(&manifest).await?;
            let result = receipt(active, manifest, version.to_owned())?;
            return self.record_receipt(journal, result, lease).await;
        }
        if journal.record.receipt_version.is_some() {
            return Err(refused("terminal receipt is no longer exactly selected"));
        }

        let spent = journal.record.replacement.is_some();
        let predecessor_snapshot = self
            .read_durable_predecessor(active, &observed.decoded)
            .await?;
        let candidate = self.read_durable_candidate(active).await?;
        let batch = self.verify_durable_witness(&candidate).await?;
        let predecessor = match &observed.decoded.logical {
            LogicalPointer::Pending => None,
            LogicalPointer::Selected(_) => Some(
                self.prove_batch_fresh(
                    &observed.decoded,
                    predecessor_snapshot.as_ref(),
                    &batch,
                    true,
                )
                .await?,
            ),
        };
        let (sequence, acquisition) = observed
            .decoded
            .claim()
            .ok_or_else(|| refused("original pointer claim is missing"))?;
        let observed_owner = (sequence.get(), acquisition);
        let put_owner = acquisition_ref(&active.acquisition);
        // A lost seal reply is recoverable only from an exact claim recorded
        // before the seal and the unchanged, independently verified predecessor.
        let sealed = sequence.get() > put_owner.0
            && journal
                .record
                .seal_claims
                .iter()
                .any(|seal| observed_owner == acquisition_ref(seal))
            && version != active.matches_version;
        if !(sealed || observed_owner == put_owner && version == active.matches_version) {
            return Err(refused(
                "pointer carries no admissible publication or sealing claim",
            ));
        }
        if spent && sealed {
            return Err(refused("sealed replacement has no selected outcome"));
        }
        let attempted_version = active.matches_version.clone();
        let delta_id = active.delta_id.clone();
        let mut record = journal.record;
        if record.seal_claims.len() == MAX_SEAL_CLAIMS {
            return Err(refused("durable push seal-claim history exhausted"));
        }
        // An older seal can still be in flight when a newer owner plans its
        // own CAS. Keep both identities until selection proves which one won.
        record.seal_claims.push(identity.clone());
        record.owner = identity;
        claim::validate_lock(&self.storage, lease).await?;
        let fenced = write_journal(
            &self.storage,
            record,
            WritePrecondition::MatchesVersion(journal.version),
            JournalWrite::Confirm,
        )
        .await?;
        let claim =
            ClaimedPointer::acquire_for_recovery(&self.storage, self.workspace, lease, observed)
                .await?;
        if claim.version == attempted_version {
            return Err(refused("fresh claim did not seal the attempted condition"));
        }
        if spent {
            return Err(refused("sealed replacement has no selected outcome"));
        }
        let (manifest, version) = self
            .replace_sealed_attempt(
                candidate,
                predecessor.as_ref(),
                &claim,
                Some(PushCapture {
                    target: PushCaptureTarget::Durable(DurableAdmission::Replacement(&fenced)),
                    predecessor_snapshot: predecessor_snapshot.as_ref(),
                    delta_id: delta_id.as_deref(),
                }),
            )
            .await?;
        let admitted = read_operation(&self.storage, &operation).await?;
        let replacement = admitted
            .record
            .replacement
            .as_ref()
            .ok_or_else(|| refused("replacement admission is missing"))?;
        let result = receipt(replacement, manifest, version)?;
        self.record_receipt(admitted, result, lease).await
    }

    async fn read_durable_candidate(&self, put: &PreparedPut) -> Result<OrchestrationManifest> {
        let decoded = pointer::decode(Bytes::copy_from_slice(put.candidate.as_bytes()))?;
        let selected = decoded.selected()?;
        let path = orchestration_manifest_snapshot_path(&selected.manifest_id);
        super::super::parse_manifest_id(&selected.manifest_id).map_err(Error::serialization)?;
        let predecessor = pointer::decode(Bytes::copy_from_slice(put.predecessor.as_bytes()))?;
        let parent_path = predecessor
            .selected()
            .ok()
            .map(|p| p.manifest_path.as_str());
        let parent_hash = parent_path.map(|_| sha256_prefixed(put.predecessor.as_bytes()));
        if selected.manifest_path != path
            || selected.parent_pointer_hash != parent_hash
            || selected.epoch != put.acquisition.0
            || decoded.claim().is_some()
            || predecessor.claim().is_some()
            || parent_path.is_some() != put.predecessor_snapshot.is_some()
        {
            return Err(refused(
                "candidate does not bind its claimed publication lineage",
            ));
        }
        let bytes = put.candidate_snapshot.read(&self.storage, &path).await?;
        let manifest =
            super::parse_manifest(&bytes, |error| Error::serialization(error.to_string()))?;
        if manifest.manifest_id != selected.manifest_id
            || manifest.epoch != selected.epoch
            || manifest.previous_manifest_path.as_deref() != parent_path
            || manifest.uses_worker_pull()
            || !manifest.replay.as_ref().is_some_and(|replay| {
                replay.origin == Some(super::PublicationOrigin::Live)
                    && replay.format_version == 1
                    && replay.fold_version == 1
                    && replay.from_genesis == parent_path.is_none()
                    && replay.tenant_id == self.storage.tenant_id()
                    && replay.workspace_id == self.storage.workspace_id()
            })
        {
            return Err(refused(
                "candidate snapshot identity or replay inputs are incompatible",
            ));
        }
        self.validate_compaction_manifest(&manifest)?;
        Ok(manifest)
    }

    async fn read_durable_predecessor(
        &self,
        put: &PreparedPut,
        observed: &DecodedPointer,
    ) -> Result<Option<Bytes>> {
        if observed.logical_bytes != put.predecessor.as_bytes() {
            return Err(refused(
                "selected logical predecessor differs from the original PUT",
            ));
        }
        let Some(snapshot) = &put.predecessor_snapshot else {
            self.check_durable_predecessor(observed, &[]).await?;
            return Ok(None);
        };
        let selected = observed.selected()?;
        if selected.manifest_path != orchestration_manifest_snapshot_path(&selected.manifest_id) {
            return Err(refused("recorded predecessor path is non-canonical"));
        }
        Ok(Some(
            snapshot
                .read(&self.storage, &selected.manifest_path)
                .await?,
        ))
    }

    async fn verify_durable_witness(
        &self,
        manifest: &OrchestrationManifest,
    ) -> Result<BTreeSet<String>> {
        witness_event_count(manifest)?;
        self.verify_push_witness(manifest, Some(MAX_EVENT_BYTES))
            .await
    }

    async fn complete_durable_put(
        &self,
        operation: &str,
        result: CompactionResult,
        lease: &LockGuard<dyn StorageBackend>,
    ) -> Result<CompactionResult> {
        self.record_receipt(
            read_operation(&self.storage, operation).await?,
            result,
            lease,
        )
        .await
    }

    async fn record_receipt(
        &self,
        journal: StoredJournal,
        result: CompactionResult,
        lease: &LockGuard<dyn StorageBackend>,
    ) -> Result<CompactionResult> {
        let mut record = journal.record;
        let put = record
            .replacement
            .as_ref()
            .or(record.original.as_ref())
            .ok_or_else(|| refused("receipt has no admitted PUT"))?;
        let observed = pointer::read(&self.storage, ReadPointer::DurableClaim).await?;
        let identity = lease_identity(lease)?;
        if identity.0 < record.owner.0
            || observed.physical_version.as_deref() != Some(&result.pointer_version)
            || observed.decoded.logical_bytes != put.candidate.as_bytes()
            || record
                .receipt_version
                .as_ref()
                .is_some_and(|version| *version != result.pointer_version)
        {
            return Err(refused("receipt does not match the selected publication"));
        }
        claim::validate_lock(&self.storage, lease).await?;
        if record.receipt_version.is_none() {
            record.owner = identity;
            record.receipt_version = Some(result.pointer_version.clone());
            write_journal(
                &self.storage,
                record,
                WritePrecondition::MatchesVersion(journal.version),
                JournalWrite::Confirm,
            )
            .await?;
            claim::validate_lock(&self.storage, lease).await?;
        }
        Ok(result)
    }
}

fn durable_backend(storage: &ScopedStorage) -> bool {
    storage.scope().workspace_id().is_some()
        && storage.backend().has_non_reusable_version_cas()
        && (storage.backend().as_ref().type_id() == TypeId::of::<MemoryBackend>() || cfg!(test))
}

pub(in crate::orchestration) async fn refuse_durable_push_journal(
    storage: &ScopedStorage,
) -> Result<()> {
    if durable_backend(storage)
        && read_journal(storage)
            .await
            .map_err(indeterminate)?
            .is_some()
    {
        return Err(indeterminate(refused("workspace is owned by durable push")));
    }
    Ok(())
}

async fn read_operation(storage: &ScopedStorage, operation: &str) -> Result<StoredJournal> {
    read_journal(storage)
        .await?
        .filter(|j| j.record.operation == operation)
        .ok_or_else(|| refused("requested durable push journal is missing or no longer retained"))
}

async fn read_journal(storage: &ScopedStorage) -> Result<Option<StoredJournal>> {
    let (bytes, meta) = match storage
        .get_bounded_with_meta(JOURNAL_PATH, JOURNAL_LIMIT)
        .await
    {
        Ok(value) => value,
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    let (checksum, body): (String, String) =
        serde_json::from_slice(&bytes).map_err(|error| Error::serialization(error.to_string()))?;
    if meta.size != bytes.len() as u64
        || matches!(meta.version.trim(), "" | "*")
        || checksum != sha256_prefixed(body.as_bytes())
    {
        return Err(refused(
            "durable push journal failed body or version verification",
        ));
    }
    let record: Journal =
        serde_json::from_str(&body).map_err(|error| Error::serialization(error.to_string()))?;
    if record.format != 1
        || record.tenant != storage.tenant_id()
        || record.workspace != storage.workspace_id()
        || record.owner.0 == 0
        || record.owner.1.is_empty()
        || !record
            .operation
            .parse::<Ulid>()
            .is_ok_and(|id| id.to_string() == record.operation)
        || record.seal_claims.len() > MAX_SEAL_CLAIMS
        || record
            .seal_claims
            .iter()
            .any(|(sequence, id)| *sequence == 0 || *sequence > record.owner.0 || id.is_empty())
        || record
            .seal_claims
            .windows(2)
            .any(|pair| matches!(pair, [a, b] if a.0 >= b.0))
        || record.abandoned && record.original.is_some()
        || record.original.is_none()
            && (record.replacement.is_some()
                || record.receipt_version.is_some()
                || !record.seal_claims.is_empty())
    {
        return Err(refused(
            "incompatible durable push journal identity or phase",
        ));
    }
    Ok(Some(StoredJournal {
        record,
        version: meta.version,
    }))
}

async fn write_journal(
    storage: &ScopedStorage,
    record: Journal,
    condition: WritePrecondition,
    transition: JournalWrite,
) -> Result<StoredJournal> {
    let body =
        serde_json::to_string(&record).map_err(|error| Error::serialization(error.to_string()))?;
    let body = Bytes::from(
        serde_json::to_vec(&(sha256_prefixed(body.as_bytes()), body))
            .map_err(|error| Error::serialization(error.to_string()))?,
    );
    if body.len() > JOURNAL_LIMIT {
        return Err(refused("durable push journal exceeds its evidence limit"));
    }
    let prior = match &condition {
        WritePrecondition::MatchesVersion(version) => Some(version.as_str()),
        _ => None,
    };
    let version = match storage
        .put_raw(JOURNAL_PATH, body.clone(), condition.clone())
        .await
    {
        Ok(WriteResult::Success { version }) => Some(version),
        Ok(WriteResult::PreconditionFailed { .. }) => {
            let error = refused("durable push journal changed before its transition");
            if matches!(transition, JournalWrite::Reserve)
                && read_journal(storage)
                    .await?
                    .as_ref()
                    .map(|j| j.version.as_str())
                    == prior
            {
                return Err(not_started(error));
            }
            return Err(error);
        }
        Err(_) if matches!(transition, JournalWrite::Abandon) => None,
        Err(error) => return Err(error.into()),
    };
    let (current, meta) = storage
        .get_bounded_with_meta(JOURNAL_PATH, JOURNAL_LIMIT)
        .await?;
    if current != body
        || meta.size != body.len() as u64
        || version.is_some_and(|version| meta.version != version)
        || matches!(meta.version.trim(), "" | "*")
        || prior == Some(meta.version.as_str())
    {
        return Err(refused(
            "durable push journal transition has no exact body-bound confirmation",
        ));
    }
    Ok(StoredJournal {
        record,
        version: meta.version,
    })
}

fn acquisition_ref(acquisition: &(u64, String)) -> (u64, &str) {
    (acquisition.0, &acquisition.1)
}

fn lease_identity(lease: &LockGuard<dyn StorageBackend>) -> Result<(u64, String)> {
    let id = lease
        .acquisition_id()
        .ok_or_else(|| refused("durable lease has no acquisition identity"))?;
    Ok((lease.fencing_token().sequence(), id.to_string()))
}

fn witness_event_count(manifest: &OrchestrationManifest) -> Result<u32> {
    let count = manifest
        .publication_witness
        .as_ref()
        .ok_or_else(|| refused("durable candidate has no event witness"))?
        .events
        .len();
    if count > MAX_PREDECESSOR_EVENTS {
        return Err(refused("durable candidate exceeds the event witness limit"));
    }
    u32::try_from(count).map_err(|_| refused("durable candidate event count cannot fit a receipt"))
}

fn receipt(
    put: &PreparedPut,
    manifest: OrchestrationManifest,
    pointer_version: String,
) -> Result<CompactionResult> {
    Ok(CompactionResult {
        events_processed: witness_event_count(&manifest)?,
        delta_id: put.delta_id.clone(),
        manifest_id: manifest.manifest_id,
        manifest_revision: manifest.revision_ulid,
        pointer_version,
        visibility_status: CompactionVisibility::Visible,
        repair_pending: false,
        // The candidate may have been selected by an earlier attempt.
        published: false,
    })
}

async fn finish<T>(lease: LockGuard<dyn StorageBackend>, result: Result<T>) -> Result<T> {
    match result {
        Ok(result) => {
            lease
                .release()
                .await
                .map_err(|error| indeterminate(error.into()))?;
            Ok(result)
        }
        Err(error @ Error::DurablePushNotStarted { .. }) => {
            Err(release_failed_push(lease, error).await)
        }
        Err(error) => Err(release_failed_push(lease, indeterminate(error)).await),
    }
}

fn as_json(bytes: &Bytes) -> Result<String> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|error| Error::serialization(error.to_string()))
}

fn refused(message: &str) -> Error {
    arco_core::Error::PreconditionFailed {
        message: message.into(),
    }
    .into()
}

fn indeterminate(source: Error) -> Error {
    Error::DurablePushIndeterminate {
        source: Box::new(source),
    }
}

fn not_started(source: Error) -> Error {
    Error::DurablePushNotStarted {
        source: Box::new(source),
    }
}
