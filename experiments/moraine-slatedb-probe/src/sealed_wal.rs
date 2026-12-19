//! Opt-in sealed-slot WAL owner for the attached-writer experiment.
//!
//! This module is deliberately narrower than the production catalog authority.
//! It proves the storage protocol needed by an attached writer: immutable
//! create-only slots, a seal at the exact next slot during takeover, and a
//! versioned HEAD claim. It does not change format 9, public `StateToken`
//! resolution, retention, or GC.

use std::collections::{BTreeMap, BTreeSet};

use arco_core::ScopedStorage;
use arco_core::authority_storage::{AuthorityWritePrecondition, ScopedAuthorityStore};
use arco_core::storage::{WritePrecondition, WriteResult};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ProbeError;
use crate::journal::Change;

const FORMAT_VERSION: u16 = 2;
const HEAD_PATH: &str = "sealed-wal/v2/head.json";
const SLOT_PREFIX: &str = "sealed-wal/v2/slots/";
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_RECORD_BYTES: usize = 256 * 1024;
const MAX_SLOTS: u64 = 1_024;
const MAX_DATA_SLOTS: u64 = MAX_SLOTS - 1;
const MAX_GC_CANDIDATES: usize = 256;
const MAX_GC_SCAN_OBJECTS: usize = 1_024;
const GC_LIST_PAGE_SIZE: usize = 64;
const ZERO_DIGEST: [u8; 32] = [0; 32];

/// The receipt durably associated with one WAL mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalReceipt {
    /// Request identity supplied by the caller.
    pub request_id: String,
    /// Logical catalog revision selected by this record.
    pub logical_revision: u64,
    /// Digest of the request payload.
    pub mutation_digest: [u8; 32],
    /// Stable status for a durable record.
    pub status: String,
}

/// The projection intent durably associated with one WAL mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalIntent {
    /// Request identity supplied by the caller.
    pub request_id: String,
    /// Logical catalog revision selected by this record.
    pub logical_revision: u64,
    /// Digest of the request payload.
    pub mutation_digest: [u8; 32],
    /// Projection consumer receiving the intent.
    pub projection: String,
}

/// One authenticated mutation stored in an immutable WAL slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalRecord {
    /// Authority root represented by the record.
    pub root: String,
    /// Unique writer epoch selected by HEAD.
    pub epoch: String,
    /// Immutable slot number within the epoch.
    pub slot: u64,
    /// Position within the immutable batch stored at `slot`.
    #[serde(default)]
    pub batch_index: u32,
    /// Digest of the preceding record or selected predecessor epoch.
    pub predecessor_digest: [u8; 32],
    /// Logical catalog revision represented by the mutation.
    pub logical_revision: u64,
    /// Caller idempotency key.
    pub request_id: String,
    /// Catalog changes represented by the mutation.
    pub changes: Vec<Change>,
    /// Digest of the request identity and changes.
    pub mutation_digest: [u8; 32],
    /// Durable idempotency receipt.
    pub receipt: WalReceipt,
    /// Durable projection intent.
    pub intent: WalIntent,
    /// Digest of the complete record body.
    pub record_digest: [u8; 32],
}

/// Authenticated closure of one immutable writer epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochLink {
    /// Closed epoch identity.
    pub epoch: String,
    /// Last data slot, or `None` for an empty epoch.
    pub last_slot: Option<u64>,
    /// Last logical revision visible through this epoch.
    pub last_revision: u64,
    /// Digest of the last data record or predecessor epoch.
    pub last_digest: [u8; 32],
    /// Slot occupied by the closure seal.
    pub seal_slot: u64,
    /// Earlier epoch closure, if any.
    pub parent: Option<Box<EpochLink>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WalSeal {
    root: String,
    epoch: String,
    last_slot: Option<u64>,
    last_revision: u64,
    last_digest: [u8; 32],
    parent: Option<Box<EpochLink>>,
    seal_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum WalSlot {
    Data(Box<WalRecord>),
    Batch(Vec<WalRecord>),
    Seal(WalSeal),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WalHead {
    format_version: u16,
    root: String,
    active_epoch: u64,
    active_claim: String,
    predecessor: Option<Box<EpochLink>>,
    #[serde(default)]
    gc_epoch: u64,
    #[serde(default)]
    gc_fence: Option<WalGcFence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WalGcFence {
    epoch: u64,
    candidates: Vec<String>,
}

/// Exact identity returned for one durable WAL record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WalToken {
    /// Authority root represented by the token.
    pub root: String,
    /// Writer epoch containing the record.
    pub epoch: String,
    /// Immutable slot containing the record.
    pub slot: u64,
    /// Position within the immutable batch containing the record.
    pub batch_index: u32,
    /// Logical catalog revision represented by the record.
    pub logical_revision: u64,
    /// Authenticated record digest.
    pub digest: [u8; 32],
}

/// Result of a WAL append or idempotent replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WalCommitResult {
    /// Exact durable record identity.
    pub token: WalToken,
    /// Whether the request was already present and no new slot was written.
    pub duplicate: bool,
}

/// One attached writer for one metastore root.
pub struct SealedWalOwner {
    store: ScopedAuthorityStore,
    root: String,
    epoch: String,
    next_slot: u64,
    next_revision: u64,
    predecessor_digest: [u8; 32],
    seen: BTreeMap<String, WalRecord>,
}

/// Read-only exact-revision reader for the selected sealed-WAL history.
pub struct SealedWalReader {
    store: ScopedAuthorityStore,
    root: String,
}

/// A writer claim prepared against one exact HEAD version.
pub struct PreparedWalClaim {
    store: ScopedAuthorityStore,
    root: String,
    expected_version: String,
    next_head: WalHead,
}

/// Separate lifecycle capability for sealed-WAL orphan inventory and cleanup.
pub struct SealedWalGc {
    storage: ScopedStorage,
    root: String,
}

/// A reclamation plan prepared from one stable sealed-WAL HEAD.
#[derive(Debug)]
pub struct SealedWalGcPlan {
    root: String,
    expected_version: String,
    expected_active_epoch: u64,
    expected_active_claim: String,
    expected_predecessor_digest: [u8; 32],
    expected_gc_epoch: u64,
    candidates: BTreeSet<String>,
}

/// A persisted reclamation lease held by the sealed-WAL GC owner.
#[derive(Debug)]
pub struct SealedWalGcLease {
    root: String,
    epoch: u64,
    candidates: BTreeSet<String>,
}

impl SealedWalGcLease {
    /// Returns the immutable candidate keys captured by the persisted fence.
    #[must_use]
    pub fn candidate_ids(&self) -> Vec<String> {
        self.candidates.iter().cloned().collect()
    }

    /// Returns the persisted reclamation epoch.
    #[must_use]
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }
}

impl SealedWalOwner {
    /// Creates the empty authority HEAD if it does not already exist.
    pub async fn initialize(storage: ScopedStorage, root: &str) -> Result<(), ProbeError> {
        let store = ScopedAuthorityStore::new(storage.into());
        let head = WalHead {
            format_version: FORMAT_VERSION,
            root: root.to_string(),
            active_epoch: 0,
            active_claim: String::new(),
            predecessor: None,
            gc_epoch: 0,
            gc_fence: None,
        };
        let bytes = encode(&head)?;
        match store
            .put(HEAD_PATH, bytes, AuthorityWritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                let (existing, _) = load_head(&store, root).await?;
                if existing.format_version == FORMAT_VERSION {
                    Ok(())
                } else {
                    Err(ProbeError::Invariant(
                        "sealed WAL HEAD format mismatch".to_string(),
                    ))
                }
            }
        }
    }

    /// Claims a new epoch, sealing the previous epoch at its exact frontier.
    pub async fn attach(
        storage: ScopedStorage,
        root: &str,
        claim: &str,
    ) -> Result<Self, ProbeError> {
        Self::prepare_attach(storage, root, claim)
            .await?
            .publish()
            .await
    }

    /// Prepares a writer claim without changing HEAD.
    ///
    /// This split exists so deterministic tests and a future router can hold
    /// multiple claims against one observed HEAD before competing to publish.
    pub async fn prepare_attach(
        storage: ScopedStorage,
        root: &str,
        claim: &str,
    ) -> Result<PreparedWalClaim, ProbeError> {
        if claim.is_empty() {
            return Err(ProbeError::Invariant(
                "sealed WAL claim nonce must not be empty".to_string(),
            ));
        }
        if !claim
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(ProbeError::Invariant(
                "sealed WAL claim nonce contains an unsafe path character".to_string(),
            ));
        }
        let store = ScopedAuthorityStore::new(storage.into());
        let (head, version) = load_head(&store, root).await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "sealed WAL reclamation fence is active".to_string(),
            ));
        }
        let predecessor = if head.active_epoch == 0 {
            head.predecessor.clone()
        } else {
            Some(Box::new(close_epoch(&store, &head).await?))
        };
        let active_epoch = head
            .active_epoch
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("sealed WAL epoch overflow".to_string()))?;
        let next_head = WalHead {
            format_version: FORMAT_VERSION,
            root: root.to_string(),
            active_epoch,
            active_claim: claim.to_string(),
            predecessor,
            gc_epoch: head.gc_epoch,
            gc_fence: None,
        };
        let bytes = encode(&next_head)?;
        if bytes.len() > MAX_HEAD_BYTES {
            return Err(ProbeError::Backpressure(
                "sealed WAL HEAD exceeded its byte bound".to_string(),
            ));
        }
        Ok(PreparedWalClaim {
            store,
            root: root.to_string(),
            expected_version: version,
            next_head,
        })
    }
}

impl SealedWalGc {
    /// Creates a lifecycle owner for one sealed-WAL root.
    #[must_use]
    pub fn new(storage: ScopedStorage, root: impl Into<String>) -> Self {
        Self {
            storage,
            root: root.into(),
        }
    }

    /// Inventories unselected slot objects from one stable, validated HEAD.
    pub async fn prepare(&self) -> Result<SealedWalGcPlan, ProbeError> {
        let store = ScopedAuthorityStore::new(self.storage.clone().into());
        let (head, version) = load_head(&store, &self.root).await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "sealed WAL reclamation fence is already active".to_string(),
            ));
        }
        let metadata = self.list_slot_metadata_bounded().await?;
        let selected = self.validate_selected_slots(&head, &metadata).await?;
        let candidates: BTreeSet<String> = metadata
            .into_iter()
            .map(|meta| meta.path.to_string())
            .filter(|path| !selected.contains(path))
            .collect();
        if candidates.len() > MAX_GC_CANDIDATES {
            return Err(ProbeError::Backpressure(format!(
                "sealed WAL GC candidate set exceeds {MAX_GC_CANDIDATES} objects"
            )));
        }
        Ok(SealedWalGcPlan {
            root: self.root.clone(),
            expected_version: version,
            expected_active_epoch: head.active_epoch,
            expected_active_claim: head.active_claim,
            expected_predecessor_digest: head
                .predecessor
                .as_deref()
                .map_or(ZERO_DIGEST, |link| link.last_digest),
            expected_gc_epoch: head.gc_epoch,
            candidates,
        })
    }

    /// Arms the persisted fence if the prepared HEAD is still current.
    pub async fn arm(&self, plan: SealedWalGcPlan) -> Result<SealedWalGcLease, ProbeError> {
        if plan.root != self.root {
            return Err(ProbeError::Invariant(
                "sealed WAL GC plan belongs to another root".to_string(),
            ));
        }
        let store = ScopedAuthorityStore::new(self.storage.clone().into());
        let (mut head, version) = load_head(&store, &self.root).await?;
        let metadata = self.list_slot_metadata_bounded().await?;
        let selected = self.validate_selected_slots(&head, &metadata).await?;
        let current_candidates: BTreeSet<String> = metadata
            .iter()
            .map(|meta| meta.path.to_string())
            .filter(|path| !selected.contains(path))
            .collect();
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "sealed WAL reclamation fence is already active".to_string(),
            ));
        }
        let predecessor_digest = head
            .predecessor
            .as_deref()
            .map_or(ZERO_DIGEST, |link| link.last_digest);
        if version != plan.expected_version
            || head.active_epoch != plan.expected_active_epoch
            || head.active_claim != plan.expected_active_claim
            || predecessor_digest != plan.expected_predecessor_digest
            || head.gc_epoch != plan.expected_gc_epoch
        {
            return Err(ProbeError::CasConflict(
                "HEAD changed before sealed WAL reclamation fence".to_string(),
            ));
        }
        if current_candidates != plan.candidates {
            return Err(ProbeError::CasConflict(
                "sealed WAL GC inventory changed before reclamation fence".to_string(),
            ));
        }
        let epoch = head
            .gc_epoch
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("sealed WAL GC epoch exhausted".to_string()))?;
        head.gc_epoch = epoch;
        head.gc_fence = Some(WalGcFence {
            epoch,
            candidates: plan.candidates.iter().cloned().collect(),
        });
        let bytes = encode(&head)?;
        if bytes.len() > MAX_HEAD_BYTES {
            return Err(ProbeError::Backpressure(
                "sealed WAL HEAD exceeded its byte bound".to_string(),
            ));
        }
        match self
            .storage
            .put_raw(HEAD_PATH, bytes, WritePrecondition::MatchesVersion(version))
            .await?
        {
            WriteResult::Success { .. } => Ok(SealedWalGcLease {
                root: self.root.clone(),
                epoch,
                candidates: plan.candidates,
            }),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "HEAD changed while arming sealed WAL reclamation fence".to_string(),
            )),
        }
    }

    /// Reconstructs a lease after a GC owner restart, if a fence is selected.
    pub async fn recover(&self) -> Result<Option<SealedWalGcLease>, ProbeError> {
        let store = ScopedAuthorityStore::new(self.storage.clone().into());
        let (head, _) = load_head(&store, &self.root).await?;
        let Some(fence) = head.gc_fence else {
            return Ok(None);
        };
        Ok(Some(SealedWalGcLease {
            root: self.root.clone(),
            epoch: fence.epoch,
            candidates: fence.candidates.into_iter().collect(),
        }))
    }

    /// Deletes one candidate while its persisted fence remains selected.
    pub async fn delete_candidate(
        &self,
        lease: &SealedWalGcLease,
        object_id: &str,
    ) -> Result<(), ProbeError> {
        if lease.root != self.root {
            return Err(ProbeError::Invariant(
                "sealed WAL GC lease belongs to another root".to_string(),
            ));
        }
        let store = ScopedAuthorityStore::new(self.storage.clone().into());
        let (head, _) = load_head(&store, &self.root).await?;
        if head
            .gc_fence
            .as_ref()
            .is_none_or(|fence| fence.epoch != lease.epoch)
        {
            return Err(ProbeError::CasConflict(
                "sealed WAL reclamation fence is no longer active".to_string(),
            ));
        }
        if !lease.candidates.contains(object_id) {
            return Err(ProbeError::Invariant(
                "object was not in the sealed WAL GC plan".to_string(),
            ));
        }
        let metadata = self.list_slot_metadata_bounded().await?;
        let selected = self.validate_selected_slots(&head, &metadata).await?;
        if selected.contains(object_id) {
            return Err(ProbeError::Invariant(
                "sealed WAL GC tried to delete a selected slot".to_string(),
            ));
        }
        self.storage
            .delete(object_id)
            .await
            .map_err(ProbeError::from)
    }

    /// Clears the persisted fence after all candidates have been removed.
    pub async fn release(&self, lease: SealedWalGcLease) -> Result<(), ProbeError> {
        if lease.root != self.root {
            return Err(ProbeError::Invariant(
                "sealed WAL GC lease belongs to another root".to_string(),
            ));
        }
        for object_id in &lease.candidates {
            if self.storage.head_raw(object_id).await?.is_some() {
                return Err(ProbeError::Backpressure(
                    "cannot release sealed WAL GC while a candidate remains".to_string(),
                ));
            }
        }
        let store = ScopedAuthorityStore::new(self.storage.clone().into());
        let (mut head, version) = load_head(&store, &self.root).await?;
        if head
            .gc_fence
            .as_ref()
            .is_none_or(|fence| fence.epoch != lease.epoch)
        {
            return Err(ProbeError::CasConflict(
                "sealed WAL reclamation fence is no longer active".to_string(),
            ));
        }
        head.gc_fence = None;
        let bytes = encode(&head)?;
        match self
            .storage
            .put_raw(HEAD_PATH, bytes, WritePrecondition::MatchesVersion(version))
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "HEAD changed while releasing sealed WAL reclamation fence".to_string(),
            )),
        }
    }

    async fn list_slot_metadata_bounded(
        &self,
    ) -> Result<Vec<arco_core::scoped_storage::ScopedObjectMeta>, ProbeError> {
        let mut cursor = None;
        let mut objects = Vec::new();
        loop {
            let page = self
                .storage
                .list_page_meta(SLOT_PREFIX, cursor.as_deref(), GC_LIST_PAGE_SIZE)
                .await?;
            objects.extend(page.objects);
            if objects.len() > MAX_GC_SCAN_OBJECTS {
                return Err(ProbeError::Backpressure(format!(
                    "sealed WAL GC inventory exceeds {MAX_GC_SCAN_OBJECTS} objects"
                )));
            }
            match page.next_start_after {
                Some(next) => cursor = Some(next),
                None => return Ok(objects),
            }
        }
    }

    async fn validate_selected_slots(
        &self,
        head: &WalHead,
        metadata: &[arco_core::scoped_storage::ScopedObjectMeta],
    ) -> Result<BTreeSet<String>, ProbeError> {
        let available: BTreeSet<String> =
            metadata.iter().map(|meta| meta.path.to_string()).collect();
        let mut selected = BTreeSet::new();
        let active_epoch = format!("{}-{}", head.active_epoch, head.active_claim);
        let active_prefix = format!("{SLOT_PREFIX}{active_epoch}/");
        selected.extend(
            available
                .iter()
                .filter(|path| path.starts_with(&active_prefix))
                .cloned(),
        );
        let mut current = head.predecessor.as_deref();
        while let Some(link) = current {
            if let Some(last_slot) = link.last_slot {
                for slot in 0..=last_slot {
                    selected.insert(slot_path(&link.epoch, slot));
                }
            }
            selected.insert(slot_path(&link.epoch, link.seal_slot));
            current = link.parent.as_deref();
        }
        if let Some(missing) = selected.iter().find(|path| !available.contains(*path)) {
            return Err(ProbeError::Invariant(format!(
                "selected sealed WAL slot is missing: {missing}"
            )));
        }
        Ok(selected)
    }
}

impl SealedWalReader {
    /// Creates a reader rooted at one metastore authority scope.
    #[must_use]
    pub fn new(storage: ScopedStorage, root: &str) -> Self {
        Self {
            store: ScopedAuthorityStore::new(storage.into()),
            root: root.to_string(),
        }
    }

    /// Reads the exact catalog key/value state selected by `token`.
    pub async fn read_at(&self, token: &WalToken) -> Result<BTreeMap<String, Bytes>, ProbeError> {
        if token.root != self.root {
            return Err(ProbeError::Invariant(
                "sealed WAL token belongs to another root".to_string(),
            ));
        }
        let (head, _) = load_head(&self.store, &self.root).await?;
        let active_epoch = format!("{}-{}", head.active_epoch, head.active_claim);
        let mut records = Vec::new();
        if token.epoch == active_epoch {
            if let Some(parent) = head.predecessor.as_deref() {
                load_link_records_in_order(&self.store, &self.root, parent, &mut records).await?;
            }
            load_epoch_records(
                &self.store,
                &self.root,
                &active_epoch,
                head.predecessor
                    .as_deref()
                    .map_or(ZERO_DIGEST, |link| link.last_digest),
                head.predecessor
                    .as_deref()
                    .map_or(0, |link| link.last_revision),
                Some(token.slot),
                Some(token.batch_index),
                &mut records,
            )
            .await?;
        } else {
            let latest = head.predecessor.as_deref().ok_or_else(|| {
                ProbeError::Invariant("sealed WAL token epoch is not selected".to_string())
            })?;
            let chain = link_chain_to(latest, &token.epoch)?;
            for (index, link) in chain.iter().enumerate() {
                let last_slot = if index + 1 == chain.len() {
                    Some(token.slot)
                } else {
                    link.last_slot
                };
                if last_slot.is_none() {
                    let parent_digest = link
                        .parent
                        .as_deref()
                        .map_or(ZERO_DIGEST, |parent| parent.last_digest);
                    let parent_revision = link
                        .parent
                        .as_deref()
                        .map_or(0, |parent| parent.last_revision);
                    if link.last_digest != parent_digest || link.last_revision != parent_revision {
                        return Err(ProbeError::Invariant(
                            "sealed WAL empty epoch does not match its predecessor".to_string(),
                        ));
                    }
                    continue;
                }
                load_epoch_records(
                    &self.store,
                    &self.root,
                    &link.epoch,
                    link.parent
                        .as_deref()
                        .map_or(ZERO_DIGEST, |parent| parent.last_digest),
                    link.parent
                        .as_deref()
                        .map_or(0, |parent| parent.last_revision),
                    last_slot,
                    (index + 1 == chain.len()).then_some(token.batch_index),
                    &mut records,
                )
                .await?;
            }
        }
        let selected = records
            .iter()
            .find(|record| {
                record.epoch == token.epoch
                    && record.slot == token.slot
                    && record.batch_index == token.batch_index
            })
            .ok_or_else(|| ProbeError::Invariant("sealed WAL token is not selected".to_string()))?;
        if selected.logical_revision != token.logical_revision
            || selected.record_digest != token.digest
        {
            return Err(ProbeError::Invariant(
                "sealed WAL token witness does not match selected record".to_string(),
            ));
        }
        let mut state = BTreeMap::new();
        for record in records {
            apply_changes(&mut state, &record.changes);
        }
        Ok(state)
    }
}

impl PreparedWalClaim {
    /// Publishes a previously prepared claim through the exact HEAD CAS.
    pub async fn publish(self) -> Result<SealedWalOwner, ProbeError> {
        let PreparedWalClaim {
            store,
            root,
            expected_version,
            next_head,
        } = self;
        let bytes = encode(&next_head)?;
        match store
            .put(
                HEAD_PATH,
                bytes,
                AuthorityWritePrecondition::MatchesVersion(expected_version),
            )
            .await?
        {
            WriteResult::Success { .. } => {}
            WriteResult::PreconditionFailed { .. } => {
                return Err(ProbeError::CasConflict(
                    "sealed WAL HEAD changed during writer claim".to_string(),
                ));
            }
        }
        let mut seen = BTreeMap::new();
        if let Some(link) = next_head.predecessor.as_deref() {
            load_link_records(&store, &root, link, &mut seen).await?;
        }
        let next_revision = next_head
            .predecessor
            .as_deref()
            .map_or(1, |link| link.last_revision.saturating_add(1));
        Ok(SealedWalOwner {
            store,
            root,
            epoch: format!("{}-{}", next_head.active_epoch, next_head.active_claim),
            next_slot: 0,
            next_revision,
            predecessor_digest: next_head
                .predecessor
                .as_deref()
                .map_or(ZERO_DIGEST, |link| link.last_digest),
            seen,
        })
    }
}

impl SealedWalOwner {
    /// Appends one durable mutation or returns its original durable result.
    pub async fn append(
        &mut self,
        request_id: &str,
        changes: Vec<Change>,
    ) -> Result<WalCommitResult, ProbeError> {
        let mut results = self
            .append_batch(vec![(request_id.to_string(), changes)])
            .await?;
        results
            .pop()
            .ok_or_else(|| ProbeError::Invariant("single append returned no result".to_string()))
    }

    /// Appends a bounded batch as one immutable object-store write.
    ///
    /// Each request still receives its own revision, receipt, digest, and
    /// exact-read token. The batch is only a physical write-amortization unit;
    /// it does not merge catalog mutations or weaken their logical identity.
    pub async fn append_batch(
        &mut self,
        requests: Vec<(String, Vec<Change>)>,
    ) -> Result<Vec<WalCommitResult>, ProbeError> {
        if requests.is_empty() || requests.len() > 256 {
            return Err(ProbeError::Backpressure(
                "sealed WAL batch must contain between 1 and 256 mutations".to_string(),
            ));
        }

        let mut ordered_request_ids = Vec::with_capacity(requests.len());
        let mut resolved = BTreeMap::new();
        let mut new_requests = BTreeMap::new();
        for (request_id, changes) in requests {
            validate_mutation(&request_id, &changes)?;
            ordered_request_ids.push(request_id.clone());
            if let Some(existing) = self.seen.get(&request_id) {
                if existing.changes != changes {
                    return Err(ProbeError::Invariant(format!(
                        "request {request_id} replay changed its payload"
                    )));
                }
                resolved.insert(request_id, commit_result(&self.root, existing, true));
            } else {
                match new_requests.entry(request_id) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(changes);
                    }
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        if entry.get() != &changes {
                            return Err(ProbeError::Invariant(
                                "sealed WAL batch repeats a request ID with a different payload"
                                    .to_string(),
                            ));
                        }
                    }
                }
            }
        }
        while !new_requests.is_empty() {
            self.ensure_active().await?;
            if self.next_slot >= MAX_DATA_SLOTS {
                return Err(ProbeError::Backpressure(
                    "sealed WAL epoch reached its slot bound".to_string(),
                ));
            }

            let requests = new_requests.iter().collect::<Vec<_>>();
            let mut records = Vec::with_capacity(requests.len());
            let mut predecessor_digest = self.predecessor_digest;
            let mut revision = self.next_revision;
            for (batch_index, (request_id, changes)) in requests.iter().enumerate() {
                let batch_index = u32::try_from(batch_index).map_err(|_| {
                    ProbeError::Invariant("sealed WAL batch index overflow".to_string())
                })?;
                let record = make_record(
                    &self.root,
                    &self.epoch,
                    self.next_slot,
                    batch_index,
                    predecessor_digest,
                    revision,
                    request_id,
                    (*changes).clone(),
                )?;
                predecessor_digest = record.record_digest;
                revision = record.logical_revision.checked_add(1).ok_or_else(|| {
                    ProbeError::Invariant("sealed WAL logical revision overflow".to_string())
                })?;
                records.push(record);
            }
            let path = slot_path(&self.epoch, self.next_slot);
            let bytes = encode(&WalSlot::Batch(records.clone()))?;
            if bytes.len() > MAX_RECORD_BYTES {
                return Err(ProbeError::Backpressure(
                    "sealed WAL batch exceeds its byte bound".to_string(),
                ));
            }
            match self
                .store
                .put(&path, bytes, AuthorityWritePrecondition::DoesNotExist)
                .await?
            {
                WriteResult::Success { .. } => {
                    self.advance_records(&records)?;
                    for record in records {
                        resolved.insert(
                            record.request_id.clone(),
                            commit_result(&self.root, &record, false),
                        );
                    }
                    new_requests.clear();
                }
                WriteResult::PreconditionFailed { .. } => {
                    let existing = read_slot(&self.store, &path).await?.ok_or_else(|| {
                        ProbeError::CasConflict("sealed WAL batch disappeared".to_string())
                    })?;
                    let WalSlot::Batch(existing) = existing else {
                        return Err(ProbeError::CasConflict(
                            "sealed WAL writer was fenced during batch append".to_string(),
                        ));
                    };
                    validate_batch(
                        &existing,
                        &self.root,
                        &self.epoch,
                        self.next_slot,
                        self.predecessor_digest,
                    )?;
                    for record in &existing {
                        let Some(changes) = new_requests.get(&record.request_id) else {
                            continue;
                        };
                        if changes != &record.changes {
                            return Err(ProbeError::Invariant(format!(
                                "request {} replay changed its payload",
                                record.request_id
                            )));
                        }
                    }
                    // A valid slot in this epoch and at this exact frontier is
                    // authoritative even when the caller lost the response
                    // before learning its request IDs. Adopt it before
                    // continuing with the new request. A different writer
                    // cannot pass `validate_batch` with this epoch/frontier.
                    self.advance_records(&existing)?;
                    for record in existing {
                        if new_requests.remove(&record.request_id).is_some() {
                            resolved.insert(
                                record.request_id.clone(),
                                commit_result(&self.root, &record, true),
                            );
                        }
                    }
                }
            }
        }
        ordered_request_ids
            .into_iter()
            .map(|request_id| {
                resolved.get(&request_id).cloned().ok_or_else(|| {
                    ProbeError::Invariant("sealed WAL result cardinality mismatch".to_string())
                })
            })
            .collect()
    }

    /// Returns the writer epoch selected at attachment.
    #[must_use]
    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    /// Returns the number of the next slot this owner will attempt.
    #[must_use]
    pub const fn next_slot(&self) -> u64 {
        self.next_slot
    }

    fn advance_records(&mut self, records: &[WalRecord]) -> Result<(), ProbeError> {
        for record in records {
            self.predecessor_digest = record.record_digest;
            self.next_revision = record.logical_revision.checked_add(1).ok_or_else(|| {
                ProbeError::Invariant("sealed WAL logical revision overflow".to_string())
            })?;
            self.seen.insert(record.request_id.clone(), record.clone());
        }
        self.next_slot += 1;
        Ok(())
    }

    async fn ensure_active(&self) -> Result<(), ProbeError> {
        // The immutable next-slot create-only PUT is the takeover fence. This
        // check only needs the current mode and GC fence; the create-only slot
        // PUT remains the takeover fence and a takeover must seal this exact
        // slot before it can publish.
        let head = load_active_head(&self.store, &self.root).await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "sealed WAL reclamation fence is active".to_string(),
            ));
        }
        let active_epoch = format!("{}-{}", head.active_epoch, head.active_claim);
        if active_epoch != self.epoch {
            return Err(ProbeError::CasConflict(
                "sealed WAL writer was fenced during append".to_string(),
            ));
        }
        Ok(())
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the authenticated record constructor keeps all bound fields explicit"
)]
fn make_record(
    root: &str,
    epoch: &str,
    slot: u64,
    batch_index: u32,
    predecessor_digest: [u8; 32],
    logical_revision: u64,
    request_id: &str,
    changes: Vec<Change>,
) -> Result<WalRecord, ProbeError> {
    let mutation_digest = digest(&(&request_id, &changes))?;
    let receipt = WalReceipt {
        request_id: request_id.to_string(),
        logical_revision,
        mutation_digest,
        status: "committed".to_string(),
    };
    let intent = WalIntent {
        request_id: request_id.to_string(),
        logical_revision,
        mutation_digest,
        projection: "catalog".to_string(),
    };
    let mut record = WalRecord {
        root: root.to_string(),
        epoch: epoch.to_string(),
        slot,
        batch_index,
        predecessor_digest,
        logical_revision,
        request_id: request_id.to_string(),
        changes,
        mutation_digest,
        receipt,
        intent,
        record_digest: ZERO_DIGEST,
    };
    record.record_digest = digest(&record)?;
    Ok(record)
}

fn validate_record(
    record: &WalRecord,
    root: &str,
    epoch: &str,
    slot: u64,
    batch_index: u32,
    predecessor_digest: [u8; 32],
) -> Result<(), ProbeError> {
    if record.root != root
        || record.epoch != epoch
        || record.slot != slot
        || record.batch_index != batch_index
        || record.predecessor_digest != predecessor_digest
        || record.request_id.is_empty()
        || record.changes.is_empty()
        || record.logical_revision == 0
    {
        return Err(ProbeError::Invariant(
            "sealed WAL record identity or predecessor mismatch".to_string(),
        ));
    }
    let mutation_digest = digest(&(&record.request_id, &record.changes))?;
    if record.mutation_digest != mutation_digest
        || record.receipt
            != (WalReceipt {
                request_id: record.request_id.clone(),
                logical_revision: record.logical_revision,
                mutation_digest,
                status: "committed".to_string(),
            })
        || record.intent
            != (WalIntent {
                request_id: record.request_id.clone(),
                logical_revision: record.logical_revision,
                mutation_digest,
                projection: "catalog".to_string(),
            })
    {
        return Err(ProbeError::Invariant(
            "sealed WAL receipt or intent mismatch".to_string(),
        ));
    }
    let mut without_digest = record.clone();
    without_digest.record_digest = ZERO_DIGEST;
    if record.record_digest != digest(&without_digest)? {
        return Err(ProbeError::Invariant(
            "sealed WAL record digest mismatch".to_string(),
        ));
    }
    Ok(())
}

fn validate_batch(
    records: &[WalRecord],
    root: &str,
    epoch: &str,
    slot: u64,
    predecessor_digest: [u8; 32],
) -> Result<(), ProbeError> {
    if records.is_empty() || records.len() > 256 {
        return Err(ProbeError::Invariant(
            "sealed WAL batch has an invalid record count".to_string(),
        ));
    }
    let mut predecessor_digest = predecessor_digest;
    for (batch_index, record) in records.iter().enumerate() {
        let batch_index = u32::try_from(batch_index)
            .map_err(|_| ProbeError::Invariant("sealed WAL batch index overflow".to_string()))?;
        validate_record(record, root, epoch, slot, batch_index, predecessor_digest)?;
        predecessor_digest = record.record_digest;
    }
    Ok(())
}

async fn close_epoch(
    store: &ScopedAuthorityStore,
    head: &WalHead,
) -> Result<EpochLink, ProbeError> {
    let epoch = format!("{}-{}", head.active_epoch, head.active_claim);
    let parent = head.predecessor.clone();
    let mut slot = 0;
    let mut predecessor_digest = parent
        .as_deref()
        .map_or(ZERO_DIGEST, |link| link.last_digest);
    let mut last_revision = parent.as_deref().map_or(0, |link| link.last_revision);
    let mut last_slot = None;
    loop {
        if slot >= MAX_SLOTS {
            return Err(ProbeError::Backpressure(
                "sealed WAL epoch reached its slot bound before closure".to_string(),
            ));
        }
        let path = slot_path(&epoch, slot);
        let Some(existing) = read_slot(store, &path).await? else {
            let seal = make_seal(
                &head.root,
                &epoch,
                last_slot,
                last_revision,
                predecessor_digest,
                parent.clone(),
            )?;
            let seal_bytes = encode(&WalSlot::Seal(seal.clone()))?;
            match store
                .put(&path, seal_bytes, AuthorityWritePrecondition::DoesNotExist)
                .await?
            {
                WriteResult::Success { .. } => {
                    return Ok(EpochLink {
                        epoch,
                        last_slot,
                        last_revision,
                        last_digest: predecessor_digest,
                        seal_slot: slot,
                        parent,
                    });
                }
                WriteResult::PreconditionFailed { .. } => continue,
            }
        };
        match existing {
            WalSlot::Data(record) => {
                validate_record(&record, &head.root, &epoch, slot, 0, predecessor_digest)?;
                predecessor_digest = record.record_digest;
                last_revision = record.logical_revision;
                last_slot = Some(slot);
                slot += 1;
            }
            WalSlot::Batch(records) => {
                if records.is_empty() {
                    return Err(ProbeError::Invariant(
                        "sealed WAL batch cannot be empty".to_string(),
                    ));
                }
                for (batch_index, record) in records.iter().enumerate() {
                    let batch_index = u32::try_from(batch_index).map_err(|_| {
                        ProbeError::Invariant("sealed WAL batch index overflow".to_string())
                    })?;
                    validate_record(
                        record,
                        &head.root,
                        &epoch,
                        slot,
                        batch_index,
                        predecessor_digest,
                    )?;
                    predecessor_digest = record.record_digest;
                    last_revision = record.logical_revision;
                }
                last_slot = Some(slot);
                slot += 1;
            }
            WalSlot::Seal(seal) => {
                validate_seal(&seal, &head.root, &epoch, slot, parent.as_deref())?;
                return Ok(EpochLink {
                    epoch,
                    last_slot: seal.last_slot,
                    last_revision: seal.last_revision,
                    last_digest: seal.last_digest,
                    seal_slot: slot,
                    parent: seal.parent,
                });
            }
        }
    }
}

fn make_seal(
    root: &str,
    epoch: &str,
    last_slot: Option<u64>,
    last_revision: u64,
    last_digest: [u8; 32],
    parent: Option<Box<EpochLink>>,
) -> Result<WalSeal, ProbeError> {
    let mut seal = WalSeal {
        root: root.to_string(),
        epoch: epoch.to_string(),
        last_slot,
        last_revision,
        last_digest,
        parent,
        seal_digest: ZERO_DIGEST,
    };
    seal.seal_digest = digest(&seal)?;
    Ok(seal)
}

fn validate_seal(
    seal: &WalSeal,
    root: &str,
    epoch: &str,
    slot: u64,
    parent: Option<&EpochLink>,
) -> Result<(), ProbeError> {
    if seal.root != root || seal.epoch != epoch || seal.parent.as_deref() != parent {
        return Err(ProbeError::Invariant(
            "sealed WAL closure identity mismatch".to_string(),
        ));
    }
    if seal.last_slot.is_some_and(|last| last >= slot) {
        return Err(ProbeError::Invariant(
            "sealed WAL closure points past its seal".to_string(),
        ));
    }
    let mut without_digest = seal.clone();
    without_digest.seal_digest = ZERO_DIGEST;
    if seal.seal_digest != digest(&without_digest)? {
        return Err(ProbeError::Invariant(
            "sealed WAL closure digest mismatch".to_string(),
        ));
    }
    Ok(())
}

async fn load_link_records(
    store: &ScopedAuthorityStore,
    root: &str,
    link: &EpochLink,
    output: &mut BTreeMap<String, WalRecord>,
) -> Result<(), ProbeError> {
    let mut records = Vec::new();
    load_link_records_in_order(store, root, link, &mut records).await?;
    for record in records {
        output.insert(record.request_id.clone(), record);
    }
    Ok(())
}

async fn load_link_records_in_order(
    store: &ScopedAuthorityStore,
    root: &str,
    link: &EpochLink,
    output: &mut Vec<WalRecord>,
) -> Result<(), ProbeError> {
    let mut chain = Vec::new();
    let mut current = Some(link);
    while let Some(item) = current {
        chain.push(item);
        current = item.parent.as_deref();
    }
    for item in chain.into_iter().rev() {
        let (last_digest, last_revision) = load_epoch_records(
            store,
            root,
            &item.epoch,
            item.parent
                .as_deref()
                .map_or(ZERO_DIGEST, |parent| parent.last_digest),
            item.parent
                .as_deref()
                .map_or(0, |parent| parent.last_revision),
            item.last_slot,
            None,
            output,
        )
        .await?;
        if last_digest != item.last_digest || last_revision != item.last_revision {
            return Err(ProbeError::Invariant(
                "sealed WAL epoch link does not match its records".to_string(),
            ));
        }
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "the reader helper carries the exact replay boundary and digest state explicitly"
)]
async fn load_epoch_records(
    store: &ScopedAuthorityStore,
    root: &str,
    epoch: &str,
    mut predecessor_digest: [u8; 32],
    mut revision: u64,
    last_slot: Option<u64>,
    last_batch_index: Option<u32>,
    output: &mut Vec<WalRecord>,
) -> Result<([u8; 32], u64), ProbeError> {
    if let Some(last_slot) = last_slot {
        for slot in 0..=last_slot {
            let path = slot_path(epoch, slot);
            let Some(slot_value) = read_slot(store, &path).await? else {
                return Err(ProbeError::Invariant(
                    "sealed WAL data prefix is incomplete".to_string(),
                ));
            };
            let records = match slot_value {
                WalSlot::Data(record) => vec![*record],
                WalSlot::Batch(records) if !records.is_empty() => records,
                WalSlot::Batch(_) => {
                    return Err(ProbeError::Invariant(
                        "sealed WAL batch cannot be empty".to_string(),
                    ));
                }
                WalSlot::Seal(_) => {
                    return Err(ProbeError::Invariant(
                        "sealed WAL data prefix contains a closure seal".to_string(),
                    ));
                }
            };
            let max_batch_index = if slot == last_slot {
                last_batch_index.unwrap_or(u32::MAX)
            } else {
                u32::MAX
            };
            for (batch_index, record) in records.into_iter().enumerate() {
                let batch_index = u32::try_from(batch_index).map_err(|_| {
                    ProbeError::Invariant("sealed WAL batch index overflow".to_string())
                })?;
                if batch_index > max_batch_index {
                    break;
                }
                validate_record(&record, root, epoch, slot, batch_index, predecessor_digest)?;
                if record.logical_revision <= revision {
                    return Err(ProbeError::Invariant(
                        "sealed WAL revisions are not increasing".to_string(),
                    ));
                }
                predecessor_digest = record.record_digest;
                revision = record.logical_revision;
                output.push(record);
            }
        }
    }
    Ok((predecessor_digest, revision))
}

fn link_chain_to<'a>(
    latest: &'a EpochLink,
    target: &str,
) -> Result<Vec<&'a EpochLink>, ProbeError> {
    let mut target_link = None;
    let mut current = Some(latest);
    while let Some(item) = current {
        if item.epoch == target {
            target_link = Some(item);
            break;
        }
        current = item.parent.as_deref();
    }
    let Some(target_link) = target_link else {
        return Err(ProbeError::Invariant(
            "sealed WAL token epoch is not retained by HEAD".to_string(),
        ));
    };
    let mut chain = Vec::new();
    let mut current = Some(target_link);
    while let Some(item) = current {
        chain.push(item);
        current = item.parent.as_deref();
    }
    chain.reverse();
    Ok(chain)
}

fn apply_changes(state: &mut BTreeMap<String, Bytes>, changes: &[Change]) {
    for change in changes {
        match change {
            Change::Put { key, value } => {
                state.insert(key.clone(), value.clone());
            }
            Change::Delete { key } => {
                state.remove(key);
            }
        }
    }
}

async fn read_slot(
    store: &ScopedAuthorityStore,
    path: &str,
) -> Result<Option<WalSlot>, ProbeError> {
    if store.head(path).await?.is_none() {
        return Ok(None);
    }
    let bytes = store.get(path).await?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|error| ProbeError::Invariant(format!("sealed WAL slot decode failed: {error}")))
}

async fn load_head(
    store: &ScopedAuthorityStore,
    root: &str,
) -> Result<(WalHead, String), ProbeError> {
    let before = store
        .head(HEAD_PATH)
        .await?
        .ok_or_else(|| ProbeError::Invariant("sealed WAL HEAD is missing".to_string()))?;
    let bytes = store.get(HEAD_PATH).await?;
    let after = store
        .head(HEAD_PATH)
        .await?
        .ok_or_else(|| ProbeError::Invariant("sealed WAL HEAD disappeared".to_string()))?;
    if before.version != after.version || bytes.len() as u64 != after.size {
        return Err(ProbeError::CasConflict(
            "sealed WAL HEAD changed while reading".to_string(),
        ));
    }
    let head = decode_head(&bytes, root)?;
    Ok((head, after.version))
}

async fn load_active_head(store: &ScopedAuthorityStore, root: &str) -> Result<WalHead, ProbeError> {
    let bytes = store.get(HEAD_PATH).await?;
    decode_head(&bytes, root)
}

fn decode_head(bytes: &[u8], root: &str) -> Result<WalHead, ProbeError> {
    let head: WalHead = serde_json::from_slice(bytes).map_err(|error| {
        ProbeError::Invariant(format!("sealed WAL HEAD decode failed: {error}"))
    })?;
    if head.format_version != FORMAT_VERSION || head.root != root {
        return Err(ProbeError::Invariant(
            "sealed WAL HEAD has the wrong format or root".to_string(),
        ));
    }
    if bytes.len() > MAX_HEAD_BYTES {
        return Err(ProbeError::Backpressure(
            "sealed WAL HEAD exceeded its byte bound".to_string(),
        ));
    }
    validate_gc_fence(head.gc_fence.as_ref())?;
    Ok(head)
}

fn validate_gc_fence(fence: Option<&WalGcFence>) -> Result<(), ProbeError> {
    let Some(fence) = fence else {
        return Ok(());
    };
    if fence.candidates.len() > MAX_GC_CANDIDATES
        || fence.candidates.iter().any(|path| {
            !path.starts_with(SLOT_PREFIX) || path.contains("..") || path.ends_with('/')
        })
    {
        return Err(ProbeError::Invariant(
            "sealed WAL GC fence contains an invalid candidate".to_string(),
        ));
    }
    let unique = fence.candidates.iter().collect::<BTreeSet<_>>();
    if unique.len() != fence.candidates.len() {
        return Err(ProbeError::Invariant(
            "sealed WAL GC fence contains duplicate candidates".to_string(),
        ));
    }
    Ok(())
}

fn slot_path(epoch: &str, slot: u64) -> String {
    format!("{SLOT_PREFIX}{epoch}/{slot:020}.json")
}

fn commit_result(root: &str, record: &WalRecord, duplicate: bool) -> WalCommitResult {
    WalCommitResult {
        token: WalToken {
            root: root.to_string(),
            epoch: record.epoch.clone(),
            slot: record.slot,
            batch_index: record.batch_index,
            logical_revision: record.logical_revision,
            digest: record.record_digest,
        },
        duplicate,
    }
}

fn validate_mutation(request_id: &str, changes: &[Change]) -> Result<(), ProbeError> {
    if request_id.is_empty() || changes.is_empty() {
        return Err(ProbeError::Invariant(
            "sealed WAL mutation requires a request ID and changes".to_string(),
        ));
    }
    Ok(())
}

fn encode<T: Serialize>(value: &T) -> Result<Bytes, ProbeError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| ProbeError::Invariant(format!("sealed WAL encoding failed: {error}")))
}

fn digest<T: Serialize>(value: &T) -> Result<[u8; 32], ProbeError> {
    let bytes = serde_json::to_vec(value).map_err(|error| {
        ProbeError::Invariant(format!("sealed WAL digest encoding failed: {error}"))
    })?;
    let mut result = [0; 32];
    result.copy_from_slice(&Sha256::digest(bytes));
    Ok(result)
}
