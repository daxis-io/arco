//! Deterministic bounded-HEAD journal and immutable-pack prototype.
//!
//! This models the Arco authority boundary, not a replacement storage engine:
//! a conditional HEAD publication selects a revision, while packs are inert
//! until the matching HEAD update selects them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use arco_core::ScopedStorage;
use arco_core::authority_storage::{AuthorityWritePrecondition, ScopedAuthorityStore};
use arco_core::storage::{WritePrecondition, WriteResult};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ProbeError;

const ZERO_WITNESS: [u8; 32] = [0; 32];
const JOURNAL_FORMAT_VERSION: u16 = 2;
const MAX_SELECTED_PACKS: usize = 4;
const MAX_GC_CANDIDATES: usize = 256;
const MAX_GC_SCAN_OBJECTS: usize = 1_024;
const GC_LIST_PAGE_SIZE: usize = 64;
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_PACK_BYTES: usize = 4 * 1024 * 1024;
const MAX_SNAPSHOT_BYTES: usize = 32 * 1024 * 1024;

/// One logical catalog mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    /// Set a canonical key to a value.
    Put {
        /// Canonical key.
        key: String,
        /// Value selected by the revision.
        value: Bytes,
    },
    /// Remove a canonical key.
    Delete {
        /// Canonical key.
        key: String,
    },
}

impl Change {
    fn key(&self) -> &str {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }
}

/// Exact logical identity of one committed revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionToken {
    /// Root whose authority selected this revision.
    pub root: String,
    /// Logical revision number.
    pub revision: u64,
    /// Hash-chain witness for the exact revision.
    pub witness: [u8; 32],
}

/// Result returned by a new commit or an idempotent replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitResult {
    /// Exact selected revision.
    pub token: RevisionToken,
    /// True when no new logical revision was published.
    pub duplicate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct JournalEntry {
    revision: u64,
    request_id: String,
    parent_witness: [u8; 32],
    changes: Vec<Change>,
    witness: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Pack {
    first_revision: u64,
    last_revision: u64,
    entries: Vec<JournalEntry>,
    digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PackRef {
    first_revision: u64,
    last_revision: u64,
    object_id: String,
    digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct GcFence {
    epoch: u64,
    candidates: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    format_version: u16,
    root: String,
    max_inline_entries: usize,
    latest_revision: u64,
    latest_witness: [u8; 32],
    gc_epoch: u64,
    gc_fence: Option<GcFence>,
    packs: Vec<PackRef>,
    tail: Vec<JournalEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoreState {
    head_version: u64,
    head: Head,
    packs: BTreeMap<String, Pack>,
}

/// Shared object-store-shaped state for one journal root.
#[derive(Clone, Debug)]
pub struct JournalStore {
    inner: Arc<Mutex<StoreState>>,
}

impl JournalStore {
    /// Creates a new empty root at logical revision zero.
    fn new(root: impl Into<String>, max_inline_entries: usize) -> Self {
        let root = root.into();
        Self {
            inner: Arc::new(Mutex::new(StoreState {
                head_version: 0,
                head: Head {
                    format_version: JOURNAL_FORMAT_VERSION,
                    root,
                    max_inline_entries,
                    latest_revision: 0,
                    latest_witness: ZERO_WITNESS,
                    gc_epoch: 0,
                    gc_fence: None,
                    packs: Vec::new(),
                    tail: Vec::new(),
                },
                packs: BTreeMap::new(),
            })),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, StoreState>, ProbeError> {
        self.inner
            .lock()
            .map_err(|_| ProbeError::Invariant("journal store mutex poisoned".to_string()))
    }

    /// Serializes the object-store-shaped state for a fresh-process reopen test.
    pub fn to_bytes(&self) -> Result<Vec<u8>, ProbeError> {
        let state = self.lock()?;
        serde_json::to_vec(&*state)
            .map_err(|error| ProbeError::Invariant(format!("journal encoding failed: {error}")))
    }

    /// Restores a store from one serialized object-store-shaped state.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ProbeError> {
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(ProbeError::Backpressure(format!(
                "serialized journal is {} bytes, over the {}-byte bound",
                bytes.len(),
                MAX_SNAPSHOT_BYTES
            )));
        }
        let state: StoreState = serde_json::from_slice(bytes)
            .map_err(|error| ProbeError::Invariant(format!("journal decoding failed: {error}")))?;
        validate_store_state(&state)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(state)),
        })
    }
}

/// Read-only summary of the selected HEAD.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadView {
    /// Storage version used by the conditional publication.
    pub storage_version: u64,
    /// Latest selected logical revision.
    pub latest_revision: u64,
    /// Number of selected immutable packs.
    pub selected_pack_count: usize,
    /// IDs of immutable packs currently selected by HEAD.
    pub selected_pack_ids: Vec<String>,
    /// Monotonic reclamation epoch observed by this HEAD.
    pub gc_epoch: u64,
    /// Whether a reclamation fence currently blocks new writes.
    pub gc_fenced: bool,
    /// Number of inline entries remaining in HEAD.
    pub inline_tail_count: usize,
    /// Number of uploaded but unselected pack objects.
    pub orphan_pack_count: usize,
    /// IDs of uploaded but unselected pack objects.
    pub orphan_pack_ids: Vec<String>,
}

/// A new commit plan prepared against one exact HEAD version.
pub struct PreparedCommit {
    store_identity: usize,
    root: String,
    expected_head_version: u64,
    expected_witness: [u8; 32],
    expected_gc_epoch: u64,
    new_head: Head,
    result: CommitResult,
}

/// A commit can either publish a new revision or replay an existing receipt.
pub enum CommitPlan {
    /// New logical revision awaiting conditional publication.
    New(Box<PreparedCommit>),
    /// Existing receipt; no publication is required.
    Replay(CommitResult),
}

/// An immutable pack upload prepared against an exact selected HEAD.
pub struct PreparedPack {
    store_identity: usize,
    root: String,
    expected_head_version: u64,
    expected_witness: [u8; 32],
    expected_gc_epoch: u64,
    prefix_len: usize,
    pack: Pack,
}

/// A consolidation plan that replaces selected pack references with one pack.
pub struct PreparedConsolidation {
    store_identity: usize,
    root: String,
    expected_head_version: u64,
    expected_witness: [u8; 32],
    expected_gc_epoch: u64,
    expected_packs: Vec<PackRef>,
    pack: Pack,
}

/// A reclamation plan prepared against one coherent journal HEAD.
pub struct PreparedGc {
    store_identity: usize,
    root: String,
    expected_head_version: u64,
    expected_witness: [u8; 32],
    expected_gc_epoch: u64,
    candidates: BTreeSet<String>,
}

/// An active reclamation fence that authorizes deletion of its candidates.
pub struct GcLease {
    store_identity: usize,
    root: String,
    epoch: u64,
    candidates: BTreeSet<String>,
}

/// One Arco-shaped bounded journal authority.
#[derive(Clone)]
pub struct JournalAuthority {
    store: JournalStore,
    root: String,
}

/// An object-store-backed bounded journal authority.
///
/// This is the first storage-backed experiment arm. It deliberately keeps the
/// local journal's wire model and authority semantics: an eligible mutation is
/// stored in the bounded HEAD tail and selected by one conditional HEAD PUT;
/// packing uploads an immutable object before selecting it with another
/// conditional HEAD PUT. It is not the format-9 catalog adapter.
pub struct ObjectJournalAuthority {
    store: ScopedAuthorityStore,
    root: String,
    max_inline_entries: usize,
}

/// Separate lifecycle capability for journal pack inventory and reclamation.
///
/// This deliberately does not become part of [`ObjectJournalAuthority`]: the
/// commit path may publish authority state, while this owner may enumerate and
/// delete only under a persisted HEAD fence.
pub struct ObjectJournalGc {
    storage: ScopedStorage,
    root: String,
}

/// A provider-backed reclamation plan prepared from one stable HEAD.
pub struct ObjectGcPlan {
    root: String,
    expected_head_version: String,
    expected_witness: [u8; 32],
    expected_gc_epoch: u64,
    candidates: BTreeSet<String>,
}

/// A provider-backed reclamation lease held by the journal GC owner.
pub struct ObjectGcLease {
    root: String,
    epoch: u64,
    candidates: BTreeSet<String>,
}

impl ObjectGcLease {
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

impl ObjectJournalAuthority {
    const HEAD_PATH: &'static str = "journal/v2/head.json";
    const PACK_PREFIX: &'static str = "journal/v2/packs/";

    /// Creates an object-store-backed authority handle.
    pub fn new(
        storage: ScopedStorage,
        root: impl Into<String>,
        max_inline_entries: usize,
    ) -> Result<Self, ProbeError> {
        if max_inline_entries == 0 {
            return Err(ProbeError::Invariant(
                "max_inline_entries must be positive".to_string(),
            ));
        }
        Ok(Self {
            store: ScopedAuthorityStore::new(storage.into()),
            root: root.into(),
            max_inline_entries,
        })
    }

    /// Creates the empty HEAD if it does not exist.
    pub async fn initialize(&self) -> Result<(), ProbeError> {
        let head = Head {
            format_version: JOURNAL_FORMAT_VERSION,
            root: self.root.clone(),
            max_inline_entries: self.max_inline_entries,
            latest_revision: 0,
            latest_witness: ZERO_WITNESS,
            gc_epoch: 0,
            gc_fence: None,
            packs: Vec::new(),
            tail: Vec::new(),
        };
        validate_head_size(&head)?;
        validate_head_shape(&head)?;
        match self
            .store
            .put(
                Self::HEAD_PATH,
                encode(&head)?,
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                let (existing, _) = self.load_head().await?;
                if existing.root == self.root
                    && existing.max_inline_entries == self.max_inline_entries
                {
                    Ok(())
                } else {
                    Err(ProbeError::Invariant(
                        "object journal HEAD belongs to another root or bound".to_string(),
                    ))
                }
            }
        }
    }

    /// Commits one mutation through a conditional object-store HEAD update.
    pub async fn commit(
        &self,
        request_id: &str,
        changes: Vec<Change>,
    ) -> Result<CommitResult, ProbeError> {
        self.commit_inner(None, request_id, changes).await
    }

    /// Commits one mutation only if the logical HEAD still matches `expected`.
    pub async fn commit_at(
        &self,
        expected: &RevisionToken,
        request_id: &str,
        changes: Vec<Change>,
    ) -> Result<CommitResult, ProbeError> {
        if expected.root != self.root {
            return Err(ProbeError::Invariant("revision root mismatch".to_string()));
        }
        self.commit_inner(Some(expected), request_id, changes).await
    }

    async fn commit_inner(
        &self,
        expected: Option<&RevisionToken>,
        request_id: &str,
        changes: Vec<Change>,
    ) -> Result<CommitResult, ProbeError> {
        validate_mutation(request_id, &changes)?;
        let (head, version) = self.load_head().await?;
        if let Some(expected) = expected
            && (head.latest_revision != expected.revision
                || head.latest_witness != expected.witness)
        {
            return Err(ProbeError::CasConflict(
                "logical HEAD changed during catalog validation".to_string(),
            ));
        }
        let entries = self.selected_entries(&head).await?;
        validate_history(&entries, head.latest_revision, head.latest_witness)?;
        if let Some(existing) = entries.iter().find(|entry| entry.request_id == request_id) {
            if existing.changes != changes {
                return Err(ProbeError::Invariant(format!(
                    "request {request_id} replay changed its payload"
                )));
            }
            return Ok(commit_result(&self.root, existing, true));
        }
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if head.tail.len() >= head.max_inline_entries {
            return Err(ProbeError::Backpressure(format!(
                "HEAD inline tail reached {} entries",
                head.max_inline_entries
            )));
        }
        let revision = head
            .latest_revision
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("revision overflow".to_string()))?;
        let entry = make_entry(revision, request_id, head.latest_witness, changes)?;
        let mut next = head;
        next.latest_revision = revision;
        next.latest_witness = entry.witness;
        next.tail.push(entry.clone());
        validate_head_size(&next)?;
        match self
            .store
            .put(
                Self::HEAD_PATH,
                encode(&next)?,
                AuthorityWritePrecondition::MatchesVersion(version),
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(commit_result(&self.root, &entry, false)),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "object journal HEAD changed during commit".to_string(),
            )),
        }
    }

    /// Packs the oldest inline entries and selects the pack through HEAD CAS.
    pub async fn pack(&self, count: usize) -> Result<(), ProbeError> {
        if count == 0 {
            return Err(ProbeError::Invariant(
                "pack must contain at least one entry".to_string(),
            ));
        }
        let (head, version) = self.load_head().await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if head.packs.len() >= MAX_SELECTED_PACKS {
            return Err(ProbeError::Backpressure(
                "selected pack read path reached its bound".to_string(),
            ));
        }
        let selected = self.selected_entries(&head).await?;
        validate_history(&selected, head.latest_revision, head.latest_witness)?;
        if head.tail.len() < count {
            return Err(ProbeError::Invariant(format!(
                "cannot pack {count} entries from a {}-entry tail",
                head.tail.len()
            )));
        }
        let entries = head.tail[..count].to_vec();
        let pack = Pack {
            first_revision: entries[0].revision,
            last_revision: entries[count - 1].revision,
            digest: digest(&entries)?,
            entries,
        };
        validate_pack_size(&pack)?;
        let path = Self::pack_path(&pack.digest, head.gc_epoch);
        let bytes = encode(&pack)?;
        match self
            .store
            .put(
                &path,
                bytes.clone(),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => {}
            WriteResult::PreconditionFailed { .. } => {
                if self.store.get(&path).await? != bytes {
                    return Err(ProbeError::Invariant(
                        "existing object journal pack differs".to_string(),
                    ));
                }
            }
        }
        let gc_epoch = head.gc_epoch;
        let mut next = head;
        next.tail.drain(..count);
        next.packs.push(PackRef {
            first_revision: pack.first_revision,
            last_revision: pack.last_revision,
            object_id: Self::pack_path(&pack.digest, gc_epoch),
            digest: pack.digest,
        });
        validate_head_size(&next)?;
        validate_head_shape(&next)?;
        match self
            .store
            .put(
                Self::HEAD_PATH,
                encode(&next)?,
                AuthorityWritePrecondition::MatchesVersion(version),
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "object journal HEAD changed during pack selection".to_string(),
            )),
        }
    }

    /// Consolidates all selected packs into one immutable pack through HEAD CAS.
    pub async fn consolidate_packs(&self) -> Result<(), ProbeError> {
        let (head, version) = self.load_head().await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if head.packs.len() < 2 {
            return Err(ProbeError::Invariant(
                "consolidation requires at least two selected packs".to_string(),
            ));
        }
        let entries = self.selected_pack_entries(&head).await?;
        if entries.is_empty() {
            return Err(ProbeError::Invariant(
                "selected packs are empty".to_string(),
            ));
        }
        let mut history = entries.clone();
        history.extend(head.tail.iter().cloned());
        validate_history(&history, head.latest_revision, head.latest_witness)?;
        let pack = Pack {
            first_revision: entries[0].revision,
            last_revision: entries[entries.len() - 1].revision,
            digest: digest(&entries)?,
            entries,
        };
        validate_pack_size(&pack)?;
        let path = Self::pack_path(&pack.digest, head.gc_epoch);
        let bytes = encode(&pack)?;
        match self
            .store
            .put(
                &path,
                bytes.clone(),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => {}
            WriteResult::PreconditionFailed { .. } => {
                if self.store.get(&path).await? != bytes {
                    return Err(ProbeError::Invariant(
                        "existing consolidated journal pack differs".to_string(),
                    ));
                }
            }
        }
        let mut next = head;
        next.packs = vec![PackRef {
            first_revision: pack.first_revision,
            last_revision: pack.last_revision,
            object_id: path,
            digest: pack.digest,
        }];
        validate_head_size(&next)?;
        validate_head_shape(&next)?;
        match self
            .store
            .put(
                Self::HEAD_PATH,
                encode(&next)?,
                AuthorityWritePrecondition::MatchesVersion(version),
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "object journal HEAD changed during pack consolidation".to_string(),
            )),
        }
    }

    /// Reads the exact key/value state at a retained journal token.
    pub async fn read_at(
        &self,
        token: &RevisionToken,
    ) -> Result<BTreeMap<String, Bytes>, ProbeError> {
        if token.root != self.root {
            return Err(ProbeError::Invariant("revision root mismatch".to_string()));
        }
        let (head, _) = self.load_head().await?;
        if token.revision > head.latest_revision {
            return Err(ProbeError::Invariant(
                "revision is newer than selected HEAD".to_string(),
            ));
        }
        let entries = self.selected_entries(&head).await?;
        validate_history(&entries, head.latest_revision, head.latest_witness)?;
        let mut values = BTreeMap::new();
        let mut witness = ZERO_WITNESS;
        let mut reached = token.revision == 0;
        for entry in entries {
            if entry.revision <= token.revision {
                apply_changes(&mut values, &entry.changes);
                witness = entry.witness;
                reached |= entry.revision == token.revision;
            }
        }
        if !reached || witness != token.witness {
            return Err(ProbeError::Invariant(
                "revision witness is not selected by HEAD".to_string(),
            ));
        }
        Ok(values)
    }

    /// Returns the exact token selected by the current HEAD.
    pub async fn latest_token(&self) -> Result<RevisionToken, ProbeError> {
        let (head, _) = self.load_head().await?;
        Ok(RevisionToken {
            root: self.root.clone(),
            revision: head.latest_revision,
            witness: head.latest_witness,
        })
    }

    async fn load_head(&self) -> Result<(Head, String), ProbeError> {
        let before =
            self.store.head(Self::HEAD_PATH).await?.ok_or_else(|| {
                ProbeError::Invariant("object journal HEAD is missing".to_string())
            })?;
        let bytes = self.store.get(Self::HEAD_PATH).await?;
        let after =
            self.store.head(Self::HEAD_PATH).await?.ok_or_else(|| {
                ProbeError::Invariant("object journal HEAD disappeared".to_string())
            })?;
        if before.version != after.version
            || before.size != after.size
            || bytes.len() as u64 != after.size
        {
            return Err(ProbeError::CasConflict(
                "object journal HEAD changed while reading".to_string(),
            ));
        }
        let head: Head = serde_json::from_slice(&bytes).map_err(|error| {
            ProbeError::Invariant(format!("journal HEAD decoding failed: {error}"))
        })?;
        if head.root != self.root || head.max_inline_entries != self.max_inline_entries {
            return Err(ProbeError::Invariant(
                "object journal HEAD belongs to another root or bound".to_string(),
            ));
        }
        validate_head_size(&head)?;
        validate_head_shape(&head)?;
        Ok((head, after.version))
    }

    async fn selected_entries(&self, head: &Head) -> Result<Vec<JournalEntry>, ProbeError> {
        let mut entries = self.selected_pack_entries(head).await?;
        entries.extend(head.tail.iter().cloned());
        Ok(entries)
    }

    async fn selected_pack_entries(&self, head: &Head) -> Result<Vec<JournalEntry>, ProbeError> {
        let mut entries = Vec::new();
        for reference in &head.packs {
            let pack: Pack = serde_json::from_slice(&self.store.get(&reference.object_id).await?)
                .map_err(|error| {
                ProbeError::Invariant(format!("journal pack decoding failed: {error}"))
            })?;
            validate_pack(&pack)?;
            if pack.digest != reference.digest
                || pack.first_revision != reference.first_revision
                || pack.last_revision != reference.last_revision
            {
                return Err(ProbeError::Invariant(
                    "object journal pack reference failed integrity validation".to_string(),
                ));
            }
            entries.extend(pack.entries);
        }
        Ok(entries)
    }

    fn pack_id(digest: &[u8; 32], gc_epoch: u64) -> String {
        format!("pack-e{gc_epoch}-{}", hex::encode(digest))
    }

    fn pack_path(digest: &[u8; 32], gc_epoch: u64) -> String {
        format!(
            "{}{}.json",
            Self::PACK_PREFIX,
            Self::pack_id(digest, gc_epoch)
        )
    }
}

impl ObjectJournalGc {
    /// Creates a lifecycle owner for one journal root.
    #[must_use]
    pub fn new(storage: ScopedStorage, root: impl Into<String>) -> Self {
        Self {
            storage,
            root: root.into(),
        }
    }

    /// Inventories unselected packs from one stable, integrity-checked HEAD.
    pub async fn prepare(&self) -> Result<ObjectGcPlan, ProbeError> {
        let (head, version) = load_stable_object_head(&self.storage, &self.root).await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is already active".to_string(),
            ));
        }
        let metadata = self.list_pack_metadata_bounded().await?;
        let selected = self.validate_selected_packs(&head, &metadata).await?;
        let candidates: BTreeSet<String> = metadata
            .into_iter()
            .map(|meta| meta.path.to_string())
            .filter(|path| !selected.contains(path))
            .collect();
        if candidates.len() > MAX_GC_CANDIDATES {
            return Err(ProbeError::Backpressure(format!(
                "GC candidate set exceeds {} objects",
                MAX_GC_CANDIDATES
            )));
        }
        Ok(ObjectGcPlan {
            root: self.root.clone(),
            expected_head_version: version,
            expected_witness: head.latest_witness,
            expected_gc_epoch: head.gc_epoch,
            candidates,
        })
    }

    /// Arms the persisted fence if the prepared HEAD is still current.
    pub async fn arm(&self, plan: ObjectGcPlan) -> Result<ObjectGcLease, ProbeError> {
        if plan.root != self.root {
            return Err(ProbeError::Invariant(
                "GC plan belongs to another journal root".to_string(),
            ));
        }
        let (mut head, version) = load_stable_object_head(&self.storage, &self.root).await?;
        let metadata = self.list_pack_metadata_bounded().await?;
        self.validate_selected_packs(&head, &metadata).await?;
        if head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is already active".to_string(),
            ));
        }
        if version != plan.expected_head_version
            || head.latest_witness != plan.expected_witness
            || head.gc_epoch != plan.expected_gc_epoch
        {
            return Err(ProbeError::CasConflict(
                "HEAD changed before reclamation fence".to_string(),
            ));
        }
        let epoch = head
            .gc_epoch
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("GC epoch exhausted".to_string()))?;
        head.gc_epoch = epoch;
        head.gc_fence = Some(GcFence {
            epoch,
            candidates: plan.candidates.iter().cloned().collect(),
        });
        validate_head_size(&head)?;
        match self
            .storage
            .put_raw(
                ObjectJournalAuthority::HEAD_PATH,
                encode(&head)?,
                WritePrecondition::MatchesVersion(version),
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(ObjectGcLease {
                root: self.root.clone(),
                epoch,
                candidates: plan.candidates,
            }),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "HEAD changed while arming reclamation fence".to_string(),
            )),
        }
    }

    /// Reconstructs a lease after a GC owner restart, if a fence is selected.
    pub async fn recover(&self) -> Result<Option<ObjectGcLease>, ProbeError> {
        let (head, _) = load_stable_object_head(&self.storage, &self.root).await?;
        let Some(fence) = head.gc_fence else {
            return Ok(None);
        };
        Ok(Some(ObjectGcLease {
            root: self.root.clone(),
            epoch: fence.epoch,
            candidates: fence.candidates.into_iter().collect(),
        }))
    }

    /// Deletes one plan candidate while the persisted fence is still selected.
    pub async fn delete_candidate(
        &self,
        lease: &ObjectGcLease,
        object_id: &str,
    ) -> Result<(), ProbeError> {
        if lease.root != self.root {
            return Err(ProbeError::Invariant(
                "GC lease belongs to another journal root".to_string(),
            ));
        }
        let (head, _) = load_stable_object_head(&self.storage, &self.root).await?;
        if head
            .gc_fence
            .as_ref()
            .is_none_or(|fence| fence.epoch != lease.epoch)
        {
            return Err(ProbeError::CasConflict(
                "reclamation fence is no longer active".to_string(),
            ));
        }
        if !lease.candidates.contains(object_id) {
            return Err(ProbeError::Invariant(
                "object was not in the fenced reclamation plan".to_string(),
            ));
        }
        if head.packs.iter().any(|pack| pack.object_id == object_id) {
            return Err(ProbeError::Invariant(
                "reclamation plan tried to delete a selected pack".to_string(),
            ));
        }
        self.storage.delete(object_id).await?;
        Ok(())
    }

    /// Clears the persisted fence after candidate processing completes.
    pub async fn release(&self, lease: ObjectGcLease) -> Result<(), ProbeError> {
        if lease.root != self.root {
            return Err(ProbeError::Invariant(
                "GC lease belongs to another journal root".to_string(),
            ));
        }
        let (mut head, version) = load_stable_object_head(&self.storage, &self.root).await?;
        if head
            .gc_fence
            .as_ref()
            .is_none_or(|fence| fence.epoch != lease.epoch)
        {
            return Err(ProbeError::CasConflict(
                "reclamation fence is no longer active".to_string(),
            ));
        }
        for object_id in &lease.candidates {
            if self.storage.head_raw(object_id).await?.is_some() {
                return Err(ProbeError::Backpressure(
                    "cannot release GC while a candidate remains".to_string(),
                ));
            }
        }
        head.gc_fence = None;
        validate_head_size(&head)?;
        match self
            .storage
            .put_raw(
                ObjectJournalAuthority::HEAD_PATH,
                encode(&head)?,
                WritePrecondition::MatchesVersion(version),
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => Err(ProbeError::CasConflict(
                "HEAD changed while releasing reclamation fence".to_string(),
            )),
        }
    }

    async fn validate_selected_packs(
        &self,
        head: &Head,
        metadata: &[arco_core::scoped_storage::ScopedObjectMeta],
    ) -> Result<BTreeSet<String>, ProbeError> {
        let available: BTreeSet<String> =
            metadata.iter().map(|meta| meta.path.to_string()).collect();
        let mut selected = BTreeSet::new();
        for reference in &head.packs {
            if !reference
                .object_id
                .starts_with(ObjectJournalAuthority::PACK_PREFIX)
                || reference.object_id.contains("..")
            {
                return Err(ProbeError::Invariant(
                    "journal pack reference is outside the pack prefix".to_string(),
                ));
            }
            if !available.contains(&reference.object_id) {
                return Err(ProbeError::Invariant(format!(
                    "selected journal pack {} is missing",
                    reference.object_id
                )));
            }
            let pack: Pack =
                serde_json::from_slice(&self.storage.get_raw(&reference.object_id).await?)
                    .map_err(|error| {
                        ProbeError::Invariant(format!("journal pack decoding failed: {error}"))
                    })?;
            validate_pack(&pack)?;
            if pack.digest != reference.digest
                || pack.first_revision != reference.first_revision
                || pack.last_revision != reference.last_revision
            {
                return Err(ProbeError::Invariant(
                    "selected journal pack failed integrity validation".to_string(),
                ));
            }
            selected.insert(reference.object_id.clone());
        }
        Ok(selected)
    }

    async fn list_pack_metadata_bounded(
        &self,
    ) -> Result<Vec<arco_core::scoped_storage::ScopedObjectMeta>, ProbeError> {
        let mut cursor = None;
        let mut objects = Vec::new();
        loop {
            let page = self
                .storage
                .list_page_meta(
                    ObjectJournalAuthority::PACK_PREFIX,
                    cursor.as_deref(),
                    GC_LIST_PAGE_SIZE,
                )
                .await?;
            objects.extend(page.objects);
            if objects.len() > MAX_GC_SCAN_OBJECTS {
                return Err(ProbeError::Backpressure(format!(
                    "GC inventory exceeds {} objects",
                    MAX_GC_SCAN_OBJECTS
                )));
            }
            match page.next_start_after {
                Some(next) => cursor = Some(next),
                None => return Ok(objects),
            }
        }
    }
}

async fn load_stable_object_head(
    storage: &ScopedStorage,
    root: &str,
) -> Result<(Head, String), ProbeError> {
    let before = storage
        .head_raw(ObjectJournalAuthority::HEAD_PATH)
        .await?
        .ok_or_else(|| ProbeError::Invariant("object journal HEAD is missing".to_string()))?;
    let bytes = storage.get_raw(ObjectJournalAuthority::HEAD_PATH).await?;
    let after = storage
        .head_raw(ObjectJournalAuthority::HEAD_PATH)
        .await?
        .ok_or_else(|| ProbeError::Invariant("object journal HEAD disappeared".to_string()))?;
    if before.version != after.version
        || before.size != after.size
        || bytes.len() as u64 != after.size
    {
        return Err(ProbeError::CasConflict(
            "object journal HEAD changed while reading".to_string(),
        ));
    }
    let head: Head = serde_json::from_slice(&bytes)
        .map_err(|error| ProbeError::Invariant(format!("journal HEAD decoding failed: {error}")))?;
    if head.root != root {
        return Err(ProbeError::Invariant(
            "object journal HEAD belongs to another root".to_string(),
        ));
    }
    validate_head_size(&head)?;
    validate_head_shape(&head)?;
    Ok((head, after.version))
}

fn encode<T: Serialize>(value: &T) -> Result<Bytes, ProbeError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|error| ProbeError::Invariant(format!("journal encoding failed: {error}")))
}

impl JournalAuthority {
    /// Creates a new authority and its empty object-store-shaped root.
    pub fn new(root: impl Into<String>, max_inline_entries: usize) -> Result<Self, ProbeError> {
        let root = root.into();
        if max_inline_entries == 0 {
            return Err(ProbeError::Invariant(
                "max_inline_entries must be positive".to_string(),
            ));
        }
        Self::open(
            JournalStore::new(root.clone(), max_inline_entries),
            root,
            max_inline_entries,
        )
    }

    /// Opens another authority handle over the existing object-store-shaped state.
    pub fn open(
        store: JournalStore,
        root: impl Into<String>,
        max_inline_entries: usize,
    ) -> Result<Self, ProbeError> {
        if max_inline_entries == 0 {
            return Err(ProbeError::Invariant(
                "max_inline_entries must be positive".to_string(),
            ));
        }
        let root = root.into();
        {
            let state = store.lock()?;
            if state.head.root != root {
                return Err(ProbeError::Invariant("journal root mismatch".to_string()));
            }
            if state.head.max_inline_entries != max_inline_entries {
                return Err(ProbeError::Invariant(
                    "journal inline limit does not match selected HEAD".to_string(),
                ));
            }
            validate_store_state(&state)?;
        }
        Ok(Self { store, root })
    }

    /// Returns the shared store handle for another deterministic authority handle.
    pub fn store(&self) -> JournalStore {
        self.store.clone()
    }

    /// Returns the selected HEAD summary.
    pub fn head(&self) -> Result<HeadView, ProbeError> {
        let state = self.store.lock()?;
        let selected: BTreeSet<&str> = state
            .head
            .packs
            .iter()
            .map(|pack| pack.object_id.as_str())
            .collect();
        let selected_pack_ids = state
            .head
            .packs
            .iter()
            .map(|pack| pack.object_id.clone())
            .collect();
        let orphan_pack_ids: Vec<String> = state
            .packs
            .keys()
            .filter(|id| !selected.contains(id.as_str()))
            .cloned()
            .collect();
        Ok(HeadView {
            storage_version: state.head_version,
            latest_revision: state.head.latest_revision,
            selected_pack_count: state.head.packs.len(),
            selected_pack_ids,
            gc_epoch: state.head.gc_epoch,
            gc_fenced: state.head.gc_fence.is_some(),
            inline_tail_count: state.head.tail.len(),
            orphan_pack_count: orphan_pack_ids.len(),
            orphan_pack_ids,
        })
    }

    /// Returns the latest exact token selected by HEAD.
    pub fn latest_token(&self) -> Result<RevisionToken, ProbeError> {
        let state = self.store.lock()?;
        Ok(RevisionToken {
            root: self.root.clone(),
            revision: state.head.latest_revision,
            witness: state.head.latest_witness,
        })
    }

    /// Prepares a mutation against the currently observed HEAD.
    pub fn prepare_commit(
        &self,
        request_id: &str,
        changes: Vec<Change>,
    ) -> Result<CommitPlan, ProbeError> {
        validate_mutation(request_id, &changes)?;
        let state = self.store.lock()?;
        validate_selected_history(&state)?;
        if let Some(existing) = find_request(&state, request_id)? {
            if existing.changes != changes {
                return Err(ProbeError::Invariant(format!(
                    "request {request_id} replay changed its payload"
                )));
            }
            return Ok(CommitPlan::Replay(commit_result(
                &self.root, existing, true,
            )));
        }
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if state.head.tail.len() >= state.head.max_inline_entries {
            return Err(ProbeError::Backpressure(format!(
                "HEAD inline tail reached {} entries",
                state.head.max_inline_entries
            )));
        }
        let revision = state
            .head
            .latest_revision
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("revision overflow".to_string()))?;
        let entry = make_entry(revision, request_id, state.head.latest_witness, changes)?;
        let mut new_head = state.head.clone();
        new_head.latest_revision = revision;
        new_head.latest_witness = entry.witness;
        new_head.tail.push(entry);
        validate_head_size(&new_head)?;
        let latest_witness = new_head.latest_witness;
        Ok(CommitPlan::New(Box::new(PreparedCommit {
            store_identity: self.store.identity(),
            root: self.root.clone(),
            expected_head_version: state.head_version,
            expected_witness: state.head.latest_witness,
            expected_gc_epoch: state.head.gc_epoch,
            new_head,
            result: CommitResult {
                token: RevisionToken {
                    root: self.root.clone(),
                    revision,
                    witness: latest_witness,
                },
                duplicate: false,
            },
        })))
    }

    /// Prepares and conditionally publishes one mutation.
    pub fn commit(
        &self,
        request_id: &str,
        changes: Vec<Change>,
    ) -> Result<CommitResult, ProbeError> {
        match self.prepare_commit(request_id, changes)? {
            CommitPlan::New(plan) => self.publish_commit(*plan),
            CommitPlan::Replay(result) => Ok(result),
        }
    }

    /// Publishes a prepared mutation only if the observed HEAD is unchanged.
    pub fn publish_commit(&self, plan: PreparedCommit) -> Result<CommitResult, ProbeError> {
        let mut state = self.store.lock()?;
        validate_plan_identity(plan.store_identity, &plan.root, &self.store, &self.root)?;
        validate_selected_history(&state)?;
        if state.head.gc_epoch != plan.expected_gc_epoch {
            return Err(ProbeError::CasConflict(
                "mutation plan predates journal reclamation fence".to_string(),
            ));
        }
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if state.head_version != plan.expected_head_version
            || state.head.latest_witness != plan.expected_witness
        {
            return Err(ProbeError::CasConflict(
                "HEAD changed after mutation preparation".to_string(),
            ));
        }
        let next_head_version = state
            .head_version
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("HEAD storage version exhausted".to_string()))?;
        state.head = plan.new_head;
        state.head_version = next_head_version;
        Ok(plan.result)
    }

    /// Prepares a pack for the oldest inline entries, without selecting it.
    pub fn prepare_pack(&self, count: usize) -> Result<PreparedPack, ProbeError> {
        if count == 0 {
            return Err(ProbeError::Invariant(
                "pack must contain at least one entry".to_string(),
            ));
        }
        let state = self.store.lock()?;
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if state.head.packs.len() >= MAX_SELECTED_PACKS {
            return Err(ProbeError::Backpressure(
                "selected pack read path reached its bound".to_string(),
            ));
        }
        if state.head.tail.len() < count {
            return Err(ProbeError::Invariant(format!(
                "cannot pack {count} entries from a {}-entry tail",
                state.head.tail.len()
            )));
        }
        let entries = state.head.tail[..count].to_vec();
        let digest = digest(&entries)?;
        let pack = Pack {
            first_revision: entries[0].revision,
            last_revision: entries[count - 1].revision,
            entries,
            digest,
        };
        validate_pack_size(&pack)?;
        Ok(PreparedPack {
            store_identity: self.store.identity(),
            root: self.root.clone(),
            expected_head_version: state.head_version,
            expected_witness: state.head.latest_witness,
            expected_gc_epoch: state.head.gc_epoch,
            prefix_len: count,
            pack,
        })
    }

    /// Publishes a pack object and selects it with one conditional HEAD update.
    pub fn publish_pack(&self, plan: PreparedPack) -> Result<(), ProbeError> {
        let mut state = self.store.lock()?;
        validate_plan_identity(plan.store_identity, &plan.root, &self.store, &self.root)?;
        validate_selected_history(&state)?;
        if state.head.gc_epoch != plan.expected_gc_epoch {
            return Err(ProbeError::CasConflict(
                "pack plan predates journal reclamation fence".to_string(),
            ));
        }
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if state.head_version != plan.expected_head_version
            || state.head.latest_witness != plan.expected_witness
        {
            let id = pack_id(&plan.pack.digest, plan.expected_gc_epoch);
            state.packs.entry(id).or_insert(plan.pack);
            return Err(ProbeError::CasConflict(
                "HEAD changed before pack selection".to_string(),
            ));
        }
        let id = pack_id(&plan.pack.digest, plan.expected_gc_epoch);
        let next_head_version = state
            .head_version
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("HEAD storage version exhausted".to_string()))?;
        state.packs.entry(id.clone()).or_insert(plan.pack.clone());
        let mut new_head = state.head.clone();
        new_head.tail.drain(..plan.prefix_len);
        new_head.packs.push(PackRef {
            first_revision: plan.pack.first_revision,
            last_revision: plan.pack.last_revision,
            object_id: id,
            digest: plan.pack.digest,
        });
        state.head = new_head;
        state.head_version = next_head_version;
        Ok(())
    }

    /// Prepares one immutable pack containing all currently selected entries.
    pub fn prepare_consolidation(&self) -> Result<PreparedConsolidation, ProbeError> {
        let state = self.store.lock()?;
        validate_selected_history(&state)?;
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        if state.head.packs.len() < 2 {
            return Err(ProbeError::Invariant(
                "consolidation requires at least two selected packs".to_string(),
            ));
        }
        let entries = selected_pack_entries(&state)?;
        if entries.is_empty() {
            return Err(ProbeError::Invariant(
                "selected packs are empty".to_string(),
            ));
        }
        let first_revision = entries[0].revision;
        let last_revision = entries[entries.len() - 1].revision;
        let pack = Pack {
            first_revision,
            last_revision,
            digest: digest(&entries)?,
            entries,
        };
        validate_pack_size(&pack)?;
        Ok(PreparedConsolidation {
            store_identity: self.store.identity(),
            root: self.root.clone(),
            expected_head_version: state.head_version,
            expected_witness: state.head.latest_witness,
            expected_gc_epoch: state.head.gc_epoch,
            expected_packs: state.head.packs.clone(),
            pack,
        })
    }

    /// Publishes a consolidation with the same conditional HEAD authority as a normal pack.
    pub fn publish_consolidation(&self, plan: PreparedConsolidation) -> Result<(), ProbeError> {
        let mut state = self.store.lock()?;
        validate_plan_identity(plan.store_identity, &plan.root, &self.store, &self.root)?;
        validate_selected_history(&state)?;
        if state.head.gc_epoch != plan.expected_gc_epoch {
            return Err(ProbeError::CasConflict(
                "consolidation plan predates journal reclamation fence".to_string(),
            ));
        }
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is active".to_string(),
            ));
        }
        let id = pack_id(&plan.pack.digest, plan.expected_gc_epoch);
        if state.head_version != plan.expected_head_version
            || state.head.latest_witness != plan.expected_witness
            || state.head.packs != plan.expected_packs
        {
            state.packs.entry(id).or_insert(plan.pack);
            return Err(ProbeError::CasConflict(
                "HEAD changed before pack consolidation".to_string(),
            ));
        }
        let next_head_version = state
            .head_version
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("HEAD storage version exhausted".to_string()))?;
        state.packs.entry(id.clone()).or_insert(plan.pack.clone());
        state.head.packs = vec![PackRef {
            first_revision: plan.pack.first_revision,
            last_revision: plan.pack.last_revision,
            object_id: id,
            digest: plan.pack.digest,
        }];
        state.head_version = next_head_version;
        Ok(())
    }

    /// Prepares a fail-closed reclamation plan from the currently selected HEAD.
    pub fn prepare_gc(&self) -> Result<PreparedGc, ProbeError> {
        let state = self.store.lock()?;
        validate_selected_history(&state)?;
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is already active".to_string(),
            ));
        }
        let selected: BTreeSet<&str> = state
            .head
            .packs
            .iter()
            .map(|pack| pack.object_id.as_str())
            .collect();
        let candidates: BTreeSet<String> = state
            .packs
            .keys()
            .filter(|object_id| !selected.contains(object_id.as_str()))
            .cloned()
            .collect();
        if candidates.len() > MAX_GC_CANDIDATES {
            return Err(ProbeError::Backpressure(format!(
                "GC candidate set exceeds {} objects",
                MAX_GC_CANDIDATES
            )));
        }
        Ok(PreparedGc {
            store_identity: self.store.identity(),
            root: self.root.clone(),
            expected_head_version: state.head_version,
            expected_witness: state.head.latest_witness,
            expected_gc_epoch: state.head.gc_epoch,
            candidates,
        })
    }

    /// Arms a reclamation fence by advancing HEAD without changing logical history.
    pub fn arm_gc(&self, plan: PreparedGc) -> Result<GcLease, ProbeError> {
        let mut state = self.store.lock()?;
        validate_plan_identity(plan.store_identity, &plan.root, &self.store, &self.root)?;
        validate_selected_history(&state)?;
        if state.head.gc_fence.is_some() {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence is already active".to_string(),
            ));
        }
        if state.head_version != plan.expected_head_version
            || state.head.latest_witness != plan.expected_witness
            || state.head.gc_epoch != plan.expected_gc_epoch
        {
            return Err(ProbeError::CasConflict(
                "HEAD changed before reclamation fence".to_string(),
            ));
        }
        let epoch = state
            .head
            .gc_epoch
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("GC epoch exhausted".to_string()))?;
        state.head.gc_epoch = epoch;
        state.head.gc_fence = Some(GcFence {
            epoch,
            candidates: plan.candidates.iter().cloned().collect(),
        });
        validate_head_size(&state.head)?;
        state.head_version = state
            .head_version
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("HEAD storage version exhausted".to_string()))?;
        Ok(GcLease {
            store_identity: self.store.identity(),
            root: self.root.clone(),
            epoch,
            candidates: plan.candidates,
        })
    }

    /// Deletes one candidate while its reclamation fence is active.
    pub fn delete_gc_candidate(&self, lease: &GcLease, object_id: &str) -> Result<(), ProbeError> {
        let mut state = self.store.lock()?;
        validate_plan_identity(lease.store_identity, &lease.root, &self.store, &self.root)?;
        if state
            .head
            .gc_fence
            .as_ref()
            .is_none_or(|fence| fence.epoch != lease.epoch)
        {
            return Err(ProbeError::CasConflict(
                "reclamation fence is no longer active".to_string(),
            ));
        }
        if !lease.candidates.contains(object_id) {
            return Err(ProbeError::Invariant(
                "object was not in the fenced reclamation plan".to_string(),
            ));
        }
        if state
            .head
            .packs
            .iter()
            .any(|pack| pack.object_id == object_id)
        {
            return Err(ProbeError::Invariant(
                "reclamation plan tried to delete a selected pack".to_string(),
            ));
        }
        state.packs.remove(object_id);
        Ok(())
    }

    /// Releases a reclamation fence after its candidate set has been processed.
    pub fn release_gc(&self, lease: GcLease) -> Result<(), ProbeError> {
        let mut state = self.store.lock()?;
        validate_plan_identity(lease.store_identity, &lease.root, &self.store, &self.root)?;
        if state
            .head
            .gc_fence
            .as_ref()
            .is_none_or(|fence| fence.epoch != lease.epoch)
        {
            return Err(ProbeError::CasConflict(
                "reclamation fence is no longer active".to_string(),
            ));
        }
        if lease
            .candidates
            .iter()
            .any(|object_id| state.packs.contains_key(object_id))
        {
            return Err(ProbeError::Backpressure(
                "cannot release GC while a candidate remains".to_string(),
            ));
        }
        state.head.gc_fence = None;
        validate_head_size(&state.head)?;
        state.head_version = state
            .head_version
            .checked_add(1)
            .ok_or_else(|| ProbeError::Invariant("HEAD storage version exhausted".to_string()))?;
        Ok(())
    }

    /// Deletes one unselected pack object, modeling scoped orphan cleanup.
    pub fn delete_orphan_pack(&self, object_id: &str) -> Result<(), ProbeError> {
        let mut state = self.store.lock()?;
        if state
            .head
            .packs
            .iter()
            .any(|pack| pack.object_id == object_id)
        {
            return Err(ProbeError::Invariant(
                "refused to delete a selected pack".to_string(),
            ));
        }
        state.packs.remove(object_id);
        Ok(())
    }

    /// Corrupts a selected pack for an integrity-failure test.
    pub fn corrupt_selected_pack(&self) -> Result<(), ProbeError> {
        let mut state = self.store.lock()?;
        let id = state
            .head
            .packs
            .first()
            .ok_or_else(|| ProbeError::Invariant("no selected pack".to_string()))?
            .object_id
            .clone();
        state
            .packs
            .get_mut(&id)
            .ok_or_else(|| ProbeError::Invariant("selected pack is missing".to_string()))?
            .digest = [1; 32];
        Ok(())
    }

    /// Reads the exact key/value state at a retained token.
    pub fn read_at(&self, token: &RevisionToken) -> Result<BTreeMap<String, Bytes>, ProbeError> {
        if token.root != self.root {
            return Err(ProbeError::Invariant("revision root mismatch".to_string()));
        }
        let state = self.store.lock()?;
        if token.revision > state.head.latest_revision {
            return Err(ProbeError::Invariant(
                "revision is newer than selected HEAD".to_string(),
            ));
        }
        let entries = selected_entries(&state)?;
        validate_history(
            &entries,
            state.head.latest_revision,
            state.head.latest_witness,
        )?;
        let mut selected_witness = ZERO_WITNESS;
        let mut values = BTreeMap::new();
        let mut reached = token.revision == 0;
        for entry in entries {
            if entry.revision <= token.revision {
                apply_changes(&mut values, &entry.changes);
                selected_witness = entry.witness;
                if entry.revision == token.revision {
                    reached = true;
                }
            }
        }
        if !reached || selected_witness != token.witness {
            return Err(ProbeError::Invariant(
                "revision witness is not selected by HEAD".to_string(),
            ));
        }
        Ok(values)
    }

    /// Reads one exact key at a retained token.
    pub fn read_key(&self, token: &RevisionToken, key: &str) -> Result<Option<Bytes>, ProbeError> {
        Ok(self.read_at(token)?.remove(key))
    }
}

fn selected_entries(state: &StoreState) -> Result<Vec<JournalEntry>, ProbeError> {
    let mut entries = selected_pack_entries(state)?;
    entries.extend(state.head.tail.iter().cloned());
    Ok(entries)
}

fn selected_pack_entries(state: &StoreState) -> Result<Vec<JournalEntry>, ProbeError> {
    let mut entries = Vec::new();
    for reference in &state.head.packs {
        let pack = state.packs.get(&reference.object_id).ok_or_else(|| {
            ProbeError::Invariant(format!("selected pack {} is missing", reference.object_id))
        })?;
        validate_pack(pack)?;
        if pack.digest != reference.digest
            || pack.first_revision != reference.first_revision
            || pack.last_revision != reference.last_revision
        {
            return Err(ProbeError::Invariant(format!(
                "selected pack {} failed integrity validation",
                reference.object_id
            )));
        }
        entries.extend(pack.entries.iter().cloned());
    }
    Ok(entries)
}

fn validate_store_state(state: &StoreState) -> Result<(), ProbeError> {
    if state.head_version == u64::MAX {
        return Err(ProbeError::Invariant(
            "HEAD storage version exhausted".to_string(),
        ));
    }
    if state.head.max_inline_entries == 0 || state.head.tail.len() > state.head.max_inline_entries {
        return Err(ProbeError::Invariant(
            "HEAD inline tail exceeds its persisted bound".to_string(),
        ));
    }
    if state.head.packs.len() > MAX_SELECTED_PACKS {
        return Err(ProbeError::Invariant(
            "selected pack read path exceeds its bound".to_string(),
        ));
    }
    for pack in state.packs.values() {
        validate_pack(pack)?;
    }
    validate_head_size(&state.head)?;
    validate_selected_history(state)
}

fn validate_pack(pack: &Pack) -> Result<(), ProbeError> {
    let first = pack
        .entries
        .first()
        .ok_or_else(|| ProbeError::Invariant("pack must contain an entry".to_string()))?;
    let last = pack
        .entries
        .last()
        .ok_or_else(|| ProbeError::Invariant("pack must contain an entry".to_string()))?;
    if pack.first_revision != first.revision || pack.last_revision != last.revision {
        return Err(ProbeError::Invariant(
            "pack boundaries do not match its entries".to_string(),
        ));
    }
    validate_pack_size(pack)?;
    if digest(&pack.entries)? != pack.digest {
        return Err(ProbeError::Invariant(
            "pack integrity validation failed: digest mismatch".to_string(),
        ));
    }
    Ok(())
}

impl JournalStore {
    fn identity(&self) -> usize {
        Arc::as_ptr(&self.inner) as usize
    }
}

fn validate_plan_identity(
    plan_store_identity: usize,
    plan_root: &str,
    store: &JournalStore,
    root: &str,
) -> Result<(), ProbeError> {
    if plan_store_identity != store.identity() || plan_root != root {
        return Err(ProbeError::Invariant(
            "prepared plan belongs to another journal root".to_string(),
        ));
    }
    Ok(())
}

fn validate_head_size(head: &Head) -> Result<(), ProbeError> {
    let bytes = serde_json::to_vec(head)
        .map_err(|error| ProbeError::Invariant(format!("journal encoding failed: {error}")))?;
    if bytes.len() > MAX_HEAD_BYTES {
        return Err(ProbeError::Backpressure(format!(
            "encoded HEAD is {} bytes, over the {}-byte bound",
            bytes.len(),
            MAX_HEAD_BYTES
        )));
    }
    Ok(())
}

fn validate_head_shape(head: &Head) -> Result<(), ProbeError> {
    if head.format_version != JOURNAL_FORMAT_VERSION {
        return Err(ProbeError::Invariant(format!(
            "unsupported journal HEAD format {}",
            head.format_version
        )));
    }
    if head.max_inline_entries == 0 || head.tail.len() > head.max_inline_entries {
        return Err(ProbeError::Backpressure(
            "HEAD inline tail exceeds its persisted bound".to_string(),
        ));
    }
    if head.packs.len() > MAX_SELECTED_PACKS {
        return Err(ProbeError::Backpressure(
            "selected pack read path exceeds its bound".to_string(),
        ));
    }
    if let Some(fence) = &head.gc_fence {
        if fence.epoch != head.gc_epoch || fence.candidates.len() > MAX_GC_CANDIDATES {
            return Err(ProbeError::Backpressure(
                "journal reclamation fence exceeds its persisted bound".to_string(),
            ));
        }
        if fence.candidates.iter().any(|path| {
            !path.starts_with(ObjectJournalAuthority::PACK_PREFIX) || path.contains("..")
        }) {
            return Err(ProbeError::Invariant(
                "journal reclamation candidate is outside the pack prefix".to_string(),
            ));
        }
    }
    Ok(())
}

fn validate_pack_size(pack: &Pack) -> Result<(), ProbeError> {
    let bytes = serde_json::to_vec(pack)
        .map_err(|error| ProbeError::Invariant(format!("journal encoding failed: {error}")))?;
    if bytes.len() > MAX_PACK_BYTES {
        return Err(ProbeError::Backpressure(format!(
            "encoded pack is {} bytes, over the {}-byte bound",
            bytes.len(),
            MAX_PACK_BYTES
        )));
    }
    Ok(())
}

fn validate_selected_history(state: &StoreState) -> Result<(), ProbeError> {
    let entries = selected_entries(state)?;
    validate_history(
        &entries,
        state.head.latest_revision,
        state.head.latest_witness,
    )
}

fn validate_history(
    entries: &[JournalEntry],
    latest_revision: u64,
    latest_witness: [u8; 32],
) -> Result<(), ProbeError> {
    let mut witness = ZERO_WITNESS;
    for (expected_revision, entry) in (1..).zip(entries) {
        if entry.revision != expected_revision || entry.parent_witness != witness {
            return Err(ProbeError::Invariant(
                "selected journal history is not contiguous".to_string(),
            ));
        }
        if entry.witness != entry_witness(entry)? {
            return Err(ProbeError::Invariant(
                "journal entry witness mismatch".to_string(),
            ));
        }
        witness = entry.witness;
    }
    if entries.len() as u64 != latest_revision || witness != latest_witness {
        return Err(ProbeError::Invariant(
            "selected journal history does not match HEAD".to_string(),
        ));
    }
    Ok(())
}

fn validate_mutation(request_id: &str, changes: &[Change]) -> Result<(), ProbeError> {
    if request_id.is_empty() || changes.is_empty() {
        return Err(ProbeError::Invariant(
            "request id and changes must be non-empty".to_string(),
        ));
    }
    let mut keys = BTreeSet::new();
    for change in changes {
        if change.key().is_empty() || !keys.insert(change.key()) {
            return Err(ProbeError::Invariant(
                "mutation keys must be non-empty and unique".to_string(),
            ));
        }
    }
    Ok(())
}

fn apply_changes(values: &mut BTreeMap<String, Bytes>, changes: &[Change]) {
    for change in changes {
        match change {
            Change::Put { key, value } => {
                values.insert(key.clone(), value.clone());
            }
            Change::Delete { key } => {
                values.remove(key);
            }
        }
    }
}

fn find_request<'a>(
    state: &'a StoreState,
    request_id: &str,
) -> Result<Option<&'a JournalEntry>, ProbeError> {
    for reference in &state.head.packs {
        let pack = state.packs.get(&reference.object_id).ok_or_else(|| {
            ProbeError::Invariant(format!("selected pack {} is missing", reference.object_id))
        })?;
        if let Some(entry) = pack
            .entries
            .iter()
            .find(|entry| entry.request_id == request_id)
        {
            return Ok(Some(entry));
        }
    }
    Ok(state
        .head
        .tail
        .iter()
        .find(|entry| entry.request_id == request_id))
}

fn make_entry(
    revision: u64,
    request_id: &str,
    parent_witness: [u8; 32],
    changes: Vec<Change>,
) -> Result<JournalEntry, ProbeError> {
    let mut entry = JournalEntry {
        revision,
        request_id: request_id.to_string(),
        parent_witness,
        changes,
        witness: ZERO_WITNESS,
    };
    entry.witness = entry_witness(&entry)?;
    Ok(entry)
}

fn entry_witness(entry: &JournalEntry) -> Result<[u8; 32], ProbeError> {
    #[derive(Serialize)]
    struct EntryBody<'a> {
        revision: u64,
        request_id: &'a str,
        parent_witness: [u8; 32],
        changes: &'a [Change],
    }
    digest(&EntryBody {
        revision: entry.revision,
        request_id: &entry.request_id,
        parent_witness: entry.parent_witness,
        changes: &entry.changes,
    })
}

fn digest<T: Serialize>(value: &T) -> Result<[u8; 32], ProbeError> {
    let encoded = serde_json::to_vec(value)
        .map_err(|error| ProbeError::Invariant(format!("journal encoding failed: {error}")))?;
    let digest = Sha256::digest(encoded);
    let mut output = [0; 32];
    output.copy_from_slice(&digest);
    Ok(output)
}

fn pack_id(digest: &[u8; 32], gc_epoch: u64) -> String {
    format!("pack-e{gc_epoch}-{}", hex::encode(digest))
}

fn commit_result(root: &str, entry: &JournalEntry, duplicate: bool) -> CommitResult {
    CommitResult {
        token: RevisionToken {
            root: root.to_string(),
            revision: entry.revision,
            witness: entry.witness,
        },
        duplicate,
    }
}
