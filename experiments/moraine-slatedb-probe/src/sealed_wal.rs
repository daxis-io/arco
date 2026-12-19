//! Opt-in sealed-slot WAL owner for the attached-writer experiment.
//!
//! This module is deliberately narrower than the production catalog authority.
//! It proves the storage protocol needed by an attached writer: immutable
//! create-only slots, a seal at the exact next slot during takeover, and a
//! versioned HEAD claim. It does not change format 9, public `StateToken`
//! resolution, retention, or GC.

use std::collections::BTreeMap;

use arco_core::ScopedStorage;
use arco_core::authority_storage::{AuthorityWritePrecondition, ScopedAuthorityStore};
use arco_core::storage::WriteResult;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ProbeError;
use crate::journal::Change;

const FORMAT_VERSION: u16 = 1;
const HEAD_PATH: &str = "sealed-wal/v1/head.json";
const SLOT_PREFIX: &str = "sealed-wal/v1/slots/";
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_RECORD_BYTES: usize = 256 * 1024;
const MAX_SLOTS: u64 = 1_024;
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
    Seal(WalSeal),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WalHead {
    format_version: u16,
    root: String,
    active_epoch: u64,
    active_claim: String,
    predecessor: Option<Box<EpochLink>>,
}

/// Exact identity returned for one durable WAL record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalToken {
    /// Authority root represented by the token.
    pub root: String,
    /// Writer epoch containing the record.
    pub epoch: String,
    /// Immutable slot containing the record.
    pub slot: u64,
    /// Logical catalog revision represented by the record.
    pub logical_revision: u64,
    /// Authenticated record digest.
    pub digest: [u8; 32],
}

/// Result of a WAL append or idempotent replay.
#[derive(Debug, Clone, PartialEq, Eq)]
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
                    &mut records,
                )
                .await?;
            }
        }
        let selected = records
            .iter()
            .find(|record| record.epoch == token.epoch && record.slot == token.slot)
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
        validate_mutation(request_id, &changes)?;
        if let Some(existing) = self.seen.get(request_id) {
            if existing.changes != changes {
                return Err(ProbeError::Invariant(format!(
                    "request {request_id} replay changed its payload"
                )));
            }
            return Ok(commit_result(&self.root, existing, true));
        }
        if self.next_slot >= MAX_SLOTS {
            return Err(ProbeError::Backpressure(
                "sealed WAL epoch reached its slot bound".to_string(),
            ));
        }
        let record = make_record(
            &self.root,
            &self.epoch,
            self.next_slot,
            self.predecessor_digest,
            self.next_revision,
            request_id,
            changes,
        )?;
        let path = slot_path(&self.epoch, self.next_slot);
        let bytes = encode(&WalSlot::Data(Box::new(record.clone())))?;
        if bytes.len() > MAX_RECORD_BYTES {
            return Err(ProbeError::Backpressure(
                "sealed WAL record exceeds its byte bound".to_string(),
            ));
        }
        match self
            .store
            .put(&path, bytes, AuthorityWritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => {
                self.advance(record.clone());
                Ok(commit_result(&self.root, &record, false))
            }
            WriteResult::PreconditionFailed { .. } => {
                let existing = read_slot(&self.store, &path).await?.ok_or_else(|| {
                    ProbeError::CasConflict("sealed WAL slot disappeared".to_string())
                })?;
                match existing {
                    WalSlot::Data(existing) if *existing == record => {
                        let existing = *existing;
                        self.advance(existing.clone());
                        Ok(commit_result(&self.root, &existing, true))
                    }
                    WalSlot::Seal(_) => Err(ProbeError::CasConflict(
                        "sealed WAL writer was fenced during append".to_string(),
                    )),
                    WalSlot::Data(_) => Err(ProbeError::CasConflict(
                        "sealed WAL slot belongs to another mutation".to_string(),
                    )),
                }
            }
        }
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

    fn advance(&mut self, record: WalRecord) {
        self.predecessor_digest = record.record_digest;
        self.next_slot += 1;
        self.next_revision += 1;
        self.seen.insert(record.request_id.clone(), record);
    }
}

fn make_record(
    root: &str,
    epoch: &str,
    slot: u64,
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
    predecessor_digest: [u8; 32],
) -> Result<(), ProbeError> {
    if record.root != root
        || record.epoch != epoch
        || record.slot != slot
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
                validate_record(&record, &head.root, &epoch, slot, predecessor_digest)?;
                predecessor_digest = record.record_digest;
                last_revision = record.logical_revision;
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

async fn load_epoch_records(
    store: &ScopedAuthorityStore,
    root: &str,
    epoch: &str,
    mut predecessor_digest: [u8; 32],
    mut revision: u64,
    last_slot: Option<u64>,
    output: &mut Vec<WalRecord>,
) -> Result<([u8; 32], u64), ProbeError> {
    if let Some(last_slot) = last_slot {
        for slot in 0..=last_slot {
            let path = slot_path(epoch, slot);
            let Some(WalSlot::Data(record)) = read_slot(store, &path).await? else {
                return Err(ProbeError::Invariant(
                    "sealed WAL data prefix is incomplete".to_string(),
                ));
            };
            validate_record(&record, root, epoch, slot, predecessor_digest)?;
            if record.logical_revision <= revision {
                return Err(ProbeError::Invariant(
                    "sealed WAL revisions are not increasing".to_string(),
                ));
            }
            predecessor_digest = record.record_digest;
            revision = record.logical_revision;
            output.push(*record);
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
    let head: WalHead = serde_json::from_slice(&bytes).map_err(|error| {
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
    Ok((head, after.version))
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
