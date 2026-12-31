//! Distributed lock implementation for Tier 1 catalog operations.
//!
//! This module provides a distributed lock using cloud object storage
//! as the coordination point. It uses:
//! - **CAS (Compare-and-Swap)**: Atomic acquisition via preconditioned writes
//! - **TTL (Time-to-Live)**: Automatic expiry to prevent deadlocks
//! - **Retry with backoff**: Handles transient conflicts gracefully
//!
//! # How It Works
//!
//! 1. Lock acquisition writes a lock file with the holder's ID and expiry time
//! 2. The write uses `DoesNotExist` precondition - only one writer can succeed
//! 3. If lock exists, check if expired - if so, take it over
//! 4. Lock release expires the lock record in place, preserving its fencing sequence
//!
//! # Example
//!
//! ```rust,ignore
//! let lock = DistributedLock::new(storage.clone(), "catalog.lock");
//!
//! // Acquire lock with 30s TTL and 5 retries
//! let guard = lock.acquire(Duration::from_secs(30), 5).await?;
//!
//! // Critical section - only one holder at a time
//! // ... update catalog ...
//!
//! // Release lock (or drop guard for automatic release)
//! guard.release().await?;
//! ```

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use uuid::Uuid;

use crate::error::{Error, Result};
use crate::publish::{FencingToken, PermitIssuer};
use crate::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};

mod workspaces;

use workspaces::WorkspaceAppends;
pub use workspaces::{WorkspaceAppend, is_settled};

/// Borrowed metadata returned by bounded lock I/O.
#[derive(Debug, Clone, Copy)]
pub enum LockResponseMetadata<'a> {
    /// Metadata returned by a HEAD call.
    Head(&'a ObjectMeta),
    /// Metadata returned by a conditional PUT, including a failed precondition.
    Write(&'a WriteResult),
}

type MetadataObserver<'a> = dyn FnMut(LockResponseMetadata<'_>) -> Result<()> + Send + 'a;

/// Default lock TTL (30 seconds).
pub const DEFAULT_LOCK_TTL: Duration = Duration::from_secs(30);

/// Default maximum retry attempts for lock acquisition.
pub const DEFAULT_MAX_RETRIES: u32 = 5;

/// Base backoff duration for retries.
const BACKOFF_BASE: Duration = Duration::from_millis(100);

/// Maximum backoff duration.
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Attempts to resolve unconfirmed renewals before reporting the outcome as unknown.
const SETTLE_ATTEMPTS: usize = 3;

/// Operation recorded when an operator force-breaks a lock.
const FORCE_BREAK_OPERATION: &str = "force-break";

/// Lock file contents.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LockInfo {
    /// Unique lock holder ID.
    pub holder_id: String,

    /// When the lock expires.
    pub expires_at: DateTime<Utc>,

    /// When the lock was acquired.
    pub acquired_at: DateTime<Utc>,

    /// Sequence number for distributed fencing, increasing while the record is retained.
    ///
    /// This value is incremented on each lock acquisition and provides the
    /// fencing token that allows detection of stale lock holders.
    #[serde(default)]
    pub sequence_number: u64,

    /// Optional description of the operation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
}

impl LockInfo {
    /// Creates a new lock info with the given holder ID, TTL, and sequence number.
    #[must_use]
    pub fn new(holder_id: impl Into<String>, ttl: Duration, sequence_number: u64) -> Self {
        let now = crate::wall_clock();
        Self {
            holder_id: holder_id.into(),
            expires_at: now
                + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)),
            acquired_at: now,
            sequence_number,
            operation: None,
        }
    }

    /// Returns whether this lock has expired.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        crate::wall_clock() >= self.expires_at
    }

    /// Returns the remaining TTL, or zero if expired.
    #[must_use]
    pub fn remaining_ttl(&self) -> Duration {
        let remaining = self.expires_at - crate::wall_clock();
        let millis = remaining.num_milliseconds();
        if millis <= 0 {
            Duration::ZERO
        } else {
            Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LockRecord {
    #[serde(flatten)]
    info: LockInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acquisition_id: Option<Uuid>,
    #[serde(
        default,
        deserialize_with = "workspaces::lenient",
        skip_serializing_if = "Option::is_none"
    )]
    workspaces: Option<Box<WorkspaceAppends>>,
}

impl LockRecord {
    fn parse(bytes: &[u8]) -> Result<Self> {
        let mut record: Self = serde_json::from_slice(bytes).map_err(|error| Error::Internal {
            message: format!("parse lock: {error}"),
        })?;
        let sequence = record.info.sequence_number;
        record.workspaces = record.workspaces.filter(|workspaces| {
            bytes.len() <= BOUNDED_LOCK_RECORD_BYTES && workspaces.is_consistent(sequence)
        });
        Ok(record)
    }

    fn append_of(&self, workspace: Option<&str>) -> Option<WorkspaceAppend> {
        self.workspaces.as_ref()?.get(workspace?)
    }

    fn is_live_acquisition(&self, sequence: u64, acquisition_id: Option<Uuid>) -> bool {
        self.acquisition_id == acquisition_id
            && self.info.sequence_number == sequence
            && !self.info.is_expired()
    }

    fn expire(&mut self, operation: Option<String>) {
        self.info.expires_at = crate::wall_clock() - chrono::Duration::seconds(1);
        self.info.operation = operation;
    }
}

/// A lock record as one workspace sees it.
#[derive(Debug, Clone)]
pub struct WorkspaceLockInfo {
    /// The shared record.
    pub info: LockInfo,
    /// What the record knows about this workspace, or `None` if it knows nothing.
    pub append: Option<WorkspaceAppend>,
}

/// What a releasing holder can say about its own workspace.
#[derive(Debug, Clone, Copy)]
enum Closing {
    /// Nothing. An open entry stays open.
    Unconfirmed,
    /// Everything this acquisition appended is published.
    Published,
    /// This acquisition appended nothing, so the preceding entry still holds.
    Unappended,
    /// An append-free acquisition moved the published epoch from this one to its own.
    Republished(u64),
}

/// A renewal that storage confirmed while its period was still running.
#[derive(Debug, Clone)]
pub struct ConfirmedRenewal {
    /// The exact stored record.
    pub info: LockInfo,
    /// Monotonic end of the period, measured from when this renewal was sent.
    ///
    /// The recorded expiry is stamped at the same moment on the wall clock. Use the
    /// earlier of the two, because either clock can be wrong on its own.
    pub deadline: Instant,
}

impl ConfirmedRenewal {
    // Refuse at once when either clock has passed the end. A later step back of the wall
    // clock must not turn a late confirmation into a live period.
    fn timely(info: LockInfo, deadline: Instant) -> Result<Self> {
        if Instant::now() >= deadline || info.is_expired() {
            return Err(Error::PreconditionFailed {
                message: "lock renewal was confirmed after its period ended".into(),
            });
        }
        Ok(Self { info, deadline })
    }
}

/// A renewal PUT that can still take effect.
struct UnconfirmedRenewal {
    body: Bytes,
    deadline: Instant,
}

/// A distributed lock backed by object storage.
///
/// Uses CAS operations to ensure only one writer can hold the lock at a time.
pub struct DistributedLock<S: StorageBackend + ?Sized> {
    storage: Arc<S>,
    lock_path: String,
    holder_id: String,
    bounded_records: bool,
    acquisition_identity: bool,
    /// Boxed so that locks without it, and the futures holding them, stay small.
    tracking: Option<Box<LockTracking>>,
}

/// The workspace a lock is taken for.
#[derive(Debug, Clone)]
struct LockTracking {
    /// Hashed workspace identity.
    key: String,
    append_free: bool,
}

/// What a guard knows about its workspace's entry.
#[derive(Debug, Clone)]
struct GuardTracking {
    key: String,
    /// The entry in the record this acquisition replaced.
    preceding: Option<WorkspaceAppend>,
    closing: Closing,
}

// Manual Clone implementation to avoid requiring S: Clone
// (Arc<S> can be cloned regardless of whether S is Clone)
impl<S: StorageBackend + ?Sized> Clone for DistributedLock<S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            lock_path: self.lock_path.clone(),
            holder_id: self.holder_id.clone(),
            bounded_records: self.bounded_records,
            acquisition_identity: self.acquisition_identity,
            tracking: self.tracking.clone(),
        }
    }
}

impl<S: StorageBackend + ?Sized> DistributedLock<S> {
    /// Creates a new distributed lock.
    ///
    /// Each lock instance gets a unique holder ID for identification.
    #[must_use]
    pub fn new(storage: Arc<S>, lock_path: impl Into<String>) -> Self {
        Self {
            storage,
            lock_path: lock_path.into(),
            holder_id: crate::fresh_nonce().to_string(),
            bounded_records: false,
            acquisition_identity: false,
            tracking: None,
        }
    }

    /// Records in the shared lock which workspace each acquisition may append to.
    ///
    /// Every acquisition marks the workspace open in the same write that takes the lock,
    /// so a holder that dies leaves it open. [`LockGuard::release_published`] and
    /// [`LockGuard::release_unappended`] close it. Entries of other workspaces are kept.
    /// The record holds a hash, not the names.
    ///
    /// A lock built without this drops all entries when it acquires, as older binaries do.
    /// So does storage that does not support reading a body and its version from one
    /// response.
    ///
    /// On a store that repeats version tokens, a deleted record that is restored with
    /// identical bytes cannot be told from one that never changed. Whoever restores a
    /// record must remove `workspaces` from it.
    #[must_use]
    pub fn with_workspace_appends(mut self, tenant: &str, workspace: &str) -> Self {
        self.tracking = Some(Box::new(LockTracking {
            key: workspaces::key(tenant, workspace),
            append_free: false,
        }));
        self
    }

    /// Persists a fresh acquisition ID on each successful acquisition of this lock.
    ///
    /// All writers for a path must support the field and opt in to get identity
    /// on every lease. Older writers can read these records but can strip the
    /// field when rewriting them. Identity verification then fails closed.
    #[must_use]
    pub fn with_acquisition_identity(mut self) -> Self {
        self.acquisition_identity = true;
        self
    }

    fn workspace_key(&self) -> Option<&str> {
        self.tracking.as_ref().map(|tracking| tracking.key.as_str())
    }

    fn guard_tracking(&self, preceding: Option<WorkspaceAppend>) -> Option<Box<GuardTracking>> {
        self.tracking.as_ref().map(|tracking| {
            Box::new(GuardTracking {
                key: tracking.key.clone(),
                preceding,
                closing: Closing::Unconfirmed,
            })
        })
    }

    fn new_record(
        &self,
        ttl: Duration,
        sequence: u64,
        operation: Option<String>,
        workspaces: Option<Box<WorkspaceAppends>>,
    ) -> LockRecord {
        let mut info = LockInfo::new(&self.holder_id, ttl, sequence);
        info.operation = operation;
        LockRecord {
            info,
            acquisition_id: self.acquisition_identity.then(Uuid::new_v4),
            workspaces: self.tracking.as_ref().and_then(|tracking| {
                if tracking.append_free {
                    return workspaces;
                }
                let mut workspaces = workspaces.unwrap_or_default();
                let open = WorkspaceAppend {
                    sequence,
                    published: false,
                };
                workspaces.set(&tracking.key, Some(open));
                Some(workspaces)
            }),
        }
    }

    /// Restricts lock records to 64 KiB and uses length-plus-one range probes.
    ///
    /// Returned guards require explicit release. Dropping a guard leaves expiry
    /// to its TTL, avoiding background I/O outside the caller's request budget.
    #[must_use]
    pub fn with_bounded_records(mut self) -> Self {
        self.bounded_records = true;
        self
    }

    /// Returns the holder ID for this lock instance.
    #[must_use]
    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    /// Attempts to acquire the lock with the given TTL.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be acquired after all retries.
    pub async fn acquire(&self, ttl: Duration, max_retries: u32) -> Result<LockGuard<S>> {
        self.acquire_with_operation(ttl, max_retries, None).await
    }

    /// Acquires the lock for work that appends nothing, such as a capability refresh.
    ///
    /// The workspace is not marked open, even if the holder dies. The returned guard
    /// cannot be used where appending code requires a [`LockGuard`].
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be acquired after all retries.
    pub async fn acquire_append_free(
        &self,
        ttl: Duration,
        max_retries: u32,
    ) -> Result<AppendFreeGuard<S>> {
        let mut lock = self.clone();
        if let Some(tracking) = &mut lock.tracking {
            tracking.append_free = true;
        }
        lock.acquire(ttl, max_retries).await.map(AppendFreeGuard)
    }

    /// Attempts to acquire the lock with operation description.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be acquired after all retries.
    pub async fn acquire_with_operation(
        &self,
        ttl: Duration,
        max_retries: u32,
        operation: Option<String>,
    ) -> Result<LockGuard<S>> {
        self.acquire_inner(ttl, max_retries, operation, None).await
    }

    async fn acquire_inner(
        &self,
        ttl: Duration,
        max_retries: u32,
        operation: Option<String>,
        mut observer: Option<&mut MetadataObserver<'_>>,
    ) -> Result<LockGuard<S>> {
        // Reject caller payloads before retry clones or JSON escaping allocate.
        // The encoded check below still enforces the complete record ceiling.
        if self.bounded_records
            && let Some(operation) = &operation
        {
            check_lock_record_size(true, operation.len().max(1))?;
        }
        let mut attempts = 0;
        let mut backoff = BACKOFF_BASE;

        loop {
            match self
                .try_acquire(ttl, operation.clone(), &mut observer)
                .await
            {
                Ok(guard) => return Ok(guard),
                Err(LockError::AlreadyHeld(holder)) => {
                    attempts += 1;
                    if attempts >= max_retries {
                        return Err(Error::LockContended {
                            holder,
                            retries: max_retries,
                        });
                    }

                    // Exponential backoff with jitter
                    let jitter = Duration::from_millis(rand_jitter());
                    let delay = backoff.min(BACKOFF_MAX) + jitter;
                    tokio::time::sleep(delay).await;
                    backoff = backoff.saturating_mul(2);
                }
                Err(LockError::Storage(e)) => return Err(e),
            }
        }
    }

    /// Acquires a bounded-record lock, charging returned HEAD and PUT metadata before its next I/O.
    ///
    /// The caller admits operation and range ceilings before calling. The
    /// observer charges actual metadata ownership and may stop acquisition.
    ///
    /// # Errors
    ///
    /// Rejects an unbounded lock, observer rejection, or acquisition failure.
    pub async fn acquire_with_operation_observing_metadata(
        &self,
        ttl: Duration,
        max_retries: u32,
        operation: Option<String>,
        observer: &mut MetadataObserver<'_>,
    ) -> Result<LockGuard<S>> {
        if !self.bounded_records {
            return Err(Error::InvalidInput(
                "metadata observation requires bounded lock records".into(),
            ));
        }
        self.acquire_inner(ttl, max_retries, operation, Some(observer))
            .await
    }

    /// Attempts to acquire the lock once (no retries).
    async fn try_acquire(
        &self,
        ttl: Duration,
        operation: Option<String>,
        observer: &mut Option<&mut MetadataObserver<'_>>,
    ) -> std::result::Result<LockGuard<S>, LockError> {
        // First, try to create lock with DoesNotExist precondition
        // New locks start with sequence_number = 1
        let record = self.new_record(ttl, 1, operation.clone(), None);

        let lock_bytes = Bytes::from(serde_json::to_vec(&record).map_err(|e| {
            LockError::Storage(Error::Internal {
                message: format!("serialize lock: {e}"),
            })
        })?);

        check_lock_record_size(self.bounded_records, lock_bytes.len())
            .map_err(LockError::Storage)?;
        let result = self
            .storage
            .put(&self.lock_path, lock_bytes, WritePrecondition::DoesNotExist)
            .await
            .map_err(LockError::Storage)?;
        if let Some(observer) = observer.as_deref_mut() {
            observer(LockResponseMetadata::Write(&result)).map_err(LockError::Storage)?;
        }
        match result {
            WriteResult::Success { version } => {
                return Ok(LockGuard {
                    storage: self.storage.clone(),
                    lock_path: self.lock_path.clone(),
                    holder_id: self.holder_id.clone(),
                    version,
                    fencing_token: FencingToken::new(1),
                    acquisition_id: record.acquisition_id,
                    unconfirmed_renewals: Vec::new(),
                    confirms_renewals: false,
                    released: false,
                    bounded_records: self.bounded_records,
                    tracking: self.guard_tracking(None),
                });
            }
            WriteResult::PreconditionFailed { .. } => {
                // Lock exists - check if expired
            }
        }

        self.take_over_expired(ttl, operation, observer, None).await
    }

    /// Acquires a released lock only if its fencing sequence still matches the observed cut.
    ///
    /// Every acquisition counts, whichever workspace made it. See
    /// [`Self::try_acquire_settled`] for the other rule.
    ///
    /// A missing, held, changed, or exhausted lock returns `None`.
    /// The sequence alone can recur after loss of the lock record.
    ///
    /// # Errors
    /// Returns an error if the lock record cannot be read or written.
    pub async fn try_acquire_after(
        &self,
        ttl: Duration,
        sequence: u64,
    ) -> Result<Option<LockGuard<S>>> {
        match self
            .take_over_expired(ttl, None, &mut None, Some(Preceding::Exactly(sequence)))
            .await
        {
            Ok(guard) => Ok(Some(guard)),
            Err(LockError::AlreadyHeld(_)) => Ok(None),
            Err(LockError::Storage(error)) => Err(error),
        }
    }

    /// Like [`Self::try_acquire_after`], but acquisitions that cannot have appended to this
    /// workspace since its published `epoch` do not count, as decided by [`is_settled`].
    ///
    /// Without [`Self::with_workspace_appends`], both are the same.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock record cannot be read or written.
    pub async fn try_acquire_settled(
        &self,
        ttl: Duration,
        epoch: u64,
    ) -> Result<Option<LockGuard<S>>> {
        match self
            .take_over_expired(ttl, None, &mut None, Some(Preceding::Settled(epoch)))
            .await
        {
            Ok(guard) => Ok(Some(guard)),
            Err(LockError::AlreadyHeld(_)) => Ok(None),
            Err(LockError::Storage(error)) => Err(error),
        }
    }

    /// Reads the record and the version of those exact bytes, for a workspace-tracking lock.
    ///
    /// The map, the sequence and the CAS token must describe one record. On a store that
    /// repeats version tokens, separate requests can mix two. An adapter that does not
    /// support a body-bound read keeps the lock but loses the map. Its sequence can still
    /// go down on such a store, as for a lock without tracking. Other errors propagate.
    async fn read_tracked(&self) -> Result<Option<(LockRecord, ObjectMeta)>> {
        match read_bound(self.storage.as_ref(), &self.lock_path, self.read_limit()).await {
            Ok((bytes, meta)) => return Ok(Some((LockRecord::parse(&bytes)?, meta))),
            Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => return Ok(None),
            Err(Error::UnsupportedOperation { .. }) => {}
            Err(error) => return Err(error),
        }
        let Some(meta) = self.storage.head(&self.lock_path).await? else {
            return Ok(None);
        };
        let record = read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records);
        Ok(record.await?.map(|mut record| {
            record.workspaces = None;
            (record, meta)
        }))
    }

    const fn read_limit(&self) -> usize {
        tracked_read_limit(self.bounded_records)
    }

    async fn take_over_expired(
        &self,
        ttl: Duration,
        operation: Option<String>,
        observer: &mut Option<&mut MetadataObserver<'_>>,
        expected: Option<Preceding>,
    ) -> std::result::Result<LockGuard<S>, LockError> {
        // Lock exists, check if we can take it over.
        let (meta, existing) = if self.tracking.is_some() {
            let read = Box::pin(self.read_tracked()).await;
            let Some((record, meta)) = read.map_err(LockError::Storage)? else {
                return Err(LockError::AlreadyHeld("race".into()));
            };
            if let Some(observer) = observer.as_deref_mut() {
                observer(LockResponseMetadata::Head(&meta)).map_err(LockError::Storage)?;
            }
            (meta, Some(record))
        } else {
            // CRITICAL: Get version FIRST, then read contents. If another writer takes
            // over between HEAD and GET, we either see its live lock or the CAS fails.
            // Only a store that repeats version tokens can break this, when the exact
            // record that HEAD saw is deleted and restored around the GET.
            let meta = self
                .storage
                .head(&self.lock_path)
                .await
                .map_err(LockError::Storage)?;

            let Some(meta) = meta else {
                // Lock disappeared between our DoesNotExist check and now - retry
                return Err(LockError::AlreadyHeld("race".into()));
            };

            if let Some(observer) = observer.as_deref_mut() {
                observer(LockResponseMetadata::Head(&meta)).map_err(LockError::Storage)?;
            }
            let existing = read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records)
                .await
                .map_err(LockError::Storage)?;
            (meta, existing)
        };

        let preceding = existing
            .as_ref()
            .and_then(|record| record.append_of(self.workspace_key()));
        match existing.map(|record| (record.info, record.workspaces)) {
            Some((info, workspaces))
                if info.is_expired()
                    && expected.is_none_or(|expected| {
                        info.sequence_number < u64::MAX
                            && match expected {
                                Preceding::Exactly(sequence) => info.sequence_number == sequence,
                                Preceding::Settled(epoch) => {
                                    is_settled(preceding, info.sequence_number, epoch)
                                }
                            }
                    }) =>
            {
                // Expired lock - try to take it over using the version read above.
                // Increment the sequence number for distributed fencing.
                let new_sequence = info.sequence_number.checked_add(1).ok_or_else(|| {
                    LockError::Storage(Error::PreconditionFailed {
                        message: "lock fencing sequence exhausted".into(),
                    })
                })?;
                let record = self.new_record(ttl, new_sequence, operation, workspaces);

                let new_lock_bytes = Bytes::from(serde_json::to_vec(&record).map_err(|e| {
                    LockError::Storage(Error::Internal {
                        message: format!("serialize lock: {e}"),
                    })
                })?);

                check_lock_record_size(self.bounded_records, new_lock_bytes.len())
                    .map_err(LockError::Storage)?;
                // If another writer took over after our read, the CAS fails and we retry.
                let result = self
                    .storage
                    .put(
                        &self.lock_path,
                        new_lock_bytes,
                        WritePrecondition::MatchesVersion(meta.version),
                    )
                    .await
                    .map_err(LockError::Storage)?;
                if let Some(observer) = observer.as_deref_mut() {
                    observer(LockResponseMetadata::Write(&result)).map_err(LockError::Storage)?;
                }
                match result {
                    WriteResult::Success { version } => Ok(LockGuard {
                        storage: self.storage.clone(),
                        lock_path: self.lock_path.clone(),
                        holder_id: self.holder_id.clone(),
                        version,
                        fencing_token: FencingToken::new(new_sequence),
                        acquisition_id: record.acquisition_id,
                        unconfirmed_renewals: Vec::new(),
                        confirms_renewals: false,
                        released: false,
                        bounded_records: self.bounded_records,
                        tracking: self.guard_tracking(preceding),
                    }),
                    WriteResult::PreconditionFailed { .. } => {
                        // Someone else took it or lock changed - retry
                        Err(LockError::AlreadyHeld("unknown".into()))
                    }
                }
            }
            Some((info, _)) => Err(LockError::AlreadyHeld(info.holder_id)),
            None => {
                // Lock disappeared after HEAD - retry from start
                Err(LockError::AlreadyHeld("race".into()))
            }
        }
    }

    /// Forcefully breaks an existing lock (admin operation).
    ///
    /// # Warning
    ///
    /// This should only be used for recovery when a lock is known to be stale
    /// but hasn't expired (e.g., crashed holder with long TTL).
    ///
    /// The record is expired in place via CAS rather than deleted. This
    /// preserves its fencing sequence so the next holder always outranks the
    /// holder being broken. With [`Self::with_workspace_appends`], workspace entries are
    /// kept too if the storage supports body-bound reads, and the broken holder's entry
    /// stays open, because it may have appended. Otherwise they are dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be broken. A concurrent record
    /// change returns [`Error::PreconditionFailed`] and is safe to retry.
    pub async fn force_break(&self) -> Result<()> {
        // Bind the sequence decision to the version used for the CAS, matching
        // the acquisition ordering.
        let (mut record, meta) = if self.tracking.is_some() {
            let Some(read) = Box::pin(self.read_tracked()).await? else {
                return Ok(());
            };
            read
        } else {
            let Some(meta) = self.storage.head(&self.lock_path).await? else {
                return Ok(());
            };
            let Some(mut record) =
                read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records).await?
            else {
                return Ok(());
            };
            record.workspaces = None;
            (record, meta)
        };

        record.expire(Some(FORCE_BREAK_OPERATION.to_string()));
        let broken_bytes =
            Bytes::from(
                serde_json::to_vec(&record).map_err(|error| Error::Internal {
                    message: format!("serialize broken lock: {error}"),
                })?,
            );

        check_lock_record_size(self.bounded_records, broken_bytes.len())?;
        match self
            .storage
            .put(
                &self.lock_path,
                broken_bytes,
                WritePrecondition::MatchesVersion(meta.version),
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => Err(Error::PreconditionFailed {
                message: "lock changed while force-breaking it".into(),
            }),
        }
    }

    /// Checks if the lock is currently held (regardless of holder).
    ///
    /// # Errors
    ///
    /// Returns an error if the lock state could not be read.
    pub async fn is_locked(&self) -> Result<bool> {
        Ok(self
            .read_lock_info()
            .await?
            .is_some_and(|info| !info.is_expired()))
    }

    /// Reads the current lock info without acquiring the lock.
    ///
    /// Intended for validation by infrastructure components (e.g., sync compactor).
    /// For identity-based fencing, use [`Self::is_current_acquisition`].
    ///
    /// # Errors
    ///
    /// Returns an error if the lock state could not be read.
    pub async fn read_lock_info(&self) -> Result<Option<LockInfo>> {
        Ok(
            read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records)
                .await?
                .map(|record| record.info),
        )
    }

    /// Reads the current lock info with what it records about this lock's workspace.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock state could not be read.
    pub async fn read_workspace_lock_info(&self) -> Result<Option<WorkspaceLockInfo>> {
        Ok(
            read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records)
                .await?
                .map(|record| WorkspaceLockInfo {
                    append: record.append_of(self.workspace_key()),
                    info: record.info,
                }),
        )
    }

    /// Checks that the observed record is live and matches the expected acquisition.
    ///
    /// Pass the sequence and ID captured from the original acquisition. A missing
    /// or legacy record returns `false`. The lease can change after this read.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock state could not be read or decoded.
    pub async fn is_current_acquisition(
        &self,
        sequence: u64,
        acquisition_id: Uuid,
    ) -> Result<bool> {
        Ok(self
            .observe_acquisition(sequence, acquisition_id)
            .await?
            .is_some_and(|info| !info.is_expired()))
    }

    /// Reads the record of the expected acquisition, whether it is live or expired.
    ///
    /// Returns `None` when the record is missing or belongs to another acquisition.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock state could not be read or decoded.
    pub async fn observe_acquisition(
        &self,
        sequence: u64,
        acquisition_id: Uuid,
    ) -> Result<Option<LockInfo>> {
        Ok(
            read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records)
                .await?
                .filter(|record| {
                    record.acquisition_id == Some(acquisition_id)
                        && record.info.sequence_number == sequence
                })
                .map(|record| record.info),
        )
    }
}

#[cfg(feature = "sync-compaction")]
/// Creates a permit issuer from a validated fencing token for sync compaction.
///
/// # Safety
///
/// Callers MUST validate `sequence_number` against the current lock state before
/// calling this function. This API is intentionally feature-gated to limit its use.
#[must_use]
pub fn sync_compact_permit_issuer(lock_path: &str, sequence_number: u64) -> PermitIssuer {
    PermitIssuer::from_validated_token(FencingToken::new(sequence_number), lock_path)
}

/// RAII guard for a held lock.
///
/// The lock is automatically released when the guard is dropped.
pub struct LockGuard<S: StorageBackend + ?Sized> {
    storage: Arc<S>,
    lock_path: String,
    holder_id: String,
    /// Opaque version token for CAS operations (multi-cloud compatible).
    version: String,
    /// Fencing token from lock acquisition (for distributed fencing).
    fencing_token: FencingToken,
    acquisition_id: Option<Uuid>,
    /// Renewals whose outcome is unknown. All of them are conditional on `version`,
    /// so at most one can land, and none can once the stored version changes.
    unconfirmed_renewals: Vec<UnconfirmedRenewal>,
    /// Set once this guard has sent a confirmed renewal. Release then settles them.
    confirms_renewals: bool,
    released: bool,
    bounded_records: bool,
    tracking: Option<Box<GuardTracking>>,
}

/// A held lock whose holder promised to append nothing.
///
/// Code that appends takes a [`LockGuard`], and this type does not give one out:
///
/// ```compile_fail
/// use arco_core::lock::{AppendFreeGuard, LockGuard};
/// use arco_core::storage::MemoryBackend;
///
/// fn append_under(_: LockGuard<MemoryBackend>) {}
/// fn misuse(guard: AppendFreeGuard<MemoryBackend>) {
///     append_under(guard);
/// }
/// ```
pub struct AppendFreeGuard<S: StorageBackend + ?Sized>(LockGuard<S>);

impl<S: StorageBackend + ?Sized> AppendFreeGuard<S> {
    /// Returns the fencing token for this lock acquisition.
    #[must_use]
    pub fn fencing_token(&self) -> FencingToken {
        self.0.fencing_token()
    }

    /// Releases the lock.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be released.
    pub async fn release(self) -> Result<()> {
        self.0.release().await
    }

    /// Releases the lock after this acquisition moved the workspace's published epoch
    /// from `previous_epoch` to its own fencing sequence.
    ///
    /// A workspace that was settled at `previous_epoch` stays settled at the new epoch.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be released.
    pub async fn release_republished(self, previous_epoch: u64) -> Result<()> {
        self.0
            .release_as(Closing::Republished(previous_epoch))
            .await
    }
}

impl<S: StorageBackend + ?Sized> LockGuard<S> {
    /// Returns the holder ID for this lock.
    #[must_use]
    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    /// Returns the current storage version, updated after each successful renewal.
    #[must_use]
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Returns the fencing token for this lock acquisition.
    ///
    /// The sequence increases across acquisitions while the lock record is retained.
    #[must_use]
    pub fn fencing_token(&self) -> FencingToken {
        self.fencing_token
    }

    /// Returns the persisted ID of this acquisition, if identity was enabled.
    #[must_use]
    pub fn acquisition_id(&self) -> Option<Uuid> {
        self.acquisition_id
    }

    /// Returns a permit issuer for this lock.
    ///
    /// The issuer can be used to create publish permits that carry the
    /// fencing token from this lock acquisition.
    #[must_use]
    pub fn permit_issuer(&self) -> PermitIssuer {
        PermitIssuer::from_validated_token(self.fencing_token, &self.lock_path)
    }

    /// Returns what the replaced record knew about this workspace, for [`is_settled`].
    #[must_use]
    pub fn preceding_append(&self) -> Option<WorkspaceAppend> {
        self.tracking.as_ref()?.preceding
    }

    /// Releases the lock and records that everything appended under it is published.
    ///
    /// Call this only after every append of this acquisition became visible.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be released.
    pub async fn release_published(self) -> Result<()> {
        self.release_as(Closing::Published).await
    }

    /// Releases the lock and restores the workspace's preceding entry.
    ///
    /// Call this only if this acquisition never started an append.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be released.
    pub async fn release_unappended(self) -> Result<()> {
        self.release_as(Closing::Unappended).await
    }

    async fn release_as(mut self, closing: Closing) -> Result<()> {
        if let Some(tracking) = &mut self.tracking {
            tracking.closing = closing;
        }
        self.release().await
    }

    /// Applies what this holder can say about its workspace to its own record.
    fn close(&self, record: &mut LockRecord) {
        let Some(tracking) = &self.tracking else {
            return;
        };
        let sequence = self.fencing_token.sequence();
        let key = tracking.key.as_str();
        let own = record.append_of(Some(key));
        let (Some(workspaces), Some(own)) = (&mut record.workspaces, own) else {
            return;
        };
        let published = Some(WorkspaceAppend {
            sequence,
            published: true,
        });
        let is_open = !own.published && own.sequence == sequence;
        match tracking.closing {
            Closing::Published if is_open => workspaces.set(key, published),
            Closing::Unappended if is_open => workspaces.set(key, tracking.preceding),
            Closing::Republished(epoch) if own.published && own.sequence == epoch => {
                workspaces.set(key, published);
            }
            _ => {}
        }
    }

    /// Explicitly releases the lock.
    ///
    /// The workspace's entry stays as it is, so an acquisition that may have appended
    /// stays open.
    ///
    /// This is called automatically on drop, but calling explicitly
    /// allows handling release errors.
    ///
    /// After [`Self::renew_confirmed`], release also adopts an unresolved renewal or
    /// makes it unable to land, so it cannot revive the released lease.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be released.
    pub async fn release(mut self) -> Result<()> {
        self.do_release(None).await
    }

    /// Releases a bounded lock while charging returned PUT metadata.
    ///
    /// # Errors
    ///
    /// Rejects an unbounded guard, observer rejection, or release failure.
    pub async fn release_observing_metadata(
        mut self,
        observer: &mut MetadataObserver<'_>,
    ) -> Result<()> {
        if !self.bounded_records {
            return Err(Error::InvalidInput(
                "metadata observation requires bounded lock records".into(),
            ));
        }
        self.do_release(Some(observer)).await
    }

    /// Internal release implementation.
    ///
    /// Uses CAS to write an expired lock record instead of unconditional delete.
    /// This prevents deleting a new holder's lock if takeover happened between
    /// our ownership check and the release operation.
    async fn do_release(&mut self, observer: Option<&mut MetadataObserver<'_>>) -> Result<()> {
        if self.released {
            return Ok(());
        }
        if self.confirms_renewals {
            // Only unbounded guards renew this way, so there is no observer to charge.
            self.release_renewed().await?;
            self.released = true;
            return Ok(());
        }

        let record = if self.tracking.is_some() {
            Box::pin(self.read_own()).await?
        } else {
            read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records).await?
        };
        if let Some(mut record) = record
            && record.info.holder_id == self.holder_id
            && (self.acquisition_id.is_none()
                || record.is_live_acquisition(self.fencing_token.sequence(), self.acquisition_id))
        {
            record.expire(None);
            self.close(&mut record);
            let expired_bytes =
                Bytes::from(serde_json::to_vec(&record).map_err(|e| Error::Internal {
                    message: format!("serialize expired lock: {e}"),
                })?);

            check_lock_record_size(self.bounded_records, expired_bytes.len())?;
            // CAS write with our version - if another holder took over,
            // this fails and we leave their lock intact.
            //
            // On Success: Leave the expired record in place - next acquire
            // will overwrite it. Deleting here would race: new holder could
            // acquire between our CAS and delete.
            //
            // On PreconditionFailed: Another holder took over - don't touch
            // their lock. This is expected in takeover scenarios.
            let result = self
                .storage
                .put(
                    &self.lock_path,
                    expired_bytes,
                    WritePrecondition::MatchesVersion(self.version.clone()),
                )
                .await?;
            if let Some(observer) = observer {
                observer(LockResponseMetadata::Write(&result))?;
            }
        }

        self.released = true;
        Ok(())
    }

    /// Reads the record at this guard's version. If the adapter does not support a
    /// body-bound read, the map may belong to another version, so it is dropped.
    async fn read_own(&self) -> Result<Option<LockRecord>> {
        let limit = tracked_read_limit(self.bounded_records);
        match read_bound(self.storage.as_ref(), &self.lock_path, limit).await {
            Ok((bytes, meta)) if meta.version == self.version => {
                LockRecord::parse(&bytes).map(Some)
            }
            Ok(_) | Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => Ok(None),
            Err(Error::UnsupportedOperation { .. }) => {
                let record =
                    read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records);
                Ok(record.await?.map(|mut record| {
                    record.workspaces = None;
                    record
                }))
            }
            Err(error) => Err(error),
        }
    }

    /// Renews a bounded-record lock, charging returned HEAD and PUT metadata before further I/O.
    ///
    /// # Errors
    ///
    /// Rejects an unbounded guard, observer rejection, or a lost lease.
    pub async fn extend_observing_metadata(
        &mut self,
        additional_ttl: Duration,
        observer: &mut MetadataObserver<'_>,
    ) -> Result<()> {
        if !self.bounded_records {
            return Err(Error::InvalidInput(
                "metadata observation requires bounded lock records".into(),
            ));
        }
        self.extend_inner(additional_ttl, Some(observer)).await
    }

    /// Extends the lock TTL.
    ///
    /// This is useful for long-running operations that need to hold
    /// the lock longer than initially expected.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock is no longer held by this guard.
    pub async fn extend(&mut self, additional_ttl: Duration) -> Result<()> {
        self.extend_inner(additional_ttl, None).await
    }

    async fn extend_inner(
        &mut self,
        additional_ttl: Duration,
        mut observer: Option<&mut MetadataObserver<'_>>,
    ) -> Result<()> {
        // Read the version first, then the contents, and bind the renewal to
        // that earlier version with CAS. Reading the contents first would let a
        // stale holder overwrite a newer owner if takeover happened before HEAD.
        let meta = self
            .storage
            .head(&self.lock_path)
            .await?
            .ok_or_else(|| Error::NotFound(self.lock_path.clone()))?;
        if let Some(observer) = observer.as_deref_mut() {
            observer(LockResponseMetadata::Head(&meta))?;
        }
        let mut record = if self.tracking.is_some() {
            let own = Box::pin(self.read_own()).await?;
            own.ok_or_else(|| Error::PreconditionFailed {
                message: "lock lease is expired or held by a different owner".into(),
            })?
        } else {
            read_lock(self.storage.as_ref(), &self.lock_path, self.bounded_records)
                .await?
                .ok_or_else(|| Error::NotFound(self.lock_path.clone()))?
        };

        if meta.version != self.version
            || record.info.holder_id != self.holder_id
            || !record.is_live_acquisition(self.fencing_token.sequence(), self.acquisition_id)
        {
            return Err(Error::PreconditionFailed {
                message: "lock lease is expired or held by a different owner".into(),
            });
        }

        record.info.expires_at = crate::wall_clock()
            + chrono::Duration::from_std(additional_ttl).unwrap_or(chrono::Duration::seconds(30));
        let lock_bytes = Bytes::from(serde_json::to_vec(&record).map_err(|e| Error::Internal {
            message: format!("serialize lock: {e}"),
        })?);

        check_lock_record_size(self.bounded_records, lock_bytes.len())?;
        let result = self
            .storage
            .put(
                &self.lock_path,
                lock_bytes,
                WritePrecondition::MatchesVersion(meta.version),
            )
            .await?;
        if let Some(observer) = observer {
            observer(LockResponseMetadata::Write(&result))?;
        }
        match result {
            WriteResult::Success { version } => {
                self.version = version;
                Ok(())
            }
            WriteResult::PreconditionFailed { .. } => Err(Error::PreconditionFailed {
                message: "lock modified by another holder".into(),
            }),
        }
    }

    /// Renews this acquisition and returns the record storage confirmed.
    ///
    /// Unlike [`Self::extend`], a lost or misreported reply is resolved by one
    /// body-bound read. The renewal counts only if the current record is the exact
    /// body this guard sent, at a new version, and is still live. A renewal never
    /// acquires: the sequence and acquisition ID stay fixed.
    ///
    /// If an earlier unconfirmed renewal turns out to have landed, that renewal is the
    /// result and no new one is sent. Its deadline can then be closer than `ttl`.
    ///
    /// A PUT with an unknown outcome can take effect after this call returns, even if a
    /// later read shows the old record. The guard keeps tracking it until
    /// [`Self::settle_renewals`], a later renewal, or release resolves it. Dropping the
    /// call does not retract a PUT that was already sent.
    ///
    /// # Errors
    ///
    /// Returns [`Error::PreconditionFailed`] or [`Error::NotFound`] when the lease is
    /// expired, replaced, or missing, or when the confirmation arrives after the
    /// renewed period. Returns [`Error::InvalidInput`] for a guard without an
    /// acquisition identity or with bounded records, and
    /// [`Error::UnsupportedOperation`] when storage can reuse version tokens. After any
    /// other error the outcome is unconfirmed and the last confirmed period still holds.
    pub async fn renew_confirmed(&mut self, ttl: Duration) -> Result<ConfirmedRenewal> {
        let (mut record, landed) = self.confirm_record().await?;
        if let Some(deadline) = landed {
            // Report this evidence now. Another renewal could fail and lose it.
            return ConfirmedRenewal::timely(record.info, deadline);
        }
        let ttl = chrono::Duration::from_std(ttl).map_or(DEFAULT_LOCK_TTL, |_| ttl);
        // Both clocks start before the PUT. Delivery time must not lengthen the period.
        let deadline = Instant::now() + ttl;
        record.info.expires_at = crate::wall_clock()
            + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        let body = Bytes::from(serde_json::to_vec(&record).map_err(|e| Error::Internal {
            message: format!("serialize lock: {e}"),
        })?);
        check_lock_record_size(true, body.len())?;

        // Record the attempt first, so a dropped call leaves it resolvable.
        self.confirms_renewals = true;
        self.unconfirmed_renewals.push(UnconfirmedRenewal {
            body: body.clone(),
            deadline,
        });
        let failure = match self
            .storage
            .put(
                &self.lock_path,
                body,
                WritePrecondition::MatchesVersion(self.version.clone()),
            )
            .await
        {
            Ok(WriteResult::Success { version }) => {
                self.version = version;
                self.unconfirmed_renewals.clear();
                return ConfirmedRenewal::timely(record.info, deadline);
            }
            // A store can report a conflict with its own applied write, or refuse a
            // write whose precondition still holds. The read below tells them apart.
            Ok(WriteResult::PreconditionFailed { .. }) => {
                Error::storage("lock renewal was refused while the lease is unchanged")
            }
            Err(error) => error,
        };
        match self.confirm_record().await? {
            (record, Some(deadline)) => ConfirmedRenewal::timely(record.info, deadline),
            (_, None) => Err(failure),
        }
    }

    /// Confirms this acquisition is live, adopting an unconfirmed renewal that landed.
    ///
    /// This does not stop an unresolved renewal from landing later.
    /// Use [`Self::settle_renewals`] for that.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::renew_confirmed`].
    pub async fn confirm(&mut self) -> Result<LockInfo> {
        Ok(self.confirm_record().await?.0.info)
    }

    /// Confirms this acquisition is live with no renewal left that can still land.
    ///
    /// Returns the renewal this call confirmed, or `None` if none was unresolved.
    ///
    /// An unresolved renewal is adopted if it landed. Otherwise a new renewal replaces
    /// the version it is conditional on, which storage never reuses. The number of
    /// attempts is bounded.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::renew_confirmed`]. After an unconfirmed
    /// outcome, an earlier renewal can still land and the guard still tracks it.
    pub async fn settle_renewals(&mut self, ttl: Duration) -> Result<Option<ConfirmedRenewal>> {
        let mut failure = Error::storage("lock renewal is unresolved");
        for _ in 0..SETTLE_ATTEMPTS {
            let error = match self.confirm_record().await {
                Ok((record, Some(deadline))) => {
                    return ConfirmedRenewal::timely(record.info, deadline).map(Some);
                }
                Ok(_) if self.unconfirmed_renewals.is_empty() => return Ok(None),
                Ok(_) => match self.renew_confirmed(ttl).await {
                    Ok(renewal) => return Ok(Some(renewal)),
                    Err(error) => error,
                },
                Err(error) => error,
            };
            if !matches!(error, Error::Storage { .. }) {
                return Err(error);
            }
            failure = error;
        }
        Err(failure)
    }

    /// Reads the record with its version, and the adopted attempt's deadline if one landed.
    async fn confirm_record(&mut self) -> Result<(LockRecord, Option<Instant>)> {
        if self.acquisition_id.is_none() || self.bounded_records {
            return Err(Error::InvalidInput(
                "confirmed renewal requires an unbounded guard with an acquisition identity".into(),
            ));
        }
        if !self.storage.has_non_reusable_version_cas() {
            return Err(Error::UnsupportedOperation {
                operation: "confirmed lock renewal",
            });
        }
        let (bytes, version, record) = self.read_versioned().await?;
        if !self.owns(&record) {
            return Err(Error::PreconditionFailed {
                message: "lock lease is held by a different owner".into(),
            });
        }
        let mut landed = None;
        if version != self.version {
            landed = self.sent_renewal(&bytes);
            if landed.is_none() {
                return Err(Error::PreconditionFailed {
                    message: "lock record is not a renewal this guard sent".into(),
                });
            }
            // Adopt the version even if the period is over. Cleanup depends on it.
            self.version = version;
            self.unconfirmed_renewals.clear();
        }
        if record.info.is_expired() || landed.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(Error::PreconditionFailed {
                message: "lock lease is expired".into(),
            });
        }
        Ok((record, landed))
    }

    fn owns(&self, record: &LockRecord) -> bool {
        record.info.holder_id == self.holder_id
            && record.acquisition_id == self.acquisition_id
            && record.info.sequence_number == self.fencing_token.sequence()
    }

    fn sent_renewal(&self, body: &Bytes) -> Option<Instant> {
        self.unconfirmed_renewals
            .iter()
            .find(|attempt| attempt.body == *body)
            .map(|attempt| attempt.deadline)
    }

    async fn read_versioned(&self) -> Result<(Bytes, String, LockRecord)> {
        let (bytes, meta) = read_bound(
            self.storage.as_ref(),
            &self.lock_path,
            BOUNDED_LOCK_RECORD_BYTES,
        )
        .await?;
        let record = LockRecord::parse(&bytes)?;
        Ok((bytes, meta.version, record))
    }

    /// Expires this acquisition so that neither a renewal nor a clock step can revive it.
    ///
    /// Every unconfirmed renewal is conditional on `self.version`. Seeing any other
    /// version, or replacing that one, proves they cannot land anymore. An expired
    /// record is still replaced, because the wall clock can step back. Other
    /// acquisitions are only read.
    async fn release_renewed(&self) -> Result<()> {
        let mut failure = Error::storage("lock release is unresolved");
        for _ in 0..SETTLE_ATTEMPTS {
            let (bytes, version, mut record) = match self.read_versioned().await {
                Ok(read) => read,
                Err(Error::NotFound(_) | Error::ResourceNotFound { .. }) => return Ok(()),
                Err(error) => {
                    failure = error;
                    continue;
                }
            };
            if !self.owns(&record) {
                return Ok(());
            }
            if version != self.version && self.sent_renewal(&bytes).is_none() {
                if record.info.is_expired() {
                    return Ok(());
                }
                return Err(Error::PreconditionFailed {
                    message: "lock record is not a renewal this guard sent".into(),
                });
            }
            record.expire(None);
            record.info.expires_at = DateTime::UNIX_EPOCH;
            self.close(&mut record);
            let body = Bytes::from(serde_json::to_vec(&record).map_err(|e| Error::Internal {
                message: format!("serialize expired lock: {e}"),
            })?);
            match self
                .storage
                .put(
                    &self.lock_path,
                    body,
                    WritePrecondition::MatchesVersion(version),
                )
                .await
            {
                Ok(WriteResult::Success { .. }) => return Ok(()),
                // A renewal, a successor, or this release landed. Read again to see which.
                Ok(WriteResult::PreconditionFailed { .. }) => {}
                Err(error) => failure = error,
            }
        }
        Err(failure)
    }
}

impl LockGuard<crate::ScopedStorage> {
    /// Deletes one exact object in memory while this lease and all witnesses match.
    ///
    /// The lease, witness checks, and delete share one backend critical section.
    /// A missing witness version requires the corresponding object to be absent.
    ///
    /// # Errors
    ///
    /// Rejects unsupported storage, invalid paths, or an unreadable lease.
    #[doc(hidden)]
    pub fn delete_memory_if_versions_match(
        &self,
        path: &str,
        version: &str,
        witnesses: &[(&str, Option<&str>)],
    ) -> Result<bool> {
        self.storage.delete_memory_if_versions_match(
            path,
            version,
            (&self.lock_path, &self.version),
            witnesses,
        )
    }
}

impl<S: StorageBackend + ?Sized> Drop for LockGuard<S> {
    fn drop(&mut self) {
        if !self.released && !self.bounded_records {
            // Best-effort async release in destructor.
            // In practice, prefer calling release() explicitly.
            //
            // Guard against panic when dropped outside a Tokio runtime
            // (e.g., during shutdown or in non-async contexts).
            // If no runtime, TTL will handle eventual cleanup.
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                // No runtime available - rely on TTL for cleanup
                return;
            };

            if self.confirms_renewals {
                // A dropped renewal may already be on its way to storage.
                let unsettled = Self {
                    storage: self.storage.clone(),
                    lock_path: self.lock_path.clone(),
                    holder_id: self.holder_id.clone(),
                    version: self.version.clone(),
                    fencing_token: self.fencing_token,
                    acquisition_id: self.acquisition_id,
                    unconfirmed_renewals: std::mem::take(&mut self.unconfirmed_renewals),
                    confirms_renewals: true,
                    // This is the last attempt. Its own drop must not start another.
                    released: true,
                    bounded_records: false,
                    tracking: self.tracking.clone(),
                };
                handle.spawn(async move {
                    let _ = unsettled.release_renewed().await;
                });
                return;
            }

            let storage = self.storage.clone();
            let path = self.lock_path.clone();
            let holder = self.holder_id.clone();
            let version = self.version.clone();
            let sequence = self.fencing_token.sequence();
            let acquisition_id = self.acquisition_id;

            let tracked = self.tracking.is_some();

            handle.spawn(async move {
                // Write expired record via CAS - same approach as do_release().
                // Avoids race where delete could remove a new holder's lock.
                let bound = if tracked {
                    match read_bound(storage.as_ref(), &path, tracked_read_limit(false)).await {
                        Ok(read) => Some(read),
                        Err(Error::UnsupportedOperation { .. }) => None,
                        // Separate reads could mix two records. The TTL ends the lease.
                        Err(_) => return,
                    }
                } else {
                    None
                };
                let has_map = bound.is_some();
                let read = match bound {
                    Some((data, meta)) => Some((data, meta.version)),
                    None => match storage.head(&path).await {
                        Ok(Some(meta)) if meta.version == version => storage
                            .get(&path)
                            .await
                            .ok()
                            .map(|data| (data, meta.version)),
                        _ => None,
                    },
                };
                if let Some((data, read_version)) = read
                    && read_version == version
                    && let Ok(mut record) = LockRecord::parse(&data)
                    && record.info.holder_id == holder
                    && (acquisition_id.is_none()
                        || record.is_live_acquisition(sequence, acquisition_id))
                {
                    record.expire(None);
                    if !has_map {
                        record.workspaces = None;
                    }
                    if let Ok(bytes) = serde_json::to_vec(&record) {
                        let _ = storage
                            .put(
                                &path,
                                Bytes::from(bytes),
                                WritePrecondition::MatchesVersion(version),
                            )
                            .await;
                    }
                }
            });
        }
    }
}

const BOUNDED_LOCK_RECORD_BYTES: usize = 64 * 1024;

fn check_lock_record_size(bounded: bool, size: usize) -> Result<()> {
    if bounded && (size == 0 || size > BOUNDED_LOCK_RECORD_BYTES) {
        return Err(Error::InvalidInput("lock record exceeds 64 KiB".into()));
    }
    Ok(())
}

/// A lock without bounded records reads any size, as [`read_lock`] does.
/// [`LockRecord::parse`] ignores the map of a record over the bound.
const fn tracked_read_limit(bounded: bool) -> usize {
    if bounded {
        BOUNDED_LOCK_RECORD_BYTES
    } else {
        u32::MAX as usize
    }
}

/// Reads the record and the metadata of those exact bytes from one response.
async fn read_bound<S: StorageBackend + ?Sized>(
    storage: &S,
    path: &str,
    limit: usize,
) -> Result<(Bytes, ObjectMeta)> {
    let (bytes, meta) = storage.get_bounded_with_meta(path, limit).await?;
    if matches!(meta.version.trim(), "" | "*") || meta.size != bytes.len() as u64 {
        return Err(Error::storage("lock read returned unusable metadata"));
    }
    Ok((bytes, meta))
}

async fn read_lock<S: StorageBackend + ?Sized>(
    storage: &S,
    path: &str,
    bounded: bool,
) -> Result<Option<LockRecord>> {
    let bytes = if bounded {
        let probe_end = BOUNDED_LOCK_RECORD_BYTES as u64 + 1;
        storage.get_range(path, 0..probe_end).await
    } else {
        storage.get(path).await
    };
    let bytes = match bytes {
        Ok(bytes) => bytes,
        Err(Error::NotFound(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    check_lock_record_size(bounded, bytes.len())?;
    LockRecord::parse(&bytes).map(Some)
}

/// What a conditional acquisition requires of the record it replaces.
#[derive(Clone, Copy)]
enum Preceding {
    Exactly(u64),
    Settled(u64),
}

/// Internal lock acquisition errors.
enum LockError {
    AlreadyHeld(String),
    Storage(Error),
}

/// Generates random jitter for backoff (0-50ms).
fn rand_jitter() -> u64 {
    // Simple linear congruential generator for jitter
    // (avoids full rand dependency for this simple case)
    use std::time::SystemTime;
    let seed = u64::from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
    );
    seed % 50
}

/// Path constants for lock files.
///
/// These align with [`ScopedStorage`](crate::ScopedStorage) path helpers.
pub mod paths {
    /// Lock file for the catalog domain (Tier 1) operations.
    pub const CATALOG_LOCK: &str = "locks/catalog.lock.json";

    /// Lock file prefix for asset-level locks (future use).
    pub const ASSET_LOCK_PREFIX: &str = "locks/assets/";
}

#[cfg(test)]
mod workspace_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::ops::Range;
    use std::sync::Mutex;

    use tokio::sync::Notify;

    use crate::storage::MemoryBackend;

    #[tokio::test]
    async fn memory_conditional_delete_requires_current_lease_and_versions() {
        let storage = Arc::new(
            crate::ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")
                .expect("scope"),
        );
        let lock = DistributedLock::new(storage.clone(), "lock");
        let guard = lock
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("lease");
        let put = async |path, value| {
            let WriteResult::Success { version } = storage
                .put_raw(path, Bytes::from_static(value), WritePrecondition::None)
                .await
                .expect("put")
            else {
                panic!("unconditional put");
            };
            version
        };
        let old = put("pin", b"old").await;
        let current = put("pin", b"new").await;
        let epoch = put("epoch", b"claimed").await;
        assert!(
            !guard
                .delete_memory_if_versions_match("pin", &old, &[])
                .expect("compare")
        );
        assert!(
            !guard
                .delete_memory_if_versions_match("pin", &current, &[("epoch", None)])
                .expect("compare")
        );
        assert_eq!(
            storage.get_raw("pin").await.expect("replacement"),
            b"new"[..]
        );

        lock.force_break().await.expect("break old lease");
        let successor = lock
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("successor lease");
        let witness = [("epoch", Some(epoch.as_str()))];
        assert!(
            !guard
                .delete_memory_if_versions_match("pin", &current, &witness)
                .expect("compare")
        );
        assert!(
            successor
                .delete_memory_if_versions_match("pin", &current, &witness)
                .expect("delete")
        );
        assert!(
            !successor
                .delete_memory_if_versions_match("pin", &current, &witness)
                .expect("absent")
        );

        let unsupported = Arc::new(
            crate::ScopedStorage::new(
                Arc::new(PauseAfterGetBackend::default()),
                "tenant",
                "workspace",
            )
            .expect("scope"),
        );
        let unsupported_guard = DistributedLock::new(unsupported, "lock")
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("lease");
        assert!(matches!(
            unsupported_guard.delete_memory_if_versions_match("pin", &current, &[]),
            Err(Error::UnsupportedOperation { .. })
        ));
    }

    #[derive(Debug, Default)]
    struct PauseAfterGetBackend {
        inner: MemoryBackend,
        unbounded_gets: std::sync::atomic::AtomicUsize,
        ranges: Mutex<Vec<Range<u64>>>,
        pause_path: Mutex<Option<String>>,
        get_reached: Notify,
        resume_get: Notify,
    }

    impl PauseAfterGetBackend {
        fn pause_after_next_get(&self, path: impl Into<String>) {
            *self.pause_path.lock().expect("pause path") = Some(path.into());
        }

        async fn wait_for_paused_get(&self) {
            self.get_reached.notified().await;
        }

        fn resume_paused_get(&self) {
            self.resume_get.notify_one();
        }
    }

    #[async_trait::async_trait]
    impl StorageBackend for PauseAfterGetBackend {
        async fn get(&self, path: &str) -> Result<Bytes> {
            self.unbounded_gets
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let bytes = self.inner.get(path).await?;
            let should_pause = {
                let mut pause_path = self.pause_path.lock().expect("pause path");
                if pause_path.as_deref() == Some(path) {
                    pause_path.take();
                    true
                } else {
                    false
                }
            };
            if should_pause {
                self.get_reached.notify_one();
                self.resume_get.notified().await;
            }
            Ok(bytes)
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
            self.ranges.lock().expect("ranges").push(range.clone());
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> Result<WriteResult> {
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn bounded_lock_head_admission_stops_before_range_or_cas() {
        let backend = Arc::new(PauseAfterGetBackend::default());
        let lock = DistributedLock::new(backend.clone(), "observed.lock").with_bounded_records();
        let expired = LockInfo::new("previous", Duration::ZERO, 1);
        backend
            .inner
            .put(
                "observed.lock",
                Bytes::from(serde_json::to_vec(&expired).expect("expired")),
                WritePrecondition::None,
            )
            .await
            .expect("fixture");
        let mut heads = 0;
        let denied = lock
            .acquire_with_operation_observing_metadata(
                Duration::from_secs(30),
                5,
                None,
                &mut |metadata| {
                    if matches!(metadata, LockResponseMetadata::Write(_)) {
                        return Ok(());
                    }
                    heads += 1;
                    Err(Error::InvalidInput("metadata budget exhausted".into()))
                },
            )
            .await;
        assert!(
            matches!(denied, Err(Error::InvalidInput(_))),
            "HEAD admission must stop acquisition"
        );
        assert_eq!(heads, 1);
        assert!(backend.ranges.lock().expect("ranges").is_empty());
        let mut guard = lock
            .acquire_with_operation_observing_metadata(
                Duration::from_secs(30),
                5,
                None,
                &mut |metadata| {
                    if matches!(metadata, LockResponseMetadata::Write(_)) {
                        return Ok(());
                    }
                    heads += 1;
                    Ok(())
                },
            )
            .await
            .expect("admitted acquire");
        assert_eq!(heads, 2);
        let before = backend.ranges.lock().expect("ranges").len();
        assert!(
            guard
                .extend_observing_metadata(Duration::from_secs(30), &mut |metadata| {
                    if matches!(metadata, LockResponseMetadata::Write(_)) {
                        return Ok(());
                    }
                    heads += 1;
                    Err(Error::InvalidInput("metadata budget exhausted".into()))
                })
                .await
                .is_err()
        );
        assert_eq!(heads, 3);
        assert_eq!(backend.ranges.lock().expect("ranges").len(), before);
        guard
            .extend_observing_metadata(Duration::from_secs(30), &mut |metadata| {
                if matches!(metadata, LockResponseMetadata::Write(_)) {
                    return Ok(());
                }
                heads += 1;
                Ok(())
            })
            .await
            .expect("admitted renewal");
        assert_eq!(heads, 4);
        guard.release().await.expect("release");
        let fresh = DistributedLock::new(backend, "fresh.lock").with_bounded_records();
        let guard = fresh
            .acquire_with_operation_observing_metadata(
                Duration::from_secs(30),
                5,
                None,
                &mut |metadata| {
                    if matches!(metadata, LockResponseMetadata::Write(_)) {
                        return Ok(());
                    }
                    panic!("uncontended acquisition performs no HEAD");
                },
            )
            .await
            .expect("fresh acquire");
        guard.release().await.expect("fresh release");
    }

    #[tokio::test]
    async fn bounded_lock_records_cover_takeover_renewal_release_and_drop() {
        use std::sync::atomic::Ordering;
        let backend = Arc::new(PauseAfterGetBackend::default());
        let lock = DistributedLock::new(backend.clone(), "bounded.lock").with_bounded_records();
        let mut guard = lock
            .acquire(Duration::from_secs(30), 5)
            .await
            .expect("first acquire");
        guard.extend(Duration::from_secs(30)).await.expect("renew");
        guard.release().await.expect("release");
        let guard = lock
            .acquire(Duration::from_secs(30), 5)
            .await
            .expect("takeover expired record");
        assert_eq!(
            backend.unbounded_gets.load(Ordering::Relaxed),
            0,
            "bounded lock must never read a whole object"
        );
        assert_eq!(
            backend.ranges.lock().expect("ranges").as_slice(),
            &[0..65537, 0..65537, 0..65537]
        );
        let before = backend.ranges.lock().expect("ranges").len();
        drop(guard);
        tokio::task::yield_now().await;
        assert_eq!(
            backend.ranges.lock().expect("ranges").len(),
            before,
            "dropped bounded guards expire by TTL without unaccounted background I/O"
        );
        assert_eq!(backend.unbounded_gets.load(Ordering::Relaxed), 0);
        let mut oversized = LockInfo::new("old", Duration::ZERO, 1);
        oversized.operation = Some("x".repeat(65536));
        backend
            .inner
            .put(
                "oversized.lock",
                Bytes::from(serde_json::to_vec(&oversized).expect("oversized JSON")),
                WritePrecondition::None,
            )
            .await
            .expect("fixture");
        assert!(
            DistributedLock::new(backend.clone(), "oversized.lock")
                .with_bounded_records()
                .acquire(Duration::from_secs(30), 5)
                .await
                .is_err()
        );
        assert_eq!(backend.unbounded_gets.load(Ordering::Relaxed), 0);
        assert!(
            backend
                .ranges
                .lock()
                .expect("ranges")
                .iter()
                .all(|range| range == &(0..65537))
        );
    }

    #[tokio::test]
    async fn try_acquire_after_missing_record_does_not_create_one() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock");

        assert!(
            lock.try_acquire_after(Duration::from_secs(30), 0)
                .await
                .expect("missing lock is a clean CAS loss")
                .is_none()
        );
        assert!(backend.head("test.lock").await.expect("head").is_none());
    }

    #[tokio::test]
    async fn acquire_against_a_held_lock_reports_contention_not_a_failed_precondition() {
        let backend = Arc::new(MemoryBackend::new());
        let holder = DistributedLock::new(backend.clone(), "test.lock")
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire holder");
        let contender = DistributedLock::new(backend, "test.lock");

        let Err(error) = contender.acquire(Duration::from_secs(30), 1).await else {
            panic!("a held lock must refuse the contender");
        };
        assert!(
            matches!(&error, Error::LockContended { retries: 1, holder } if !holder.is_empty()),
            "unexpected error: {error:?}"
        );
        assert!(error.to_string().starts_with("lock held by "));
        holder.release().await.expect("release holder");
    }

    #[tokio::test]
    async fn try_acquire_after_held_lock_returns_none() {
        let backend = Arc::new(MemoryBackend::new());
        let holder = DistributedLock::new(backend.clone(), "test.lock")
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire holder");
        let contender = DistributedLock::new(backend, "test.lock");

        assert!(
            contender
                .try_acquire_after(Duration::from_secs(30), holder.fencing_token().sequence())
                .await
                .expect("held lock is a clean CAS loss")
                .is_none()
        );
        holder.release().await.expect("release holder");
    }

    #[tokio::test]
    async fn try_acquire_after_mismatched_sequence_preserves_record() {
        let backend = Arc::new(MemoryBackend::new());
        let holder = DistributedLock::new(backend.clone(), "test.lock")
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire holder");
        holder.release().await.expect("release holder");
        let before = backend.get("test.lock").await.expect("released record");

        assert!(
            DistributedLock::new(backend.clone(), "test.lock")
                .try_acquire_after(Duration::from_secs(30), 0)
                .await
                .expect("mismatched sequence is a clean CAS loss")
                .is_none()
        );
        assert_eq!(
            backend.get("test.lock").await.expect("current record"),
            before
        );
    }

    #[tokio::test]
    async fn try_acquire_after_max_sequence_preserves_record() {
        let backend = Arc::new(MemoryBackend::new());
        let expired = LockInfo::new("previous", Duration::ZERO, u64::MAX);
        let bytes = Bytes::from(serde_json::to_vec(&expired).expect("serialize lock"));
        backend
            .put("test.lock", bytes.clone(), WritePrecondition::None)
            .await
            .expect("fixture");

        assert!(
            DistributedLock::new(backend.clone(), "test.lock")
                .try_acquire_after(Duration::from_secs(30), u64::MAX)
                .await
                .expect("maximum sequence is a clean CAS loss")
                .is_none()
        );
        assert_eq!(
            backend.get("test.lock").await.expect("current record"),
            bytes
        );
    }

    #[tokio::test]
    async fn try_acquire_after_cas_loss_preserves_concurrent_record() {
        let backend = Arc::new(PauseAfterGetBackend::default());
        let expired = LockInfo::new("previous", Duration::ZERO, 7);
        backend
            .inner
            .put(
                "test.lock",
                Bytes::from(serde_json::to_vec(&expired).expect("serialize lock")),
                WritePrecondition::None,
            )
            .await
            .expect("fixture");
        backend.pause_after_next_get("test.lock");
        let contender_backend = backend.clone();
        let contender = tokio::spawn(async move {
            DistributedLock::new(contender_backend, "test.lock")
                .try_acquire_after(Duration::from_secs(30), 7)
                .await
        });
        backend.wait_for_paused_get().await;

        let meta = backend
            .inner
            .head("test.lock")
            .await
            .expect("head")
            .expect("record metadata");
        let concurrent = LockInfo::new("concurrent-owner", Duration::from_secs(30), 8);
        let write = backend
            .inner
            .put(
                "test.lock",
                Bytes::from(serde_json::to_vec(&concurrent).expect("serialize lock")),
                WritePrecondition::MatchesVersion(meta.version),
            )
            .await
            .expect("concurrent write");
        assert!(matches!(write, WriteResult::Success { .. }));

        backend.resume_paused_get();
        assert!(
            contender
                .await
                .expect("join contender")
                .expect("CAS loss is not a storage error")
                .is_none()
        );
        let bytes = backend
            .inner
            .get("test.lock")
            .await
            .expect("current record");
        let current: LockInfo = serde_json::from_slice(&bytes).expect("parse current lock");
        assert_eq!(current.holder_id, "concurrent-owner");
        assert_eq!(current.sequence_number, 8);
    }

    #[tokio::test]
    async fn test_acquire_and_release() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock");

        let guard = lock
            .acquire(Duration::from_secs(30), 5)
            .await
            .expect("acquire");
        assert!(!guard.holder_id().is_empty());

        guard.release().await.expect("release");

        // Lock should be gone
        assert!(!lock.is_locked().await.expect("check"));
    }

    #[tokio::test]
    async fn acquisition_identity_survives_renewal_and_changes_on_same_holder_reacquire() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
        let ttl = Duration::from_secs(30);
        let mut guard = lock.acquire(ttl, 1).await.expect("acquire");
        let id = guard.acquisition_id().expect("acquisition ID");
        let version = guard.version().to_string();
        let sequence = guard.fencing_token().sequence();
        assert_ne!(id.to_string(), guard.holder_id());
        assert_ne!(id.to_string(), version);

        guard.extend(ttl).await.expect("renew");
        assert_ne!(guard.version(), version);
        assert_eq!(guard.acquisition_id(), Some(id));
        assert_eq!(guard.fencing_token().sequence(), sequence);
        assert!(
            lock.is_current_acquisition(sequence, id)
                .await
                .expect("verify renewed lease")
        );
        assert!(
            !lock
                .is_current_acquisition(sequence + 1, id)
                .await
                .expect("reject wrong sequence")
        );

        guard.release().await.expect("release");
        let bytes = backend.get("test.lock").await.expect("released record");
        let record: LockRecord = serde_json::from_slice(&bytes).expect("read released record");
        assert_eq!(record.acquisition_id, Some(id));
        assert_eq!(record.info.sequence_number, sequence);
        assert!(
            !lock
                .is_current_acquisition(sequence, id)
                .await
                .expect("reject expired lease")
        );

        let guard = lock.clone().acquire(ttl, 1).await.expect("reacquire");
        assert_eq!(guard.holder_id(), lock.holder_id());
        assert_eq!(guard.fencing_token().sequence(), sequence + 1);
        assert_ne!(guard.acquisition_id().expect("new ID"), id);
        guard.release().await.expect("release new lease");
    }

    #[tokio::test]
    async fn acquisition_verification_rejects_recreated_lock_with_same_holder_and_sequence() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
        let ttl = Duration::from_secs(30);
        let mut stale = lock.acquire(ttl, 1).await.expect("acquire original");
        let stale_id = stale.acquisition_id().expect("original ID");
        let sequence = stale.fencing_token().sequence();
        assert!(
            lock.is_current_acquisition(sequence, stale_id)
                .await
                .expect("verify original")
        );

        backend
            .delete("test.lock")
            .await
            .expect("simulate object loss");
        assert!(
            !lock
                .is_current_acquisition(sequence, stale_id)
                .await
                .expect("missing record")
        );
        let replacement = lock.acquire(ttl, 1).await.expect("recreate lock");
        let replacement_id = replacement.acquisition_id().expect("replacement ID");
        assert_eq!(replacement.holder_id(), stale.holder_id());
        assert_eq!(replacement.fencing_token().sequence(), sequence);
        assert_ne!(replacement_id, stale_id);
        assert!(
            !lock
                .is_current_acquisition(sequence, stale_id)
                .await
                .expect("reject stale ID")
        );
        assert!(matches!(
            stale.extend(ttl).await,
            Err(Error::PreconditionFailed { .. })
        ));
        stale.release().await.expect("stale release is a no-op");
        assert!(
            lock.is_current_acquisition(sequence, replacement_id)
                .await
                .expect("verify replacement")
        );
        replacement.release().await.expect("release replacement");
    }

    #[tokio::test]
    async fn acquisition_identity_is_compatible_with_legacy_json_and_opt_in() {
        let backend = Arc::new(MemoryBackend::new());
        let legacy = DistributedLock::new(backend.clone(), "test.lock");
        let modern = legacy.clone().with_acquisition_identity();
        let ttl = Duration::from_secs(30);
        let mut legacy_guard = legacy.acquire(ttl, 1).await.expect("legacy acquire");
        assert_eq!(legacy_guard.acquisition_id(), None);
        assert!(
            !modern
                .is_current_acquisition(1, Uuid::new_v4())
                .await
                .expect("reject live legacy lease")
        );
        legacy_guard.extend(ttl).await.expect("legacy renew");
        let data = backend.get("test.lock").await.expect("read legacy record");
        let info: LockInfo = serde_json::from_slice(&data).expect("legacy JSON");
        assert_eq!(
            data,
            Bytes::from(serde_json::to_vec(&info).expect("serialize legacy JSON"))
        );
        legacy_guard.release().await.expect("release legacy lease");

        // Oldest records also omit the sequence, which defaults to zero.
        let old_json = Bytes::from_static(br#"{"holderId":"old","expiresAt":"2000-01-01T00:00:02Z","acquiredAt":"2000-01-01T00:00:01Z"}"#);
        backend
            .put("test.lock", old_json, WritePrecondition::None)
            .await
            .expect("old fixture");
        assert_eq!(
            legacy
                .read_lock_info()
                .await
                .expect("read old JSON")
                .expect("record")
                .sequence_number,
            0
        );
        let guard = modern.acquire(ttl, 1).await.expect("take over old record");
        let id = guard.acquisition_id().expect("modern ID");
        let data = backend.get("test.lock").await.expect("read modern record");
        let info: LockInfo =
            serde_json::from_slice(&data).expect("legacy reader accepts modern JSON");
        assert_eq!(info.sequence_number, 1);
        assert!(
            legacy
                .is_current_acquisition(1, id)
                .await
                .expect("verify modern record without write opt-in")
        );
        legacy.force_break().await.expect("break modern lease");
        assert!(
            !modern
                .is_current_acquisition(1, id)
                .await
                .expect("reject broken lease")
        );
        let data = backend.get("test.lock").await.expect("read broken record");
        let record: LockRecord = serde_json::from_slice(&data).expect("broken record");
        assert_eq!(record.acquisition_id, Some(id));
        assert_eq!(record.info.sequence_number, 1);
        guard.release().await.expect("release broken lease");
    }

    #[tokio::test]
    async fn acquisition_fails_closed_at_sequence_exhaustion() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
        let ttl = Duration::from_secs(30);
        let expired = LockInfo::new("previous", Duration::ZERO, u64::MAX - 1);
        backend
            .put(
                "test.lock",
                Bytes::from(serde_json::to_vec(&expired).expect("serialize lock")),
                WritePrecondition::None,
            )
            .await
            .expect("fixture");

        let guard = lock.acquire(ttl, 1).await.expect("last available sequence");
        assert_eq!(guard.fencing_token().sequence(), u64::MAX);
        assert!(
            lock.is_current_acquisition(u64::MAX, guard.acquisition_id().expect("ID"))
                .await
                .expect("verify last sequence")
        );
        guard.release().await.expect("release last sequence");
        let before = backend.get("test.lock").await.expect("released record");
        assert!(
            matches!(lock.acquire(ttl, 1).await, Err(Error::PreconditionFailed { message }) if message == "lock fencing sequence exhausted")
        );
        assert_eq!(
            backend.get("test.lock").await.expect("current record"),
            before
        );
    }

    #[tokio::test]
    async fn test_lock_prevents_second_acquisition() {
        let backend = Arc::new(MemoryBackend::new());
        let lock1 = DistributedLock::new(backend.clone(), "test.lock");
        let lock2 = DistributedLock::new(backend.clone(), "test.lock");

        // First lock succeeds
        let _guard1 = lock1
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire1");

        // Second lock fails (only 1 retry, short timeout)
        let result = lock2.acquire(Duration::from_millis(100), 1).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_expired_lock_can_be_taken_over() {
        let backend = Arc::new(MemoryBackend::new());
        let lock1 = DistributedLock::new(backend.clone(), "test.lock");
        let lock2 = DistributedLock::new(backend.clone(), "test.lock");

        // Acquire with very short TTL
        let guard1 = lock1
            .acquire(Duration::from_millis(1), 1)
            .await
            .expect("acquire1");

        // First acquisition has fencing token 1
        assert_eq!(guard1.fencing_token().sequence(), 1);

        // Let it expire
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Second lock should succeed by taking over expired lock
        let guard2 = lock2
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire2");

        // Different holders
        assert_ne!(guard1.holder_id(), guard2.holder_id());

        // Fencing token should be incremented
        assert_eq!(guard2.fencing_token().sequence(), 2);
        assert!(guard2.fencing_token() > guard1.fencing_token());

        guard2.release().await.expect("release2");
    }

    #[tokio::test]
    async fn test_fencing_token_increments_on_takeover() {
        let backend = Arc::new(MemoryBackend::new());

        // First holder
        let lock1 = DistributedLock::new(backend.clone(), "test.lock");
        let guard1 = lock1
            .acquire(Duration::from_millis(1), 1)
            .await
            .expect("acquire1");
        assert_eq!(guard1.fencing_token().sequence(), 1);

        // Simulate delay and expiry
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Second holder takes over
        let lock2 = DistributedLock::new(backend.clone(), "test.lock");
        let guard2 = lock2
            .acquire(Duration::from_secs(1), 1)
            .await
            .expect("acquire2");
        assert_eq!(guard2.fencing_token().sequence(), 2);

        // Release and acquire again
        guard2.release().await.expect("release2");
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Third holder takes over expired lock
        let lock3 = DistributedLock::new(backend.clone(), "test.lock");
        let guard3 = lock3
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire3");

        // Fencing token should be 3
        assert_eq!(guard3.fencing_token().sequence(), 3);

        guard3.release().await.expect("release3");
    }

    #[tokio::test]
    async fn test_permit_issuer_from_lock_guard() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock");

        let guard = lock
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire");

        // Get permit issuer from guard
        let issuer = guard.permit_issuer();

        // Issue a permit
        let permit = issuer.issue_permit("catalog", "v1".into());

        // Permit should have the same fencing token
        assert_eq!(permit.fencing_token(), guard.fencing_token());
        assert_eq!(permit.fencing_token().sequence(), 1);

        guard.release().await.expect("release");
    }

    #[tokio::test]
    async fn test_lock_info_expiry() {
        let info = LockInfo::new("holder-1", Duration::from_secs(1), 1);
        assert!(!info.is_expired());
        assert!(info.remaining_ttl() > Duration::ZERO);

        // Create expired lock
        let expired = LockInfo {
            holder_id: "holder-2".into(),
            expires_at: Utc::now() - chrono::Duration::seconds(10),
            acquired_at: Utc::now() - chrono::Duration::seconds(20),
            sequence_number: 5,
            operation: None,
        };
        assert!(expired.is_expired());
        assert_eq!(expired.remaining_ttl(), Duration::ZERO);
    }

    #[tokio::test]
    async fn force_break_preserves_the_fencing_sequence() {
        let backend = Arc::new(MemoryBackend::new());

        for expected in 1..=3_u64 {
            let lock = DistributedLock::new(backend.clone(), "test.lock");
            let guard = lock
                .acquire(Duration::from_secs(30), 1)
                .await
                .expect("acquire");
            assert_eq!(guard.fencing_token().sequence(), expected);
            guard.release().await.expect("release");
        }

        let stale_lock = DistributedLock::new(backend.clone(), "test.lock");
        let stale_guard = stale_lock
            .acquire(Duration::from_mins(5), 1)
            .await
            .expect("stale acquire");
        assert_eq!(stale_guard.fencing_token().sequence(), 4);
        assert!(stale_lock.is_locked().await.expect("check"));

        stale_lock.force_break().await.expect("break");
        assert!(!stale_lock.is_locked().await.expect("check2"));
        let broken_bytes = backend.get("test.lock").await.expect("broken lock");
        let broken: LockInfo = serde_json::from_slice(&broken_bytes).expect("parse broken lock");
        assert_eq!(broken.sequence_number, 4);
        assert_eq!(broken.operation.as_deref(), Some(FORCE_BREAK_OPERATION));

        let new_lock = DistributedLock::new(backend.clone(), "test.lock");
        let new_guard = new_lock
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire after break");
        assert_eq!(new_guard.fencing_token().sequence(), 5);
        assert!(new_guard.fencing_token() > stale_guard.fencing_token());

        stale_guard
            .release()
            .await
            .expect("stale release must be a no-op");
        let current_bytes = backend.get("test.lock").await.expect("current lock");
        let current: LockInfo = serde_json::from_slice(&current_bytes).expect("parse current lock");
        assert_eq!(current.holder_id, new_guard.holder_id());
        assert_eq!(current.sequence_number, 5);

        new_guard.release().await.expect("release new holder");
    }

    #[tokio::test]
    async fn force_break_without_a_lock_record_is_a_noop() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend, "test.lock");

        lock.force_break().await.expect("break missing lock");
        assert!(!lock.is_locked().await.expect("check"));
    }

    #[tokio::test]
    async fn force_break_cas_loss_preserves_the_concurrent_owner() {
        let backend = Arc::new(PauseAfterGetBackend::default());
        let initial_lock = DistributedLock::new(backend.clone(), "test.lock");
        let initial_guard = initial_lock
            .acquire(Duration::from_mins(5), 1)
            .await
            .expect("initial acquire");

        backend.pause_after_next_get("test.lock");
        let breaker_backend = backend.clone();
        let break_task = tokio::spawn(async move {
            DistributedLock::new(breaker_backend, "test.lock")
                .force_break()
                .await
        });
        backend.wait_for_paused_get().await;

        let meta = backend
            .inner
            .head("test.lock")
            .await
            .expect("head")
            .expect("lock metadata");
        let concurrent = LockInfo::new("concurrent-owner", Duration::from_mins(5), 99);
        let concurrent_bytes = Bytes::from(serde_json::to_vec(&concurrent).expect("serialize"));
        let write = backend
            .inner
            .put(
                "test.lock",
                concurrent_bytes,
                WritePrecondition::MatchesVersion(meta.version),
            )
            .await
            .expect("concurrent write");
        assert!(matches!(write, WriteResult::Success { .. }));

        backend.resume_paused_get();
        let result = break_task.await.expect("break task");
        assert!(matches!(result, Err(Error::PreconditionFailed { .. })));

        let current_bytes = backend.inner.get("test.lock").await.expect("current lock");
        let current: LockInfo = serde_json::from_slice(&current_bytes).expect("parse current lock");
        assert_eq!(current.holder_id, "concurrent-owner");
        assert_eq!(current.sequence_number, 99);

        drop(initial_guard);
    }

    #[tokio::test]
    async fn test_lock_with_operation() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock");

        let guard = lock
            .acquire_with_operation(Duration::from_secs(30), 5, Some("CreateAsset".into()))
            .await
            .expect("acquire");

        // Verify operation is stored
        let data = backend.get("test.lock").await.expect("get");
        let info: LockInfo = serde_json::from_slice(&data).expect("parse");
        assert_eq!(info.operation, Some("CreateAsset".into()));

        guard.release().await.expect("release");
    }

    #[tokio::test]
    async fn test_extend_ttl() {
        let backend = Arc::new(MemoryBackend::new());
        let lock = DistributedLock::new(backend.clone(), "test.lock");

        let mut guard = lock
            .acquire(Duration::from_secs(1), 1)
            .await
            .expect("acquire");

        // Extend by 30 seconds
        guard.extend(Duration::from_secs(30)).await.expect("extend");

        // Verify new expiry is later
        let data = backend.get("test.lock").await.expect("get");
        let info: LockInfo = serde_json::from_slice(&data).expect("parse");
        assert!(info.remaining_ttl() > Duration::from_secs(20));

        guard.release().await.expect("release");
    }

    #[tokio::test]
    async fn stale_holder_cannot_extend_over_a_new_owner() {
        let backend = Arc::new(PauseAfterGetBackend::default());
        let lock_a = DistributedLock::new(backend.clone(), "test.lock");
        let mut guard_a = lock_a
            .acquire(Duration::from_millis(1), 1)
            .await
            .expect("holder A acquires");

        backend.pause_after_next_get("test.lock");
        let stale_extend = tokio::spawn(async move {
            let result = guard_a.extend(Duration::from_secs(30)).await;
            (guard_a, result)
        });
        backend.wait_for_paused_get().await;

        tokio::time::sleep(Duration::from_millis(10)).await;
        let lock_b = DistributedLock::new(backend.clone(), "test.lock");
        let guard_b = lock_b
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("holder B takes over expired lease");

        backend.resume_paused_get();
        let (guard_a, result) = stale_extend.await.expect("stale extend task");
        assert!(result.is_err(), "stale holder A must lose ownership");

        let bytes = backend.get("test.lock").await.expect("current lock");
        let current: LockInfo = serde_json::from_slice(&bytes).expect("parse current lock");
        assert_eq!(current.holder_id, guard_b.holder_id());
        assert_eq!(current.sequence_number, guard_b.fencing_token().sequence());

        drop(guard_a);
        guard_b.release().await.expect("release holder B");
    }

    /// Fails one PUT, either after applying it or while keeping it for later delivery.
    #[derive(Debug, Default)]
    struct LossyBackend {
        inner: MemoryBackend,
        lose_next_put: Mutex<Option<LostPut>>,
        put_latency: Mutex<Duration>,
        /// Real time that passes before a reply, while a paused runtime clock stands still.
        reply_wall_latency: Mutex<Duration>,
        delayed: Mutex<Option<(Bytes, WritePrecondition)>>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum LostPut {
        Applied,
        AppliedAsConflict,
        Delayed,
    }

    impl LossyBackend {
        fn lose_next(&self, lost: LostPut) {
            *self.lose_next_put.lock().expect("lost put") = Some(lost);
        }

        async fn deliver_delayed(&self) -> WriteResult {
            let (body, condition) = self
                .delayed
                .lock()
                .expect("delayed put")
                .take()
                .expect("captured put");
            self.inner
                .put("test.lock", body, condition)
                .await
                .expect("deliver")
        }
    }

    #[async_trait::async_trait]
    impl StorageBackend for LossyBackend {
        fn has_non_reusable_version_cas(&self) -> bool {
            true
        }

        async fn get_bounded_with_meta(
            &self,
            path: &str,
            max_bytes: usize,
        ) -> Result<(Bytes, ObjectMeta)> {
            self.inner.get_bounded_with_meta(path, max_bytes).await
        }

        async fn get(&self, path: &str) -> Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> Result<WriteResult> {
            let latency = *self.put_latency.lock().expect("latency");
            tokio::time::sleep(latency).await;
            let lost = self.lose_next_put.lock().expect("lost put").take();
            if lost == Some(LostPut::Delayed) {
                *self.delayed.lock().expect("delayed put") = Some((data, precondition));
                return Err(Error::storage("request timed out"));
            }
            let result = self.inner.put(path, data, precondition).await?;
            std::thread::sleep(*self.reply_wall_latency.lock().expect("latency"));
            match lost {
                None | Some(LostPut::Delayed) => Ok(result),
                Some(LostPut::Applied) => Err(Error::storage("reply lost")),
                Some(LostPut::AppliedAsConflict) => Ok(WriteResult::PreconditionFailed {
                    current_version: "own write".into(),
                }),
            }
        }

        async fn delete(&self, path: &str) -> Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    async fn stored_version(backend: &LossyBackend) -> String {
        backend
            .head("test.lock")
            .await
            .expect("head")
            .expect("lock record")
            .version
    }

    #[tokio::test]
    async fn confirmed_renewal_adopts_its_own_applied_write_after_a_lost_reply() {
        for lost in [LostPut::Applied, LostPut::AppliedAsConflict] {
            let backend = Arc::new(LossyBackend::default());
            let lock =
                DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
            let ttl = Duration::from_secs(30);
            let mut guard = lock.acquire(ttl, 1).await.expect("acquire");
            let (sequence, id) = (guard.fencing_token().sequence(), guard.acquisition_id());
            let original = guard.version().to_string();

            backend.lose_next(lost);
            let longer = Duration::from_mins(5);
            let renewed = guard.renew_confirmed(longer).await.expect("recover");
            assert!(renewed.info.remaining_ttl() > ttl, "{lost:?}");
            assert_ne!(guard.version(), original);
            assert_eq!(guard.version(), stored_version(&backend).await);

            guard.renew_confirmed(ttl).await.expect("renew again");
            assert_eq!(guard.version(), stored_version(&backend).await);
            assert_eq!(guard.fencing_token().sequence(), sequence);
            assert_eq!(guard.acquisition_id(), id);
            guard.release().await.expect("release");
            assert!(!lock.is_locked().await.expect("released"), "{lost:?}");
        }
    }

    #[tokio::test]
    async fn confirmed_renewal_resolves_a_delayed_write_or_makes_it_unable_to_land() {
        for lands_before_retry in [true, false] {
            let backend = Arc::new(LossyBackend::default());
            let lock =
                DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
            let ttl = Duration::from_secs(30);
            let mut guard = lock.acquire(ttl, 1).await.expect("acquire");
            let original = guard.version().to_string();

            backend.lose_next(LostPut::Delayed);
            assert!(matches!(
                guard.renew_confirmed(ttl).await,
                Err(Error::Storage { .. })
            ));
            assert_eq!(guard.version(), original);
            guard.confirm().await.expect("original lease is still live");

            if lands_before_retry {
                assert!(matches!(
                    backend.deliver_delayed().await,
                    WriteResult::Success { .. }
                ));
                guard.renew_confirmed(ttl).await.expect("adopt and renew");
            } else {
                guard.renew_confirmed(ttl).await.expect("retry");
                assert!(matches!(
                    backend.deliver_delayed().await,
                    WriteResult::PreconditionFailed { .. }
                ));
            }
            assert_eq!(guard.version(), stored_version(&backend).await);
            guard.release().await.expect("release");
            assert!(!lock.is_locked().await.expect("released"));
        }
    }

    #[tokio::test]
    async fn settling_or_releasing_leaves_no_renewal_that_can_still_land() {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Finish {
            Settle,
            Release,
            Drop,
        }
        for finish in [Finish::Settle, Finish::Release, Finish::Drop] {
            for lands_first in [true, false] {
                let backend = Arc::new(LossyBackend::default());
                let lock =
                    DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
                let ttl = Duration::from_secs(30);
                let mut guard = lock.acquire(ttl, 1).await.expect("acquire");
                backend.lose_next(LostPut::Delayed);
                guard.renew_confirmed(ttl).await.expect_err("unknown");
                // Reading the unchanged record does not resolve the pending PUT.
                guard.confirm().await.expect("live");
                assert_eq!(guard.unconfirmed_renewals.len(), 1);
                if lands_first {
                    assert!(matches!(
                        backend.deliver_delayed().await,
                        WriteResult::Success { .. }
                    ));
                }
                match finish {
                    Finish::Settle => {
                        guard.settle_renewals(ttl).await.expect("settle");
                        assert_eq!(guard.version(), stored_version(&backend).await);
                    }
                    Finish::Release => {
                        guard.release().await.expect("release");
                        guard = lock.acquire(ttl, 1).await.expect("reacquire at once");
                    }
                    Finish::Drop => {
                        drop(guard);
                        while lock.is_locked().await.expect("check") {
                            tokio::task::yield_now().await;
                        }
                        guard = lock.acquire(ttl, 1).await.expect("reacquire at once");
                    }
                }
                if !lands_first {
                    assert!(
                        matches!(
                            backend.deliver_delayed().await,
                            WriteResult::PreconditionFailed { .. }
                        ),
                        "{finish:?}"
                    );
                }
                assert_eq!(guard.version(), stored_version(&backend).await);
                guard.release().await.expect("release");
                assert!(!lock.is_locked().await.expect("released"));
            }
        }
    }

    #[tokio::test]
    async fn release_invalidates_a_pending_renewal_of_an_expired_lease() {
        let backend = Arc::new(LossyBackend::default());
        let lock = DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
        let mut guard = lock
            .acquire(Duration::from_millis(50), 1)
            .await
            .expect("acquire");
        backend.lose_next(LostPut::Delayed);
        guard
            .renew_confirmed(Duration::from_secs(30))
            .await
            .expect_err("unknown");
        while lock.is_locked().await.expect("check") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        guard.release().await.expect("release");
        assert!(matches!(
            backend.deliver_delayed().await,
            WriteResult::PreconditionFailed { .. }
        ));
        assert!(!lock.is_locked().await.expect("still released"));
    }

    // The runtime clock is paused and the wall clock is not, so they move independently.
    #[tokio::test(start_paused = true)]
    async fn renewal_confirmed_after_its_monotonic_period_is_refused() {
        for lost in [None, Some(LostPut::Applied)] {
            let backend = Arc::new(LossyBackend::default());
            let lock =
                DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
            let ttl = Duration::from_secs(30);
            let mut guard = lock.acquire(ttl, 1).await.expect("acquire");
            *backend.lose_next_put.lock().expect("lost put") = lost;
            *backend.put_latency.lock().expect("latency") = Duration::from_secs(31);
            assert!(matches!(
                guard.renew_confirmed(ttl).await,
                Err(Error::PreconditionFailed { .. })
            ));
            assert!(lock.is_locked().await.expect("live by the wall clock"));
            assert_eq!(guard.version(), stored_version(&backend).await);
            guard.release().await.expect("release");
            assert!(!lock.is_locked().await.expect("released"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn renewal_confirmed_after_its_wall_clock_period_is_refused() {
        for lost in [None, Some(LostPut::Applied)] {
            let backend = Arc::new(LossyBackend::default());
            let lock =
                DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
            let mut guard = lock
                .acquire(Duration::from_secs(30), 1)
                .await
                .expect("acquire");
            let original = guard.version().to_string();
            let start = Instant::now();
            *backend.lose_next_put.lock().expect("lost put") = lost;
            *backend.reply_wall_latency.lock().expect("latency") = Duration::from_millis(60);
            assert!(matches!(
                guard.renew_confirmed(Duration::from_millis(20)).await,
                Err(Error::PreconditionFailed { .. })
            ));
            assert_eq!(Instant::now(), start, "only the wall clock moved");
            assert_ne!(guard.version(), original);
            assert_eq!(guard.version(), stored_version(&backend).await);

            // The record is already expired, yet release replaces it for good.
            guard.release().await.expect("release");
            let bytes = backend.get("test.lock").await.expect("record");
            let released: LockInfo = serde_json::from_slice(&bytes).expect("parse");
            assert_eq!(released.expires_at, DateTime::<Utc>::UNIX_EPOCH);
        }
    }

    #[tokio::test]
    async fn a_recovered_renewal_is_returned_before_another_is_sent() {
        let backend = Arc::new(LossyBackend::default());
        let lock = DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
        let ttl = Duration::from_secs(30);
        let mut guard = lock.acquire(ttl, 1).await.expect("acquire");
        backend.lose_next(LostPut::Delayed);
        guard.renew_confirmed(ttl).await.expect_err("unknown");
        let sent = guard.unconfirmed_renewals[0].deadline;
        assert!(matches!(
            backend.deliver_delayed().await,
            WriteResult::Success { .. }
        ));
        let landed = stored_version(&backend).await;

        backend.lose_next(LostPut::Delayed);
        let recovered = guard.renew_confirmed(ttl).await.expect("recover");
        assert_eq!(recovered.deadline, sent);
        assert_eq!(guard.version(), landed);
        assert!(backend.delayed.lock().expect("delayed put").is_none());

        // The next renewal fails on its own and stays tracked until settled.
        guard.renew_confirmed(ttl).await.expect_err("unknown");
        assert_eq!(guard.unconfirmed_renewals.len(), 1);
        assert!(guard.settle_renewals(ttl).await.expect("settle").is_some());
        assert!(guard.settle_renewals(ttl).await.expect("settled").is_none());
        assert!(matches!(
            backend.deliver_delayed().await,
            WriteResult::PreconditionFailed { .. }
        ));
        guard.release().await.expect("release");
    }

    #[tokio::test]
    async fn confirmed_renewal_requires_versions_that_are_never_reused() {
        let backend = Arc::new(PauseAfterGetBackend::default());
        let mut guard = DistributedLock::new(backend.clone(), "test.lock")
            .with_acquisition_identity()
            .acquire(Duration::from_secs(30), 1)
            .await
            .expect("acquire");
        let version = guard.version().to_string();
        assert!(matches!(
            guard.renew_confirmed(Duration::from_secs(30)).await,
            Err(Error::UnsupportedOperation { .. })
        ));
        assert_eq!(guard.version(), version);
        guard.release().await.expect("release");
    }

    #[tokio::test]
    async fn confirmed_renewal_refuses_records_it_did_not_send() {
        let backend = Arc::new(LossyBackend::default());
        let lock = DistributedLock::new(backend.clone(), "test.lock").with_acquisition_identity();
        let ttl = Duration::from_secs(30);
        let mut guard = lock.acquire(ttl, 1).await.expect("acquire");

        // A live record with the same identity but another body is not proof.
        let bytes = backend.get("test.lock").await.expect("record");
        let mut record: LockRecord = serde_json::from_slice(&bytes).expect("parse");
        record.info.expires_at += chrono::Duration::seconds(60);
        let rewritten = Bytes::from(serde_json::to_vec(&record).expect("serialize"));
        backend
            .put(
                "test.lock",
                rewritten.clone(),
                WritePrecondition::MatchesVersion(guard.version().into()),
            )
            .await
            .expect("rewrite");
        assert!(matches!(
            guard.confirm().await,
            Err(Error::PreconditionFailed { .. })
        ));
        assert!(matches!(
            guard.renew_confirmed(ttl).await,
            Err(Error::PreconditionFailed { .. })
        ));
        assert_eq!(backend.get("test.lock").await.expect("record"), rewritten);

        // A successor survives a late renewal and release by the old guard.
        lock.force_break().await.expect("expire");
        let successor = DistributedLock::new(backend.clone(), "test.lock")
            .with_acquisition_identity()
            .acquire(ttl, 1)
            .await
            .expect("take over");
        let current = backend.get("test.lock").await.expect("record");
        assert!(matches!(
            guard.renew_confirmed(ttl).await,
            Err(Error::PreconditionFailed { .. })
        ));
        guard.release().await.expect("late release is a no-op");
        assert_eq!(backend.get("test.lock").await.expect("record"), current);
        successor.release().await.expect("release");

        let mut anonymous = DistributedLock::new(backend, "test.lock")
            .acquire(ttl, 1)
            .await
            .expect("acquire without identity");
        assert!(matches!(
            anonymous.renew_confirmed(ttl).await,
            Err(Error::InvalidInput(_))
        ));
        anonymous.release().await.expect("release");
    }

    #[test]
    fn test_paths() {
        assert_eq!(paths::CATALOG_LOCK, "locks/catalog.lock.json");
        assert!(paths::ASSET_LOCK_PREFIX.starts_with("locks/"));
    }
}
