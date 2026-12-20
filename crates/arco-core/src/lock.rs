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

use crate::error::{Error, Result};
use crate::publish::{FencingToken, PermitIssuer};
use crate::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};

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

    /// Monotonically increasing sequence number for distributed fencing.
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

/// A distributed lock backed by object storage.
///
/// Uses CAS operations to ensure only one writer can hold the lock at a time.
pub struct DistributedLock<S: StorageBackend + ?Sized> {
    storage: Arc<S>,
    lock_path: String,
    holder_id: String,
    bounded_records: bool,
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
        let mut lock_info = LockInfo::new(&self.holder_id, ttl, 1);
        lock_info.operation.clone_from(&operation);

        let lock_bytes = Bytes::from(serde_json::to_vec(&lock_info).map_err(|e| {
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
                    released: false,
                    bounded_records: self.bounded_records,
                });
            }
            WriteResult::PreconditionFailed { .. } => {
                // Lock exists - check if expired
            }
        }

        self.take_over_expired(ttl, operation, observer, None).await
    }

    /// Acquires a released lock only if its fencing sequence still matches the observed cut.
    /// A missing, held or changed lock returns `None` without advancing its sequence.
    ///
    /// # Errors
    /// Returns an error if the lock record cannot be read or written.
    pub async fn try_acquire_after(
        &self,
        ttl: Duration,
        sequence: u64,
    ) -> Result<Option<LockGuard<S>>> {
        match self
            .take_over_expired(ttl, None, &mut None, Some(sequence))
            .await
        {
            Ok(guard) => Ok(Some(guard)),
            Err(LockError::AlreadyHeld(_)) => Ok(None),
            Err(LockError::Storage(error)) => Err(error),
        }
    }

    async fn take_over_expired(
        &self,
        ttl: Duration,
        operation: Option<String>,
        observer: &mut Option<&mut MetadataObserver<'_>>,
        expected_sequence: Option<u64>,
    ) -> std::result::Result<LockGuard<S>, LockError> {
        // Lock exists, check if we can take it over.
        // CRITICAL: Get version FIRST, then read contents. This ensures the
        // expiry decision is bound to the same version used for CAS.
        // If another writer takes over between HEAD and GET, we'll either:
        // - See their non-expired lock → retry normally
        // - CAS will fail (version changed) → retry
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
        let existing = self.read_lock().await.map_err(LockError::Storage)?;

        match existing {
            Some(info)
                if info.is_expired()
                    && expected_sequence
                        .is_none_or(|seq| seq == info.sequence_number && seq < u64::MAX) =>
            {
                // Expired lock - try to take it over using version from HEAD above.
                // Increment the sequence number for distributed fencing.
                let new_sequence = info.sequence_number.saturating_add(1);
                let mut new_lock_info = LockInfo::new(&self.holder_id, ttl, new_sequence);
                new_lock_info.operation = operation;

                let new_lock_bytes =
                    Bytes::from(serde_json::to_vec(&new_lock_info).map_err(|e| {
                        LockError::Storage(Error::Internal {
                            message: format!("serialize lock: {e}"),
                        })
                    })?);

                check_lock_record_size(self.bounded_records, new_lock_bytes.len())
                    .map_err(LockError::Storage)?;
                // This ensures atomicity: if another writer took over after our HEAD,
                // the CAS will fail and we'll retry.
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
                        released: false,
                        bounded_records: self.bounded_records,
                    }),
                    WriteResult::PreconditionFailed { .. } => {
                        // Someone else took it or lock changed - retry
                        Err(LockError::AlreadyHeld("unknown".into()))
                    }
                }
            }
            Some(info) => {
                // Lock is held and not expired
                Err(LockError::AlreadyHeld(info.holder_id))
            }
            None => {
                // Lock disappeared after HEAD - retry from start
                Err(LockError::AlreadyHeld("race".into()))
            }
        }
    }

    /// Reads the current lock info, if any.
    async fn read_lock(&self) -> Result<Option<LockInfo>> {
        match read_lock_bytes(self.storage.as_ref(), &self.lock_path, self.bounded_records).await {
            Ok(data) => {
                let info: LockInfo =
                    serde_json::from_slice(&data).map_err(|e| Error::Internal {
                        message: format!("parse lock: {e}"),
                    })?;
                Ok(Some(info))
            }
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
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
    /// holder being broken.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock could not be broken. A concurrent record
    /// change returns [`Error::PreconditionFailed`] and is safe to retry.
    pub async fn force_break(&self) -> Result<()> {
        // Bind the sequence decision to the version used for the CAS, matching
        // the acquisition ordering. A change between HEAD and GET fails the
        // precondition instead of overwriting the newer owner.
        let Some(meta) = self.storage.head(&self.lock_path).await? else {
            return Ok(());
        };
        let Some(info) = self.read_lock().await? else {
            return Ok(());
        };

        let broken_info = LockInfo {
            holder_id: info.holder_id,
            expires_at: crate::wall_clock() - chrono::Duration::seconds(1),
            acquired_at: info.acquired_at,
            sequence_number: info.sequence_number,
            operation: Some(FORCE_BREAK_OPERATION.to_string()),
        };
        let broken_bytes =
            Bytes::from(
                serde_json::to_vec(&broken_info).map_err(|error| Error::Internal {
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
            .read_lock()
            .await?
            .is_some_and(|info| !info.is_expired()))
    }

    /// Reads the current lock info without acquiring the lock.
    ///
    /// Intended for validation by infrastructure components (e.g., sync compactor).
    ///
    /// # Errors
    ///
    /// Returns an error if the lock state could not be read.
    pub async fn read_lock_info(&self) -> Result<Option<LockInfo>> {
        self.read_lock().await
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
    released: bool,
    bounded_records: bool,
}

impl<S: StorageBackend + ?Sized> LockGuard<S> {
    /// Returns the holder ID for this lock.
    #[must_use]
    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    /// Returns the version at which the lock was acquired.
    #[must_use]
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Returns the fencing token for this lock acquisition.
    ///
    /// The fencing token is a monotonically increasing value that can be used
    /// to detect stale lock holders. A higher fencing token always takes
    /// precedence over a lower one.
    #[must_use]
    pub fn fencing_token(&self) -> FencingToken {
        self.fencing_token
    }

    /// Returns a permit issuer for this lock.
    ///
    /// The issuer can be used to create publish permits that carry the
    /// fencing token from this lock acquisition.
    #[must_use]
    pub fn permit_issuer(&self) -> PermitIssuer {
        PermitIssuer::from_validated_token(self.fencing_token, &self.lock_path)
    }

    /// Explicitly releases the lock.
    ///
    /// This is called automatically on drop, but calling explicitly
    /// allows handling release errors.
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

        // Read current lock to verify ownership
        if let Some(info) = self.read_lock().await?
            && info.holder_id == self.holder_id
        {
            // Create an expired lock record (releases the lock)
            // Preserve sequence_number so next acquisition can increment it
            let expired_info = LockInfo {
                holder_id: self.holder_id.clone(),
                expires_at: crate::wall_clock() - chrono::Duration::seconds(1),
                acquired_at: info.acquired_at,
                sequence_number: info.sequence_number,
                operation: None,
            };

            let expired_bytes =
                Bytes::from(
                    serde_json::to_vec(&expired_info).map_err(|e| Error::Internal {
                        message: format!("serialize expired lock: {e}"),
                    })?,
                );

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

    /// Reads the current lock info.
    async fn read_lock(&self) -> Result<Option<LockInfo>> {
        match read_lock_bytes(self.storage.as_ref(), &self.lock_path, self.bounded_records).await {
            Ok(data) => {
                let info: LockInfo =
                    serde_json::from_slice(&data).map_err(|e| Error::Internal {
                        message: format!("parse lock: {e}"),
                    })?;
                Ok(Some(info))
            }
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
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
        let info = self
            .read_lock()
            .await?
            .ok_or_else(|| Error::NotFound(self.lock_path.clone()))?;

        if meta.version != self.version
            || info.holder_id != self.holder_id
            || info.sequence_number != self.fencing_token.sequence()
            || info.is_expired()
        {
            return Err(Error::PreconditionFailed {
                message: "lock lease is expired or held by a different owner".into(),
            });
        }

        let mut renewed = info;
        renewed.expires_at = crate::wall_clock()
            + chrono::Duration::from_std(additional_ttl).unwrap_or(chrono::Duration::seconds(30));
        let lock_bytes =
            Bytes::from(serde_json::to_vec(&renewed).map_err(|e| Error::Internal {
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

            let storage = self.storage.clone();
            let path = self.lock_path.clone();
            let holder = self.holder_id.clone();
            let version = self.version.clone();

            handle.spawn(async move {
                // Write expired record via CAS - same approach as do_release().
                // Avoids race where delete could remove a new holder's lock.
                if let Ok(Some(meta)) = storage.head(&path).await
                    && meta.version == version
                    && let Ok(data) = storage.get(&path).await
                    && let Ok(info) = serde_json::from_slice::<LockInfo>(&data)
                    && info.holder_id == holder
                {
                    let expired = LockInfo {
                        holder_id: holder,
                        expires_at: crate::wall_clock() - chrono::Duration::seconds(1),
                        acquired_at: info.acquired_at,
                        sequence_number: info.sequence_number,
                        operation: None,
                    };
                    if let Ok(bytes) = serde_json::to_vec(&expired) {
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

async fn read_lock_bytes<S: StorageBackend + ?Sized>(
    storage: &S,
    path: &str,
    bounded: bool,
) -> Result<Bytes> {
    let bytes = if bounded {
        let probe_end = BOUNDED_LOCK_RECORD_BYTES as u64 + 1;
        storage.get_range(path, 0..probe_end).await?
    } else {
        storage.get(path).await?
    };
    check_lock_record_size(bounded, bytes.len())?;
    Ok(bytes)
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

    #[test]
    fn test_paths() {
        assert_eq!(paths::CATALOG_LOCK, "locks/catalog.lock.json");
        assert!(paths::ASSET_LOCK_PREFIX.starts_with("locks/"));
    }
}
