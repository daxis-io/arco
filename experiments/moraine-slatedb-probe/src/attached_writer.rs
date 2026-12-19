//! Bounded attached-writer scheduler for the sealed-WAL experiment.
//!
//! The scheduler borrows SlateDB's useful admission behavior without making a
//! process or a writer authoritative for every root: callers submit logical
//! mutations, the attached owner groups them by age/count, and each caller
//! receives the durable result for its own request. The queue is an
//! optimization around [`SealedWalOwner`], not a new commit protocol.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::ProbeError;
use crate::journal::Change;
use crate::sealed_wal::{SealedWalOwner, WalCommitResult};

const MAX_BATCH: usize = 256;
const MAX_BATCH_BYTES: usize = 256 * 1024;
const DEFAULT_MAX_QUEUED_BYTES: usize = 1024 * 1024;

struct PendingMutation {
    request_id: String,
    changes: Vec<Change>,
    reservation: ByteReservation,
    result: oneshot::Sender<Result<WalCommitResult, String>>,
}

struct ByteReservation {
    queued_bytes: Arc<AtomicUsize>,
    bytes: usize,
    armed: bool,
}

impl ByteReservation {
    fn release(&mut self) {
        self.armed = false;
        self.queued_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

impl Drop for ByteReservation {
    fn drop(&mut self) {
        if self.armed {
            self.queued_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

/// A bounded, on-demand writer attachment for one metastore root.
pub struct AttachedWalWriter {
    sender: mpsc::Sender<PendingMutation>,
    task: JoinHandle<()>,
    queued_bytes: Arc<AtomicUsize>,
    max_batch_bytes: usize,
    max_queued_bytes: usize,
}

impl AttachedWalWriter {
    /// Starts a scheduler around an already-attached owner.
    ///
    /// `max_batch` is the maximum number of logical mutations in one immutable
    /// WAL object. `flush_interval` bounds how long the first queued mutation
    /// waits for more work. `queue_capacity` bounds admission memory; callers
    /// await capacity rather than silently dropping a request.
    pub fn new(
        owner: SealedWalOwner,
        max_batch: usize,
        flush_interval: Duration,
        queue_capacity: usize,
    ) -> Result<Self, ProbeError> {
        Self::new_with_limits(
            owner,
            max_batch,
            flush_interval,
            queue_capacity,
            MAX_BATCH_BYTES,
            DEFAULT_MAX_QUEUED_BYTES,
        )
    }

    /// Starts a scheduler with explicit encoded-byte limits.
    pub fn new_with_limits(
        owner: SealedWalOwner,
        max_batch: usize,
        flush_interval: Duration,
        queue_capacity: usize,
        max_batch_bytes: usize,
        max_queued_bytes: usize,
    ) -> Result<Self, ProbeError> {
        if !(1..=MAX_BATCH).contains(&max_batch) {
            return Err(ProbeError::Invariant(format!(
                "attached WAL max batch must be between 1 and {MAX_BATCH}"
            )));
        }
        if flush_interval.is_zero() {
            return Err(ProbeError::Invariant(
                "attached WAL flush interval must be non-zero".to_string(),
            ));
        }
        if queue_capacity < max_batch {
            return Err(ProbeError::Invariant(
                "attached WAL queue capacity must cover one max batch".to_string(),
            ));
        }
        if !(1..=MAX_BATCH_BYTES).contains(&max_batch_bytes) || max_queued_bytes < max_batch_bytes {
            return Err(ProbeError::Invariant(
                "attached WAL byte limits are invalid".to_string(),
            ));
        }
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let queued_bytes = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(run(
            owner,
            receiver,
            max_batch,
            flush_interval,
            max_batch_bytes,
        ));
        Ok(Self {
            sender,
            task,
            queued_bytes,
            max_batch_bytes,
            max_queued_bytes,
        })
    }

    /// Enqueues one logical mutation and waits for its durable WAL result.
    pub async fn submit(
        &self,
        request_id: String,
        changes: Vec<Change>,
    ) -> Result<WalCommitResult, String> {
        let bytes = serde_json::to_vec(&(request_id.as_str(), &changes))
            .map_err(|error| format!("attached WAL mutation encoding failed: {error}"))?
            .len();
        if bytes > self.max_batch_bytes {
            return Err("attached WAL mutation exceeds its byte bound".to_string());
        }
        loop {
            let current = self.queued_bytes.load(Ordering::Acquire);
            let next = current
                .checked_add(bytes)
                .ok_or_else(|| "attached WAL queue byte limit overflowed".to_string())?;
            if next > self.max_queued_bytes {
                return Err("attached WAL queue byte limit exceeded".to_string());
            }
            if self
                .queued_bytes
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
        let reservation = ByteReservation {
            queued_bytes: Arc::clone(&self.queued_bytes),
            bytes,
            armed: true,
        };
        let (result, receiver) = oneshot::channel();
        if let Err(error) = self
            .sender
            .send(PendingMutation {
                request_id,
                changes,
                reservation,
                result,
            })
            .await
        {
            return Err(format!(
                "attached WAL scheduler stopped before admission: {error}"
            ));
        }
        receiver
            .await
            .map_err(|_| "attached WAL scheduler stopped before acknowledgment".to_string())?
    }

    /// Stops admission and drains all already-admitted mutations.
    pub async fn close(self) -> Result<(), String> {
        drop(self.sender);
        self.task
            .await
            .map_err(|error| format!("attached WAL scheduler task failed: {error}"))
    }
}

async fn run(
    mut owner: SealedWalOwner,
    mut receiver: mpsc::Receiver<PendingMutation>,
    max_batch: usize,
    flush_interval: Duration,
    max_batch_bytes: usize,
) {
    let mut carry = None;
    loop {
        let mut first = match carry.take() {
            Some(first) => first,
            None => match receiver.recv().await {
                Some(first) => first,
                None => break,
            },
        };
        let first_bytes = first.reservation.bytes;
        first.reservation.release();
        let deadline = Instant::now() + flush_interval;
        let mut pending = vec![first];
        let mut pending_bytes = first_bytes;
        while pending.len() < max_batch {
            tokio::select! {
                next = receiver.recv() => match next {
                    Some(mut next) => {
                        let next_bytes = next.reservation.bytes;
                        next.reservation.release();
                        if pending_bytes.saturating_add(next_bytes) > max_batch_bytes {
                            carry = Some(next);
                            break;
                        }
                        pending_bytes += next_bytes;
                        pending.push(next);
                    },
                    None => break,
                },
                () = sleep_until(deadline) => break,
            }
        }

        let requests = pending
            .iter()
            .map(|mutation| (mutation.request_id.clone(), mutation.changes.clone()))
            .collect::<Vec<_>>();
        let outcome = owner.append_batch(requests).await;
        match outcome {
            Ok(commits) => {
                for (mutation, commit) in pending.into_iter().zip(commits) {
                    let _ = mutation.result.send(Ok(commit));
                }
            }
            Err(error) => {
                let message = error.to_string();
                if matches!(error, ProbeError::Invariant(_)) {
                    // A malformed or conflicting request must not poison
                    // unrelated callers admitted in the same physical batch.
                    // Replaying one at a time preserves the durable WAL
                    // contract while isolating the request-specific failure.
                    for mutation in pending {
                        let result = owner
                            .append(&mutation.request_id, mutation.changes)
                            .await
                            .map_err(|error| error.to_string());
                        let _ = mutation.result.send(result);
                    }
                } else {
                    for mutation in pending {
                        let _ = mutation.result.send(Err(message.clone()));
                    }
                    if matches!(error, ProbeError::CasConflict(_)) {
                        break;
                    }
                }
            }
        }
    }
}
