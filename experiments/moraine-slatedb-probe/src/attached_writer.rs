//! Bounded attached-writer scheduler for the sealed-WAL experiment.
//!
//! The scheduler borrows SlateDB's useful admission behavior without making a
//! process or a writer authoritative for every root: callers submit logical
//! mutations, the attached owner groups them by age/count, and each caller
//! receives the durable result for its own request. The queue is an
//! optimization around [`SealedWalOwner`], not a new commit protocol.

use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::ProbeError;
use crate::journal::Change;
use crate::sealed_wal::{SealedWalOwner, WalCommitResult};

const MAX_BATCH: usize = 256;

struct PendingMutation {
    request_id: String,
    changes: Vec<Change>,
    result: oneshot::Sender<Result<WalCommitResult, String>>,
}

/// A bounded, on-demand writer attachment for one metastore root.
pub struct AttachedWalWriter {
    sender: mpsc::Sender<PendingMutation>,
    task: JoinHandle<()>,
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
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let task = tokio::spawn(run(owner, receiver, max_batch, flush_interval));
        Ok(Self { sender, task })
    }

    /// Enqueues one logical mutation and waits for its durable WAL result.
    pub async fn submit(
        &self,
        request_id: String,
        changes: Vec<Change>,
    ) -> Result<WalCommitResult, String> {
        let (result, receiver) = oneshot::channel();
        self.sender
            .send(PendingMutation {
                request_id,
                changes,
                result,
            })
            .await
            .map_err(|_| "attached WAL scheduler stopped before admission".to_string())?;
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
) {
    while let Some(first) = receiver.recv().await {
        let deadline = Instant::now() + flush_interval;
        let mut pending = vec![first];
        while pending.len() < max_batch {
            tokio::select! {
                next = receiver.recv() => match next {
                    Some(next) => pending.push(next),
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
                for mutation in pending {
                    let _ = mutation.result.send(Err(message.clone()));
                }
                if matches!(
                    error,
                    ProbeError::CasConflict(_) | ProbeError::Backpressure(_)
                ) {
                    continue;
                }
            }
        }
    }
}
