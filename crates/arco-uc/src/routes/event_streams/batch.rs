//! Coalesces appends to one exact stream in this server process.

use std::collections::BTreeMap;
use std::sync::Mutex;

use arco_core::ScopedStorage;
use arco_delta::{DeltaCommitCoordinator, MAX_OWNER_APPEND_EVENTS};
use chrono::Utc;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use super::{
    BoundEvent, DeltaRoot, Event, Privilege, StreamBinding, StreamReceipt,
    UnityCatalogRequestContext, UnityCatalogResult, UnityCatalogState, bad_request,
    initialize_append, load_stream_root, prepare_event, reject_table_commit_for_control_v1,
    unavailable,
};
use crate::routes::credentials::TableAccessSnapshot;

const MAX_QUEUED_APPENDS: usize = 32;
type StreamKey = (String, String, Uuid);

/// Shares one append worker per exact stream in the server.
#[derive(Default)]
pub struct EventStreamBatcher {
    queues: Mutex<BTreeMap<StreamKey, mpsc::Sender<QueuedAppend>>>,
}

pub(super) struct AppendStream {
    pub(super) storage: ScopedStorage,
    pub(super) binding: StreamBinding,
}

struct QueuedAppend {
    ctx: UnityCatalogRequestContext,
    event: Event,
    reply: oneshot::Sender<UnityCatalogResult<StreamReceipt>>,
}

pub(super) struct PendingAppend {
    pub(super) event_id: Uuid,
    receipt: oneshot::Receiver<UnityCatalogResult<StreamReceipt>>,
}

impl PendingAppend {
    pub(super) async fn finish(self) -> UnityCatalogResult<StreamReceipt> {
        self.receipt.await.map_err(|_| unavailable())?
    }
}

impl EventStreamBatcher {
    pub(super) fn enqueue(
        &self,
        state: &UnityCatalogState,
        stream: AppendStream,
        ctx: &UnityCatalogRequestContext,
        events: impl ExactSizeIterator<Item = Event>,
    ) -> UnityCatalogResult<Vec<PendingAppend>> {
        let key = (
            ctx.tenant.clone(),
            ctx.workspace.clone(),
            stream.binding.table_id,
        );
        let mut queues = self.queues.lock().map_err(|_| unavailable())?;
        if queues.get(&key).is_some_and(mpsc::Sender::is_closed) {
            queues.remove(&key);
        }
        let sender = queues.entry(key.clone()).or_insert_with(|| {
            let (sender, receiver) = mpsc::channel(MAX_QUEUED_APPENDS);
            tokio::spawn(flush_batches(state.clone(), key, stream, receiver));
            sender
        });
        let permits = sender
            .try_reserve_many(events.len())
            .map_err(|_| unavailable())?;
        let pending = permits
            .zip(events)
            .map(|(permit, event)| {
                let event_id = event.source_event_id;
                let (reply, receipt) = oneshot::channel();
                permit.send(QueuedAppend {
                    ctx: ctx.clone(),
                    event,
                    reply,
                });
                PendingAppend { event_id, receipt }
            })
            .collect();
        drop(queues);
        Ok(pending)
    }
}

async fn flush_batches(
    state: UnityCatalogState,
    key: StreamKey,
    stream: AppendStream,
    mut receiver: mpsc::Receiver<QueuedAppend>,
) {
    while let Some(first) = receiver.recv().await {
        // Appends queued by now arrived before the first permission read below.
        let queued = {
            let Ok(_queues) = state.event_stream_batcher.queues.lock() else {
                break;
            };
            receiver.len()
        };
        let mut admission = BatchAdmission::default();
        let mut authorized = Vec::with_capacity(MAX_OWNER_APPEND_EVENTS);
        authorized.extend(admission.admit(&state, &stream.binding, first).await);
        // Collect arrivals during the first authorization read. The sender lock
        // keeps a producer's enqueue visible as a unit to this drain.
        let arrivals: Vec<_> = {
            let Ok(_queues) = state.event_stream_batcher.queues.lock() else {
                break;
            };
            std::iter::from_fn(|| receiver.try_recv().ok())
                .take(MAX_OWNER_APPEND_EVENTS - 1)
                .collect()
        };
        for (index, append) in arrivals.into_iter().enumerate() {
            admission.late = index >= queued;
            authorized.extend(admission.admit(&state, &stream.binding, append).await);
        }
        commit_batch(&state, &stream, admission, authorized).await;
        let Ok(mut queues) = state.event_stream_batcher.queues.lock() else {
            break;
        };
        // Senders enqueue under this lock. An empty worker can retire without
        // racing a new request for the same stream.
        if receiver.is_empty() {
            queues.remove(&key);
            break;
        }
    }
}

/// What one batch is admitted on.
///
/// A request is never decided on permissions read before it arrived. An
/// unchanged ledger watermark is not enough: the format marker can appear
/// without moving it, and a marked root hides an unfinished bootstrap.
#[derive(Default)]
struct BatchAdmission {
    snapshot: Option<TableAccessSnapshot>,
    /// Read after the last append of the batch arrived, for those that came
    /// after `snapshot` was started.
    late_snapshot: Option<TableAccessSnapshot>,
    late: bool,
    root: Option<DeltaRoot>,
}

impl BatchAdmission {
    async fn admit(
        &mut self,
        state: &UnityCatalogState,
        binding: &StreamBinding,
        mut queued: QueuedAppend,
    ) -> Option<QueuedAppend> {
        let result = async {
            let ctx = &queued.ctx;
            reject_table_commit_for_control_v1(state, ctx)?;
            let table_id = binding.table_id.to_string();
            let slot = if self.late {
                &mut self.late_snapshot
            } else {
                &mut self.snapshot
            };
            if slot.is_none() {
                *slot = Some(TableAccessSnapshot::load(state, ctx, &table_id).await?);
            }
            let snapshot = slot.as_ref().ok_or_else(unavailable)?;
            let target = snapshot.require_table_grant(state, ctx, &table_id, Privilege::Modify)?;
            if self.root.is_none() {
                self.root = Some(load_stream_root(state, ctx, binding).await?);
            }
            let root = self.root.as_ref().ok_or_else(unavailable)?;
            snapshot.require_write_path(state, ctx, &root.uri, target)?;
            if !queued.event.admit(&binding.schema) {
                return Err(bad_request("event_invalid"));
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => Some(queued),
            Err(err) => {
                let _ = queued.reply.send(Err(err));
                None
            }
        }
    }
}

async fn commit_batch(
    state: &UnityCatalogState,
    stream: &AppendStream,
    admission: BatchAdmission,
    authorized: Vec<QueuedAppend>,
) {
    // Revalidating the older snapshot covers both: it fails if the ledger moved
    // after either was read.
    let snapshot = admission.snapshot.or(admission.late_snapshot);
    let (Some(root), Some(snapshot), Some(first)) = (admission.root, snapshot, authorized.first())
    else {
        return;
    };
    let paths = root.paths;
    let publish_context = first.ctx.clone();
    let coordinator = DeltaCommitCoordinator::with_paths(stream.storage.clone(), paths.clone());
    if let Err(err) = initialize_append(
        state,
        stream,
        &paths,
        &coordinator,
        &publish_context,
        &snapshot,
    )
    .await
    {
        for append in authorized {
            let _ = append.reply.send(Err(err.clone()));
        }
        return;
    }
    let mut appends = Vec::with_capacity(authorized.len());
    let mut replies = Vec::with_capacity(authorized.len());
    for QueuedAppend { ctx, event, reply } in authorized {
        let id = event.source_event_id;
        let row = BoundEvent {
            workspace_id: ctx.workspace.clone(),
            event,
        };
        let result = async {
            snapshot.revalidate(state, &ctx).await?;
            prepare_event(&stream.storage, &paths, &stream.binding.schema, &row).await
        }
        .await;
        match result {
            Ok(payload) => {
                appends.push((id, payload));
                replies.push((id, reply));
            }
            Err(err) => {
                let _ = reply.send(Err(err));
            }
        }
    }
    if appends.is_empty() {
        return;
    }
    if let Err(err) = snapshot.revalidate(state, &publish_context).await {
        for (_, reply) in replies {
            let _ = reply.send(Err(err.clone()));
        }
        return;
    }
    let result = coordinator.commit_owner_appends(&appends, Utc::now()).await;
    for (id, reply) in replies {
        let receipt = result
            .as_ref()
            .ok()
            .and_then(|receipts| receipts.get(&id))
            .map(|commit| StreamReceipt {
                source_event_id: id,
                commit_version: commit.version,
            })
            .ok_or_else(unavailable);
        let _ = reply.send(receipt);
    }
}
