//! Optional, process-local admission to one tenant-bound indexed publisher.
//! No authority lives here. Another process can always win the HEAD CAS.
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep_until};

use super::{
    Attempt, CatalogAuthorizer, CatalogCaller, CatalogError, ControlPlaneScope, IndexedCatalog,
    PermissionPin, Publisher, RawValue, Resolution, Result, Work, unknown,
};
use crate::catalog_authority::validate_name;
use crate::idempotency::validate_uuidv7;

const CAPACITY: usize = 64;
const MEMBERS: usize = 16;
const GROUP_BYTES: usize = 16 * 1024;
const WINDOW: Duration = Duration::from_millis(5);

type Reply = Result<Box<RawValue>>;
type Loader = Box<
    dyn Fn(ControlPlaneScope, PermissionPin) -> BoxFuture<'static, Result<CatalogAuthorizer>>
        + Send
        + Sync,
>;

/// An optional FIFO for catalog creates on one open metastore binding.
///
/// The binding owns one queue. A worker runs only while there is work. A
/// request that loses its receiver after sealing still runs to completion.
/// Retries must use the original key, even after reopening the metastore.
pub struct IndexedCatalogQueue {
    catalog: Arc<IndexedCatalog>,
    loader: Box<dyn Fn() -> Loader + Send + Sync>,
    state: Mutex<State>,
    wake: Notify,
}

#[derive(Default)]
struct State {
    fifo: VecDeque<Entry>,
    running: bool,
    stopped: bool,
    // Charge the entire sealed batch until all ordered suffixes have drained.
    active: usize,
    // An unresolved conditional write must survive an empty queue. The
    // next drain attempts proof before allowing any new publication.
    pending: Option<Attempt>,
}

struct Entry {
    name: String,
    key: String,
    caller: CatalogCaller,
    bytes: usize,
    deadline: Instant,
    reply: oneshot::Sender<Reply>,
}

fn busy() -> CatalogError {
    CatalogError::LockContended {
        message: "indexed publication queue unavailable".into(),
    }
}

impl IndexedCatalogQueue {
    /// Use the same permission source as direct requests. The factory gives
    /// each publisher submission its own request-local cache.
    ///
    /// # Errors
    /// Refuses a catalog without tenant identity.
    pub fn new<Factory, Load, F>(
        catalog: Arc<IndexedCatalog>,
        factory: Factory,
    ) -> Result<Arc<Self>>
    where
        Factory: Fn() -> Load + Send + Sync + 'static,
        Load: Fn(ControlPlaneScope, PermissionPin) -> F + Send + Sync + 'static,
        F: Future<Output = Result<CatalogAuthorizer>> + Send + 'static,
    {
        if catalog.immutable_reads.tenant.is_none() {
            return Err(CatalogError::Validation {
                message: "queued creates require tenant identity".into(),
            });
        }
        Ok(Arc::new(Self {
            catalog,
            loader: Box::new(move || {
                let load = factory();
                Box::new(move |scope, pin| Box::pin(load(scope, pin)))
            }),
            state: Mutex::default(),
            wake: Notify::new(),
        }))
    }

    /// Enqueue a create from a verified caller. No storage work on overflow.
    ///
    /// # Errors
    /// Returns busy before admission, the member's own publication result
    /// after admission, or an unknown outcome if the worker was interrupted.
    pub async fn create_catalog(
        self: &Arc<Self>,
        name: &str,
        caller: CatalogCaller,
        key: &str,
    ) -> Reply {
        validate_name(name, "catalog")?;
        validate_uuidv7(key).map_err(|error| CatalogError::Validation {
            message: error.to_string(),
        })?;
        if caller.scope() != &self.catalog.scope {
            return Err(super::catalog_create_forbidden());
        }
        // Charge variable request data, including caller-controlled headers.
        // The scope is constant on this binding. The engine independently
        // enforces its encoded byte/page limits and may return a suffix.
        let bytes = name.len()
            + key.len()
            + caller.principal_id().len()
            + caller.request_record_id().len()
            + caller.client_request_id().map_or(0, str::len)
            + caller
                .identity()
                .map_or(0, |id| id.issuer.len() + id.principal_claim.len());
        if bytes > GROUP_BYTES {
            return Err(CatalogError::Validation {
                message: "indexed create exceeds the queue byte limit".into(),
            });
        }
        let (reply, answer) = oneshot::channel();
        self.enqueue(Entry {
            name: name.to_owned(),
            key: key.to_owned(),
            caller,
            bytes,
            deadline: Instant::now() + WINDOW,
            reply,
        })?;
        answer.await.unwrap_or_else(|_| Err(unknown()))
    }

    fn enqueue(self: &Arc<Self>, entry: Entry) -> Result<()> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| busy())?;
        let mut state = self.state.lock().map_err(|_| busy())?;
        if state.stopped || state.active + state.fifo.len() >= CAPACITY {
            return Err(busy());
        }
        state.fifo.push_back(entry);
        let running = state.running;
        state.running = true;
        // Runtime shutdown may drop a spawned future synchronously. Its
        // cleanup takes this same lock, so release it before dispatch.
        drop(state);
        if running {
            self.wake.notify_one();
        } else {
            let worker = Worker {
                queue: self.clone(),
                finished: false,
            };
            runtime.spawn(worker.run());
        }
        Ok(())
    }
}

// Closing admission on abnormal exit prevents a replacement worker from
// bypassing an unrecorded attempt. In-flight receivers see Unknown.
struct Worker {
    queue: Arc<IndexedCatalogQueue>,
    finished: bool,
}

impl Drop for Worker {
    fn drop(&mut self) {
        if !self.finished {
            let mut state = self
                .queue
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.stopped = true;
            state.fifo.clear();
        }
    }
}

enum Next {
    Done,
    Wait(Instant),
    Sealed(Vec<Entry>),
}

impl State {
    fn next(&mut self, pending: &mut Option<Attempt>) -> Next {
        self.active = 0;
        self.fifo.retain(|entry| !entry.reply.is_closed());
        let Some(first) = self.fifo.front() else {
            self.pending = pending.take();
            self.running = false;
            return Next::Done;
        };
        let mut bytes = 0;
        let mut count = 0;
        for item in self.fifo.iter().take(MEMBERS) {
            if bytes + item.bytes > GROUP_BYTES {
                break;
            }
            bytes += item.bytes;
            count += 1;
        }
        if count == self.fifo.len()
            && count < MEMBERS
            && bytes < GROUP_BYTES
            && Instant::now() < first.deadline
        {
            return Next::Wait(first.deadline);
        }
        self.active = count;
        Next::Sealed(self.fifo.drain(..count).collect())
    }
}

impl Worker {
    async fn run(mut self) {
        let mut publisher = self.queue.catalog.publisher();
        publisher.root.pending = {
            let Ok(mut state) = self.queue.state.lock() else {
                return;
            };
            state.pending.take()
        };
        loop {
            let next = {
                let Ok(mut state) = self.queue.state.lock() else {
                    return;
                };
                state.next(&mut publisher.root.pending)
            };
            match next {
                Next::Done => {
                    self.finished = true;
                    return;
                }
                Next::Wait(until) => tokio::select! {
                    () = sleep_until(until) => {},
                    () = self.queue.wake.notified() => {},
                },
                Next::Sealed(batch) => {
                    if publisher.root.pending.is_some()
                        && !matches!(
                            publisher.root.settle(&mut Work::default()).await,
                            Ok(Resolution::Published(_) | Resolution::NotPublished)
                        )
                    {
                        for item in batch {
                            let _ = item.reply.send(Err(busy()));
                        }
                        continue;
                    }
                    if Box::pin(self.queue.publish(&mut publisher, batch))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    }
}

impl IndexedCatalogQueue {
    async fn publish(&self, publisher: &mut Publisher<'_>, batch: Vec<Entry>) -> Result<()> {
        let mut commands = Vec::with_capacity(batch.len());
        let mut senders = VecDeque::with_capacity(batch.len());
        let (names, entries): (Vec<_>, Vec<_>) = batch
            .into_iter()
            .map(|e| (e.name, (e.caller, e.key, e.reply)))
            .unzip();
        for (name, (caller, key, reply)) in names.iter().zip(entries) {
            match self.catalog.catalog_command(name, caller, &key) {
                Ok(command) => {
                    commands.push(command);
                    senders.push_back(reply);
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        while !commands.is_empty() {
            let count = commands.len();
            let load = (self.loader)();
            match publisher.commit(commands, &load).await {
                Ok(group) => {
                    if group.outcomes.is_empty()
                        || group.outcomes.len() + group.not_taken.len() != count
                    {
                        return Err(unknown());
                    }
                    for result in group.outcomes {
                        let reply = senders.pop_front().ok_or_else(unknown)?;
                        let _ = reply.send(result.map(|done| done.response));
                    }
                    commands = group.not_taken;
                }
                Err(error) => {
                    for reply in senders {
                        let _ = reply.send(Err(group_error(&error)));
                    }
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

// An error outside the ordered outcomes belongs to the entire remaining
// submission. Never copy caller-specific diagnostics to another member.
fn group_error(error: &CatalogError) -> CatalogError {
    match error {
        CatalogError::ConflictBudgetExhausted { .. } => CatalogError::ConflictBudgetExhausted {
            message: "indexed group conflict budget exhausted".into(),
        },
        CatalogError::LockContended { .. } => busy(),
        CatalogError::MaintenanceBackpressure { .. } => CatalogError::MaintenanceBackpressure {
            message: "indexed authority needs maintenance".into(),
        },
        CatalogError::RequestFailed {
            http_status: 403, ..
        } => super::catalog_create_forbidden(),
        CatalogError::RequestFailed {
            http_status: 503, ..
        } => CatalogError::RequestFailed {
            http_status: 503,
            message: "scope_not_ready".into(),
        },
        CatalogError::AmbiguousAuthorityOutcome { .. } => unknown(),
        _ => CatalogError::Storage {
            message: "indexed group publication failed".into(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_only_the_first_fitting_prefix_and_keep_the_original_deadline() {
        let mut state = State {
            running: true,
            ..State::default()
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut receivers = Vec::new();
        let mut push = |bytes| {
            let (reply, receiver) = oneshot::channel();
            receivers.push(receiver);
            state.fifo.push_back(Entry {
                name: receivers.len().to_string(),
                key: String::new(),
                caller: CatalogCaller::new(
                    "caller",
                    ControlPlaneScope::new("a", "b", "b").unwrap(),
                    None,
                ),
                bytes,
                deadline,
                reply,
            });
        };
        push(GROUP_BYTES - 1);
        for _ in 0..=MEMBERS {
            push(2);
        }
        let mut pending = None;
        let Next::Sealed(first) = state.next(&mut pending) else {
            panic!("expected byte cutoff")
        };
        assert_eq!(first.len(), 1);
        let Next::Sealed(second) = state.next(&mut pending) else {
            panic!("expected member cutoff")
        };
        assert_eq!(second.len(), MEMBERS);
        assert_eq!(state.active, MEMBERS);
        assert_eq!(second.first().unwrap().name, "2");
        assert_eq!(state.fifo.len(), 1);
        assert!(matches!(state.next(&mut pending), Next::Wait(at) if at==deadline));
        state.fifo.front_mut().unwrap().deadline = Instant::now();
        assert!(matches!(state.next(&mut pending),Next::Sealed(batch) if batch.len()==1));
        assert!(matches!(state.next(&mut pending), Next::Done));
        assert!(!state.running);
        assert_eq!(state.active, 0);
    }
}
