//! Optional, process-local admission to one tenant-bound indexed publisher.
//! No authority lives here. Another process can always win the HEAD CAS.
//!
//! No attempt is held after a HEAD write with an unknown outcome. The next group
//! pins HEAD again and sees one of two states:
//! - HEAD has moved. The group starts from that state. It has the receipts of the
//!   original if that landed. Otherwise the original can never land.
//! - HEAD has not moved. Both writes then name the same version, and the store
//!   accepts at most one. If the original lands first, the group conflicts and
//!   starts again. If the group lands first, the original can never land, because
//!   HEAD bytes never repeat.
//!
//! The original callers keep the unknown outcome and retry with their keys. Direct
//! creates and a restarted server rely on the same argument.
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep_until};

use super::{
    CatalogAuthorizer, CatalogCaller, CatalogError, ControlPlaneScope, IndexedCatalog,
    PermissionPin, Publisher, RawValue, Result, unknown,
};
use crate::catalog_authority::validate_name;
use crate::idempotency::validate_uuidv7;

#[path = "../../diagnostic.rs"]
mod diagnostic;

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

// A worker that ends abnormally closes this queue until the metastore is opened
// again. Its write may still land, so in-flight receivers see Unknown. Closing
// is not what makes a later create safe. The condition on HEAD does that.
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
    fn next(&mut self) -> Next {
        self.active = 0;
        self.fifo.retain(|entry| !entry.reply.is_closed());
        let Some(first) = self.fifo.front() else {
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
        let publisher = self.queue.catalog.publisher();
        loop {
            let next = {
                let Ok(mut state) = self.queue.state.lock() else {
                    return;
                };
                state.next()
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
                    if Box::pin(self.queue.publish(&publisher, batch))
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
    async fn publish(&self, publisher: &Publisher<'_>, batch: Vec<Entry>) -> Result<()> {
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
                    fail_group(&error, senders);
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

// An error outside the ordered outcomes belongs to the entire remaining
// submission. A denial is always an outcome of one member. Never copy
// caller-specific diagnostics to another member.
fn fail_group(error: &CatalogError, senders: VecDeque<oneshot::Sender<Reply>>) {
    let response: fn() -> CatalogError = match error {
        CatalogError::ConflictBudgetExhausted { .. } => || CatalogError::ConflictBudgetExhausted {
            message: "indexed group conflict budget exhausted".into(),
        },
        CatalogError::LockContended { .. } => busy,
        CatalogError::MaintenanceBackpressure { .. } => || CatalogError::MaintenanceBackpressure {
            message: "indexed authority needs maintenance".into(),
        },
        CatalogError::RequestFailed {
            http_status: 503, ..
        } => || CatalogError::RequestFailed {
            http_status: 503,
            message: "scope_not_ready".into(),
        },
        CatalogError::AmbiguousAuthorityOutcome { .. } => unknown,
        _ => {
            // The permission loader already logged the cause of this placeholder.
            if !matches!(error, CatalogError::Storage { message } if message == super::AUTHORIZATION_UNAVAILABLE)
            {
                tracing::warn!(
                    internal_error = %diagnostic::redact_diagnostic(&error.to_string(), |_| None),
                    "indexed catalog group failed"
                );
            }
            || CatalogError::Storage {
                message: "indexed group publication failed".into(),
            }
        }
    };
    for reply in senders {
        let _ = reply.send(Err(response()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "test-utils")]
    use crate::catalog_authority::indexed_schema::tests::{
        caller, catalog_creator, key_of, open_catalog,
    };

    #[test]
    fn seal_only_the_first_fitting_prefix_and_keep_the_original_deadline() {
        let mut state = State {
            running: true,
            ..State::default()
        };
        let deadline = Instant::now() + Duration::from_mins(1);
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
        let Next::Sealed(first) = state.next() else {
            panic!("expected byte cutoff")
        };
        assert_eq!(first.len(), 1);
        let Next::Sealed(second) = state.next() else {
            panic!("expected member cutoff")
        };
        assert_eq!(second.len(), MEMBERS);
        assert_eq!(state.active, MEMBERS);
        assert_eq!(second.first().unwrap().name, "2");
        assert_eq!(state.fifo.len(), 1);
        assert!(matches!(state.next(), Next::Wait(at) if at==deadline));
        state.fifo.front_mut().unwrap().deadline = Instant::now();
        assert!(matches!(state.next(),Next::Sealed(batch) if batch.len()==1));
        assert!(matches!(state.next(), Next::Done));
        assert!(!state.running);
        assert_eq!(state.active, 0);
    }

    #[cfg(feature = "test-utils")]
    fn batch(labels: &[&str]) -> (Vec<Entry>, Vec<oneshot::Receiver<Reply>>) {
        labels
            .iter()
            .map(|label| {
                let (reply, answer) = oneshot::channel();
                let entry = Entry {
                    name: (*label).into(),
                    key: key_of(label),
                    caller: caller("alice"),
                    bytes: 0,
                    deadline: Instant::now(),
                    reply,
                };
                (entry, answer)
            })
            .unzip()
    }

    #[cfg(feature = "test-utils")]
    async fn group_logs(fail: impl AsyncFnOnce(Arc<IndexedCatalog>, Vec<Entry>)) -> String {
        use std::io::{Read, Seek};

        let (backend, catalog) = Box::pin(open_catalog()).await;
        let mut file = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(file.try_clone().unwrap())
            .without_time()
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let (mut entries, answers) = batch(&["private_sales", "private_orders"]);
        entries.last_mut().unwrap().caller = caller("bob");
        backend.counts.reset();
        fail(Arc::new(catalog), entries).await;
        assert_eq!(backend.counts.snapshot()[4], 0);
        for mut answer in answers {
            assert!(
                matches!(answer.try_recv().unwrap(), Err(CatalogError::Storage { message }) if message == "indexed group publication failed")
            );
        }
        let mut logs = String::new();
        file.rewind().unwrap();
        file.read_to_string(&mut logs).unwrap();
        for secret in [
            "alice",
            "bob",
            "private_sales",
            "private_orders",
            &key_of("private_sales"),
            &key_of("private_orders"),
            "signature-sentinel",
            "header-sentinel",
        ] {
            assert!(!logs.contains(secret));
        }
        logs
    }

    #[cfg(feature = "test-utils")]
    async fn loader_logs(error: fn() -> CatalogError) -> String {
        group_logs(async move |catalog, entries| {
            let queue = IndexedCatalogQueue {
                catalog,
                loader: Box::new(move || {
                    Box::new(move |_, _| Box::pin(std::future::ready(Err(error()))))
                }),
                state: Mutex::default(),
                wake: Notify::new(),
            };
            queue
                .publish(&queue.catalog.publisher(), entries)
                .await
                .unwrap();
        })
        .await
    }

    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn a_permission_failure_is_warned_about_only_once() {
        let logs = loader_logs(|| CatalogError::PreconditionFailed {
            message: "permission prefix unavailable".into(),
        })
        .await;
        assert_eq!(logs.matches("permission prefix unavailable").count(), 1);
        assert_eq!(
            logs.matches("enforcing authorization is unavailable")
                .count(),
            1
        );
        assert_eq!(logs.matches("WARN").count(), 1);
    }

    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn group_integrity_reason_is_logged_once_and_redacted() {
        let logs = group_logs(async |_, entries| {
            let error = CatalogError::InvariantViolation {
                message: "invalid root https://storage.example/object?sig=signature-sentinel Authorization: Bearer header-sentinel".into(),
            };
            fail_group(&error, entries.into_iter().map(|entry| entry.reply).collect());
        }).await;
        assert_eq!(
            logs.matches("invalid root").count(),
            1,
            "missing or repeated group integrity reason"
        );
    }

    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn group_storage_reason_is_logged_once_without_member_or_provider_secrets() {
        let logs = loader_logs(|| CatalogError::Storage {
            message: "provider denied GET https://storage.example/object?sig=signature-sentinel Authorization: Bearer header-sentinel".into(),
        }).await;
        assert_eq!(
            logs.matches("provider denied GET").count(),
            1,
            "missing or repeated group storage reason"
        );
    }

    /// The worker never seals more than `MEMBERS`, and small creates do not fill
    /// a revision. A longer batch splits at the publisher's limit of 64 results.
    /// The replies then take the same path as after a split on a full revision.
    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn an_unknown_second_part_keeps_the_first_results_and_the_next_batch_recovers() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (backend, catalog) = Box::pin(open_catalog()).await;
        let catalog = Arc::new(catalog);
        let loads = Arc::new(AtomicUsize::new(0));
        let queue = IndexedCatalogQueue {
            catalog: Arc::clone(&catalog),
            loader: Box::new({
                let (backend, loads) = (Arc::clone(&backend), Arc::clone(&loads));
                move || {
                    let (backend, loads) = (Arc::clone(&backend), Arc::clone(&loads));
                    Box::new(move |_, pin| {
                        // The first part loads at admission and at disclosure.
                        // The third load admits the second part.
                        if loads.fetch_add(1, Ordering::SeqCst) == 2 {
                            backend.lose("/indexed/head", false);
                        }
                        Box::pin(std::future::ready(Ok(catalog_creator(pin.position()))))
                    })
                }
            }),
            state: Mutex::default(),
            wake: Notify::new(),
        };
        let publisher = catalog.publisher();
        backend.counts.reset();

        let mut labels = vec!["sales"; 64];
        labels.extend(["inventory", "orders"]);
        let (entries, answers) = batch(&labels);
        queue.publish(&publisher, entries).await.unwrap();
        let mut settled = Vec::new();
        for (place, mut answer) in answers.into_iter().enumerate() {
            let answer = answer.try_recv().unwrap();
            if place < 64 {
                settled.push(answer.unwrap().get().to_owned());
            } else {
                assert!(
                    matches!(answer, Err(CatalogError::AmbiguousAuthorityOutcome { .. })),
                    "{place}: {answer:?}"
                );
            }
        }
        assert!(settled.first().unwrap().contains("sales"));
        assert!(settled.iter().all(|one| Some(one) == settled.first()));
        assert_eq!(loads.load(Ordering::SeqCst), 3);
        assert_eq!(backend.counts.snapshot()[4], 2);

        let (entries, answers) = batch(&["orders", "inventory", "sales"]);
        queue.publish(&publisher, entries).await.unwrap();
        for (mut answer, name) in answers.into_iter().zip(["orders", "inventory", "sales"]) {
            let created = answer.try_recv().unwrap().unwrap();
            assert!(created.get().contains(name), "{created}");
            if name == "sales" {
                assert_eq!(Some(created.get()), settled.first().map(String::as_str));
            }
        }
        assert_eq!(backend.counts.snapshot()[4], 3);
    }
}
