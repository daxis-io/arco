#![allow(dead_code)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::missing_fields_in_debug)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arco_core::error::{Error, Result};
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot;

#[derive(Debug, Clone)]
pub enum SpyOp {
    Get {
        path: String,
        byte_len: usize,
    },
    GetRange {
        path: String,
        start: u64,
        end: u64,
        byte_len: usize,
    },
    Put {
        path: String,
        byte_len: usize,
        precondition: WritePrecondition,
    },
    Delete {
        path: String,
    },
    List {
        prefix: String,
    },
    Head {
        path: String,
    },
    SignedUrl {
        path: String,
    },
}

pub struct SpyBackend {
    inner: Arc<dyn StorageBackend>,
    ops: std::sync::Mutex<Vec<SpyOp>>,
    fail_get_prefixes: std::sync::Mutex<Vec<String>>,
    fail_on_list: AtomicBool,
    read_latency: Duration,
    reads_in_flight: AtomicUsize,
    peak_reads_in_flight: AtomicUsize,
    next_list: std::sync::Mutex<Option<oneshot::Receiver<Result<()>>>>,
    held_get: std::sync::Mutex<Option<(String, oneshot::Receiver<()>)>>,
}

struct PendingRead<'a>(&'a AtomicUsize);

impl Drop for PendingRead<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for SpyBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpyBackend")
            .field("ops_len", &self.ops.lock().expect("spy ops lock").len())
            .field("fail_on_list", &self.fail_on_list.load(Ordering::SeqCst))
            .finish()
    }
}

impl SpyBackend {
    pub fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            ops: std::sync::Mutex::new(Vec::new()),
            fail_get_prefixes: std::sync::Mutex::new(Vec::new()),
            fail_on_list: AtomicBool::new(false),
            read_latency: Duration::ZERO,
            reads_in_flight: AtomicUsize::new(0),
            peak_reads_in_flight: AtomicUsize::new(0),
            next_list: std::sync::Mutex::new(None),
            held_get: std::sync::Mutex::new(None),
        }
    }

    pub fn with_read_latency(mut self, latency: Duration) -> Self {
        self.read_latency = latency;
        self
    }

    pub fn peak_reads_in_flight(&self) -> usize {
        self.peak_reads_in_flight.load(Ordering::Relaxed)
    }

    /// Holds the next successful LIST after it has captured its result.
    pub fn hold_next_list(&self) -> oneshot::Sender<Result<()>> {
        let (release, hold) = oneshot::channel();
        *self.next_list.lock().expect("spy list lock") = Some(hold);
        release
    }

    pub fn hold_get(&self, path: String) -> oneshot::Sender<()> {
        let (release, hold) = oneshot::channel();
        *self.held_get.lock().expect("spy get lock") = Some((path, hold));
        release
    }

    async fn delay_read(&self) -> Option<PendingRead<'_>> {
        if self.read_latency.is_zero() {
            return None;
        }
        let count = self.reads_in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        let pending = PendingRead(&self.reads_in_flight);
        self.peak_reads_in_flight
            .fetch_max(count, Ordering::Relaxed);
        tokio::time::sleep(self.read_latency).await;
        Some(pending)
    }

    pub fn set_fail_on_list(&self, fail_on_list: bool) {
        self.fail_on_list.store(fail_on_list, Ordering::SeqCst);
    }

    pub fn ops(&self) -> Vec<SpyOp> {
        self.ops.lock().expect("spy ops lock").clone()
    }

    pub fn add_fail_get_prefix(&self, prefix: impl Into<String>) {
        self.fail_get_prefixes
            .lock()
            .expect("spy get prefixes lock")
            .push(prefix.into());
    }

    pub fn clear_ops(&self) {
        self.ops.lock().expect("spy ops lock").clear();
    }

    fn record(&self, op: SpyOp) {
        self.ops.lock().expect("spy ops lock").push(op);
    }

    fn should_fail_get(&self, path: &str) -> bool {
        self.fail_get_prefixes
            .lock()
            .expect("spy get prefixes lock")
            .iter()
            .any(|prefix| path.starts_with(prefix))
    }
}

#[async_trait]
impl StorageBackend for SpyBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        let hold = self
            .held_get
            .lock()
            .expect("spy get lock")
            .take_if(|(held, _)| held.as_str() == path);
        if let Some((_, hold)) = hold {
            hold.await.map_err(|_| Error::storage("get gate dropped"))?;
        }
        if self.should_fail_get(path) {
            self.record(SpyOp::Get {
                path: path.to_string(),
                byte_len: 0,
            });
            return Err(Error::storage(format!(
                "unexpected get() call for path '{path}'"
            )));
        }
        let _pending = self.delay_read().await;
        match self.inner.get(path).await {
            Ok(bytes) => {
                self.record(SpyOp::Get {
                    path: path.to_string(),
                    byte_len: bytes.len(),
                });
                Ok(bytes)
            }
            Err(err) => {
                self.record(SpyOp::Get {
                    path: path.to_string(),
                    byte_len: 0,
                });
                Err(err)
            }
        }
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        if self.should_fail_get(path) {
            self.record(SpyOp::GetRange {
                path: path.to_string(),
                start: range.start,
                end: range.end,
                byte_len: 0,
            });
            return Err(Error::storage(format!(
                "unexpected get_range() call for path '{path}'"
            )));
        }
        let start = range.start;
        let end = range.end;
        match self.inner.get_range(path, range).await {
            Ok(bytes) => {
                self.record(SpyOp::GetRange {
                    path: path.to_string(),
                    start,
                    end,
                    byte_len: bytes.len(),
                });
                Ok(bytes)
            }
            Err(err) => {
                self.record(SpyOp::GetRange {
                    path: path.to_string(),
                    start,
                    end,
                    byte_len: 0,
                });
                Err(err)
            }
        }
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.record(SpyOp::Put {
            path: path.to_string(),
            byte_len: data.len(),
            precondition: precondition.clone(),
        });
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.record(SpyOp::Delete {
            path: path.to_string(),
        });
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let _pending = self.delay_read().await;
        self.record(SpyOp::List {
            prefix: prefix.to_string(),
        });
        if self.fail_on_list.load(Ordering::SeqCst) {
            return Err(Error::storage(format!(
                "unexpected list() call for prefix '{prefix}'"
            )));
        }
        let entries = self.inner.list(prefix).await?;
        let hold = self.next_list.lock().expect("spy list lock").take();
        if let Some(hold) = hold {
            hold.await
                .map_err(|_| Error::storage("list gate dropped"))??;
        }
        Ok(entries)
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.record(SpyOp::Head {
            path: path.to_string(),
        });
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.record(SpyOp::SignedUrl {
            path: path.to_string(),
        });
        self.inner.signed_url(path, expiry).await
    }
}
