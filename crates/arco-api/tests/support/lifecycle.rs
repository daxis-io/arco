//! Shared fixtures for the graceful-shutdown tests.

#![allow(dead_code)]
// Test-target lint scope (#331): helpers signal failure by panicking.
#![allow(clippy::expect_used, clippy::panic)]

use std::net::SocketAddr;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use arco_api::server::{BoundServer, Server, ServerBuilder};
use arco_core::lifecycle::{Lifecycle, LifecycleConfig};
use arco_core::storage::{
    ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Notify;

pub const READY_CHECK_KEY: &str = "__arco/ready-check";

const GATE_OFF: u8 = 0;
const GATE_READY_CHECK: u8 = 1;
const GATE_ALL_READS: u8 = 2;

/// Memory storage that can hold reads until released, so a request stays in
/// flight for as long as a test needs. Once released, reads pass for good.
#[derive(Debug, Default)]
pub struct GatedBackend {
    inner: MemoryBackend,
    mode: AtomicU8,
    released: AtomicBool,
    pub entered: Notify,
    release: Notify,
}

impl GatedBackend {
    /// Holds the readiness `HEAD` (`GET /ready`).
    pub fn gating_ready_check() -> Arc<Self> {
        let backend = Self::default();
        backend.mode.store(GATE_READY_CHECK, Ordering::SeqCst);
        Arc::new(backend)
    }

    /// Passes everything until [`Self::gate_all_reads`].
    pub fn open() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Holds every read from now on.
    pub fn gate_all_reads(&self) {
        self.mode.store(GATE_ALL_READS, Ordering::SeqCst);
    }

    /// Lets every held and future read through.
    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }

    async fn gate(&self, path: &str) {
        let gated = match self.mode.load(Ordering::SeqCst) {
            GATE_READY_CHECK => path == READY_CHECK_KEY,
            GATE_ALL_READS => true,
            _ => false,
        };
        if !gated {
            return;
        }
        self.entered.notify_one();
        loop {
            let released = self.release.notified();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            released.await;
        }
    }
}

#[async_trait]
impl StorageBackend for GatedBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.gate(path).await;
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.gate(path).await;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.gate(prefix).await;
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.gate(prefix).await;
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.gate(path).await;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

pub fn lifecycle(shutdown_timeout: Duration, ops: bool) -> Lifecycle {
    Lifecycle::new(LifecycleConfig {
        shutdown_timeout,
        critical_grace: Duration::from_secs(60),
        metrics_addr: ops.then(|| SocketAddr::from(([127, 0, 0, 1], 0))),
    })
}

pub fn dev_server(storage: Arc<dyn StorageBackend>) -> Server {
    ServerBuilder::new()
        .debug(true)
        .http_port(0)
        .grpc_port(0)
        .storage_backend(storage)
        .build()
}

/// The loopback address of a listener bound on all interfaces.
pub fn local(addr: SocketAddr) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], addr.port()))
}

pub async fn wait_until_refused(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if tokio::net::TcpStream::connect(addr).await.is_err() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{addr} still accepts connections after shutdown"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client")
}

pub fn spawn_run(bound: BoundServer) -> tokio::task::JoinHandle<arco_core::Result<()>> {
    tokio::spawn(bound.run())
}
