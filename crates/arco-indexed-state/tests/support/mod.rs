#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{MemoryBackend, ScopedStorage};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot;

#[derive(Default)]
pub struct Counts {
    pub bound: AtomicU64,
    pub range: AtomicU64,
    pub get: AtomicU64,
    pub head: AtomicU64,
    pub put: AtomicU64,
    pub read_bytes: AtomicU64,
    pub write_bytes: AtomicU64,
}
impl Counts {
    pub fn reset(&self) {
        for counter in [
            &self.bound,
            &self.range,
            &self.get,
            &self.head,
            &self.put,
            &self.read_bytes,
            &self.write_bytes,
        ] {
            counter.store(0, Ordering::SeqCst);
        }
    }
    pub fn snapshot(&self) -> [u64; 7] {
        [
            &self.bound,
            &self.range,
            &self.get,
            &self.head,
            &self.put,
            &self.read_bytes,
            &self.write_bytes,
        ]
        .map(|c| c.load(Ordering::SeqCst))
    }
}

struct Pause {
    path: &'static str,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    lose: bool,
}

/// Every reader and writer shares this gate, making bytes/version a real atomic observation.
#[derive(Default)]
pub struct Backend {
    pub inner: MemoryBackend,
    pub counts: Counts,
    pub(crate) gate: tokio::sync::Mutex<()>,
    pause: Mutex<Option<Pause>>,
    pub fail_head: AtomicBool,
    /// Reads of immutable objects fail.
    pub fail_range: AtomicBool,
    pub unsupported_native: AtomicBool,
    pub omit_head_version: AtomicBool,
    /// Success replies then prove nothing about the stored bytes.
    pub unverified: AtomicBool,
    lost: Mutex<Vec<(&'static str, bool)>>,
    /// Listings fail, or never get past their first page.
    pub fail_list: AtomicBool,
    pub stuck_list: AtomicBool,
    pub paths: Mutex<Vec<String>>,
    pub ranges: Mutex<Vec<(String, Range<u64>)>>,
}
impl Backend {
    pub fn storage(self: &Arc<Self>, workspace: &str) -> ScopedStorage {
        ScopedStorage::new(self.clone(), "tenant", workspace).unwrap()
    }
    /// Loses the reply of the next write to a path that contains `path`.
    /// `lands` says whether the write itself takes effect.
    pub fn lose(&self, path: &'static str, lands: bool) {
        self.lost.lock().unwrap().push((path, lands));
    }
    fn take_loss(&self, path: &str) -> Option<bool> {
        let mut lost = self.lost.lock().unwrap();
        let at = lost.iter().position(|(needle, _)| path.contains(needle))?;
        Some(lost.remove(at).1)
    }
    pub fn arm(
        &self,
        path: &'static str,
        lose: bool,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (tx, rx) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        assert!(
            self.pause
                .lock()
                .unwrap()
                .replace(Pause {
                    path,
                    reached: tx,
                    release: wait,
                    lose
                })
                .is_none()
        );
        (rx, release)
    }
}

#[async_trait]
impl StorageBackend for Backend {
    /// The fixture authority of hold enrollments, which need a provable store.
    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        endpoint == "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
            && bucket == "test-bucket"
    }
    fn verifies_put_body(&self) -> bool {
        !self.unverified.load(Ordering::SeqCst)
    }
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        limit: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let _gate = self.gate.lock().await;
        self.counts.bound.fetch_add(1, Ordering::SeqCst);
        if self.unsupported_native.load(Ordering::SeqCst) {
            return Err(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        let bytes = self.inner.get(path).await?;
        let meta = self.inner.head(path).await?.unwrap();
        if bytes.len() > limit {
            return Err(arco_core::Error::storage("bounded body too large"));
        }
        self.counts
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::SeqCst);
        Ok((bytes, meta))
    }
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let _gate = self.gate.lock().await;
        self.counts.get.fetch_add(1, Ordering::SeqCst);
        let bytes = self.inner.get(path).await?;
        self.counts
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::SeqCst);
        Ok(bytes)
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        let _gate = self.gate.lock().await;
        self.counts.range.fetch_add(1, Ordering::SeqCst);
        self.paths.lock().unwrap().push(path.into());
        self.ranges
            .lock()
            .unwrap()
            .push((path.into(), range.clone()));
        if self.fail_range.load(Ordering::SeqCst) {
            return Err(arco_core::Error::storage("range read failed"));
        }
        let bytes = self.inner.get_range(path, range).await?;
        self.counts
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::SeqCst);
        drop(_gate);
        let pause = {
            let mut pause = self.pause.lock().unwrap();
            if pause.as_ref().is_some_and(|p| {
                p.path
                    .strip_prefix("read:")
                    .is_some_and(|needle| path.contains(needle))
            }) {
                pause.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.reached.send(()).unwrap();
            let _ = pause.release.await;
        }
        Ok(bytes)
    }
    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let _gate = self.gate.lock().await;
        self.counts.head.fetch_add(1, Ordering::SeqCst);
        self.inner.head(path).await
    }
    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.counts.put.fetch_add(1, Ordering::SeqCst);
        self.counts
            .write_bytes
            .fetch_add(bytes.len() as u64, Ordering::SeqCst);
        let loss = self.take_loss(path);
        if loss == Some(false) {
            return Err(arco_core::Error::storage("request lost"));
        }
        let result = {
            let _gate = self.gate.lock().await;
            if path.ends_with("/indexed/head") && self.fail_head.swap(false, Ordering::SeqCst) {
                return Err(arco_core::Error::storage("before submission"));
            }
            self.inner.put(path, bytes, precondition).await
        }?;
        if loss == Some(true) {
            return Err(arco_core::Error::storage("accepted response lost"));
        }
        let pause = {
            let mut pause = self.pause.lock().unwrap();
            if pause.as_ref().is_some_and(|p| path.contains(p.path)) {
                pause.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.reached.send(()).unwrap();
            pause.release.await.unwrap();
            if pause.lose {
                return Err(arco_core::Error::storage("accepted response lost"));
            }
        }
        if path.ends_with("/indexed/head")
            && self.omit_head_version.load(Ordering::SeqCst)
            && let WriteResult::Success { .. } = result
        {
            return Ok(WriteResult::Success {
                version: String::new(),
            });
        }
        Ok(result)
    }
    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        let _gate = self.gate.lock().await;
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        let _gate = self.gate.lock().await;
        self.inner.list(prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        let _gate = self.gate.lock().await;
        if self.fail_list.load(Ordering::SeqCst) {
            return Err(arco_core::Error::storage("listing failed"));
        }
        if self.stuck_list.load(Ordering::SeqCst) {
            let mut page = self.inner.list_page(prefix, None, limit).await?;
            let last = page.objects.last().unwrap();
            page.next_start_after = Some(last.path.as_str().to_owned());
            return Ok(page);
        }
        self.inner.list_page(prefix, after, limit).await
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}
