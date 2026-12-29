#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
use super::*;
use crate::{ArcoStateAdmin, ArcoStateReader, ArcoStateTxn, StateToken, TxnOptions};
use arco_core::storage::StorageBackend;
use arco_core::{MemoryBackend, ScopedStorage};

fn store() -> ControlMvpStateStore {
    ControlMvpStateStore::new(
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", "catalog"),
    )
    .unwrap()
}

#[test]
fn handles_retain_backend_and_reject_other_scopes() {
    let original = store();
    let handle = original.read_cache().unwrap();
    assert!(original.clone().with_read_cache(handle.clone()).is_ok());
    assert!(matches!(
        store().with_read_cache(handle.clone()),
        Err(CatalogError::Validation { .. })
    ));
    let other = ControlMvpStateStore::new(
        original.retention.clone(),
        StateScope::new("tenant", "workspace", "other"),
    )
    .unwrap();
    assert!(other.with_read_cache(handle).is_err());
    assert!(original.without_read_cache().read_cache().is_none());
}

#[test]
fn reservations_and_evicted_leases_remain_bounded() {
    let cache = store().read_cache().unwrap();
    let request = Request::test("one", Pool::Decoded, 8192);
    let reservation = cache.reserve(&request).unwrap();
    assert_eq!(cache.statistics().decoded.reserved_bytes, 8192);
    let lease = reservation
        .finish(request.key, Value::Block(Vec::new()), true)
        .unwrap();
    cache.insert(lease.clone());
    assert!(cache.statistics().decoded.resident_bytes >= 4096);
    cache.evict(Pool::Decoded);
    assert_eq!(cache.statistics().decoded.resident_bytes, 0);
    assert!(cache.statistics().decoded.live_evicted_bytes >= 4096);
    drop(lease);
    let stats = cache.statistics();
    assert_eq!(stats.decoded.live_evicted_bytes, 0);
    assert_eq!(stats.decoded.reserved_bytes, 0);
    assert_eq!(stats.decoded.live_records, 0);
}

#[test]
fn completed_insert_declines_are_counted_and_leases_stay_charged() {
    for collision in [true, false] {
        let cache = store().read_cache().unwrap();
        let make_entry = || {
            let request = Request::test("insert-decline", Pool::Decoded, 8192);
            cache
                .reserve(&request)
                .unwrap()
                .finish(request.key, Value::Block(Vec::new()), true)
                .unwrap()
        };
        let resident = collision.then(|| cache.insert(make_entry()));
        let completed = make_entry();
        if !collision {
            lock(&cache.0.directory).generation = u64::MAX;
        }
        let selected = cache.insert(completed.clone());
        assert_eq!(cache.statistics().declined, 1);
        assert_eq!(cache.statistics().fallbacks, 1);
        assert_eq!(
            cache.statistics().decoded.live_evicted_bytes,
            completed.charge
        );
        assert!(!completed.resident.load(Ordering::Relaxed));
        if let Some(resident) = resident {
            assert!(Arc::ptr_eq(&selected, &resident));
        } else {
            assert!(Arc::ptr_eq(&selected, &completed));
        }
        drop(selected);
        drop(completed);
        assert_eq!(cache.statistics().decoded.live_evicted_bytes, 0);
        assert_eq!(cache.statistics().decoded.reserved_bytes, 0);
    }
}

#[tokio::test]
async fn same_key_participants_cancel_without_poisoning_or_leaking() {
    use futures::{future::join_all, poll};
    use std::task::Poll;
    let cache = store().read_cache().unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    let mut callers = Vec::new();
    for _ in 0..32 {
        let request = Request::test("shared", Pool::Decoded, 8192);
        let release = release.clone();
        callers.push(Box::pin(cache.load(request, move || async move {
            release.notified().await;
            Ok((Value::Block(Vec::new()), true))
        })));
    }
    for caller in &mut callers {
        assert!(matches!(poll!(caller.as_mut()), Poll::Pending));
    }
    assert_eq!(cache.statistics().loads, 1);
    assert_eq!(cache.statistics().participants, 32);
    assert!(
        cache
            .load(Request::test("shared", Pool::Decoded, 8192), || async {
                panic!("the thirty-third participant must use direct fallback")
            })
            .await
            .unwrap()
            .is_none()
    );
    drop(callers.remove(0));
    assert_eq!(cache.statistics().participants, 31);
    release.notify_one();
    for result in join_all(callers).await {
        assert!(result.unwrap().is_some());
    }
    assert_eq!(cache.statistics().participants, 0);
    assert_eq!(cache.statistics().active_loads, 0);
    assert_eq!(cache.statistics().decoded.reserved_bytes, 0);
    let mut abandoned = Box::pin(cache.load(
        Request::test("abandoned", Pool::Decoded, 8192),
        || async {
            std::future::pending::<()>().await;
            Ok((Value::Block(Vec::new()), true))
        },
    ));
    assert!(matches!(poll!(abandoned.as_mut()), Poll::Pending));
    drop(abandoned);
    assert_eq!(cache.statistics().active_loads, 0);
    assert_eq!(cache.statistics().decoded.reserved_bytes, 0);
    let unpolled = cache.load(
        Request::test("never-polled", Pool::Decoded, 8192),
        || async { Ok((Value::Block(Vec::new()), true)) },
    );
    drop(unpolled);
    assert_eq!(cache.statistics().active_loads, 0);
    assert!(lock(&cache.0.directory).flights.iter().all(Option::is_none));
}

#[tokio::test]
async fn failures_preserve_variants_and_allow_retry() {
    let cache = store().read_cache().unwrap();
    let result = cache
        .load(Request::test("failed", Pool::Decoded, 8192), || async {
            Err(CatalogError::RequestFailed {
                http_status: 418,
                message: "exact failure".into(),
            })
        })
        .await;
    assert!(
        matches!(result, Err(CatalogError::RequestFailed { http_status: 418, message }) if message == "exact failure")
    );
    assert_eq!(cache.statistics().active_loads, 0);
    assert_eq!(cache.statistics().decoded.reserved_bytes, 0);
    assert!(
        cache
            .load(Request::test("failed", Pool::Decoded, 8192), || async {
                Ok((Value::Block(Vec::new()), true))
            })
            .await
            .unwrap()
            .is_some()
    );
}

async fn seed(store: &ControlMvpStateStore) -> (String, StateToken) {
    let mut tx = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    let id = tx.tx_id().to_string();
    for n in 0..64_u32 {
        tx.put(&n.to_be_bytes(), Bytes::from(vec![42; 1024]))
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    (id, store.current_state_token().await.unwrap())
}

#[tokio::test]
async fn warm_readers_do_not_revive_reclaimed_or_replaced_objects() {
    for object in ["segment", "directory", "transaction"] {
        for replace in [false, true] {
            let store = store();
            let (id, token) = seed(&store).await;
            let reader = store.read_at(token).await.unwrap();
            assert!(reader.get(&0_u32.to_be_bytes()).await.unwrap().is_some());
            assert!(reader.get(&0_u32.to_be_bytes()).await.unwrap().is_some());
            let mut tx = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            let path = match object {
                "segment" => store.paths.l0_segment_object(&id),
                "directory" => store.paths.segment_index(&id),
                _ => store.paths.tx_object(&id),
            };
            if replace {
                store
                    .retention
                    .put_raw(
                        &path,
                        Bytes::from_static(b"corrupt"),
                        arco_core::storage::WritePrecondition::None,
                    )
                    .await
                    .unwrap();
            } else {
                store.retention.delete(&path).await.unwrap();
            }
            assert!(
                reader.get(&0_u32.to_be_bytes()).await.is_err(),
                "{object} replace={replace}"
            );
            assert!(tx.get(&0_u32.to_be_bytes()).await.is_err());
            assert!(tx.commit().await.is_err());
        }
    }
}

#[tokio::test]
async fn selective_blocks_cannot_mint_complete_proof() {
    let store = store();
    let (id, _) = seed(&store).await;
    let cache = store.read_cache().unwrap();
    let before = cache.statistics();
    store.get(&0_u32.to_be_bytes()).await.unwrap();
    assert!(cache.statistics().loads > before.loads);
    assert!(
        !lock(&cache.0.directory)
            .entries
            .values()
            .any(|e| matches!(e.value, Value::Certificate(_)))
    );
    let pointer = store.load_pointer().await.unwrap();
    let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
    let tx = store.load_tx_metadata(&manifest.tx_refs[0]).await.unwrap();
    assert_eq!(tx.tx_id, id);
    assert_eq!(
        store
            .load_l0_segment_rows(&tx.l0_segment, None)
            .await
            .unwrap()
            .len(),
        64
    );
    assert!(
        lock(&cache.0.directory)
            .entries
            .values()
            .any(|e| matches!(e.value, Value::Certificate(_)))
    );
    let loaded = cache.statistics().loads;
    store
        .load_l0_segment_rows(&tx.l0_segment, None)
        .await
        .unwrap();
    assert_eq!(cache.statistics().loads, loaded);
    cache.evict(Pool::Decoded);
    store
        .load_l0_segment_rows(&tx.l0_segment, None)
        .await
        .unwrap();
    assert!(cache.statistics().loads > loaded);
}

#[tokio::test]
async fn oversized_completion_is_charged_until_last_lease() {
    let cache = store().read_cache().unwrap();
    let entry = cache
        .load(
            Request::test("oversized", Pool::Decoded, 12 * MIB),
            || async {
                Ok((
                    Value::Block(vec![ControlMvpSegmentRow {
                        record_kind: SEGMENT_RECORD_KV,
                        key: vec![0; 9 * MIB],
                        value: None,
                        generation: 1,
                        tombstone: true,
                        logical_sequence: 1,
                        logical_ordinal: 0,
                        origin_sequence: None,
                        expires_at_ms: None,
                    }]),
                    true,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cache.statistics().decoded.resident_bytes, 0);
    assert!(cache.statistics().decoded.live_evicted_bytes > 9 * MIB);
    assert_eq!(cache.statistics().declined, 1);
    drop(entry);
    assert_eq!(cache.statistics().decoded.live_evicted_bytes, 0);
}

#[tokio::test]
async fn eight_distinct_loads_and_256_participants_are_hard_limits() {
    use futures::poll;
    let cache = store().read_cache().unwrap();
    let mut participants = Vec::new();
    for key in 0..8 {
        for _ in 0..32 {
            let request = Request::test(&format!("key-{key}"), Pool::Decoded, 8192);
            let mut participant = Box::pin(cache.load(request, || async {
                std::future::pending::<()>().await;
                Ok((Value::Block(Vec::new()), true))
            }));
            assert!(poll!(participant.as_mut()).is_pending());
            participants.push(participant);
        }
    }
    let stats = cache.statistics();
    assert_eq!(stats.active_loads, 8);
    assert_eq!(stats.participants, 256);
    for key in ["ninth", "key-0"] {
        assert!(
            cache
                .load(Request::test(key, Pool::Decoded, 8192), || async {
                    panic!("fallback must not start cache-owned loader")
                })
                .await
                .unwrap()
                .is_none()
        );
    }
    drop(participants);
    assert_eq!(cache.statistics().participants, 0);
    assert_eq!(cache.statistics().active_loads, 0);
    assert_eq!(cache.statistics().decoded.reserved_bytes, 0);
}

#[derive(Clone, Copy)]
enum CommitDirectoryFault {
    Replace,
    Delete,
    EmptyVersion,
    FailedHead,
}

#[derive(Default)]
struct VersionBackend {
    inner: MemoryBackend,
    mode: AtomicUsize,
    pointer_mode: AtomicUsize,
    pointer_heads: AtomicUsize,
    heads: AtomicUsize,
    directory_reads: AtomicUsize,
    directory_gets: AtomicUsize,
    directory_bytes: AtomicUsize,
    head_bytes: AtomicUsize,
    backend_allocation_bytes: AtomicUsize,
    backend_allocation_count: AtomicUsize,
    live_buffers: Arc<AtomicUsize>,
    pause: AtomicBool,
    release: tokio::sync::Notify,
    index_heads: Mutex<Vec<String>>,
    stale_index: Mutex<Option<String>>,
    object_reads: Mutex<Vec<String>>,
    native_binding: AtomicBool,
    native_snapshot: tokio::sync::Mutex<()>,
    native_trace: Mutex<Vec<(&'static str, String)>>,
    #[cfg(feature = "test-utils")]
    directory_read_phases: Mutex<Vec<&'static str>>,
    index_head_fault: Mutex<Option<(String, CommitDirectoryFault)>>,
    retirement_read_fault: Mutex<Option<String>>,
    commit_fault: Mutex<Option<(String, CommitDirectoryFault)>>,
    lose_head_ack: AtomicBool,
}
impl VersionBackend {
    /// Takes the directory page and physical descriptor reads since the last call.
    fn take_object_reads(&self) -> Vec<String> {
        std::mem::take(&mut *self.object_reads.lock().unwrap())
    }
    fn take_index_heads(&self) -> Vec<String> {
        std::mem::take(&mut *self.index_heads.lock().unwrap())
    }
    fn record_native(&self, op: &'static str, path: &str) {
        if self.native_binding.load(Ordering::Relaxed) {
            #[cfg(feature = "test-utils")]
            if path.contains("/indexes/") && matches!(op, "head" | "bounded" | "range") {
                self.directory_read_phases
                    .lock()
                    .unwrap()
                    .push(cost::current());
            }
            self.native_trace
                .lock()
                .unwrap()
                .push((op, path.to_owned()));
        }
    }
    fn take_native_trace(&self) -> Vec<(&'static str, String)> {
        std::mem::take(&mut *self.native_trace.lock().unwrap())
    }
    fn take_retirement_read_fault(&self, path: &str) -> bool {
        self.retirement_read_fault
            .lock()
            .unwrap()
            .take_if(|target| target == path)
            .is_some()
    }
    async fn measured_backend<T>(&self, operation: impl Future<Output = T>) -> T {
        let mut operation = std::pin::pin!(operation);
        std::future::poll_fn(|context| {
            let mut result = std::task::Poll::Pending;
            let allocations =
                allocation_counter::measure(|| result = operation.as_mut().poll(context));
            self.backend_allocation_bytes.fetch_add(
                usize::try_from(allocations.bytes_total).unwrap(),
                Ordering::Relaxed,
            );
            self.backend_allocation_count.fetch_add(
                usize::try_from(allocations.count_total).unwrap(),
                Ordering::Relaxed,
            );
            result
        })
        .await
    }
}

#[async_trait::async_trait]
impl StorageBackend for VersionBackend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, arco_core::storage::ObjectMeta)> {
        let mode = self.mode.load(Ordering::Relaxed);
        if !self.native_binding.load(Ordering::Relaxed)
            || mode == 10
            || (matches!(mode, 11 | 14) && path.contains("/indexes/"))
        {
            return Err(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        self.record_native("bounded", path);
        if self.take_retirement_read_fault(path) {
            return Err(arco_core::Error::storage(
                "injected retirement HEAD read failure",
            ));
        }
        // The writers below take the same lock, making this a single snapshot.
        let _snapshot = self.native_snapshot.lock().await;
        let bytes = self.inner.get(path).await?;
        let mut meta = self.inner.head(path).await?.unwrap();
        if bytes.len() > max_bytes {
            return Err(arco_core::Error::storage("test object exceeds its bound"));
        }
        if path.contains("/indexes/") {
            match mode {
                12 => meta.version.clear(),
                13 => meta.version = "shared-token".into(),
                _ => (),
            }
        }
        Ok((bytes, meta))
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.record_native("get", path);
        if path.contains("/indexes/") {
            self.directory_gets.fetch_add(1, Ordering::Relaxed);
        }
        self.measured_backend(self.inner.get(path))
            .await
            .map(|bytes| {
                if path.contains("/indexes/") {
                    self.directory_bytes
                        .fetch_add(bytes.len(), Ordering::Relaxed);
                }
                self.owned_backend_slice(bytes)
            })
    }
    async fn get_range(&self, path: &str, range: std::ops::Range<u64>) -> arco_core::Result<Bytes> {
        self.record_native("range", path);
        if self.take_retirement_read_fault(path) {
            return Err(arco_core::Error::NotFound(path.into()));
        }
        if path.ends_with("/head/current.json") && self.pointer_mode.load(Ordering::Relaxed) == 4 {
            return Err(arco_core::Error::NotFound(path.into()));
        }
        if path.contains("/indexes/") {
            self.directory_reads.fetch_add(1, Ordering::Relaxed);
            if self.mode.load(Ordering::Relaxed) == 14 {
                *self.index_head_fault.lock().unwrap() =
                    Some((path.to_owned(), CommitDirectoryFault::EmptyVersion));
            }
        }
        if path.contains("/pages/") || path.contains("/physical/descriptors/") {
            self.object_reads.lock().unwrap().push(path.to_owned());
        }
        if self.pause.load(Ordering::Relaxed)
            && (path.contains("/indexes/") || self.mode.load(Ordering::Relaxed) == 9)
        {
            self.release.notified().await;
        }
        self.measured_backend(self.inner.get_range(path, range))
            .await
            .map(|bytes| {
                if path.contains("/indexes/") {
                    self.directory_bytes
                        .fetch_add(bytes.len(), Ordering::Relaxed);
                }
                self.owned_backend_slice(bytes)
            })
    }
    async fn head(&self, path: &str) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
        self.record_native("head", path);
        let mut meta = self.measured_backend(self.inner.head(path)).await?;
        if path.ends_with("/head/current.json") {
            let observation = self.pointer_heads.fetch_add(1, Ordering::Relaxed);
            if let Some(meta) = &mut meta {
                match self.pointer_mode.load(Ordering::Relaxed) {
                    1 => meta.version.clear(),
                    2 => meta.size += 1,
                    3 => meta.version = format!("changing-{observation}"),
                    _ => (),
                }
            }
        }
        if path.contains("/indexes/") {
            self.index_heads.lock().unwrap().push(path.to_owned());
            let fault = self
                .index_head_fault
                .lock()
                .unwrap()
                .take_if(|(target, _)| target == path);
            match fault.map(|(_, fault)| fault) {
                Some(CommitDirectoryFault::FailedHead) => {
                    return Err(arco_core::Error::storage(
                        "injected commit directory HEAD failure",
                    ));
                }
                Some(CommitDirectoryFault::EmptyVersion) => {
                    if let Some(meta) = &mut meta {
                        meta.version.clear();
                    }
                }
                _ => (),
            }
            if let Some(meta) = &mut meta
                && self.stale_index.lock().unwrap().as_deref() == Some(path)
            {
                meta.version.push_str("-replaced");
            }
            let observation = self.heads.fetch_add(1, Ordering::Relaxed);
            let mode = self.mode.load(Ordering::Relaxed);
            if mode == 2 || (mode == 3 && observation % 2 == 1) {
                return Err(arco_core::Error::storage("injected directory HEAD failure"));
            }
            if let Some(meta) = &mut meta {
                match mode {
                    1 => meta.version.clear(),
                    4 if observation % 2 == 1 => meta.version.push_str("changed"),
                    5 => meta.size += 1,
                    7 => meta.version.reserve(16 * MIB),
                    8 => meta.version = "v".repeat(400 * 1024),
                    13 => meta.version = "shared-token".into(),
                    _ => (),
                }
                self.head_bytes.fetch_add(
                    size_of::<arco_core::storage::ObjectMeta>()
                        + meta.path.capacity()
                        + meta.version.capacity()
                        + meta.etag.as_ref().map_or(0, String::capacity),
                    Ordering::Relaxed,
                );
            }
        }
        Ok(meta)
    }
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: arco_core::storage::WritePrecondition,
    ) -> arco_core::Result<arco_core::storage::WriteResult> {
        self.record_native("put", path);
        if !self.native_binding.load(Ordering::Relaxed) {
            return self.inner.put(path, data, precondition).await;
        }
        let _snapshot = self.native_snapshot.lock().await;
        let result = self.inner.put(path, data, precondition).await?;
        if matches!(result, arco_core::storage::WriteResult::Success { .. }) {
            if path.contains("/manifests/") {
                let fault = self.commit_fault.lock().unwrap().take();
                if let Some((directory, fault)) = fault {
                    match fault {
                        CommitDirectoryFault::Replace => {
                            let mut bytes = self.inner.get(&directory).await?.to_vec();
                            bytes[0] ^= 1;
                            self.inner
                                .put(
                                    &directory,
                                    bytes.into(),
                                    arco_core::storage::WritePrecondition::None,
                                )
                                .await?;
                        }
                        CommitDirectoryFault::Delete => self.inner.delete(&directory).await?,
                        CommitDirectoryFault::EmptyVersion | CommitDirectoryFault::FailedHead => {
                            *self.index_head_fault.lock().unwrap() = Some((directory, fault));
                        }
                    }
                }
            }
            if path.ends_with("/head/current.json")
                && self.lose_head_ack.swap(false, Ordering::Relaxed)
            {
                return Err(arco_core::Error::storage("test lost commit HEAD ACK"));
            }
        }
        Ok(result)
    }
    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        let _snapshot = self.native_snapshot.lock().await;
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
        self.inner.list(prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        start: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<arco_core::storage::ListPage> {
        self.inner.list_page(prefix, start, limit).await
    }
    async fn signed_url(
        &self,
        path: &str,
        expiry: std::time::Duration,
    ) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn version_store() -> (Arc<VersionBackend>, ControlMvpStateStore) {
    let backend = Arc::new(VersionBackend::default());
    let store = ControlMvpStateStore::new(
        ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", "catalog"),
    )
    .unwrap();
    (backend, store)
}

async fn commit_directory_candidate(store: &ControlMvpStateStore) -> super::super::ControlMvpTxn {
    let mut tx = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    tx.put(b"candidate", Bytes::from_static(b"value"))
        .await
        .unwrap();
    tx
}

fn directory_ops(trace: &[(&'static str, String)], directory: &str) -> Vec<&'static str> {
    trace
        .iter()
        .filter_map(|(op, path)| path.ends_with(directory).then_some(*op))
        .collect()
}

#[tokio::test]
async fn commit_directory_counts_cold_selective_and_complete_residency() {
    for (mode, native) in [(0, true), (10, false)] {
        for residency in ["cold", "selective", "complete"] {
            let (backend, store) = version_store();
            backend.native_binding.store(true, Ordering::Relaxed);
            backend.mode.store(mode, Ordering::Relaxed);
            let (seed_id, _) = seed(&store).await;
            let directory = store.paths.segment_index(&seed_id);
            match residency {
                "cold" => (),
                "selective" => {
                    store.get(&0_u32.to_be_bytes()).await.unwrap().unwrap();
                }
                _ => {
                    store.load_current_base_state().await.unwrap();
                }
            }
            let tx = commit_directory_candidate(&store).await;
            backend.take_native_trace();
            #[cfg(feature = "test-utils")]
            backend.directory_read_phases.lock().unwrap().clear();
            tx.commit().await.unwrap();
            let trace = backend.take_native_trace();
            let expected: &[_] = match (native, residency) {
                (true, "cold") => &["head", "bounded", "head"],
                (false, "cold") => &["head", "range", "head", "head", "head"],
                (false, "selective") => &["head", "head", "head"],
                _ => &["head", "head"],
            };
            assert_eq!(
                directory_ops(&trace, &directory),
                expected,
                "{native} {residency}"
            );
            #[cfg(feature = "test-utils")]
            assert_eq!(
                *backend.directory_read_phases.lock().unwrap(),
                vec!["commit_replay"; expected.len()]
            );
            assert_eq!(trace.iter().filter(|(op, _)| *op == "put").count(), 5);
            assert_eq!(
                trace
                    .iter()
                    .filter(|(op, path)| *op == "range"
                        && path.ends_with(&store.paths.l0_segment_object(&seed_id)))
                    .count(),
                usize::from(residency != "complete")
            );
            if native {
                assert!(trace[trace.len() - 2].1.ends_with(&directory));
                assert_eq!(trace[trace.len() - 2].0, "head");
            }
        }
    }
}

#[tokio::test]
async fn commit_directory_residency_is_isolated_by_exact_root_and_backend() {
    let (backend, store) = version_store();
    backend.native_binding.store(true, Ordering::Relaxed);
    let (seed_id, _) = seed(&store).await;
    backend.mode.store(13, Ordering::Relaxed);
    let directory = store.paths.segment_index(&seed_id);
    let pointer = store.load_pointer().await.unwrap();
    let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
    let reference = store
        .load_tx_metadata(&manifest.tx_refs[0])
        .await
        .unwrap()
        .l0_segment;
    store.load_current_base_state().await.unwrap();
    let resident = store.read_cache().unwrap();
    backend.take_native_trace();
    store.cached_commit_directory(&reference).await.unwrap();
    assert_eq!(
        directory_ops(&backend.take_native_trace(), &directory),
        ["head"]
    );
    let source_meta = store.storage.head(&directory).await.unwrap().unwrap();
    let (other_backend, _) = version_store();
    for (backend, prefix) in [(other_backend, None), (backend, Some("other-deployment"))] {
        backend.native_binding.store(true, Ordering::Relaxed);
        // Equal tokens on distinct keys/backends are valid; they must not alias the resident.
        backend.mode.store(13, Ordering::Relaxed);
        let mut storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        if let Some(prefix) = prefix {
            storage = storage.with_storage_prefix(prefix).unwrap();
        }
        let other = ControlMvpStateStore::new(storage, store.scope.clone()).unwrap();
        assert!(other.clone().with_read_cache(resident.clone()).is_err());
        let mut bytes = store.retention.get_raw(&directory).await.unwrap().to_vec();
        bytes[0] ^= 1;
        other
            .retention
            .put_raw(
                &directory,
                bytes.into(),
                arco_core::storage::WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let destination_meta = other.storage.head(&directory).await.unwrap().unwrap();
        assert_eq!(destination_meta.version, source_meta.version);
        assert_eq!(destination_meta.size, source_meta.size);
        backend.take_native_trace();
        assert!(matches!(
            other.cached_commit_directory(&reference).await,
            Err(CatalogError::InvariantViolation { message })
                if message == "control MVP segment index reference checksum mismatch"
        ));
        let path = destination_meta.path;
        assert_eq!(
            backend.take_native_trace(),
            [("head", path.clone()), ("bounded", path)]
        );
    }
}

#[tokio::test]
async fn commit_directory_final_check_fails_closed_before_head_dispatch() {
    for (mode, fault) in [
        (0, CommitDirectoryFault::Replace),
        (0, CommitDirectoryFault::Delete),
        (0, CommitDirectoryFault::EmptyVersion),
        (0, CommitDirectoryFault::FailedHead),
        (11, CommitDirectoryFault::Replace),
    ] {
        let (backend, store) = version_store();
        backend.native_binding.store(true, Ordering::Relaxed);
        let (seed_id, original) = seed(&store).await;
        let directory = store.paths.segment_index(&seed_id);
        backend.mode.store(mode, Ordering::Relaxed);
        if mode == 0 {
            store.load_current_base_state().await.unwrap();
        }
        let tx = commit_directory_candidate(&store).await;
        let scoped = store.storage.head(&directory).await.unwrap().unwrap().path;
        backend.take_native_trace();
        *backend.commit_fault.lock().unwrap() = Some((scoped, fault));
        let error = tx.commit().await.unwrap_err();
        let trace = backend.take_native_trace();
        let expected: &[_] = if mode == 11 {
            &["head", "range", "head", "head"]
        } else {
            &["head", "head"]
        };
        assert_eq!(directory_ops(&trace, &directory), expected);
        let expected_error = match fault {
            CommitDirectoryFault::Replace => "selected L0 replay directory version changed",
            CommitDirectoryFault::Delete => "selected L0 replay directory is missing",
            CommitDirectoryFault::EmptyVersion => "invalid selected L0 replay directory metadata",
            CommitDirectoryFault::FailedHead => "injected commit directory HEAD failure",
        };
        assert!(error.to_string().contains(expected_error), "{error}");
        assert!(backend.commit_fault.lock().unwrap().is_none());
        assert!(backend.index_head_fault.lock().unwrap().is_none());
        assert!(
            !trace
                .iter()
                .any(|(op, path)| *op == "put" && path.ends_with("/head/current.json"))
        );
        assert_eq!(store.current_state_token().await.unwrap(), original);
    }
}

#[tokio::test]
async fn commit_directory_falls_back_only_for_explicitly_unsupported_binding() {
    for mode in [11, 12, 14] {
        let (backend, store) = version_store();
        backend.native_binding.store(true, Ordering::Relaxed);
        let (seed_id, original) = seed(&store).await;
        let directory = store.paths.segment_index(&seed_id);
        let tx = commit_directory_candidate(&store).await;
        backend.take_native_trace();
        backend.mode.store(mode, Ordering::Relaxed);
        let result = tx.commit().await;
        let trace = backend.take_native_trace();
        let expected: &[_] = match mode {
            11 => &["head", "range", "head", "head"],
            12 => &["head", "bounded"],
            _ => &["head", "range", "head"],
        };
        assert_eq!(directory_ops(&trace, &directory), expected);
        if mode == 11 {
            result.unwrap();
        } else {
            assert!(result.is_err());
            assert!(!trace.iter().any(|(op, _)| *op == "put"));
            assert!(
                !lock(&store.read_cache().unwrap().0.directory)
                    .entries
                    .values()
                    .any(|entry| matches!(
                        entry.value,
                        Value::Directory(..) | Value::Certificate(_)
                    ))
            );
            assert_eq!(store.current_state_token().await.unwrap(), original);
        }
    }
}

#[tokio::test]
async fn commit_directory_missing_after_gc_fence_retries_only_when_unselected() {
    enum Case {
        Selected,
        Retired,
        Unfenced,
        DirectoryHeadFault,
        ProofHeadFault,
        ProofManifestFault,
    }
    for case in [
        Case::Selected,
        Case::Retired,
        Case::Unfenced,
        Case::DirectoryHeadFault,
        Case::ProofHeadFault,
        Case::ProofManifestFault,
    ] {
        let retired = !matches!(case, Case::Selected);
        let (backend, store) = version_store();
        let store = store.with_checkpoint_interval(std::num::NonZeroU64::new(2).unwrap());
        backend.native_binding.store(true, Ordering::Relaxed);
        let (seed_id, _) = seed(&store).await;
        let directory = store.paths.segment_index(&seed_id);
        let stale = commit_directory_candidate(&store).await;
        for _ in 0..=usize::from(retired) {
            let winner = commit_directory_candidate(&store).await;
            winner.commit().await.unwrap();
        }
        let (pointer, version, _) = store.load_pinned_pointer().await.unwrap().unwrap();
        let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
        let selected = manifest.tx_refs.iter().any(|tx| tx.tx_id == seed_id);
        assert_eq!(selected, !retired);
        let manifest_path = store.paths.manifest_object(&pointer.manifest_id);
        if !matches!(case, Case::Unfenced) {
            super::super::ControlMvpMaintenanceWorker::new(
                store.retention.clone(),
                store.scope.clone(),
            )
            .unwrap()
            .fence_reclamation(&version)
            .await
            .unwrap();
        }
        if matches!(case, Case::DirectoryHeadFault) {
            let path = store.storage.head(&directory).await.unwrap().unwrap().path;
            *backend.index_head_fault.lock().unwrap() =
                Some((path, CommitDirectoryFault::FailedHead));
        } else {
            // Keep the old manifest and transaction available and model just the index deletion.
            store.retention.delete(&directory).await.unwrap();
        }
        let proof_path = match case {
            Case::ProofHeadFault => Some(store.paths.current_pointer()),
            Case::ProofManifestFault => Some(manifest_path.clone()),
            _ => None,
        };
        if let Some(path) = proof_path {
            *backend.retirement_read_fault.lock().unwrap() =
                Some(store.storage.head(&path).await.unwrap().unwrap().path);
        }
        backend.take_native_trace();
        let error = stale.commit().await.unwrap_err();
        let trace = backend.take_native_trace();
        assert_eq!(directory_ops(&trace, &directory), ["head"]);
        assert!(!trace.iter().any(|(op, _)| *op == "put"));
        assert!(backend.retirement_read_fault.lock().unwrap().is_none());
        match case {
            Case::Selected | Case::Unfenced => {
                assert!(matches!(error, CatalogError::InvariantViolation { .. }));
                if matches!(case, Case::Unfenced) {
                    assert!(directory_ops(&trace, &manifest_path).is_empty());
                }
            }
            Case::DirectoryHeadFault => {
                assert!(matches!(error, CatalogError::Storage { .. }));
                assert!(directory_ops(&trace, &store.paths.current_pointer()).is_empty());
            }
            Case::ProofHeadFault => {
                assert!(matches!(error, CatalogError::Storage { message }
                    if message == "injected retirement HEAD read failure"));
                assert_eq!(
                    directory_ops(&trace, &store.paths.current_pointer()),
                    ["bounded"]
                );
            }
            Case::ProofManifestFault => {
                assert!(matches!(error, CatalogError::NotFound { entity, name }
                    if entity == "object" && name.ends_with(&manifest_path)));
                assert_eq!(directory_ops(&trace, &manifest_path), ["range"]);
            }
            Case::Retired => {
                assert!(matches!(error, CatalogError::CasFailed { .. }));
                let retry = commit_directory_candidate(&store).await;
                retry.commit().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn commit_directory_repin_reads_winners_suffix_and_recovers_lost_ack() {
    let (backend, store) = version_store();
    backend.native_binding.store(true, Ordering::Relaxed);
    let (seed_id, _) = seed(&store).await;
    let stale = commit_directory_candidate(&store).await;
    let winner = commit_directory_candidate(&store).await;
    let winner_directory = store.paths.segment_index(winner.tx_id());
    winner.commit().await.unwrap();
    backend.take_native_trace();
    assert!(matches!(
        stale.commit().await,
        Err(CatalogError::CasFailed { .. })
    ));
    let trace = backend.take_native_trace();
    assert_eq!(
        directory_ops(&trace, &store.paths.segment_index(&seed_id)),
        ["head", "head"]
    );
    assert!(directory_ops(&trace, &winner_directory).is_empty());
    let retry = commit_directory_candidate(&store).await;
    backend.take_native_trace();
    backend.lose_head_ack.store(true, Ordering::Relaxed);
    let committed = retry.commit().await.unwrap();
    let trace = backend.take_native_trace();
    assert_eq!(
        directory_ops(&trace, &store.paths.segment_index(&seed_id)),
        ["head", "head"]
    );
    assert_eq!(
        directory_ops(&trace, &winner_directory),
        ["head", "bounded", "head"]
    );
    assert_eq!(
        trace
            .iter()
            .filter(|(op, path)| *op == "put" && path.ends_with("/head/current.json"))
            .count(),
        1
    );
    assert_eq!(
        store.current_state_token().await.unwrap(),
        committed.into_state_token()
    );
}

#[tokio::test]
async fn compound_read_checks_each_reused_version_and_detaches_before_returning() {
    let (backend, original) = version_store();
    backend.native_binding.store(true, Ordering::Relaxed);
    let (id, _) = seed(&original).await;
    let store = original
        .with_read_cache_config(ControlMvpReadCacheConfig::default())
        .unwrap();
    let index = store.paths.segment_index(&id);
    let tx = store.paths.tx_object(&id);
    let expected = Bytes::from(vec![42; 1024]);
    for cold in [true, false] {
        let lookup = store.begin_compound_read().await.unwrap().unwrap();
        backend.take_native_trace();
        for n in 0..6_u32 {
            assert_eq!(
                lookup
                    .reader()
                    .get(&n.to_be_bytes())
                    .await
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        let (reader, valid) = lookup.finish().await;
        assert!(valid);
        let trace = backend.take_native_trace();
        for path in [&index, &tx] {
            // Lookup and final check on a hit. A cold fill also verifies the
            // object after fetching its bytes.
            let count = directory_ops(&trace, path)
                .into_iter()
                .filter(|op| *op == "head")
                .count();
            assert_eq!(count, if cold { 3 } else { 2 });
        }
        assert_eq!(
            directory_ops(&trace, &store.paths.current_pointer()),
            ["head"]
        );
        for n in 0..2_u32 {
            assert_eq!(
                reader.get(&n.to_be_bytes()).await.unwrap().unwrap(),
                expected
            );
            let trace = backend.take_native_trace();
            for path in [&index, &tx] {
                assert_eq!(directory_ops(&trace, path), ["head"]);
            }
        }
    }
}

#[tokio::test]
async fn compound_read_retained_page_shares_checks_and_requires_its_manifest() {
    use crate::state_store::ScanRequest;
    let (backend, store) = version_store();
    backend.native_binding.store(true, Ordering::Relaxed);
    let (id, token) = seed(&store).await;
    let request = ScanRequest::new(b"").with_limits(1, 4096, 64);
    let first = store.scan(request.clone()).await.unwrap();
    let cursor = first.continuation().unwrap().clone();
    let pin = store.begin_compound_read_at(token.clone()).await.unwrap();
    backend.take_native_trace();
    assert!(
        pin.reader()
            .get(&0_u32.to_be_bytes())
            .await
            .unwrap()
            .is_some()
    );
    let page = pin.reader().scan(request.with_token(cursor)).await.unwrap();
    assert_eq!(page.observed_token(), Some(&token));
    assert_eq!(page.entries().len(), 1);
    assert_eq!(page.entries()[0].key(), &1_u32.to_be_bytes());
    assert!(
        pin.reader()
            .get(page.entries()[0].key())
            .await
            .unwrap()
            .is_some()
    );
    let (_, valid) = pin.finish().await;
    assert!(valid);
    let trace = backend.take_native_trace();
    for path in [store.paths.segment_index(&id), store.paths.tx_object(&id)] {
        assert_eq!(directory_ops(&trace, &path), ["head", "head"]);
    }
    assert!(directory_ops(&trace, &store.paths.current_pointer()).is_empty());
    store.recheck_page_token(&token).await.unwrap();
    store
        .retention
        .delete(&store.paths.manifest_object(token.authority_manifest_id()))
        .await
        .unwrap();
    assert!(store.recheck_page_token(&token).await.is_err());
}

#[tokio::test]
async fn compound_read_rejects_deleted_and_same_size_corrupt_evidence() {
    for kind in ["segment", "index", "transaction"] {
        for replace in [false, true] {
            let store = store();
            let (id, _) = seed(&store).await;
            let lookup = store.begin_compound_read().await.unwrap().unwrap();
            let key = 0_u32.to_be_bytes();
            for _ in 0..2 {
                assert!(lookup.reader().get(&key).await.unwrap().is_some());
            }
            let path = match kind {
                "segment" => store.paths.l0_segment_object(&id),
                "index" => store.paths.segment_index(&id),
                _ => store.paths.tx_object(&id),
            };
            if replace {
                let size = store.storage.get(&path).await.unwrap().len();
                store
                    .retention
                    .put_raw(
                        &path,
                        Bytes::from(vec![0xff; size]),
                        arco_core::storage::WritePrecondition::None,
                    )
                    .await
                    .unwrap();
            } else {
                store.retention.delete(&path).await.unwrap();
            }
            let (reader, valid) = lookup.finish().await;
            assert!(!valid, "{kind} replace={replace}");
            assert!(reader.get(&key).await.is_err(), "{kind} replace={replace}");
        }
    }
}

#[tokio::test]
async fn compound_read_rechecks_negative_results_and_keeps_the_original_pin() {
    for mode in [0, 1, 2, 3] {
        let (backend, store) = version_store();
        seed(&store).await;
        let lookup = store.begin_compound_read().await.unwrap().unwrap();
        let missing = 100_u32.to_be_bytes();
        for _ in 0..2 {
            assert!(lookup.reader().get(&missing).await.unwrap().is_none());
        }
        if mode == 0 {
            let mut writer = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            writer
                .put(&missing, Bytes::from_static(b"new"))
                .await
                .unwrap();
            writer.commit().await.unwrap();
        } else {
            backend.pointer_mode.store(mode, Ordering::Relaxed);
        }
        let (reader, valid) = lookup.finish().await;
        assert!(!valid, "pointer mode {mode}");
        assert!(reader.get(&missing).await.unwrap().is_none());
        if mode == 0 {
            assert_eq!(
                store.get(&missing).await.unwrap(),
                Some(Bytes::from_static(b"new"))
            );
        }
    }
}

#[tokio::test]
async fn compound_read_falls_back_to_direct_io_for_unversioned_directories() {
    for mode in [1, 2] {
        let (backend, store) = version_store();
        seed(&store).await;
        backend.mode.store(mode, Ordering::Relaxed);
        let lookup = store.begin_compound_read().await.unwrap().unwrap();
        backend.take_index_heads();
        for n in 0..3_u32 {
            assert!(
                lookup
                    .reader()
                    .get(&n.to_be_bytes())
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        let (_, valid) = lookup.finish().await;
        assert!(valid);
        assert_eq!(backend.take_index_heads().len(), 3);
    }
}

#[tokio::test]
async fn transaction_reads_reuse_versions_but_new_transactions_probe_again() {
    let (backend, store) = version_store();
    let mut seed = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    for key in [b"a", b"b"] {
        seed.put(key, Bytes::from_static(b"value")).await.unwrap();
    }
    seed.commit().await.unwrap();
    let mut tx = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    tx.get(b"a").await.unwrap().unwrap();
    let first = backend.heads.load(Ordering::Relaxed);
    assert!(first > 0);
    assert_eq!(
        tx.get(b"b").await.unwrap().unwrap().bytes(),
        &Bytes::from_static(b"value")
    );
    assert_eq!(backend.heads.load(Ordering::Relaxed), first);

    let mut next = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    next.get(b"b").await.unwrap().unwrap();
    assert!(backend.heads.load(Ordering::Relaxed) > first);
}

#[tokio::test]
async fn transaction_version_reuse_cannot_hide_deleted_or_replaced_inputs_at_commit() {
    for kind in ["directory", "transaction", "segment"] {
        for replace in [false, true] {
            let (_, store) = version_store();
            let mut seed = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            let path = match kind {
                "directory" => store.paths.segment_index(seed.tx_id()),
                "transaction" => store.paths.tx_object(seed.tx_id()),
                _ => store.paths.l0_segment_object(seed.tx_id()),
            };
            for key in [b"a", b"b"] {
                seed.put(key, Bytes::from_static(b"value")).await.unwrap();
            }
            seed.commit().await.unwrap();
            let before = store
                .storage
                .get(&store.paths.current_pointer())
                .await
                .unwrap();
            let mut tx = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            tx.get(b"a").await.unwrap().unwrap();
            if replace {
                let mut bytes = store.retention.get_raw(&path).await.unwrap().to_vec();
                bytes[0] ^= 1;
                store
                    .retention
                    .put_raw(
                        &path,
                        Bytes::from(bytes),
                        arco_core::storage::WritePrecondition::None,
                    )
                    .await
                    .unwrap();
            } else {
                store.retention.delete(&path).await.unwrap();
            }
            // Preparation may reuse this pinned snapshot across different keys.
            assert!(tx.get(b"b").await.unwrap().is_some());
            tx.put(b"new", Bytes::from_static(b"candidate"))
                .await
                .unwrap();
            let candidate = store.paths.tx_object(tx.tx_id());
            assert!(tx.commit().await.is_err(), "{kind} replace={replace}");
            assert!(store.storage.head(&candidate).await.unwrap().is_none());
            assert_eq!(
                store
                    .storage
                    .get(&store.paths.current_pointer())
                    .await
                    .unwrap(),
                before
            );
        }
    }
}

#[test]
fn transaction_version_observations_are_bounded_and_size_specific() {
    let mut memo = TransactionVersions::default();
    memo.retain("a", 4, "first");
    assert_eq!(memo.get("a", 4).as_deref(), Some("first"));
    assert!(memo.get("a", 5).is_none());
    let charged = memo.bytes;
    memo.retain("a", 4, "different");
    assert_eq!(memo.bytes, charged);
    memo.retain("large", 4, &"v".repeat(MIB / 8));
    assert!(memo.get("large", 4).is_none());
    for index in 0..2000 {
        memo.retain(&format!("object-{index}"), 4, "version");
    }
    assert!(memo.bytes <= MIB / 8);
    memo.forget("a");
    assert!(memo.get("a", 4).is_none());
    let after = memo.bytes;
    memo.forget("a");
    assert_eq!(memo.bytes, after);
}

#[tokio::test]
async fn failed_post_read_check_discards_transaction_version_observation() {
    let (backend, store) = version_store();
    let path = store.paths.segment_index("version-observation");
    store
        .retention
        .put_raw(
            &path,
            Bytes::from_static(b"data"),
            arco_core::storage::WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let tx = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    let cache = tx.store.read_cache().unwrap();
    backend.mode.store(2, Ordering::Relaxed);
    for _ in 0..2 {
        assert!(tx.store.cache_version(&cache, &path, 4).await.is_none());
    }
    assert_eq!(backend.heads.load(Ordering::Relaxed), 2);
    backend.mode.store(0, Ordering::Relaxed);
    let version = tx.store.cache_version(&cache, &path, 4).await.unwrap();
    backend.mode.store(1, Ordering::Relaxed);
    // Admission must still check a cold payload after fetching it.
    assert!(!tx.store.cache_version_matches(&path, 4, &version).await);
    assert!(tx.store.cache_version(&cache, &path, 4).await.is_none());
    assert_eq!(backend.heads.load(Ordering::Relaxed), 5);
}

#[tokio::test]
async fn transaction_version_reuse_is_disabled_for_recovery_and_uncached_reads() {
    let (_, store) = version_store();
    let tx = store
        .clone()
        .without_read_cache()
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(tx.store.transaction_versions.is_none());
    let mut recovery = store;
    recovery.bounded_recovery_bytes = Some(Arc::new(Mutex::new(MIB)));
    let tx = recovery
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(tx.store.transaction_versions.is_none());
}

#[tokio::test]
async fn transaction_versions_stop_after_changed_or_uncheckable_authority() {
    for mode in [0, 1, 3] {
        let (backend, store) = version_store();
        let mut seed = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        for key in [b"a", b"b"] {
            seed.put(key, Bytes::from_static(b"value")).await.unwrap();
        }
        seed.commit().await.unwrap();
        let mut tx = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.get(b"a").await.unwrap().unwrap();
        if mode == 0 {
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
        } else {
            backend.pointer_mode.store(mode, Ordering::Relaxed);
        }
        let first = backend.heads.load(Ordering::Relaxed);
        assert!(tx.get(b"b").await.unwrap().is_some());
        assert!(backend.heads.load(Ordering::Relaxed) > first);
        let memo = lock(tx.store.transaction_versions.as_ref().unwrap());
        assert!(memo.disabled);
        assert_eq!(memo.bytes, 0);
        assert!(memo.versions.is_empty());
    }
}

#[tokio::test]
async fn transaction_version_reuse_reduces_probes_with_identical_cold_caches() {
    let (backend, store) = version_store();
    for _ in 0..4 {
        let mut seed = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        for key in [b"a", b"b", b"c", b"d"] {
            seed.put(key, Bytes::from_static(b"value")).await.unwrap();
        }
        seed.commit().await.unwrap();
    }
    let mut counts = Vec::new();
    let mut pointer_counts = Vec::new();
    for enabled in [false, true, true, false] {
        let reader = store
            .clone()
            .with_read_cache_config(ControlMvpReadCacheConfig::default())
            .unwrap();
        let mut tx = reader
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        if !enabled {
            tx.store.transaction_versions = None;
        }
        backend.heads.store(0, Ordering::Relaxed);
        backend.pointer_heads.store(0, Ordering::Relaxed);
        for key in [b"a", b"b", b"c", b"d"] {
            assert_eq!(
                tx.get(key).await.unwrap().unwrap().bytes(),
                &Bytes::from_static(b"value")
            );
        }
        counts.push(backend.heads.load(Ordering::Relaxed));
        pointer_counts.push(backend.pointer_heads.load(Ordering::Relaxed));
    }
    assert_eq!(counts[0], counts[3]);
    assert_eq!(counts[1], counts[2]);
    assert!(
        counts[1] < counts[0],
        "baseline/candidate/candidate/baseline: {counts:?}"
    );
    eprintln!("cold-cache index HEAD counts baseline/candidate/candidate/baseline: {counts:?}");
    assert_eq!(pointer_counts, [0, 3, 3, 0]);
    assert!(counts[1] + pointer_counts[1] < counts[0] + pointer_counts[0]);
    eprintln!("additional authority HEAD counts: {pointer_counts:?}");
}

#[tokio::test]
async fn bounded_physical_read_cancellation_releases_cache_ownership_and_rechecks_versions() {
    use futures::poll;
    for config in [
        None,
        Some(ControlMvpReadCacheConfig::default()),
        Some(ControlMvpReadCacheConfig {
            metadata_bytes: MIB,
            decoded_bytes: 4 * MIB,
        }),
    ] {
        let backend = Arc::new(VersionBackend::default());
        let store = ControlMvpStateStore::new_synthetic_bounded(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation("cache-cancel", "test", &"ab".repeat(32))
            .unwrap();
        txn.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        let token = txn.commit_v2().await.unwrap().token().clone();
        let store = match config {
            None => store.without_read_cache(),
            Some(config) => store.with_read_cache_config(config).unwrap(),
        };
        let cache = store.read_cache();
        let reader = store.read_at(token).await.unwrap();
        backend.pause.store(true, Ordering::Relaxed);
        let mut read = Box::pin(reader.get(b"key"));
        assert!(poll!(read.as_mut()).is_pending());
        if let Some(cache) = &cache {
            assert_eq!(cache.statistics().active_loads, 1);
            assert!(cache.statistics().metadata.reserved_bytes > 0);
        }
        drop(read);
        if let Some(cache) = &cache {
            let stats = cache.statistics();
            assert_eq!(stats.active_loads, 0);
            assert_eq!(stats.participants, 0);
            assert_eq!(stats.metadata.reserved_bytes, 0);
            assert_eq!(stats.decoded.reserved_bytes, 0);
        }
        backend.pause.store(false, Ordering::Relaxed);
        backend.release.notify_waiters();
        assert_eq!(
            reader.get(b"key").await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        // The warm index and decoded block cannot hide a changed immutable version.
        // Mode 4 changes odd observations; start at one so the single post-read
        // version check of the next read observes the change.
        backend.heads.store(1, Ordering::Relaxed);
        backend.mode.store(4, Ordering::Relaxed);
        assert!(reader.get(b"key").await.is_err());
    }
}

#[tokio::test]
async fn bounded_physical_read_checks_each_version_once_after_reading() {
    for config in [None, Some(ControlMvpReadCacheConfig::default())] {
        let backend = Arc::new(VersionBackend::default());
        let store = ControlMvpStateStore::new_synthetic_bounded(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation("version-once", "test", &"cd".repeat(32))
            .unwrap();
        txn.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        let token = txn.commit_v2().await.unwrap().token().clone();
        let store = match config {
            None => store.without_read_cache(),
            Some(config) => store.with_read_cache_config(config).unwrap(),
        };
        let reader = store.read_at(token).await.unwrap();
        assert_eq!(
            reader.get(b"key").await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        // Warm or cold, one point read resolves one leaf and checks the segment
        // index version exactly once, after its authenticated reads. The cache is
        // keyed by the descriptor's bound version, so it adds no lookup probe.
        backend.heads.store(0, Ordering::Relaxed);
        assert_eq!(
            reader.get(b"key").await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        assert_eq!(backend.heads.load(Ordering::Relaxed), 1);
    }
}

/// Commits `key = old` and returns the segment index that a read of `key` checks.
async fn seed_deferred(backend: &VersionBackend, store: &ControlMvpStateStore) -> String {
    let mut seed = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    seed.set_logical_operation("deferred-seed", "test", &"ce".repeat(32))
        .unwrap();
    seed.put(b"key", Bytes::from_static(b"old")).await.unwrap();
    seed.commit_v2().await.unwrap();
    backend.take_index_heads();
    let mut reader = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(reader.get(b"key").await.unwrap().is_some());
    let heads = backend.take_index_heads();
    assert_eq!(heads.len(), 1);
    heads.into_iter().next().unwrap()
}

#[tokio::test]
async fn bounded_commit_checks_each_bound_version_once_before_publication() {
    for config in [None, Some(ControlMvpReadCacheConfig::default())] {
        let backend = Arc::new(VersionBackend::default());
        let store = ControlMvpStateStore::new_synthetic_bounded(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let store = match config {
            None => store.without_read_cache(),
            Some(config) => store.with_read_cache_config(config).unwrap(),
        };
        let base_index = seed_deferred(&backend, &store).await;
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation("deferred", "test", &"cf".repeat(32))
            .unwrap();
        assert!(txn.get(b"key").await.unwrap().is_some());
        txn.put(b"key", Bytes::from_static(b"new")).await.unwrap();
        backend.take_index_heads();
        txn.commit_v2().await.unwrap();
        let heads = backend.take_index_heads();
        // The commit re-reads `key` for its precondition, rewrites that leaf and
        // verifies the old and new leaves: three resolves of the base index, and
        // one check after all of them.
        assert_eq!(heads.iter().filter(|path| **path == base_index).count(), 1);
        // The new index is HEAD'd once after writing, to learn its version, and
        // once in the deferred check.
        let new = heads
            .iter()
            .filter(|path| **path != base_index)
            .collect::<Vec<_>>();
        assert_eq!(new.len(), 2);
        assert_eq!(new[0], new[1]);
    }
}

#[tokio::test]
async fn bounded_commit_rejects_a_replaced_version_before_any_candidate_artifact() {
    let backend = Arc::new(VersionBackend::default());
    let store = ControlMvpStateStore::new_synthetic_bounded(
        ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", "catalog"),
    )
    .unwrap();
    let base_index = seed_deferred(&backend, &store).await;
    let candidates = || async {
        backend
            .inner
            .list("")
            .await
            .unwrap()
            .into_iter()
            .filter(|meta| {
                ["/transitions/", "/prepared/", "/manifests/"]
                    .iter()
                    .any(|class| meta.path.contains(class))
            })
            .count()
    };
    let before = candidates().await;
    let mut txn = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    txn.set_logical_operation("deferred-stale", "test", &"d0".repeat(32))
        .unwrap();
    assert!(txn.get(b"key").await.unwrap().is_some());
    txn.put(b"key", Bytes::from_static(b"new")).await.unwrap();
    *backend.stale_index.lock().unwrap() = Some(base_index.clone());
    backend.take_index_heads();
    let result = txn.commit_v2().await;
    assert!(matches!(
        result,
        Err(CatalogError::InvariantViolation { ref message })
            if message == "selected physical object version or size changed"
    ));
    // The replaced index failed its single deferred check, after every read of
    // the commit and before it wrote a transition, manifest or prepared candidate.
    let heads = backend.take_index_heads();
    assert_eq!(heads.iter().filter(|path| **path == base_index).count(), 1);
    assert_eq!(candidates().await, before);
    *backend.stale_index.lock().unwrap() = None;
    assert_eq!(
        store.pin_bounded_base().await.unwrap().logical_sequence(),
        1
    );
}

/// Commits two keys into one leaf and returns its segment index.
async fn seed_memo(backend: &VersionBackend, store: &ControlMvpStateStore) -> String {
    let mut seed = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    seed.set_logical_operation("memo-seed", "test", &"d1".repeat(32))
        .unwrap();
    seed.put(b"a", Bytes::from_static(b"one")).await.unwrap();
    seed.put(b"b", Bytes::from_static(b"two")).await.unwrap();
    seed.commit_v2().await.unwrap();
    backend.take_index_heads();
    let mut reader = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(reader.get(b"a").await.unwrap().is_some());
    let heads = backend.take_index_heads();
    assert_eq!(heads.len(), 1);
    heads.into_iter().next().unwrap()
}

#[tokio::test]
async fn bounded_transaction_reads_check_each_version_once_per_transaction() {
    for config in [None, Some(ControlMvpReadCacheConfig::default())] {
        let backend = Arc::new(VersionBackend::default());
        let store = ControlMvpStateStore::new_synthetic_bounded(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let store = match config {
            None => store.without_read_cache(),
            Some(config) => store.with_read_cache_config(config).unwrap(),
        };
        let index = seed_memo(&backend, &store).await;
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        assert!(txn.get(b"a").await.unwrap().is_some());
        assert!(txn.get(b"b").await.unwrap().is_some());
        // Two resolves of one leaf in one transaction check its index once.
        assert_eq!(backend.take_index_heads(), vec![index.clone()]);
        // The memo belongs to the transaction: another one checks again.
        let mut other = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        assert!(other.get(b"b").await.unwrap().is_some());
        assert_eq!(backend.take_index_heads(), vec![index]);
    }
}

#[tokio::test]
async fn bounded_transaction_memo_relaxes_reads_but_not_its_commit() {
    let backend = Arc::new(VersionBackend::default());
    let store = ControlMvpStateStore::new_synthetic_bounded(
        ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", "catalog"),
    )
    .unwrap();
    let index = seed_memo(&backend, &store).await;
    let mut txn = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    txn.set_logical_operation("memo-stale", "test", &"d2".repeat(32))
        .unwrap();
    assert!(txn.get(b"a").await.unwrap().is_some());
    assert_eq!(backend.take_index_heads(), vec![index.clone()]);
    *backend.stale_index.lock().unwrap() = Some(index.clone());
    // The documented relaxation: a later read of an object this transaction
    // already checked is not re-proven, so it still returns the pinned value.
    assert!(txn.get(b"b").await.unwrap().is_some());
    assert!(backend.take_index_heads().is_empty());
    // The commit re-reads both keys and checks the index once more, so it fails.
    txn.put(b"a", Bytes::from_static(b"new")).await.unwrap();
    assert!(matches!(
        txn.commit_v2().await,
        Err(CatalogError::InvariantViolation { ref message })
            if message == "selected physical object version or size changed"
    ));
    let heads = backend.take_index_heads();
    assert_eq!(heads.iter().filter(|path| **path == index).count(), 1);
    // A new transaction checks after its first read and sees the replacement.
    let mut fresh = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(fresh.get(b"b").await.is_err());
}

fn repeated(reads: &[String]) -> Vec<&String> {
    let mut seen = std::collections::BTreeSet::new();
    reads.iter().filter(|path| !seen.insert(*path)).collect()
}

#[tokio::test]
async fn bounded_commit_reads_each_page_and_descriptor_once() {
    for config in [None, Some(ControlMvpReadCacheConfig::default())] {
        let backend = Arc::new(VersionBackend::default());
        let store = ControlMvpStateStore::new_synthetic_bounded(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
            StateScope::new("tenant", "workspace", "catalog"),
        )
        .unwrap();
        let store = match config {
            None => store.without_read_cache(),
            Some(config) => store.with_read_cache_config(config).unwrap(),
        };
        seed_memo(&backend, &store).await;
        backend.take_object_reads();
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation("object-memo", "test", &"d3".repeat(32))
            .unwrap();
        assert!(txn.get(b"a").await.unwrap().is_some());
        let read = backend.take_object_reads();
        assert!(!read.is_empty());
        assert!(repeated(&read).is_empty(), "{read:?}");
        txn.put(b"a", Bytes::from_static(b"new")).await.unwrap();
        txn.commit_v2().await.unwrap();
        let committed = backend.take_object_reads();
        // The precondition re-read, the rewrite and both verification walks share
        // pages and the base descriptor, yet the commit fetches each one once.
        assert!(repeated(&committed).is_empty(), "{committed:?}");
        // The commit's memo is its own: it fetches again what the transaction read.
        for path in &read {
            assert!(committed.contains(path), "{path}");
        }
    }
}

#[tokio::test]
async fn bounded_transaction_reads_fetch_each_page_and_descriptor_once() {
    let backend = Arc::new(VersionBackend::default());
    let store = ControlMvpStateStore::new_synthetic_bounded(
        ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", "catalog"),
    )
    .unwrap()
    .without_read_cache();
    seed_memo(&backend, &store).await;
    backend.take_object_reads();
    let mut txn = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(txn.get(b"a").await.unwrap().is_some());
    let first = backend.take_object_reads();
    assert!(!first.is_empty());
    assert!(repeated(&first).is_empty(), "{first:?}");
    // `b` lives in the same leaf: its walk and descriptor come from the memo.
    assert!(txn.get(b"b").await.unwrap().is_some());
    assert!(backend.take_object_reads().is_empty());
    // Another transaction reads storage again.
    let mut other = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    assert!(other.get(b"b").await.unwrap().is_some());
    assert_eq!(backend.take_object_reads(), first);
}

#[tokio::test]
async fn selected_head_get_absence_is_not_genesis() {
    let (backend, store) = version_store();
    assert!(store.clone().at_current_writer_epoch().await.is_ok());
    seed(&store).await;
    backend.pointer_mode.store(4, Ordering::Relaxed);
    let adopted = store.clone().at_current_writer_epoch().await;
    let pinned = store.begin_control_txn(TxnOptions::default()).await;
    assert!(matches!(
        adopted,
        Err(CatalogError::InvariantViolation { .. }
            | CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert!(matches!(
        pinned,
        Err(CatalogError::InvariantViolation { .. }
            | CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
}

#[tokio::test]
async fn transaction_pin_rejects_empty_head_version() {
    let (backend, store) = version_store();
    seed(&store).await;
    backend.pointer_mode.store(1, Ordering::Relaxed);
    assert!(
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn transaction_pin_rejects_head_size_mismatch() {
    let (backend, store) = version_store();
    seed(&store).await;
    backend.pointer_mode.store(2, Ordering::Relaxed);
    assert!(
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn transaction_pin_does_not_accept_unstable_head_version() {
    let (backend, store) = version_store();
    seed(&store).await;
    backend.pointer_mode.store(3, Ordering::Relaxed);
    assert!(
        store
            .begin_control_txn(TxnOptions::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn version_captures_cannot_bypass_metadata_capacity() {
    use futures::poll;
    let (backend, store) = version_store();
    let (id, token) = seed(&store).await;
    let store = store
        .with_read_cache_config(ControlMvpReadCacheConfig {
            metadata_bytes: MIB,
            decoded_bytes: 4 * MIB,
        })
        .unwrap();
    let cache = store.read_cache().unwrap();
    let path = store.paths.segment_index(&id);
    let directory = store.storage.head(&path).await.unwrap().unwrap();
    backend.mode.store(7, Ordering::Relaxed);
    let version = store
        .cache_version(&cache, &path, directory.size)
        .await
        .unwrap();
    assert_eq!(version.capacity(), version.len());

    backend.mode.store(8, Ordering::Relaxed);
    let reader = store.read_at(token).await.unwrap();
    backend.pause.store(true, Ordering::Relaxed);
    let key = 0_u32.to_be_bytes();
    let mut read = Box::pin(reader.get(&key));
    assert!(poll!(read.as_mut()).is_pending());
    let stats = cache.statistics();
    assert_eq!(stats.active_loads, 0);
    assert_eq!(stats.metadata.reserved_bytes, 0);
    assert!(stats.fallbacks > 0);
    backend.release.notify_one();
    assert!(read.await.unwrap().is_some());
}

#[tokio::test]
async fn unusable_or_changed_head_observations_return_valid_data_without_admission() {
    for mode in 1..=5 {
        let (backend, store) = version_store();
        let (_, token) = seed(&store).await;
        backend.mode.store(mode, Ordering::Relaxed);
        backend.heads.store(0, Ordering::Relaxed);
        let reader = store.read_at(token).await.unwrap();
        for _ in 0..2 {
            assert!(reader.get(&0_u32.to_be_bytes()).await.unwrap().is_some());
        }
        let cache = store.read_cache().unwrap();
        assert!(
            !lock(&cache.0.directory)
                .entries
                .values()
                .any(|e| matches!(e.value, Value::Directory(..)))
        );
        assert!(cache.statistics().fallbacks >= 2);
        assert_eq!(cache.statistics().metadata.reserved_bytes, 0);
    }
}

#[tokio::test]
async fn actual_directory_misses_coalesce_but_head_observations_do_not() {
    use futures::poll;
    let (backend, store) = version_store();
    let (_, token) = seed(&store).await;
    let reader = store.read_at(token).await.unwrap();
    backend.pause.store(true, Ordering::Relaxed);
    backend.heads.store(0, Ordering::Relaxed);
    backend.directory_reads.store(0, Ordering::Relaxed);
    let key = 0_u32.to_be_bytes();
    let mut callers = Box::pin(futures::future::join_all((0..32).map(|_| reader.get(&key))));
    assert!(poll!(callers.as_mut()).is_pending());
    assert_eq!(backend.heads.load(Ordering::Relaxed), 32);
    assert_eq!(backend.directory_reads.load(Ordering::Relaxed), 1);
    assert_eq!(store.read_cache().unwrap().statistics().coalesced, 31);
    backend.release.notify_one();
    for value in callers.await {
        assert!(value.unwrap().is_some());
    }
    assert_eq!(backend.heads.load(Ordering::Relaxed), 33);
    assert_eq!(backend.directory_reads.load(Ordering::Relaxed), 1);
    assert_eq!(store.read_cache().unwrap().statistics().participants, 0);
}

#[tokio::test]
async fn durable_namespaces_and_reopened_handles_are_independent() {
    let store = store();
    seed(&store).await;
    let cache = store.read_cache().unwrap();
    let mut first = store.clone();
    first.cache_namespace = Some(super::super::DurableAuthorityBinding::new([7; 32]));
    first.get(&0_u32.to_be_bytes()).await.unwrap();
    let loaded = cache.statistics().loads;
    let mut second = store.clone();
    second.cache_namespace = Some(super::super::DurableAuthorityBinding::new([8; 32]));
    second.get(&0_u32.to_be_bytes()).await.unwrap();
    assert!(cache.statistics().loads > loaded);
    let reopened = ControlMvpStateStore::new(store.retention.clone(), store.scope.clone()).unwrap();
    assert_eq!(reopened.read_cache().unwrap().statistics().loads, 0);
    let shared = reopened.with_read_cache(cache).unwrap();
    assert!(shared.read_cache().unwrap().statistics().loads > 0);
}

#[test]
fn configuration_rejects_unfunded_administration_and_zero_disables() {
    let original = store();
    assert!(
        original
            .clone()
            .with_read_cache_config(ControlMvpReadCacheConfig {
                metadata_bytes: 1,
                decoded_bytes: MIB,
            })
            .is_err()
    );
    for (metadata_bytes, decoded_bytes) in [(0, MIB), (MIB, 0)] {
        assert!(
            original
                .clone()
                .with_read_cache_config(ControlMvpReadCacheConfig {
                    metadata_bytes,
                    decoded_bytes,
                })
                .unwrap()
                .read_cache()
                .is_none()
        );
    }
    let small = original
        .with_read_cache_config(ControlMvpReadCacheConfig {
            metadata_bytes: 16 * 1024,
            decoded_bytes: 1,
        })
        .unwrap();
    let cache = small.read_cache().unwrap();
    assert!(
        cache
            .reserve(&Request::test("too-large", Pool::Decoded, 8192))
            .is_none()
    );
    assert!(cache.statistics().decoded.high_water_bytes <= 1);
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // All current typed variants share the same 32-waiter failure schedule.
async fn failed_shared_load_fans_out_all_fields_and_retries() {
    use futures::{future::join_all, poll};
    use std::task::Poll;
    let cases: [fn() -> CatalogError; 15] = [
        || CatalogError::Storage {
            message: "Storage-message".into(),
        },
        || CatalogError::Serialization {
            message: "Serialization-message".into(),
        },
        || CatalogError::Parquet {
            message: "Parquet-message".into(),
        },
        || CatalogError::Validation {
            message: "Validation-message".into(),
        },
        || CatalogError::PreconditionFailed {
            message: "PreconditionFailed-message".into(),
        },
        || CatalogError::CasFailed {
            message: "CasFailed-message".into(),
        },
        || CatalogError::StaleWriterEpoch {
            message: "StaleWriterEpoch-message".into(),
        },
        || CatalogError::AmbiguousAuthorityOutcome {
            message: "AmbiguousAuthorityOutcome-message".into(),
        },
        || CatalogError::MaintenanceBackpressure {
            message: "MaintenanceBackpressure-message".into(),
        },
        || CatalogError::UnsupportedAuthorityFormat {
            message: "UnsupportedAuthorityFormat-message".into(),
        },
        || CatalogError::InvariantViolation {
            message: "InvariantViolation-message".into(),
        },
        || CatalogError::UnsupportedOperation {
            message: "UnsupportedOperation-message".into(),
        },
        || CatalogError::AlreadyExists {
            entity: "existing-entity".into(),
            name: "existing-name".into(),
        },
        || CatalogError::NotFound {
            entity: "missing-entity".into(),
            name: "missing-name".into(),
        },
        || CatalogError::RequestFailed {
            http_status: 429,
            message: "request-message".into(),
        },
    ];
    for make_error in cases {
        let expected = make_error();
        let expected_variant = std::mem::discriminant(&expected);
        let expected_fields = format!("{expected:?}");
        let cache = store().read_cache().unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        let mut callers = Vec::new();
        for _ in 0..32 {
            let release = release.clone();
            callers.push(Box::pin(cache.load(
                Request::test("failed-burst", Pool::Metadata, 8192),
                move || async move {
                    release.notified().await;
                    Err(make_error())
                },
            )));
        }
        for caller in &mut callers {
            assert!(matches!(poll!(caller.as_mut()), Poll::Pending));
        }
        release.notify_one();
        for result in join_all(callers).await {
            let error = result.err().expect("shared failure");
            assert_eq!(std::mem::discriminant(&error), expected_variant);
            assert_eq!(format!("{error:?}"), expected_fields);
        }
        let stats = cache.statistics();
        assert_eq!((stats.loads, stats.coalesced, stats.failures), (1, 31, 1));
        assert_eq!(
            (
                stats.active_loads,
                stats.participants,
                stats.metadata.reserved_bytes
            ),
            (0, 0, 0)
        );
        assert!(
            cache
                .load(
                    Request::test("failed-burst", Pool::Metadata, 8192),
                    || async { Ok((Value::Unavailable, false)) }
                )
                .await
                .unwrap()
                .is_some()
        );
        let stats = cache.statistics();
        assert_eq!(stats.active_loads, 0);
        assert_eq!(stats.participants, 0);
        for pool in [stats.metadata, stats.decoded] {
            assert_eq!(pool.reserved_bytes, 0);
            assert_eq!(pool.participant_bytes, 0);
            assert_eq!(pool.live_evicted_bytes, 0);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_completion_and_cancellation_release_every_flight() {
    let cache = store().read_cache().unwrap();
    for round in 0..128 {
        let mut callers = Vec::new();
        for caller in 0..16 {
            let cache = cache.clone();
            callers.push(tokio::spawn(async move {
                cache
                    .load(
                        Request::test(&format!("race-{}", caller % 4), Pool::Decoded, 8192),
                        move || async move {
                            tokio::task::yield_now().await;
                            Ok((Value::Block(Vec::new()), round % 2 == 0))
                        },
                    )
                    .await
            }));
        }
        for (index, caller) in callers.into_iter().enumerate() {
            if index % 3 == 0 {
                caller.abort();
            }
            if let Ok(result) = caller.await {
                result.unwrap();
            }
        }
        while cache.evict_locked(Pool::Decoded, &mut lock(&cache.0.directory)) {}
        let stats = cache.statistics();
        assert_eq!(
            (
                stats.active_loads,
                stats.participants,
                stats.decoded.reserved_bytes,
                stats.decoded.live_evicted_bytes
            ),
            (0, 0, 0, 0)
        );
        assert!(stats.high_water_loads <= 8);
        assert!(stats.decoded.high_water_bytes <= stats.decoded.capacity_bytes);
    }
    assert!(lock(&cache.0.directory).flights.iter().all(Option::is_none));
}

#[test]
#[cfg(feature = "test-utils")]
fn allocation_classes_count_owned_copies_and_scratch_separately() {
    cost::take();
    let copied = cost::allocated(26, || vec![7_u8; 8192]);
    let scratch = cost::allocated(24, || vec![3_u8; 4096]);
    std::hint::black_box((&copied, &scratch));
    let work = cost::take();
    assert_eq!(work["request"][25], 4096);
    assert_eq!(work["request"][27], 8192);
    assert_eq!(work["request"][29], 0);
}

struct BackendAllocation {
    bytes: Vec<u8>,
    live: Arc<AtomicUsize>,
}
impl AsRef<[u8]> for BackendAllocation {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for BackendAllocation {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::Relaxed);
    }
}
impl VersionBackend {
    fn owned_backend_slice(&self, bytes: Bytes) -> Bytes {
        if self.mode.load(Ordering::Relaxed) != 6 {
            return bytes;
        }
        let mut owned = vec![0; 16 * MIB + bytes.len()];
        owned[..bytes.len()].copy_from_slice(&bytes);
        self.live_buffers.fetch_add(1, Ordering::Relaxed);
        Bytes::from_owner(BackendAllocation {
            bytes: owned,
            live: self.live_buffers.clone(),
        })
        .slice(..bytes.len())
    }
}
#[tokio::test]
async fn backend_slices_never_retain_their_oversized_owner_in_cache() {
    let (backend, store) = version_store();
    let (_, token) = seed(&store).await;
    backend.mode.store(6, Ordering::Relaxed);
    let reader = store.read_at(token).await.unwrap();
    for _ in 0..2 {
        assert!(reader.get(&0_u32.to_be_bytes()).await.unwrap().is_some());
        assert_eq!(backend.live_buffers.load(Ordering::Relaxed), 0);
    }
    let stats = store.read_cache().unwrap().statistics();
    assert_eq!(stats.underestimates, 0);
    assert!(stats.metadata.high_water_bytes < MIB);
}

#[tokio::test]
async fn leased_empty_records_cannot_bypass_either_record_limit() {
    let cache = store().read_cache().unwrap();
    for pool in [Pool::Metadata, Pool::Decoded] {
        let mut leases = Vec::new();
        for ordinal in 0..pool.records() {
            leases.push(
                cache
                    .load(
                        Request::test(&format!("record-{ordinal}"), pool, 8192),
                        || async { Ok((Value::Block(Vec::new()), true)) },
                    )
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert!(
            cache
                .load(Request::test("over-record-limit", pool, 8192), || async {
                    panic!("record limit must decline before loader construction")
                })
                .await
                .unwrap()
                .is_none()
        );
        let mut stats = cache.statistics();
        let stats = pool.stats(&mut stats);
        assert_eq!(stats.live_records, pool.records());
        assert_eq!(stats.high_water_records, pool.records());
        assert!(stats.high_water_bytes <= stats.capacity_bytes);
        drop(leases);
        while cache.evict_locked(pool, &mut lock(&cache.0.directory)) {}
        assert_eq!(pool.stats(&mut cache.statistics()).live_records, 0);
    }
}

#[test]
fn handle_owns_backend_identity_until_its_last_clone_drops() {
    let backend = Arc::new(MemoryBackend::new());
    let weak_backend = Arc::downgrade(&backend);
    let store = ControlMvpStateStore::new(
        ScopedStorage::new(backend, "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", "catalog"),
    )
    .unwrap();
    let handle = store.read_cache().unwrap();
    let last = handle.clone();
    drop(store);
    drop(handle);
    assert!(weak_backend.upgrade().is_some());
    drop(last);
    assert!(weak_backend.upgrade().is_none());
}

#[tokio::test]
#[cfg(feature = "test-utils")]
async fn shared_work_keeps_the_initiating_phase_after_initiator_cancellation() {
    use futures::poll;
    let (backend, store) = version_store();
    seed(&store).await;
    let pointer = store.load_pointer().await.unwrap();
    let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
    let tx = store.load_tx_metadata(&manifest.tx_refs[0]).await.unwrap();
    backend.pause.store(true, Ordering::Relaxed);
    backend.directory_reads.store(0, Ordering::Relaxed);
    cost::take();
    let mut origin = Box::pin(cost::phase(
        "cache-origin",
        store.cached_directory(&tx.l0_segment),
    ));
    assert!(poll!(origin.as_mut()).is_pending());
    let mut waiter = Box::pin(cost::phase(
        "cache-waiter",
        store.cached_directory(&tx.l0_segment),
    ));
    assert!(poll!(waiter.as_mut()).is_pending());
    drop(origin);
    backend.release.notify_one();
    waiter.await.unwrap();
    let work = cost::take();
    assert_eq!(work["cache-origin"][22], 1);
    assert_eq!(work["cache-waiter"][22], 0);
    assert_eq!(backend.directory_reads.load(Ordering::Relaxed), 1);
    assert_eq!(store.read_cache().unwrap().statistics().participants, 0);
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn long_suffix_cold_allocations_stay_within_twice_disabled() {
    // Bytes each authority-format-9 transaction object adds to the cold cached
    // path only: 32 JSON bytes for `"committed_at_ms":<13 digits>,`, 8 decoded
    // and 8 in the cached clone. The direct read never loads that JSON.
    const STAMP_BYTES_PER_TRANSACTION: u64 = 48;
    let writer = store().without_read_cache();
    seed(&writer).await;
    let key = 0_u32.to_be_bytes();
    let expected = Bytes::from(vec![42; 1024]);
    for _ in 0..30 {
        let mut tx = writer
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put(&key, expected.clone()).await.unwrap();
        tx.commit().await.unwrap();
    }
    let token = writer.current_state_token().await.unwrap();
    let direct = writer.read_at(token.clone()).await.unwrap();
    let cached = writer
        .clone()
        .with_read_cache_config(ControlMvpReadCacheConfig::default())
        .unwrap();
    let reader = cached.read_at(token).await.unwrap();
    // Both reads use the same immutable fixture and allocator instrumentation.
    futures::executor::block_on(async {});
    let disabled = allocation_counter::measure(|| {
        assert_eq!(
            futures::executor::block_on(direct.get(&key)).unwrap(),
            Some(expected.clone())
        );
    });
    let enabled = allocation_counter::measure(|| {
        assert_eq!(
            futures::executor::block_on(reader.get(&key)).unwrap(),
            Some(expected.clone())
        );
    });
    // The cold cached read does the direct read's work plus the transaction
    // metadata it retains for later hits, so only its cost tracks transaction
    // object size: the 2x budget is widened by exactly the per-transaction
    // stamp cost over the suffix it loads.
    let suffix_len = u64::try_from(
        writer
            .load_manifest_for_pointer(&writer.load_pointer().await.unwrap())
            .await
            .unwrap()
            .tx_refs
            .len(),
    )
    .unwrap();
    assert!(
        enabled.bytes_total <= 2 * disabled.bytes_total + suffix_len * STAMP_BYTES_PER_TRANSACTION,
        "cold suffix allocations: enabled={}, disabled={}, suffix={suffix_len}",
        enabled.bytes_total,
        disabled.bytes_total
    );
}

#[test]
fn default_constructor_does_not_silently_disable_unfunded_cache() {
    let metadata_bytes = ControlMvpReadCacheConfig::default().metadata_bytes;
    let domain = "x".repeat(metadata_bytes);
    let result = ControlMvpStateStore::new(
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap(),
        StateScope::new("tenant", "workspace", domain),
    );
    assert!(matches!(
        result,
        Err(CatalogError::Validation { message })
            if message == "read cache metadata capacity cannot fund administration"
    ));
}

#[test]
fn reference_validation_preserves_ascii_and_unicode_policy() {
    let original_id = |value: &str| {
        !value.trim().is_empty()
            && !matches!(value, "." | "..")
            && !value.contains(['/', '\\', '%'])
            && !value.chars().any(char::is_control)
    };
    let original_digest = |value: &str| {
        value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    for character in (0..=255).filter_map(char::from_u32).chain([
        '\u{2003}',
        '\u{2028}',
        '\u{3000}',
        '\u{feff}',
        '\u{1f642}',
    ]) {
        for value in [character.to_string(), format!("a{character}b")] {
            assert_eq!(integrity::valid_immutable_id(&value), original_id(&value));
        }
        for position in 0..64 {
            let mut digest = "a".repeat(64);
            digest.replace_range(position..=position, &character.to_string());
            assert_eq!(valid_raw_digest(&digest), original_digest(&digest));
        }
    }
    for value in ["", ".", "..", " ", " a ", "\u{2003}\u{3000}"] {
        assert_eq!(integrity::valid_immutable_id(value), original_id(value));
        assert_eq!(valid_raw_digest(value), original_digest(value));
    }
}

#[tokio::test]
async fn large_owner_captures_cannot_bypass_decoded_capacity() {
    use futures::poll;
    let (backend, store) = version_store();
    seed(&store).await;
    let pointer = store.load_pointer().await.unwrap();
    let manifest = store.load_manifest_for_pointer(&pointer).await.unwrap();
    let tx = store.load_tx_metadata(&manifest.tx_refs[0]).await.unwrap();
    let mut owner = tx.l0_segment;
    let segment = store.load_complete_segment(&owner).await.unwrap();
    let (_, mut index) = store.load_segment_index_direct(&owner).await.unwrap();
    owner.segment_id = "s".repeat(256 * 1024);
    index.segment_id = owner.segment_id.clone();
    let directory = serde_json::to_vec(&index).unwrap();
    owner.index_size_bytes = directory.len() as u64;
    owner.index_checksum_sha256 = super::super::sha256_hex(&directory);
    for (path, bytes) in [
        (segment_path(&store, &owner), segment),
        (
            store.paths.segment_index(&owner.segment_id),
            Bytes::from(directory),
        ),
    ] {
        store
            .retention
            .put_raw(&path, bytes, arco_core::storage::WritePrecondition::None)
            .await
            .unwrap();
    }
    // The large identity is valid under the existing authenticated directory limits.
    let (_, index) = store.load_segment_index_direct(&owner).await.unwrap();
    let block = &index.blocks[0];
    let expected = store.load_block_direct(&owner, block).await.unwrap();
    let store = store
        .with_read_cache_config(ControlMvpReadCacheConfig {
            metadata_bytes: MIB,
            decoded_bytes: 1400 * 1024,
        })
        .unwrap();
    let cache = store.read_cache().unwrap();
    let path = segment_path(&store, &owner);
    let version = store.storage.head(&path).await.unwrap().unwrap().version;
    let request = store
        .cache_request("block", &path, &(&owner, block), &version, Pool::Decoded, 0)
        .unwrap();
    let retained_floor = key_charge(&request.key) + reference_charge(&owner) + string(&path);
    assert!(retained_floor > 1400 * 1024);
    drop(request);
    backend.mode.store(9, Ordering::Relaxed);
    backend.pause.store(true, Ordering::Relaxed);
    let mut read = Box::pin(store.cached_block(&owner, block));
    assert!(poll!(read.as_mut()).is_pending());
    // The key plus the separately owned identity/path copies cannot fit this pool.
    assert_eq!(cache.statistics().active_loads, 0);
    assert_eq!(cache.statistics().decoded.reserved_bytes, 0);
    assert!(cache.statistics().fallbacks > 0);
    backend.release.notify_one();
    assert_eq!(read.await.unwrap(), expected);

    // At a paused payload read, the cache owns the key, loader and scoped paths.
    // Measure retained allocations before any backend bytes or decoder scratch exist.
    let store = store
        .with_read_cache_config(ControlMvpReadCacheConfig::default())
        .unwrap();
    let cache = store.read_cache().unwrap();
    let mut read = Box::pin(store.cached_block(&owner, block));
    let allocations = allocation_counter::measure(|| {
        let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
        assert!(Future::poll(read.as_mut(), &mut context).is_pending());
    });
    let stats = cache.statistics();
    assert_eq!(stats.active_loads, 1);
    assert!(allocations.bytes_current > 0);
    assert!(
        usize::try_from(allocations.bytes_current).unwrap()
            <= stats.decoded.reserved_bytes + stats.decoded.participant_bytes,
        "live loader bytes {} exceed reserved {} plus participants {}",
        allocations.bytes_current,
        stats.decoded.reserved_bytes,
        stats.decoded.participant_bytes
    );
    backend.release.notify_one();
    assert_eq!(read.await.unwrap(), expected);
}

#[tokio::test]
#[cfg(feature = "test-utils")]
#[allow(clippy::too_many_lines)] // Five real I/O schedules share the same measured setup.
async fn overlapping_directory_loads_report_coalescing_and_saturation() {
    let _inputs = arco_core::test_inputs::FixedInputs::scoped();
    let (backend, writer) = version_store();
    let writer = writer.without_read_cache();
    for value in 0..9_u8 {
        let mut tx = writer
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        tx.put(b"key", Bytes::from(vec![value])).await.unwrap();
        tx.commit().await.unwrap();
    }
    let pointer = writer.load_pointer().await.unwrap();
    let manifest = writer.load_manifest_for_pointer(&pointer).await.unwrap();
    let mut owners = Vec::new();
    let mut expected = Vec::new();
    for reference in &manifest.tx_refs {
        let owner = writer
            .load_tx_metadata_direct(reference)
            .await
            .unwrap()
            .l0_segment;
        expected.push(writer.load_segment_index_direct(&owner).await.unwrap());
        owners.push(owner);
    }
    assert_eq!(owners.len(), 9);
    let mut reports = Vec::new();
    for repetition in 1..=5 {
        for (callers, distinct, saturated) in [
            (1, false, false),
            (8, false, false),
            (32, false, false),
            (9, true, false),
            (257, true, true),
        ] {
            let owner_for = |caller: usize| {
                if saturated {
                    (caller / 32).min(8)
                } else if distinct {
                    caller
                } else {
                    0
                }
            };
            let store = writer
                .clone()
                .with_read_cache_config(ControlMvpReadCacheConfig::default())
                .unwrap();
            let cache = store.read_cache().unwrap();
            backend.heads.store(0, Ordering::Relaxed);
            backend.head_bytes.store(0, Ordering::Relaxed);
            backend.backend_allocation_bytes.store(0, Ordering::Relaxed);
            backend.backend_allocation_count.store(0, Ordering::Relaxed);
            backend.directory_reads.store(0, Ordering::Relaxed);
            backend.directory_gets.store(0, Ordering::Relaxed);
            backend.directory_bytes.store(0, Ordering::Relaxed);
            backend.pause.store(true, Ordering::Relaxed);
            let _ = cost::take();
            let started = std::time::Instant::now();
            let mut reads = Box::pin(cost::phase(
                "cache-concurrency",
                futures::future::join_all(
                    (0..callers).map(|caller| store.cached_directory(&owners[owner_for(caller)])),
                ),
            ));
            let initial = allocation_counter::measure(|| {
                let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
                for _ in 0..=callers {
                    assert!(reads.as_mut().poll(&mut context).is_pending());
                    if backend.heads.load(Ordering::Relaxed) == callers {
                        break;
                    }
                }
            });
            let paused = cache.statistics();
            let physical = if distinct { 9 } else { 1 };
            let admitted = if distinct { 8 } else { 1 };
            assert_eq!(backend.heads.load(Ordering::Relaxed), callers);
            assert_eq!(backend.directory_reads.load(Ordering::Relaxed), physical);
            assert_eq!(paused.active_loads, admitted);
            assert_eq!(
                paused.participants,
                if saturated {
                    256
                } else if distinct {
                    8
                } else {
                    callers
                }
            );
            assert_eq!(
                paused.coalesced,
                if saturated {
                    248
                } else if distinct {
                    0
                } else {
                    u64::try_from(callers).unwrap() - 1
                }
            );
            assert_eq!(paused.fallbacks, u64::from(distinct));
            backend.pause.store(false, Ordering::Relaxed);
            backend.release.notify_waiters();
            let mut allocation_bytes = initial.bytes_total;
            let mut allocation_count = initial.count_total;
            let values = std::future::poll_fn(|context| {
                let mut result = std::task::Poll::Pending;
                let allocations =
                    allocation_counter::measure(|| result = reads.as_mut().poll(context));
                allocation_bytes += allocations.bytes_total;
                allocation_count += allocations.count_total;
                result
            })
            .await;
            let elapsed_micros = started.elapsed().as_micros();
            for (caller, value) in values.into_iter().enumerate() {
                let value = value.unwrap();
                let expected = &expected[owner_for(caller)];
                assert_eq!(value.0, expected.0);
                assert_eq!(
                    serde_json::to_value(value.1).unwrap(),
                    serde_json::to_value(&expected.1).unwrap()
                );
            }
            let final_stats = cache.statistics();
            assert_eq!(backend.heads.load(Ordering::Relaxed), callers + admitted);
            assert_eq!(backend.directory_reads.load(Ordering::Relaxed), physical);
            assert_eq!(final_stats.active_loads, 0);
            assert_eq!(final_stats.participants, 0);
            assert_eq!(final_stats.metadata.reserved_bytes, 0);
            assert_eq!(final_stats.underestimates, 0);
            assert_eq!(backend.directory_gets.load(Ordering::Relaxed), 0);
            let work = cost::take();
            assert_eq!(
                work.values().map(|work| work[22]).sum::<u64>(),
                u64::try_from(physical).unwrap()
            );
            reports.push(serde_json::json!({
                "repetition": repetition, "distinct_objects": distinct, "saturated_participants": saturated, "caller_demands": callers,
                "directory_get_attempts": backend.directory_gets.load(Ordering::Relaxed), "directory_range_attempts": backend.directory_reads.load(Ordering::Relaxed),
                "directory_range_bytes": backend.directory_bytes.load(Ordering::Relaxed),
                "directory_head_attempts": backend.heads.load(Ordering::Relaxed),
                "directory_head_metadata_bytes": backend.head_bytes.load(Ordering::Relaxed),
                "cache_at_pause": paused, "cache_final": final_stats,
                "elapsed_micros_including_barrier": elapsed_micros,
                "poll_allocations": {"count": allocation_count, "bytes": allocation_bytes},
                "backend_poll_allocations": {
                    "count": backend.backend_allocation_count.load(Ordering::Relaxed),
                    "bytes": backend.backend_allocation_bytes.load(Ordering::Relaxed)
                },
                "phase_work_slots_0_to_35": work.into_iter().map(|(phase, work)| (phase, work.to_vec())).collect::<BTreeMap<_,_>>(),
                "result_parity": true
            }));
        }
    }
    if let Ok(path) = std::env::var("ARCO_READ_CACHE_CONCURRENCY_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&reports).unwrap()).unwrap();
    }
}
