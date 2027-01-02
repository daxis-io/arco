//! A repair leaves every object in place while publications and repairs overlap.

use super::*;
use crate::orchestration::compactor::{
    OrchestrationReconciliationPolicy, OrchestrationReconciliationReport,
};
use std::collections::BTreeMap;
use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pause {
    BeforePointerWrite,
    AfterPointerRead,
}

/// Pauses one request for the pointer.
#[derive(Debug, Default)]
struct PausingBackend {
    inner: MemoryBackend,
    pause: Mutex<Option<Pause>>,
    arrived: Notify,
    resume: Notify,
}

impl PausingBackend {
    fn arm(&self, pause: Pause) {
        *self.pause.lock().unwrap() = Some(pause);
    }

    async fn pause_at(&self, path: &str, point: Pause) {
        if !path.ends_with(orchestration_manifest_pointer_path()) {
            return;
        }
        let armed = self.pause.lock().unwrap().take_if(|armed| *armed == point);
        if armed.is_some() {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
    }
}

#[async_trait]
impl StorageBackend for PausingBackend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let read = self.inner.get_bounded_with_meta(path, max_bytes).await;
        self.pause_at(path, Pause::AfterPointerRead).await;
        read
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.pause_at(path, Pause::BeforePointerWrite).await;
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// A repair policy and a report that no age limit would hold back.
async fn old_report(
    storage: &ScopedStorage,
) -> Result<(OrchestrationReconciler, OrchestrationReconciliationReport)> {
    let reconciler = OrchestrationReconciler::with_policy(
        storage.clone(),
        OrchestrationReconciliationPolicy {
            minimum_report_age_before_delete: chrono::Duration::zero(),
        },
    );
    let mut report = reconciler.check().await?;
    report.checked_at -= chrono::Duration::days(1);
    Ok((reconciler, report))
}

/// Every orchestration object except the pointer, with its version.
async fn inventory(storage: &ScopedStorage) -> Result<BTreeMap<String, String>> {
    Ok(storage
        .list_meta("state/orchestration")
        .await?
        .into_iter()
        .map(|meta| (meta.path.to_string(), meta.version))
        .filter(|(path, _)| path != orchestration_manifest_pointer_path())
        .collect())
}

async fn publish(compactor: &MicroCompactor, run_id: &str, seq: u128) -> Result<CompactionResult> {
    let storage = &compactor.storage;
    let events = vec![make_fresh_run_triggered_event(run_id, seq)];
    let paths = write_events(storage, events).await?;
    let lock_path = orchestration_compaction_lock_path();
    let guard = DistributedLock::new(storage.backend().clone(), lock_path)
        .acquire(Duration::from_secs(30), 1)
        .await?;
    let fence = guard.fencing_token().sequence();
    let published = compactor
        .compact_events_fenced(paths, fence, lock_path)
        .await?;
    guard.release().await?;
    Ok(published)
}

#[tokio::test]
async fn a_publisher_that_pauses_before_its_pointer_write_keeps_its_objects() -> Result<()> {
    let backend = Arc::new(PausingBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    publish(&compactor, "first", 1).await?;

    backend.arm(Pause::BeforePointerWrite);
    let (published, staged) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(publish(&compactor, "second", 2), async {
            backend.arrived.notified().await;
            let before = inventory(&storage).await?;
            let (reconciler, report) = old_report(&storage).await?;
            assert_eq!(report.orphan_manifest_snapshots.len(), 1, "{report:?}");
            assert_eq!(report.orphan_l0_dirs.len(), 1, "{report:?}");
            let result = reconciler.repair(&report).await?;
            assert_eq!((result.deferred_paths, result.deleted_objects), (2, 0));
            assert_eq!(inventory(&storage).await?, before);
            backend.resume.notify_one();
            Ok::<_, Error>(report.orphan_manifest_snapshots)
        })
    })
    .await
    .expect("the publisher reaches its pointer write");

    let selected = orchestration_manifest_snapshot_path(&published?.manifest_id);
    assert_eq!(staged?, [selected]);
    let (_, state) = compactor.load_state().await?;
    assert!(state.runs.contains_key("first") && state.runs.contains_key("second"));
    Ok(())
}

#[tokio::test]
async fn a_second_repair_of_an_old_report_keeps_a_manifest_published_meanwhile() -> Result<()> {
    // The path is reused only if the abandoned manifest is gone. No repair removes it,
    // so the second case does.
    for reused in [false, true] {
        let backend = Arc::new(PausingBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let first = publish(&compactor, "first", 1).await?;
        let next = parse_manifest_id(&first.manifest_id).unwrap() + 1;
        let abandoned = orchestration_manifest_snapshot_path(&format!("{next:020}"));
        storage
            .put_raw(
                &abandoned,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let (reconciler, report) = old_report(&storage).await?;
        assert_eq!(
            report.orphan_manifest_snapshots.as_slice(),
            std::slice::from_ref(&abandoned)
        );

        backend.arm(Pause::AfterPointerRead);
        let (second_repair, between) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(reconciler.repair(&report), async {
                backend.arrived.notified().await;
                let before = inventory(&storage).await?;
                let result = reconciler.repair(&report).await?;
                assert_eq!((result.deferred_paths, result.deleted_objects), (1, 0));
                assert_eq!(inventory(&storage).await?, before);
                if reused {
                    storage.delete(&abandoned).await?;
                }
                let published = publish(&compactor, "second", 2).await?;
                let selected = orchestration_manifest_snapshot_path(&published.manifest_id);
                assert_eq!(selected == abandoned, reused, "{selected}");
                let after = inventory(&storage).await?;
                backend.resume.notify_one();
                Ok::<_, Error>(after)
            })
        })
        .await
        .expect("the second repair reaches its pointer read");

        let result = second_repair?;
        assert_eq!((result.deferred_paths, result.deleted_objects), (1, 0));
        assert_eq!(inventory(&storage).await?, between?, "reused={reused}");
        let (_, state) = compactor.load_state().await?;
        assert!(state.runs.contains_key("second"), "reused={reused}");
    }
    Ok(())
}
