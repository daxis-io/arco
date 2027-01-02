//! Orphan cleanup and export of a protected workspace. Both need the complete
//! history, and cleanup deletes nothing without it.

use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use arco_core::{ObjectMeta, WritePrecondition, WriteResult};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::Utc;

use super::*;
use crate::orchestration::compactor::{OrchestrationReconciler, OrchestrationReconciliationReport};
use crate::paths::{orchestration_base_snapshot_dir, orchestration_l0_dir};

const MANIFESTS: &str = "state/orchestration/manifests/";

/// Writes the stored pointer again, so that it gets another version, right after
/// the first read or deletion whose path ends like this.
#[derive(Debug, Default)]
struct MovingBackend {
    inner: MemoryBackend,
    move_after: Mutex<Option<(&'static str, String)>>,
}

impl MovingBackend {
    fn move_after(&self, operation: &'static str, path: &str) {
        *self.move_after.lock().unwrap() = Some((operation, path.to_owned()));
    }

    async fn after(&self, operation: &str, path: &str) -> arco_core::Result<()> {
        let armed = {
            let mut armed = self.move_after.lock().unwrap();
            let hit = armed
                .as_ref()
                .is_some_and(|(on, end)| *on == operation && path.ends_with(end.as_str()));
            hit.then(|| armed.take()).flatten()
        };
        if armed.is_some() {
            let pointer = self
                .inner
                .list("")
                .await?
                .into_iter()
                .find(|object| object.path.ends_with(orchestration_manifest_pointer_path()));
            let path = pointer.unwrap().path;
            let bytes = self.inner.get(&path).await?;
            self.inner
                .put(&path, bytes, WritePrecondition::None)
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for MovingBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        self.inner.has_non_reusable_version_cas()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.inner.get_bounded_with_meta(path, max).await
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let bytes = self.inner.get(path).await?;
        self.after("get", path).await?;
        Ok(bytes)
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
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await?;
        self.after("delete", path).await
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

async fn publish(storage: &ScopedStorage, run_id: &str) {
    let (_, ledger) = protected_component(storage);
    append_events_and_compact(&ledger, None, vec![triggered(run_id)])
        .await
        .unwrap();
}

/// Every stored manifest, oldest first.
async fn manifests(storage: &ScopedStorage) -> Vec<String> {
    let listed = storage.list(MANIFESTS).await.unwrap();
    let mut paths: Vec<_> = listed.iter().map(ToString::to_string).collect();
    paths.sort();
    paths
}

/// A history of three publications.
async fn history(storage: &ScopedStorage) -> Vec<String> {
    activate(storage).await;
    for run in ["one", "two", "three"] {
        publish(storage, run).await;
    }
    let history = manifests(storage).await;
    assert_eq!(history.len(), 3);
    history
}

/// Adds one unreferenced object of each kind, and returns their paths.
async fn add_orphans(storage: &ScopedStorage) -> [String; 3] {
    let paths = [
        format!("{MANIFESTS}00000000000000009999.json"),
        format!("{}/runs.parquet", orchestration_base_snapshot_dir("orphan")),
        format!("{}/runs.parquet", orchestration_l0_dir("orphan")),
    ];
    for path in &paths {
        overwrite(storage, path, "orphan").await;
    }
    paths
}

fn reconciler(storage: &ScopedStorage) -> OrchestrationReconciler {
    protected_component(storage).0.reconciler()
}

fn aged(mut report: OrchestrationReconciliationReport) -> OrchestrationReconciliationReport {
    report.checked_at = Utc::now() - chrono::Duration::hours(2);
    report
}

/// The worst report: it names everything in the workspace as an orphan.
async fn report_of_everything(storage: &ScopedStorage) -> OrchestrationReconciliationReport {
    let mut directories = Vec::new();
    for prefix in ["state/orchestration/base/", "state/orchestration/l0/"] {
        let listed = storage.list(prefix).await.unwrap();
        let found: BTreeSet<_> = listed
            .iter()
            .map(|path| path.to_string().rsplit_once('/').unwrap().0.to_owned())
            .collect();
        directories.push(found.into_iter().collect::<Vec<_>>());
    }
    let orphan_l0_dirs = directories.pop().unwrap();
    aged(OrchestrationReconciliationReport {
        checked_at: Utc::now(),
        current_manifest_path: None,
        missing_current_head_legacy_manifest_path: None,
        current_head_legacy_manifest_issue: None,
        orphan_manifest_snapshots: manifests(storage).await,
        orphan_base_dirs: directories.pop().unwrap(),
        orphan_l0_dirs,
    })
}

#[tokio::test]
async fn cleanup_deletes_only_what_no_manifest_refers_to() {
    let _admission = admit_completion_record();
    let storage = memory();
    let history = history(&storage).await;
    let before = inventory(&storage).await;
    let orphans = add_orphans(&storage).await;

    let reconciler = reconciler(&storage);
    let report = reconciler.check().await.unwrap();
    assert_eq!(report.current_manifest_path.as_ref(), history.last());
    assert_eq!(report.orphan_manifest_snapshots, orphans[..1]);
    assert_eq!(report.orphan_base_dirs.len(), 1);
    assert_eq!(report.orphan_l0_dirs.len(), 1);
    // A fresh report deletes nothing.
    let deferred = reconciler.repair(&report).await.unwrap();
    assert_eq!((deferred.deleted_objects, deferred.deferred_paths), (0, 3));

    let repaired = reconciler.repair(&aged(report)).await.unwrap();
    assert_eq!(repaired.deleted_objects, 3);
    assert_eq!(inventory(&storage).await, before);
    // A report that names the whole history does not delete any of it either.
    let everything = report_of_everything(&storage).await;
    let repaired = reconciler.repair(&everything).await.unwrap();
    assert_eq!(repaired.deleted_objects, 0);
    assert_eq!(inventory(&storage).await, before);
}

#[tokio::test]
async fn cleanup_of_a_refused_workspace_deletes_nothing() {
    let _admission = admit_completion_record();
    for (broken, expected, why) in Broken::ALL {
        let storage = broken.build().await;
        add_orphans(&storage).await;
        let report = report_of_everything(&storage).await;
        let before = inventory(&storage).await;
        let reconciler = reconciler(&storage);
        for (name, result) in [
            ("check", reconciler.check().await.map(drop)),
            ("repair", reconciler.repair(&report).await.map(drop)),
        ] {
            let (advice, message) = refusal(result);
            assert_eq!(advice, expected, "{broken:?}, {name}: {message}");
            assert!(message.contains(why), "{broken:?}, {name}: {message}");
        }
        assert_eq!(inventory(&storage).await, before, "{broken:?}");
    }
}

/// What can be wrong behind a healthy head.
#[derive(Debug, Clone, Copy)]
enum Gap {
    Missing,
    NotJson,
    AnotherOrigin,
    RepeatedOrigin,
    /// The second manifest claims to be the first one.
    CutOff,
    /// The first manifest does not say that it is.
    NoRecordedStart,
    /// The second manifest names itself as its predecessor.
    Cycle,
}

impl Gap {
    const ALL: [Self; 7] = [
        Self::Missing,
        Self::NotJson,
        Self::AnotherOrigin,
        Self::RepeatedOrigin,
        Self::CutOff,
        Self::NoRecordedStart,
        Self::Cycle,
    ];

    async fn make(self, storage: &ScopedStorage, history: &[String]) {
        let path = match self {
            Self::NoRecordedStart => &history[0],
            _ => &history[1],
        };
        let text = storage.get_raw(path).await.unwrap();
        let text = std::str::from_utf8(&text).unwrap();
        let mut stored: Value = serde_json::from_str(text).unwrap();
        let other = Ulid::new().to_string();
        match self {
            Self::Missing => return storage.delete(path).await.unwrap(),
            Self::NotJson => return overwrite(storage, path, "{").await,
            Self::RepeatedOrigin => {
                let twice =
                    text.replacen('{', &format!(r#"{{"protected_origin_id":"{other}","#), 1);
                return overwrite(storage, path, twice).await;
            }
            Self::AnotherOrigin => stored["protected_origin_id"] = json!(other),
            Self::CutOff => stored["previous_manifest_path"] = Value::Null,
            Self::NoRecordedStart => stored["replay"]["from_genesis"] = json!(false),
            Self::Cycle => stored["previous_manifest_path"] = json!(path),
        }
        overwrite(storage, path, serde_json::to_vec(&stored).unwrap()).await;
    }
}

#[tokio::test]
async fn an_incomplete_history_is_neither_cleaned_nor_exported() {
    let _admission = admit_completion_record();
    for gap in Gap::ALL {
        let storage = memory();
        let history = history(&storage).await;
        add_orphans(&storage).await;
        gap.make(&storage, &history).await;
        // The head alone is healthy, so only the walk can see this.
        let (compactor, _) = protected_component(&storage);
        let _ = compactor.admit_effects().await.unwrap();

        let report = report_of_everything(&storage).await;
        let before = inventory(&storage).await;
        let reconciler = compactor.reconciler();
        for result in [
            reconciler.check().await.map(drop),
            reconciler.repair(&report).await.map(drop),
        ] {
            let (advice, message) = refusal(result);
            assert_eq!(advice, Advice::CheckRecovery, "{gap:?}: {message}");
        }
        let exported = compactor.export_selected_cut().await;
        assert!(exported.is_err(), "{gap:?}");
        assert_eq!(inventory(&storage).await, before, "{gap:?}");
    }
}

#[tokio::test]
async fn a_history_over_the_limit_stops_cleanup() {
    let _admission = admit_completion_record();
    let storage = memory();
    history(&storage).await;
    add_orphans(&storage).await;
    let report = aged(reconciler(&storage).check().await.unwrap());
    let before = inventory(&storage).await;

    let limited = reconciler(&storage).with_max_history(2);
    for result in [
        limited.check().await.map(drop),
        limited.repair(&report).await.map(drop),
    ] {
        let error = result.expect_err("three manifests");
        // Nothing is wrong with the workspace itself.
        assert_eq!(error.workspace_refusal_message(), None);
        assert!(error.to_string().contains("more than 2 manifests"));
    }
    assert_eq!(inventory(&storage).await, before);

    let enough = reconciler(&storage).with_max_history(3);
    assert_eq!(enough.repair(&report).await.unwrap().deleted_objects, 3);
}

fn assert_changed(result: Result<()>) {
    let error = result.expect_err("another pointer version");
    assert!(
        matches!(&error, Error::Core(arco_core::Error::PreconditionFailed { message })
            if message.contains("changed during orphan cleanup")),
        "{error:?}"
    );
}

#[tokio::test]
async fn cleanup_stops_when_the_pointer_changes() {
    let _admission = admit_completion_record();
    let backend = Arc::new(MovingBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    let history = history(&storage).await;
    let orphans = add_orphans(&storage).await;
    let reconciler = reconciler(&storage);
    let report = aged(reconciler.check().await.unwrap());
    let pointer = orchestration_manifest_pointer_path();
    let contents = async || {
        let mut contents = inventory(&storage).await;
        contents.retain(|path, _| !path.ends_with(pointer));
        contents
    };
    let before = contents().await;

    // During the walk: nothing is deleted.
    backend.move_after("get", &history[0]);
    assert_changed(reconciler.check().await.map(drop));
    backend.move_after("get", &history[0]);
    assert_changed(reconciler.repair(&report).await.map(drop));
    assert_eq!(contents().await, before);

    // After the first deletion: nothing more is deleted.
    backend.move_after("delete", &orphans[0]);
    assert_changed(reconciler.repair(&report).await.map(drop));
    let mut expected = before.clone();
    expected.retain(|path, _| !path.ends_with(&orphans[0]));
    assert_eq!(expected.len(), before.len() - 1);
    assert_eq!(contents().await, expected);

    // The next pass finishes the work.
    let repaired = reconciler.repair(&report).await.unwrap();
    assert_eq!(repaired.deleted_objects, 2);
}

#[tokio::test]
async fn cleanup_deletes_nothing_under_a_pending_or_claimed_pointer() {
    let _admission = admit_completion_record();
    let pending = memory();
    activate(&pending).await;
    add_orphans(&pending).await;
    let claimed = memory();
    history(&claimed).await;
    add_orphans(&claimed).await;
    let (compactor, _) = protected_component(&claimed);
    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    compactor
        .compact_events_claimed_requiring(Vec::new(), &protected_capabilities(), &lease)
        .await
        .unwrap();
    lease.release().await.unwrap();

    for storage in [pending, claimed] {
        let before = inventory(&storage).await;
        let reconciler = reconciler(&storage);
        let report = aged(reconciler.check().await.unwrap());
        assert_eq!(report.orphan_manifest_snapshots.len(), 1);
        assert!(reconciler.repair(&report).await.is_err());
        assert_eq!(inventory(&storage).await, before);
    }
}

/// A cut keeps the protected pointer, so only a restore that knows it can use it.
#[tokio::test]
async fn an_export_holds_the_whole_protected_history() {
    let _admission = admit_completion_record();
    let storage = memory();
    let history = history(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let cut: Value =
        serde_json::from_slice(&compactor.export_selected_cut().await.unwrap()).unwrap();
    let objects = cut["objects"].as_object().unwrap();
    for path in history {
        assert!(objects.contains_key(&path), "{path}");
    }
    let pointer = STANDARD.decode(cut["pointer"].as_str().unwrap()).unwrap();
    assert_eq!(pointer_bytes(&storage).await, pointer);

    let ordinary = MicroCompactor::new(storage.clone());
    assert!(matches!(
        ordinary.export_selected_cut().await,
        Err(Error::ProtectedWorkspace { .. })
    ));
    // An ordinary cleanup cannot read the history, so it deletes nothing.
    let report = report_of_everything(&storage).await;
    let before = inventory(&storage).await;
    let reconciler = ordinary.reconciler();
    assert!(reconciler.check().await.is_err());
    assert!(reconciler.repair(&report).await.is_err());
    assert_eq!(inventory(&storage).await, before);
}
