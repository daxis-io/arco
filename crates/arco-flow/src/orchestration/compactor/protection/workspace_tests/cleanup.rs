//! Orphan report and export of a protected workspace. Both need the complete
//! history. Nothing here deletes an orphan: every repair is refused.

use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use arco_core::{ObjectMeta, WritePrecondition, WriteResult};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::Utc;

use super::*;
use crate::orchestration::compactor::{
    OrchestrationReconciler, OrchestrationReconciliationReport, OrchestrationRepairScope,
};
use crate::paths::{orchestration_base_snapshot_dir, orchestration_l0_dir};

const MANIFESTS: &str = "state/orchestration/manifests/";

/// Writes the stored pointer again, so that it gets another version, right after
/// the next read of one path.
#[derive(Debug, Default)]
struct MovingBackend {
    inner: MemoryBackend,
    move_after: Mutex<Option<String>>,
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
        let armed = self
            .move_after
            .lock()
            .unwrap()
            .take_if(|armed| path.ends_with(armed.as_str()));
        if let Some(armed) = armed {
            let root = path.strip_suffix(armed.as_str()).unwrap();
            let pointer = format!("{root}{}", orchestration_manifest_pointer_path());
            let stored = self.inner.get(&pointer).await?;
            self.inner
                .put(&pointer, stored, WritePrecondition::None)
                .await?;
        }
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

pub(super) async fn publish(storage: &ScopedStorage, run_id: &str) {
    let (_, ledger) = protected_component(storage);
    append_events_and_compact(&ledger, None, vec![triggered(run_id)])
        .await
        .unwrap();
}

/// Every stored manifest, oldest first.
pub(super) async fn manifests(storage: &ScopedStorage) -> Vec<String> {
    let listed = storage.list(MANIFESTS).await.unwrap();
    let mut paths: Vec<_> = listed.iter().map(ToString::to_string).collect();
    paths.sort();
    paths
}

/// A history of three publications.
pub(super) async fn history(storage: &ScopedStorage) -> Vec<String> {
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

/// Every directory and manifest that a report calls an orphan.
fn reported(report: &OrchestrationReconciliationReport) -> Vec<&String> {
    report
        .orphan_manifest_snapshots
        .iter()
        .chain(&report.orphan_base_dirs)
        .chain(&report.orphan_l0_dirs)
        .collect()
}

fn directory(path: &str) -> &str {
    path.rsplit_once('/').unwrap().0
}

#[tokio::test]
async fn a_report_names_only_what_no_manifest_refers_to() {
    let _admission = admit_completion_record();
    let storage = memory();
    let history = history(&storage).await;
    let reconciler = reconciler(&storage);
    let report = reconciler.check().await.unwrap();
    assert!(reported(&report).is_empty(), "{report:?}");
    assert_eq!(report.current_manifest_path.as_ref(), history.last());

    let orphans = add_orphans(&storage).await;
    let before = inventory(&storage).await;
    let report = reconciler.check().await.unwrap();
    assert_eq!(
        reported(&report),
        [&*orphans[0], directory(&orphans[1]), directory(&orphans[2])]
    );
    assert_eq!(inventory(&storage).await, before);
}

/// An earlier life of this scope: an ordinary workspace with the same orphans.
async fn report_before_the_protection(
    storage: &ScopedStorage,
) -> OrchestrationReconciliationReport {
    MicroCompactor::provision_workspace(storage).await.unwrap();
    append_events_and_compact(
        &LedgerWriter::new(storage.clone()),
        None,
        vec![triggered("unprotected")],
    )
    .await
    .unwrap();
    add_orphans(storage).await;
    let report = MicroCompactor::new(storage.clone())
        .reconciler()
        .check()
        .await
        .unwrap();
    assert_eq!(reported(&report).len(), 3);
    for object in storage.backend().list("").await.unwrap() {
        storage.backend().delete(&object.path).await.unwrap();
    }
    aged(report)
}

/// The refusal comes first: the repair reads and deletes nothing at all.
#[tokio::test]
async fn a_repair_of_a_protected_workspace_is_refused_before_any_request() {
    let _admission = admit_completion_record();
    let backend = Arc::new(ListDeniedBackend::default());
    let storage = ScopedStorage::new(backend.full_access(), "tenant", "workspace").unwrap();
    let earlier = report_before_the_protection(&storage).await;
    history(&storage).await;
    add_orphans(&storage).await;
    let fresh = reconciler(&storage).check().await.unwrap();
    assert_eq!(reported(&fresh).len(), 3);
    let everything = report_of_everything(&storage).await;
    let before = inventory(&storage).await;

    let watched = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    backend.take_operations();
    for (name, report) in [
        ("aged", aged(fresh.clone())),
        ("fresh", fresh),
        ("names everything", everything.clone()),
        ("from before the protection", earlier.clone()),
    ] {
        for scope in [
            OrchestrationRepairScope::Full,
            OrchestrationRepairScope::CurrentHeadOnly,
        ] {
            let result = reconciler(&watched).repair_with_scope(&report, scope).await;
            // The listing first, so that a failure names what was lost.
            let after = inventory(&storage).await;
            let deleted: Vec<_> = before
                .keys()
                .filter(|path| !after.contains_key(*path))
                .collect();
            assert!(deleted.is_empty(), "{name}, {scope:?}: deleted {deleted:?}");
            assert_eq!(after, before, "{name}, {scope:?}");
            assert!(
                matches!(&result, Err(Error::ProtectedWorkspace { message })
                    if message.contains("refused orphan deletion")),
                "{name}, {scope:?}: {result:?}"
            );
            assert_eq!(backend.take_operations(), Vec::<String>::new(), "{name}");
        }
    }

    // An ordinary component cannot read the history, so it deletes nothing either.
    let ordinary = MicroCompactor::new(storage.clone()).reconciler();
    assert!(ordinary.check().await.is_err());
    for report in [everything, earlier] {
        assert!(ordinary.repair(&report).await.is_err());
        assert_eq!(inventory(&storage).await, before);
    }
}

#[tokio::test]
async fn a_refused_workspace_gets_no_report() {
    let _admission = admit_completion_record();
    for (broken, expected, why) in Broken::ALL {
        let storage = broken.build().await;
        let (advice, message) = refusal(reconciler(&storage).check().await);
        assert_eq!(advice, expected, "{broken:?}: {message}");
        assert!(message.contains(why), "{broken:?}: {message}");
    }
}

/// Which directory a manifest names wrongly.
#[derive(Debug, Clone, Copy)]
enum Directory {
    Delta,
    Base,
}

/// Readers follow the artifact path, and the report goes by the directory ID. If the
/// two differ, the directory that holds live data looks like an orphan.
#[tokio::test]
async fn a_manifest_that_names_another_directory_is_damaged() {
    let _admission = admit_completion_record();
    for form in [Directory::Delta, Directory::Base] {
        let storage = memory();
        history(&storage).await;
        // The next publication merges everything into a base snapshot.
        edit_selected_manifest(&storage, |stored| {
            stored["l0_limits"]["max_count"] = json!(1);
        })
        .await;
        publish(&storage, "merged").await;
        publish(&storage, "after").await;
        let report = reconciler(&storage).check().await.unwrap();
        assert!(reported(&report).is_empty(), "{form:?}: {report:?}");

        // Every manifest that refers to one directory names another one instead, and
        // still has the old artifact paths.
        let paths = manifests(&storage).await;
        let (path, id) = match form {
            Directory::Delta => (&paths[2], "/l0_deltas/0/delta_id"),
            Directory::Base => (&paths[4], "/base_snapshot/snapshot_id"),
        };
        let stored = storage.get_raw(path).await.unwrap();
        let stored: Value = serde_json::from_slice(&stored).unwrap();
        let old = stored.pointer(id).unwrap().as_str().unwrap();
        // The closing quotes keep this away from the paths, which contain the ID too.
        let (old, new) = (format!(r#""{old}""#), format!(r#""{}""#, Ulid::new()));
        let mut changed = 0;
        for path in &paths {
            let stored = storage.get_raw(path).await.unwrap();
            let stored = std::str::from_utf8(&stored).unwrap();
            let edited = stored.replace(&old, &new);
            if edited != stored {
                changed += 1;
                overwrite(&storage, path, edited).await;
            }
        }
        assert!(changed > 0, "{form:?}");

        match reconciler(&storage).check().await {
            Ok(report) => panic!("{form:?}: reported {:?}", reported(&report)),
            Err(error) => {
                let (advice, message) = refusal::<()>(Err(error));
                assert_eq!(advice, Advice::CheckRecovery);
                assert!(message.contains("other directories"), "{form:?}: {message}");
            }
        }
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
async fn an_incomplete_history_is_neither_reported_nor_exported() {
    let _admission = admit_completion_record();
    for gap in Gap::ALL {
        let storage = memory();
        let history = history(&storage).await;
        add_orphans(&storage).await;
        gap.make(&storage, &history).await;
        // The head alone is healthy, so only the walk can see this.
        let (compactor, _) = protected_component(&storage);
        let _ = compactor.admit_effects().await.unwrap();

        let (advice, message) = refusal(compactor.reconciler().check().await);
        assert_eq!(advice, Advice::CheckRecovery, "{gap:?}: {message}");
        let exported = compactor.export_selected_cut().await;
        assert!(exported.is_err(), "{gap:?}");
    }
}

#[tokio::test]
async fn a_history_over_the_limit_gets_no_report() {
    let _admission = admit_completion_record();
    let backend = Arc::new(ListDeniedBackend::default());
    let storage = ScopedStorage::new(backend.full_access(), "tenant", "workspace").unwrap();
    let history = history(&storage).await;
    let watched = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    let limited = reconciler(&watched).with_max_history(2);
    let error = limited.check().await.expect_err("three manifests");
    // Nothing is wrong with the workspace itself.
    assert_eq!(error.workspace_refusal_message(), None);
    assert!(error.to_string().contains("more than 2 manifests"));
    // The manifest beyond the limit was not read.
    let operations = backend.take_operations();
    let read = |path: &String| operations.iter().any(|done| done.ends_with(path.as_str()));
    assert_eq!([0, 1, 2].map(|at| read(&history[at])), [false, true, true]);

    let enough = reconciler(&storage).with_max_history(3);
    assert!(reported(&enough.check().await.unwrap()).is_empty());
}

#[tokio::test]
async fn there_is_no_report_if_the_pointer_changes_during_the_walk() {
    let _admission = admit_completion_record();
    let backend = Arc::new(MovingBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    let history = history(&storage).await;
    *backend.move_after.lock().unwrap() = Some(history[0].clone());
    let error = reconciler(&storage)
        .check()
        .await
        .expect_err("another pointer version");
    assert!(
        matches!(&error, Error::Core(arco_core::Error::PreconditionFailed { message })
            if message.contains("changed while its history was read")),
        "{error:?}"
    );
    reconciler(&storage).check().await.unwrap();
}

#[tokio::test]
async fn a_pending_or_claimed_pointer_gets_a_report() {
    let _admission = admit_completion_record();
    let pending = memory();
    activate(&pending).await;
    let claimed = memory();
    history(&claimed).await;
    let (compactor, _) = protected_component(&claimed);
    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    compactor
        .compact_events_claimed_requiring(Vec::new(), &protected_capabilities(), &lease)
        .await
        .unwrap();
    lease.release().await.unwrap();

    for storage in [pending, claimed] {
        add_orphans(&storage).await;
        let report = reconciler(&storage).check().await.unwrap();
        assert_eq!(reported(&report).len(), 3, "{report:?}");
    }
}

/// Neighbouring manifests agree here, so only the pointer shows that the history is
/// another one. An export does not ask the reservation.
#[tokio::test]
async fn a_whole_history_of_another_origin_is_not_exported() {
    let _admission = admit_completion_record();
    let storage = memory();
    let history = history(&storage).await;
    let (compactor, _) = protected_component(&storage);
    compactor.export_selected_cut().await.unwrap();
    let other = Ulid::new().to_string();
    for path in &history {
        let stored = storage.get_raw(path).await.unwrap();
        let mut stored: Value = serde_json::from_slice(&stored).unwrap();
        stored["protected_origin_id"] = json!(other);
        overwrite(&storage, path, serde_json::to_vec(&stored).unwrap()).await;
    }
    let (advice, message) = refusal(compactor.export_selected_cut().await);
    assert_eq!(advice, Advice::CheckRecovery);
    assert!(message.contains("does not have the origin"), "{message}");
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
}
