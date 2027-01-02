//! Restore of a retained cut. A protected history stays protected, and no other
//! history becomes protected.

use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use arco_core::storage::ListPage;
use arco_core::{ControlPlaneScope, ObjectMeta, WritePrecondition, WriteResult};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};

use super::cleanup::{history, manifests, publish};
use super::*;
use crate::orchestration::completion_record::{self, AttemptKey};
use crate::orchestration::events::TaskDef;

const SCOPE: &str = "tenant=tenant/workspace=workspace/";
/// At least the epoch of every history here. A new bucket starts its lock at one.
const FENCE: u64 = 100;
const LEGACY: &str = "state/orchestration/manifest.json";

/// What happens once during a restore.
#[derive(Debug)]
enum Event {
    /// A write of the scope fails, after so many others. It may have been applied.
    FailWrite { after: usize, applied: bool },
    /// Another writer is faster with the object that has this path.
    OvertakeWrite {
        path: &'static str,
        content: Vec<u8>,
    },
    /// The pointer gets this content between its first and its second read.
    ReplacePointer { after: usize, content: Bytes },
}

#[derive(Debug, Default)]
struct EventfulBackend {
    inner: MemoryBackend,
    next: Mutex<Option<Event>>,
}

impl EventfulBackend {
    fn expect(&self, event: Event) {
        *self.next.lock().unwrap() = Some(event);
    }

    fn is_waiting(&self) -> bool {
        self.next.lock().unwrap().is_some()
    }

    fn overtaking(&self, path: &str) -> Option<Vec<u8>> {
        let mut next = self.next.lock().unwrap();
        let due = next.take_if(
            |event| matches!(event, Event::OvertakeWrite { path: watched, .. } if path.ends_with(*watched)),
        );
        match due {
            Some(Event::OvertakeWrite { content, .. }) => Some(content),
            _ => None,
        }
    }

    /// Whether this write fails, and whether it is applied nevertheless.
    fn failure(&self, path: &str) -> Option<bool> {
        let mut next = self.next.lock().unwrap();
        match next.as_mut() {
            Some(Event::FailWrite { after, applied }) if path.starts_with(SCOPE) => {
                if *after > 0 {
                    *after -= 1;
                    return None;
                }
                let applied = *applied;
                *next = None;
                Some(applied)
            }
            _ => None,
        }
    }

    fn replacement(&self, path: &str) -> Option<Bytes> {
        let mut next = self.next.lock().unwrap();
        match next.as_mut() {
            Some(Event::ReplacePointer { after, content })
                if path.ends_with(orchestration_manifest_pointer_path()) =>
            {
                if *after > 0 {
                    *after -= 1;
                    return None;
                }
                let content = content.clone();
                *next = None;
                Some(content)
            }
            _ => None,
        }
    }
}

#[async_trait]
impl StorageBackend for EventfulBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        self.inner.has_non_reusable_version_cas()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if let Some(content) = self.replacement(path) {
            self.inner
                .put(path, content, WritePrecondition::None)
                .await?;
        }
        self.inner.get_bounded_with_meta(path, max).await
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
        if let Some(content) = self.overtaking(path) {
            self.inner
                .put(path, content.into(), WritePrecondition::None)
                .await?;
        }
        if let Some(applied) = self.failure(path) {
            if applied {
                self.inner.put(path, data, precondition).await?;
            }
            return Err(arco_core::Error::storage("injected: the restore stops"));
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn eventful() -> (Arc<EventfulBackend>, ScopedStorage) {
    let backend = Arc::new(EventfulBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    (backend, storage)
}

/// Every object of the workspace, with its version. The lock is not one of them.
async fn objects(storage: &ScopedStorage) -> BTreeMap<String, String> {
    let mut objects = inventory(storage).await;
    objects.retain(|path, _| path.starts_with(SCOPE));
    objects
}

async fn pointer_version(storage: &ScopedStorage) -> Option<String> {
    let pointer = storage
        .head_raw(orchestration_manifest_pointer_path())
        .await
        .unwrap();
    pointer.map(|meta| meta.version)
}

async fn lose_pointer(storage: &ScopedStorage) {
    storage
        .delete(orchestration_manifest_pointer_path())
        .await
        .unwrap();
}

async fn restore_with(
    compactor: &MicroCompactor,
    cut: &[u8],
    expected: Option<&str>,
) -> Result<CompactionResult> {
    let storage = compactor.scoped_storage();
    let mut guard = hold(storage).await;
    while guard.fencing_token().sequence() < FENCE {
        guard.release().await.unwrap();
        guard = hold(storage).await;
    }
    let sequence = guard.fencing_token().sequence();
    let path = orchestration_compaction_lock_path();
    let result = Box::pin(compactor.restore_selected_cut(cut, expected, sequence, path)).await;
    guard.release().await.unwrap();
    result
}

/// Restores with a component in protected mode.
async fn restore(
    storage: &ScopedStorage,
    cut: &[u8],
    expected: Option<&str>,
) -> Result<CompactionResult> {
    restore_with(&protected_component(storage).0, cut, expected).await
}

async fn export(storage: &ScopedStorage) -> Vec<u8> {
    let (compactor, _) = protected_component(storage);
    compactor.export_selected_cut().await.unwrap()
}

/// A cut of three protected publications, and its IDs.
async fn protected_cut() -> (Vec<u8>, ProtectedIds) {
    let storage = memory();
    history(&storage).await;
    (
        export(&storage).await,
        stored_ids(&storage).await.expect("protected"),
    )
}

/// An ordinary history that was merged into its base and then recorded both
/// capabilities. Nothing in its head shows how it began.
async fn ordinary_cut() -> Vec<u8> {
    let storage = memory();
    MicroCompactor::provision_workspace(&storage).await.unwrap();
    let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(true);
    let ledger = LedgerWriter::new(storage.clone());
    for run in 0..15 {
        append_events_and_compact(&ledger, None, vec![triggered(&format!("old_{run:02}"))])
            .await
            .unwrap();
        let manifest = compactor.load_current_manifest_only().await.unwrap();
        if manifest.base_snapshot.snapshot_id.is_some() && manifest.l0_deltas.is_empty() {
            break;
        }
    }
    let named = [COMPLETION_RECORD_V1, LEASE_EXPIRY_V1];
    compact_naming(&storage, &compactor, &named).await.unwrap();
    let head = compactor.load_current_manifest_only().await.unwrap();
    assert!(head.base_snapshot.snapshot_id.is_some());
    assert!(head.l0_deltas.is_empty());
    for capability in protected_capabilities() {
        assert!(manifest_supports(&head, &capability), "{capability}");
    }
    compactor.export_selected_cut().await.unwrap()
}

/// The pointer in a cut.
fn cut_pointer(cut: &[u8]) -> Vec<u8> {
    let cut: Value = serde_json::from_slice(cut).unwrap();
    STANDARD.decode(cut["pointer"].as_str().unwrap()).unwrap()
}

fn with_pointer(cut: &[u8], pointer: &[u8]) -> Vec<u8> {
    let mut cut: Value = serde_json::from_slice(cut).unwrap();
    cut["pointer"] = json!(STANDARD.encode(pointer));
    serde_json::to_vec(&cut).unwrap()
}

/// Changes the text of one object in a cut.
fn with_object(cut: &[u8], path: &str, edit: impl FnOnce(&str) -> String) -> Vec<u8> {
    let mut cut: Value = serde_json::from_slice(cut).unwrap();
    let stored = STANDARD
        .decode(cut["objects"][path].as_str().unwrap())
        .unwrap();
    let edited = edit(std::str::from_utf8(&stored).unwrap());
    assert_ne!(edited.as_bytes(), stored);
    cut["objects"][path] = json!(STANDARD.encode(edited));
    serde_json::to_vec(&cut).unwrap()
}

/// The message of a refusal that blames the request, and not the workspace.
fn wrong_cut<T>(result: Result<T>) -> String {
    match result {
        Err(Error::Core(arco_core::Error::InvalidInput(message))) => message,
        Err(other) => panic!("another refusal: {other:?}"),
        Ok(_) => panic!("the cut was restored"),
    }
}

fn head_changed<T>(result: Result<T>) -> bool {
    matches!(
        result,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message == "destination head changed"
    )
}

/// The cut is older than the lost pointer, so its next manifest IDs are occupied.
#[tokio::test]
async fn a_lost_pointer_is_restored_under_a_new_history() {
    let _admission = admit_completion_record();
    let storage = memory();
    history(&storage).await;
    let lost = stored_ids(&storage).await.unwrap();
    let cut = export(&storage).await;
    publish(&storage, "after_the_cut").await;
    let key = |ids: ProtectedIds| AttemptKey {
        history_id: ids.history_id,
        run_id: "one".into(),
        task_key: "task".into(),
        attempt: 1,
        attempt_id: "attempt".into(),
    };
    overwrite(&storage, &key(lost).path(), "a record of the lost history").await;
    let reserved = storage.head_raw(RESERVATION_PATH).await.unwrap().unwrap();
    lose_pointer(&storage).await;
    let (compactor, _) = protected_component(&storage);
    assert!(matches!(
        compactor.admit_effects().await.map(drop),
        Err(Error::MissingManifestPointer { .. })
    ));

    let result = restore(&storage, &cut, None).await.unwrap();
    assert_eq!(result.events_processed, 3);
    let restored = stored_ids(&storage).await.unwrap();
    assert_eq!(restored.origin_id, lost.origin_id);
    assert_ne!(restored.history_id, lost.history_id);
    let stored = ProtectedPointer::decode(&pointer_bytes(&storage).await).unwrap();
    let source = ProtectedPointer::decode(&cut_pointer(&cut)).unwrap();
    assert_eq!(stored.pointer, source.pointer);
    let kept = storage.head_raw(RESERVATION_PATH).await.unwrap().unwrap();
    assert_eq!(kept.version, reserved.version);

    assert!(completion_record::read(&storage, &key(lost)).await.is_err());
    let found = completion_record::read(&storage, &key(restored)).await;
    assert!(matches!(found, Ok(None)), "{found:?}");

    publish(&storage, "after_the_restore").await;
    assert_eq!(stored_ids(&storage).await, Some(restored));
    let (_, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert!(state.runs.contains_key("after_the_restore"));
    assert!(!state.runs.contains_key("after_the_cut"));
    // The new history can be exported and restored like the first one.
    let again = export(&storage).await;
    lose_pointer(&storage).await;
    restore(&storage, &again, None).await.unwrap();
    let third = stored_ids(&storage).await.unwrap();
    assert_eq!(third.origin_id, lost.origin_id);
    assert!(![lost.history_id, restored.history_id].contains(&third.history_id));
}

enum Outcome {
    /// Restored with a new history ID, or with that of the pointer it found.
    Restored(Option<Ulid>),
    Refused(Advice, &'static str),
    WrongCut,
}

/// The rows of the table in the design that have a protected cut.
#[tokio::test]
#[allow(clippy::too_many_lines)] // One row for each destination.
async fn the_destination_decides_about_a_protected_cut() {
    use Advice::{CheckRecovery, Recreate};
    use Outcome::{Refused, Restored, WrongCut};

    let _admission = admit_completion_record();
    let (cut, source) = protected_cut().await;
    let pointer = orchestration_manifest_pointer_path();
    let scope = memory();
    let other = ScopedStorage::new(scope.backend().clone(), "tenant", "other").unwrap();
    let own = (RESERVATION_PATH, reservation(&scope, source.origin_id));
    let pending = |origin_id| {
        let history_id = Ulid::from_parts(7, 7);
        let ids = ProtectedIds {
            origin_id,
            history_id,
        };
        (pointer, encode_pending(ids).unwrap())
    };
    let ordinary = (RESERVATION_PATH, ORDINARY_RESERVATION.to_vec());
    let ordinary_pending = (pointer, br#"{"bootstrap":"pending-v1"}"#.to_vec());
    let legacy = OrchestrationManifest::new(Ulid::new().to_string());
    let legacy = (LEGACY, serde_json::to_vec(&legacy).unwrap());
    let object = |path: &'static str| (path, b"content".to_vec());
    let not_empty = || Refused(CheckRecovery, "the scope is not empty");

    let rows = [
        // The scope is empty. What operators put there first does not count.
        (vec![], Restored(None)),
        (
            vec![object("state/orchestration/recovery-cuts/cut.json")],
            Restored(None),
        ),
        (
            vec![object("claims/orchestration/checks/api.json")],
            Restored(None),
        ),
        // No reservation, and something of a history.
        (
            vec![object("state/orchestration/l0/delta/runs.parquet")],
            not_empty(),
        ),
        (
            vec![object("ledger/orchestration/2027-01-01/event.json")],
            not_empty(),
        ),
        (
            vec![object("claims/orchestration/attempts/history/record.json")],
            not_empty(),
        ),
        (vec![legacy.clone()], Refused(Recreate, "legacy manifest")),
        (
            vec![pending(source.origin_id)],
            Refused(CheckRecovery, "its reservation is missing"),
        ),
        (
            vec![ordinary_pending.clone()],
            Refused(Recreate, "its pointer is an ordinary one"),
        ),
        // Reserved for the same origin.
        (vec![own.clone()], Restored(None)),
        (
            vec![
                own.clone(),
                object("state/orchestration/l0/delta/runs.parquet"),
            ],
            Restored(None),
        ),
        (
            vec![own.clone(), pending(source.origin_id)],
            Restored(Some(Ulid::from_parts(7, 7))),
        ),
        (
            vec![own.clone(), pending(Ulid::from_parts(8, 8))],
            Refused(CheckRecovery, "its pointer does not have the origin"),
        ),
        (
            vec![own.clone(), ordinary_pending.clone()],
            Refused(CheckRecovery, "its pointer is an ordinary one, but"),
        ),
        (
            vec![own.clone(), legacy.clone()],
            Refused(Recreate, "legacy manifest"),
        ),
        (
            vec![own.clone(), pending(source.origin_id), legacy],
            Refused(Recreate, "legacy manifest"),
        ),
        // Reserved for something else.
        (
            vec![ordinary.clone()],
            Refused(Recreate, "its reservation is an ordinary one"),
        ),
        (
            vec![ordinary, ordinary_pending],
            Refused(Recreate, "its pointer is an ordinary one"),
        ),
        (
            vec![(RESERVATION_PATH, reservation(&scope, Ulid::new()))],
            WrongCut,
        ),
        (
            vec![(RESERVATION_PATH, reservation(&other, source.origin_id))],
            Refused(CheckRecovery, "another workspace"),
        ),
        (
            vec![(RESERVATION_PATH, b"v2".to_vec())],
            Refused(CheckRecovery, "its reservation is refused"),
        ),
    ];
    for (row, (stored, expected)) in rows.into_iter().enumerate() {
        let storage = memory();
        for (path, content) in stored {
            overwrite(&storage, path, content).await;
        }
        let before = objects(&storage).await;
        // A pending pointer selects nothing, so there is no version to expect.
        let result = restore(&storage, &cut, None).await;
        match expected {
            Restored(kept) => {
                result.unwrap_or_else(|error| panic!("row {row}: {error}"));
                let ids = stored_ids(&storage).await.unwrap();
                assert_eq!(ids.origin_id, source.origin_id, "row {row}");
                assert_ne!(ids.history_id, source.history_id, "row {row}");
                if let Some(kept) = kept {
                    assert_eq!(ids.history_id, kept, "row {row}");
                }
                let reserved = storage.get_raw(RESERVATION_PATH).await.unwrap();
                assert_eq!(reserved, own.1, "row {row}");
                publish(&storage, "after").await;
                continue;
            }
            Refused(advice, why) => {
                let (given, message) = refusal(result);
                assert_eq!(given, advice, "row {row}: {message}");
                assert!(message.contains(why), "row {row}: {message}");
            }
            WrongCut => {
                let message = wrong_cut(result);
                assert!(message.contains("another origin"), "row {row}: {message}");
            }
        }
        assert_eq!(objects(&storage).await, before, "row {row}");
    }
}

/// Nothing that an ordinary history records later makes it a protected one.
#[tokio::test]
async fn an_ordinary_history_never_becomes_protected() {
    let _admission = admit_completion_record();
    let cut = ordinary_cut().await;
    let origin_id = Ulid::new();
    for reserved in [
        None,
        Some(ORDINARY_RESERVATION.to_vec()),
        Some(reservation(&memory(), origin_id)),
    ] {
        let storage = memory();
        if let Some(reserved) = &reserved {
            overwrite(&storage, RESERVATION_PATH, reserved.clone()).await;
        }
        let before = objects(&storage).await;

        // A component in protected mode restores no ordinary cut.
        let (advice, message) = refusal(restore(&storage, &cut, None).await);
        assert_eq!(advice, Advice::Recreate, "{message}");
        // The cut itself is the reason, before anything is replayed.
        assert!(
            message.contains("the retained cut has an ordinary history"),
            "{message}"
        );
        // And a protected pointer alone does not change what is below it.
        let pointer: OrchestrationManifestPointer =
            serde_json::from_slice(&cut_pointer(&cut)).unwrap();
        let ids = ProtectedIds {
            origin_id,
            history_id: Ulid::new(),
        };
        let relabeled = with_pointer(&cut, &encode_pointer(ids, &pointer).unwrap());
        let message = wrong_cut(restore(&storage, &relabeled, None).await);
        assert!(message.contains("does not have the origin"), "{message}");
        assert_eq!(objects(&storage).await, before);

        // An ordinary component restores it where it always could. Then the history can
        // be read, and a component in protected mode still refuses to work there.
        let ordinary = MicroCompactor::new(storage.clone());
        let restored = restore_with(&ordinary, &cut, None).await;
        if reserved.is_some_and(|content| content != ORDINARY_RESERVATION) {
            assert!(
                matches!(&restored, Err(Error::ProtectedWorkspace { .. })),
                "{restored:?}"
            );
            assert_eq!(objects(&storage).await, before);
            continue;
        }
        restored.unwrap();
        assert_eq!(pointer_bytes(&storage).await, cut_pointer(&cut));
        let stored = storage.get_raw(RESERVATION_PATH).await.unwrap();
        assert_eq!(stored, ORDINARY_RESERVATION);
        let (_, state) = ordinary.load_state().await.unwrap();
        assert!(state.runs.contains_key("old_00"));
        let (compactor, _) = protected_component(&storage);
        let (advice, _) = refusal(compactor.admit_effects().await.map(drop));
        assert_eq!(advice, Advice::Recreate);
    }
}

/// What can be wrong with one manifest of an otherwise protected cut.
#[derive(Debug, Clone, Copy)]
enum Flaw {
    NoOrigin,
    AnotherOrigin,
    TwoOrigins,
    NoCapability,
    AnotherEpoch,
}

impl Flaw {
    const ALL: [(Self, &'static str); 5] = [
        (Self::NoOrigin, "does not have the origin"),
        (Self::AnotherOrigin, "does not have the origin"),
        (Self::TwoOrigins, "more than once: protected_origin_id"),
        (Self::NoCapability, "does not record 'completion_record.v1'"),
        (Self::AnotherEpoch, "do not form one history"),
    ];

    fn add(self, text: &str) -> String {
        let other = Ulid::new().to_string();
        let mut manifest: Value = serde_json::from_str(text).unwrap();
        match self {
            Self::NoOrigin => {
                let fields = manifest.as_object_mut().unwrap();
                fields.remove("protected_origin_id").unwrap();
            }
            Self::AnotherOrigin => manifest["protected_origin_id"] = json!(other),
            Self::TwoOrigins => {
                return text.replacen('{', &format!(r#"{{"protected_origin_id":"{other}","#), 1);
            }
            Self::NoCapability => manifest["fold_capabilities"] = json!([LEASE_EXPIRY_V1]),
            Self::AnotherEpoch => manifest["epoch"] = json!(1_000),
        }
        manifest.to_string()
    }
}

#[tokio::test]
async fn one_wrong_manifest_refuses_the_whole_cut() {
    let _admission = admit_completion_record();
    let source = memory();
    let history = history(&source).await;
    let cut = export(&source).await;
    for path in &history {
        for (flaw, why) in Flaw::ALL {
            let mixed = with_object(&cut, path, |text| flaw.add(text));
            let storage = memory();
            let message = wrong_cut(restore(&storage, &mixed, None).await);
            assert!(message.contains(why), "{flaw:?} at {path}: {message}");
            assert!(
                !message.contains(PROTECTED_STATE_DAMAGED),
                "{flaw:?} at {path} blames the workspace: {message}"
            );
            assert!(objects(&storage).await.is_empty(), "{flaw:?} at {path}");
        }
    }
}

/// Neighbours agree with each other here, so only the pointer shows the mixture.
#[tokio::test]
async fn a_cut_with_the_history_of_another_origin_is_refused() {
    let _admission = admit_completion_record();
    let (cut, source) = protected_cut().await;
    let pointer = ProtectedPointer::decode(&cut_pointer(&cut))
        .unwrap()
        .pointer;
    let ids = ProtectedIds {
        origin_id: Ulid::new(),
        ..source
    };
    let cut = with_pointer(&cut, &encode_pointer(ids, &pointer).unwrap());
    let storage = memory();
    overwrite(
        &storage,
        RESERVATION_PATH,
        reservation(&storage, ids.origin_id),
    )
    .await;
    let message = wrong_cut(restore(&storage, &cut, None).await);
    assert!(message.contains("does not have the origin"), "{message}");
    assert_eq!(objects(&storage).await.len(), 1);
}

#[tokio::test]
async fn a_restore_that_stops_anywhere_can_be_repeated() {
    let _admission = admit_completion_record();
    let (cut, source) = protected_cut().await;
    let ordinary_cut = ordinary_cut().await;
    for applied in [false, true] {
        let mut after = 0;
        loop {
            let (backend, storage) = eventful();
            backend.expect(Event::FailWrite { after, applied });
            let result = restore(&storage, &cut, None).await;
            if backend.is_waiting() {
                result.unwrap();
                break;
            }
            let error = result.expect_err("the restore stopped");
            assert!(error.to_string().contains("injected"), "{error}");
            let step = format!("write {after}, applied: {applied}");
            let left = objects(&storage).await;
            let installed = pointer_version(&storage).await.is_some();
            let (compactor, _) = protected_component(&storage);

            if !installed {
                assert!(
                    matches!(
                        compactor.admit_effects().await.map(drop),
                        Err(Error::MissingManifestPointer { .. })
                    ),
                    "{step}"
                );
            }
            if left.is_empty() {
                assert_eq!((after, applied), (0, false));
            } else {
                // The reservation came first, so nothing ordinary can take the scope.
                assert!(left.contains_key(&format!("{SCOPE}{RESERVATION_PATH}")));
                let ordinary = MicroCompactor::new(storage.clone());
                let taken = restore_with(&ordinary, &ordinary_cut, None).await;
                assert!(
                    matches!(taken, Err(Error::ProtectedWorkspace { .. })),
                    "{step}: {taken:?}"
                );
                let provisioned = MicroCompactor::provision_workspace(&storage).await;
                assert!(provisioned.is_err(), "{step}");
                assert!(ordinary.compact_events(Vec::new()).await.is_err(), "{step}");
                assert_eq!(objects(&storage).await, left, "{step}");
            }

            let before = if installed {
                stored_ids(&storage).await
            } else {
                None
            };
            restore(&storage, &cut, None).await.unwrap();
            let ids = stored_ids(&storage).await.unwrap();
            assert_eq!(ids.origin_id, source.origin_id, "{step}");
            assert_ne!(ids.history_id, source.history_id, "{step}");
            if let Some(before) = before {
                assert_eq!(before, ids, "{step}: a second history");
            }
            let done = objects(&storage).await;
            let repeated = restore(&storage, &cut, None).await.unwrap();
            assert_eq!(repeated.events_processed, 0, "{step}");
            assert_eq!(objects(&storage).await, done, "{step}");
            let _ = compactor.admit_effects().await.unwrap();
            after += 1;
        }
        // The reservation, every object of the cut, and the pointer.
        let parsed: Value = serde_json::from_slice(&cut).unwrap();
        assert_eq!(after, parsed["objects"].as_object().unwrap().len() + 2);
    }
}

#[tokio::test]
async fn the_reservation_that_wins_is_judged_before_any_object() {
    let _admission = admit_completion_record();
    let (cut, source) = protected_cut().await;
    let scope = memory();
    let overtaken = |content: Vec<u8>| {
        let (backend, storage) = eventful();
        backend.expect(Event::OvertakeWrite {
            path: RESERVATION_PATH,
            content,
        });
        storage
    };

    let storage = overtaken(ORDINARY_RESERVATION.to_vec());
    let (advice, message) = refusal(restore(&storage, &cut, None).await);
    assert_eq!(advice, Advice::Recreate, "{message}");
    assert_eq!(objects(&storage).await.len(), 1);

    let storage = overtaken(reservation(&scope, Ulid::new()));
    let message = wrong_cut(restore(&storage, &cut, None).await);
    assert!(message.contains("another origin"), "{message}");
    assert_eq!(objects(&storage).await.len(), 1);

    let storage = overtaken(reservation(&scope, source.origin_id));
    restore(&storage, &cut, None).await.unwrap();
    let ids = stored_ids(&storage).await.unwrap();
    assert_eq!(ids.origin_id, source.origin_id);

    // The other way round: an ordinary restore meets a protected winner.
    let storage = overtaken(reservation(&scope, source.origin_id));
    let ordinary = MicroCompactor::new(storage.clone());
    let refused = restore_with(&ordinary, &ordinary_cut().await, None).await;
    assert!(matches!(refused, Err(Error::ProtectedWorkspace { .. })));
    assert_eq!(objects(&storage).await.len(), 1);
}

#[tokio::test]
async fn of_two_restores_at_once_one_installs_its_history() {
    let _admission = admit_completion_record();
    let (cut, source) = protected_cut().await;
    let pointer = ProtectedPointer::decode(&cut_pointer(&cut))
        .unwrap()
        .pointer;
    let winner = ProtectedIds {
        history_id: Ulid::new(),
        ..source
    };
    let (backend, storage) = eventful();
    backend.expect(Event::OvertakeWrite {
        path: orchestration_manifest_pointer_path(),
        content: encode_pointer(winner, &pointer).unwrap(),
    });
    assert!(head_changed(restore(&storage, &cut, None).await));
    assert_eq!(stored_ids(&storage).await, Some(winner));
    // The loser can repeat it, and finds the history of the winner.
    restore(&storage, &cut, None).await.unwrap();
    assert_eq!(stored_ids(&storage).await, Some(winner));
}

/// The cut still has the lost history ID. That alone must not install it again, and
/// any other write to the pointer meanwhile must not be confirmed.
#[tokio::test]
async fn an_installed_cut_is_confirmed_only_for_the_version_that_was_checked() {
    let _admission = admit_completion_record();
    let (cut, source) = protected_cut().await;
    let pointer = ProtectedPointer::decode(&cut_pointer(&cut))
        .unwrap()
        .pointer;
    for another_history in [None, Some(false), Some(true)] {
        let (backend, storage) = eventful();
        restore(&storage, &cut, None).await.unwrap();
        let ids = stored_ids(&storage).await.unwrap();
        assert_ne!(ids, source);
        let version = pointer_version(&storage).await;
        let Some(another_history) = another_history else {
            let repeated = restore(&storage, &cut, None).await.unwrap();
            assert_eq!(Some(repeated.pointer_version), version);
            assert_eq!(pointer_version(&storage).await, version);
            continue;
        };
        let content = if another_history {
            let other = ProtectedIds {
                history_id: Ulid::new(),
                ..ids
            };
            encode_pointer(other, &pointer).unwrap().into()
        } else {
            pointer_bytes(&storage).await
        };
        backend.expect(Event::ReplacePointer { after: 1, content });
        assert!(head_changed(restore(&storage, &cut, None).await));
        assert!(!backend.is_waiting());
        // The head that is there now is an installed cut too.
        restore(&storage, &cut, None).await.unwrap();
    }
}

#[tokio::test]
async fn a_workspace_that_lost_its_reservation_does_not_confirm_an_installed_cut() {
    let _admission = admit_completion_record();
    let (cut, _) = protected_cut().await;
    let storage = memory();
    restore(&storage, &cut, None).await.unwrap();
    storage.delete(RESERVATION_PATH).await.unwrap();
    let before = objects(&storage).await;
    let (advice, message) = refusal(restore(&storage, &cut, None).await);
    assert_eq!(advice, Advice::CheckRecovery);
    assert!(message.contains("its reservation is missing"), "{message}");
    assert_eq!(objects(&storage).await, before);
}

/// The pointer went back to an earlier publication of its own history, for example
/// from a backup of the object.
#[tokio::test]
async fn a_cut_of_the_same_history_extends_it() {
    let _admission = admit_completion_record();
    let storage = memory();
    history(&storage).await;
    let ids = stored_ids(&storage).await;
    let earlier = pointer_bytes(&storage).await;
    for run in ["four", "five"] {
        publish(&storage, run).await;
    }
    let long = export(&storage).await;
    let head = pointer_bytes(&storage).await;
    overwrite(&storage, orchestration_manifest_pointer_path(), earlier).await;

    assert!(head_changed(restore(&storage, &long, None).await));
    let version = pointer_version(&storage).await;
    let result = restore(&storage, &long, version.as_deref()).await.unwrap();
    assert_eq!(result.events_processed, 2);
    assert_eq!(stored_ids(&storage).await, ids);
    assert_eq!(pointer_bytes(&storage).await, head);
    publish(&storage, "six").await;
    assert_eq!(stored_ids(&storage).await, ids);

    // A live history is never cut short.
    let version = pointer_version(&storage).await;
    let message = wrong_cut(restore(&storage, &long, version.as_deref()).await);
    assert!(
        message.contains("outside the selected ancestry"),
        "{message}"
    );
}

/// A result can be saved under the new history and not be published yet. In the
/// longer cut of the lost history, the same attempt can have another end.
#[tokio::test]
async fn a_longer_cut_of_another_history_needs_a_fresh_destination() {
    let _admission = admit_completion_record();
    let source = memory();
    history(&source).await;
    let short = export(&source).await;
    publish(&source, "four").await;
    let long = export(&source).await;

    let storage = memory();
    restore(&storage, &short, None).await.unwrap();
    let ids = stored_ids(&storage).await;
    let before = objects(&storage).await;
    let version = pointer_version(&storage).await;
    for expected in [version.as_deref(), None] {
        let message = wrong_cut(restore(&storage, &long, expected).await);
        assert!(
            message.contains("only into a fresh, empty destination"),
            "{message}"
        );
    }
    assert_eq!(objects(&storage).await, before);
    // The installed one is still confirmed.
    restore(&storage, &short, None).await.unwrap();
    assert_eq!(stored_ids(&storage).await, ids);

    let fresh = memory();
    restore(&fresh, &long, None).await.unwrap();
    assert_eq!(manifests(&fresh).await, manifests(&source).await);
}

#[tokio::test]
async fn the_same_publication_under_another_pointer_is_not_replaced() {
    let _admission = admit_completion_record();
    let (cut, _) = protected_cut().await;
    let storage = memory();
    restore(&storage, &cut, None).await.unwrap();
    let ids = stored_ids(&storage).await.unwrap();
    let mut pointer = ProtectedPointer::decode(&cut_pointer(&cut))
        .unwrap()
        .pointer;
    pointer.parent_pointer_hash = Some(format!("sha256:{}", "ab".repeat(32)));
    let stored = encode_pointer(ids, &pointer).unwrap();
    overwrite(&storage, orchestration_manifest_pointer_path(), stored).await;
    let before = objects(&storage).await;
    let version = pointer_version(&storage).await;
    let message = wrong_cut(restore(&storage, &cut, version.as_deref()).await);
    assert!(message.contains("with another pointer"), "{message}");
    assert_eq!(objects(&storage).await, before);
}

/// Each of these can outlive a lost history. Some answer a later request from it.
#[tokio::test]
async fn anything_unexpected_makes_a_scope_without_a_reservation_not_empty() {
    let _admission = admit_completion_record();
    let (cut, _) = protected_cut().await;
    let many = ["", "-long".repeat(100).as_str()].map(|suffix| format!("zz/object{suffix}"));
    for path in [
        "orchestration/backfills/idempotency/a2V5.json",
        "transactions/orchestration/tx.json",
        "transactions/idempotency/orchestration/00/hash.json",
        "transactions/idempotency/root/00/hash.json",
        "transactions/root/tx.manifest.json",
        "commits/orchestration/commit.json",
        "run_keys/00.json",
        "accepted_plans/plan.json",
        "backfill_planning/backfill.json",
        "automation_rejections/digest.json",
        "outputs/run/task/attempt-1-a/part-00000.parquet",
        "logs/run/task/attempt-1.log",
        "claims/orchestration/recovery/history.json",
        "claims/orchestration/evidence/history/record.json",
        "claims/orchestration/checks",
        "ledger/flow/domain/2027-01-01/event.json",
        "manifests/catalog.pointer.json",
        "unknown.json",
        &many[0],
        &many[1],
    ] {
        let storage = memory();
        // For the last paths, more than one page of expected objects comes first.
        let expected = if path.starts_with("zz") { 1_001 } else { 1 };
        for check in 0..expected {
            let check = format!("claims/orchestration/checks/{check:04}.json");
            overwrite(&storage, &check, "check").await;
        }
        overwrite(&storage, path, "content").await;
        let before = objects(&storage).await;
        let (advice, message) = refusal(restore(&storage, &cut, None).await);
        assert_eq!(advice, Advice::CheckRecovery, "{path}: {message}");
        assert!(message.contains(&path[..path.len().min(256)]), "{message}");
        assert!(message.len() < 600, "{message}");
        assert_eq!(objects(&storage).await, before, "{path}");
        // Once the object is gone, nothing else stands in the way.
        storage.delete(path).await.unwrap();
        restore(&storage, &cut, None).await.unwrap();
    }
}

/// Storage of another root still names a workspace as its context.
#[tokio::test]
async fn a_protected_cut_is_restored_only_into_a_workspace_root() {
    let _admission = admit_completion_record();
    let (cut, _) = protected_cut().await;
    let scope = ControlPlaneScope::new("tenant", "workspace", "metastore").unwrap();
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new_metastore_scoped(backend, &scope).unwrap();
    assert_eq!(storage.workspace_id(), "workspace");
    let error = restore(&storage, &cut, None).await.expect_err("no root");
    assert!(
        matches!(&error, Error::Configuration { message }
            if message.contains("requires a workspace root")),
        "{error:?}"
    );
    let mut stored = inventory(&storage).await;
    stored.remove(orchestration_compaction_lock_path());
    assert!(stored.is_empty(), "{stored:?}");
}

/// Claims raise the epoch, and a claim alone raises only that of the lock. The cut
/// of such a history is healthy.
#[tokio::test]
async fn a_history_of_claimed_publications_is_restored() {
    let _admission = admit_completion_record();
    let storage = memory();
    history(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let named = protected_capabilities();
    let claimed = triggered("claimed");
    let path = LedgerWriter::event_path(&claimed);
    overwrite(&storage, &path, serde_json::to_vec(&claimed).unwrap()).await;
    for paths in [vec![path], Vec::new()] {
        let lease = compactor.acquire_push_compaction_lease().await.unwrap();
        compactor
            .compact_events_claimed_requiring(paths, &named, &lease)
            .await
            .unwrap();
        lease.release().await.unwrap();
    }
    let source = stored_ids(&storage).await.unwrap();
    let (head, expected) = compactor.load_state().await.unwrap();
    assert!(expected.runs.contains_key("claimed"));

    let cut = export(&storage).await;
    lose_pointer(&storage).await;
    restore(&storage, &cut, None).await.unwrap();
    let ids = stored_ids(&storage).await.unwrap();
    assert_ne!(ids.history_id, source.history_id);
    let (restored, state) = compactor.load_state_for_legacy_effects().await.unwrap();
    assert_eq!(restored.epoch, head.epoch);
    assert_eq!(state.runs.len(), expected.runs.len());

    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    assert!(lease.fencing_token().sequence() > head.epoch);
    lease.release().await.unwrap();
}

/// A plan that arrives before its run keeps its size only if the fold recounts. The
/// cut is replayed with what each publication recorded, so the result is the same.
#[tokio::test]
async fn a_replay_counts_runs_as_the_publication_did() {
    let _admission = admit_completion_record();
    let source = memory();
    activate(&source).await;
    let (compactor, ledger) = protected_component(&source);
    let task = TaskDef {
        key: "task".into(),
        depends_on: Vec::new(),
        asset_key: None,
        partition_key: None,
        max_attempts: 1,
        heartbeat_timeout_sec: 30,
        requires_visible_output: false,
    };
    let plan = OrchestrationEvent::new(
        "tenant",
        "workspace",
        OrchestrationEventData::PlanCreated {
            run_id: "planned".into(),
            plan_id: "plan_planned".into(),
            tasks: vec![task],
        },
    );
    for event in [plan, triggered("planned")] {
        append_events_and_compact(&ledger, None, vec![event])
            .await
            .unwrap();
    }
    let (_, expected) = compactor.load_state().await.unwrap();
    assert_eq!(expected.runs["planned"].tasks_total, 1);

    let storage = memory();
    let cut = export(&source).await;
    restore(&storage, &cut, None).await.unwrap();
    let (restored, _) = protected_component(&storage);
    let (_, state) = restored.load_state().await.unwrap();
    assert_eq!(state.runs["planned"], expected.runs["planned"]);
}

/// An ordinary restore lists nothing. It asks for the reservation only without a
/// pointer, and reads it only if one is already there.
#[tokio::test]
async fn an_ordinary_restore_sends_no_other_requests() {
    let cuts = memory();
    MicroCompactor::provision_workspace(&cuts).await.unwrap();
    let source = MicroCompactor::new(cuts.clone());
    let ledger = LedgerWriter::new(cuts.clone());
    let mut exported = Vec::new();
    for run in ["one", "two"] {
        append_events_and_compact(&ledger, None, vec![triggered(run)])
            .await
            .unwrap();
        exported.push(source.export_selected_cut().await.unwrap());
    }

    let backend = Arc::new(ListDeniedBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    let compactor = MicroCompactor::new(storage.clone());
    let about_reservation = |operations: Vec<String>| -> Vec<String> {
        assert!(
            !operations.iter().any(|done| done.starts_with("list")),
            "{operations:?}"
        );
        operations
            .iter()
            .filter(|done| done.ends_with(RESERVATION_PATH))
            .map(|done| done.split(' ').next().unwrap().to_owned())
            .collect()
    };
    restore_with(&compactor, &exported[0], None).await.unwrap();
    assert_eq!(about_reservation(backend.take_operations()), ["put"]);
    assert_eq!(pointer_bytes(&storage).await, cut_pointer(&exported[0]));

    let version = pointer_version(&storage).await;
    backend.take_operations();
    for expected in [version.as_deref(), None] {
        restore_with(&compactor, &exported[1], expected)
            .await
            .unwrap();
        assert!(about_reservation(backend.take_operations()).is_empty());
        assert_eq!(pointer_bytes(&storage).await, cut_pointer(&exported[1]));
    }

    lose_pointer(&storage).await;
    backend.take_operations();
    restore_with(&compactor, &exported[1], None).await.unwrap();
    assert_eq!(about_reservation(backend.take_operations()), ["put", "get"]);
}
