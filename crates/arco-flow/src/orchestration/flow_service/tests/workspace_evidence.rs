//! What the shared lock record says about each workspace after real publishes, crashes and
//! releases. Nothing reads this evidence to decide; the sweeper's `unused_evidence` tests
//! check that.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::*;

/// The lock record exactly as released binaries read and write it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OldRecord {
    #[serde(flatten)]
    info: OldInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acquisition_id: Option<Uuid>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OldInfo {
    holder_id: String,
    expires_at: chrono::DateTime<Utc>,
    acquired_at: chrono::DateTime<Utc>,
    #[serde(default)]
    sequence_number: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
}

async fn two_workspaces() -> (ScopedStorage, ScopedStorage) {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let a = ScopedStorage::new(backend.clone(), "tenant", "a").expect("storage");
    let b = ScopedStorage::new(backend, "tenant", "b").expect("storage");
    MicroCompactor::provision_workspace(&a).await.expect("a");
    MicroCompactor::provision_workspace(&b).await.expect("b");
    (a, b)
}

async fn edit_record(storage: &ScopedStorage, edit: impl FnOnce(&mut Value)) {
    let path = orchestration_compaction_lock_path();
    let bytes = storage.backend().get(path).await.expect("lock record");
    let mut record = serde_json::from_slice(&bytes).expect("lock JSON");
    edit(&mut record);
    let bytes = serde_json::to_vec(&record).expect("lock JSON").into();
    storage
        .backend()
        .put(path, bytes, WritePrecondition::None)
        .await
        .expect("write lock record");
}

/// Lets the lease of a dead holder run out. The holder writes nothing more.
async fn expire(storage: &ScopedStorage) {
    edit_record(storage, |record| {
        record["expiresAt"] = json!("2026-01-01T00:00:00Z");
    })
    .await;
}

async fn acquire_and_die(storage: &ScopedStorage) {
    std::mem::forget(acquire(storage).await);
    expire(storage).await;
}

/// An old binary acquires the lock and releases or loses it.
async fn old_acquisition(storage: &ScopedStorage) -> u64 {
    let path = orchestration_compaction_lock_path();
    let bytes = storage.backend().get(path).await.expect("lock record");
    let mut record: OldRecord = serde_json::from_slice(&bytes).expect("old binaries parse it");
    record.info.holder_id = "old".into();
    record.info.sequence_number += 1;
    record.info.expires_at = Utc::now() - chrono::Duration::seconds(1);
    record.acquisition_id = None;
    let bytes = serde_json::to_vec(&record).expect("lock JSON").into();
    storage
        .backend()
        .put(path, bytes, WritePrecondition::None)
        .await
        .expect("write lock record");
    record.info.sequence_number
}

/// This workspace's entry as `(sequence, published)`.
async fn entry(storage: &ScopedStorage) -> Option<(u64, bool)> {
    let lock = orchestration_compaction_lock(storage);
    let append = lock.read_workspace_append().await.expect("read the record");
    append.map(|append| (append.sequence, append.published))
}

#[tokio::test]
async fn a_publish_confirms_its_own_workspace_and_no_other() {
    let (a, b) = two_workspaces().await;
    assert_eq!(publish(&a, "a1").await.epoch, 1);
    assert_eq!((entry(&a).await, entry(&b).await), (Some((1, true)), None));
    publish(&b, "b1").await;
    let guard = acquire(&b).await;
    assert_eq!(entry(&a).await, Some((1, true)));
    assert_eq!(entry(&b).await, Some((3, false)));
    // A dead holder leaves only its own workspace open.
    std::mem::forget(guard);
    expire(&b).await;
    publish(&a, "a2").await;
    assert_eq!(entry(&a).await, Some((4, true)));
    assert_eq!(entry(&b).await, Some((3, false)));
}

#[tokio::test]
async fn an_unpublished_append_stays_open_past_another_publish() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    let guard = acquire(&a).await;
    let mut event = sample_event("lost");
    event.workspace_id = "a".into();
    let ledger = LedgerWriter::new(a.clone());
    ledger.append(event).await.expect("append");
    guard.release().await.expect("release");
    publish(&b, "b1").await;
    assert_eq!(entry(&a).await, Some((2, false)));
}

#[tokio::test]
async fn an_old_binary_drops_the_map_and_only_new_publishes_refill_it() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    publish(&b, "b1").await;
    assert_eq!(old_acquisition(&a).await, 3);
    assert_eq!((entry(&a).await, entry(&b).await), (None, None));
    publish(&b, "b2").await;
    assert_eq!((entry(&a).await, entry(&b).await), (None, Some((4, true))));
    publish(&a, "a2").await;
    assert_eq!(entry(&a).await, Some((5, true)));
}

/// They append nothing, so they leave the entry as it was, although the epoch moves.
#[tokio::test]
async fn capability_refreshes_leave_the_entry_as_it_was() {
    let (a, _) = two_workspaces().await;
    let compactor = MicroCompactor::new(a.clone()).with_lease_expiry_fold_support(true);
    let capabilities = BTreeSet::from([LEASE_EXPIRY_V1.to_owned()]);
    for barrier in [false, true] {
        let published = publish(&a, "a1").await.epoch;
        for dies in [false, true] {
            if dies {
                acquire_and_die(&a).await;
            }
            let before = entry(&a).await;
            if barrier {
                establish_fold_capability_barrier(&a, &compactor, None, &capabilities).await
            } else {
                publish_lease_expiry_marker(&a, &compactor)
                    .await
                    .map_err(|(_, error)| error)
            }
            .expect("refresh");
            assert!(load_manifest(&a).await.epoch > published);
            assert_eq!(entry(&a).await, before, "{barrier}, {dies}");
            let confirmed = before.expect("entry") == (published, true);
            assert_eq!(confirmed, !dies, "{barrier}, {dies}");
        }
    }
}

/// Records every request, in order.
#[derive(Debug, Default)]
struct Recorder {
    inner: MemoryBackend,
    requests: std::sync::Mutex<Vec<String>>,
}

impl Recorder {
    fn record(&self, operation: &str, path: &str) {
        // Snapshots and deltas have generated names.
        let place = if path == orchestration_compaction_lock_path() {
            "lock"
        } else if path.ends_with(crate::orchestration_manifest_pointer_path()) {
            "pointer"
        } else {
            "state"
        };
        let mut requests = self.requests.lock().expect("requests");
        requests.push(format!("{operation} {place}"));
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.requests.lock().expect("requests"))
    }
}

#[async_trait]
impl StorageBackend for Recorder {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.record("get", path);
        self.inner.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.record("bound", path);
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.record("range", path);
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.record("put", path);
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.record("delete", path);
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.record("list", prefix);
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.record("head", path);
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// What each operation below requested before the lock record kept any evidence, recorded
/// by this test on that code.
const REQUESTS_BEFORE: &str = "put lock, head lock, get lock, put lock, get lock, \
    bound pointer, get state, get state, get state, head state, get lock, \
    put state, put pointer, get lock, put lock";

/// A stalled request can outlive the lease, so the evidence must not add one. Only the two
/// lock reads that need the map differ: the acquisition makes one body-bound read instead
/// of HEAD and GET, and the release makes one instead of its GET.
#[tokio::test]
async fn evidence_adds_no_storage_request() {
    let capabilities = BTreeSet::from([LEASE_EXPIRY_V1.to_owned()]);
    for operation in ["refresh", "barrier", "fence"] {
        let backend = Arc::new(Recorder::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "a").expect("storage");
        MicroCompactor::provision_workspace(&storage)
            .await
            .expect("provision");
        publish(&storage, "a1").await;
        let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(true);
        backend.take();
        match operation {
            "refresh" => publish_lease_expiry_marker(&storage, &compactor)
                .await
                .expect("refresh"),
            "barrier" => {
                establish_fold_capability_barrier(&storage, &compactor, None, &capabilities)
                    .await
                    .expect("barrier");
            }
            _ => {
                let guard = acquire(&storage).await;
                let fence = guard.fencing_token().sequence();
                let fenced =
                    fence_earlier_publishers(&MicroCompactor::new(storage.clone()), None, fence)
                        .await;
                let _ = fenced.expect("fence");
                guard.release().await.expect("release");
            }
        }
        let requests = backend.take();
        let expected = REQUESTS_BEFORE
            .replacen("head lock, get lock", "bound lock", 1)
            .replace("put pointer, get lock", "put pointer, bound lock");
        assert_eq!(requests.join(", "), expected, "{operation}");
    }
}

/// An ordinary component appends as soon as it holds the lock. It reads the
/// pointer once, for the compaction that follows, and never the reservation.
#[tokio::test]
async fn an_ordinary_append_is_not_preceded_by_an_admission_read() {
    for operation in ["append", "append at an epoch"] {
        let backend = Arc::new(Recorder::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "a").expect("storage");
        MicroCompactor::provision_workspace(&storage)
            .await
            .expect("provision");
        let epoch = publish(&storage, "a1").await.epoch;
        let ledger = LedgerWriter::new(storage.clone());
        let mut event = sample_event("a2");
        event.workspace_id = "a".into();
        backend.take();
        if operation == "append" {
            append_events_and_compact(&ledger, None, vec![event])
                .await
                .expect("append");
        } else {
            let appended = append_events_at_epoch(&ledger, None, vec![event], epoch).await;
            assert!(appended.expect("append"));
        }
        let requests = backend.take();
        let appended = requests
            .iter()
            .position(|request| !request.ends_with(" lock"))
            .expect("a request outside the lock");
        assert_eq!(requests[appended], "put state", "{operation}: {requests:?}");
        let pointer_reads = requests
            .iter()
            .filter(|request| *request == "bound pointer");
        assert_eq!(pointer_reads.count(), 1, "{operation}: {requests:?}");
    }
}

#[tokio::test]
async fn an_acquisition_that_appends_nothing_restores_the_entry() {
    let storage = memory_storage();
    publish(&storage, "seed").await;
    let ledger = LedgerWriter::new(storage.clone());
    let refused = append_checked_events_and_compact(&ledger, None, async |_| {
        Err(crate::error::Error::dispatch("refused"))
    });
    assert!(refused.await.is_err());
    assert_eq!(entry(&storage).await, Some((1, true)));

    // The acquisition above left the epoch behind, so a guarded publish declines.
    let compactor = MicroCompactor::new(storage.clone());
    let guarded = vec![sample_event("guarded")];
    let admitted = publish_unless_hiding(&compactor, None, Vec::new(), guarded, |_| false);
    assert!(!admitted.await.expect("decline"));
    assert_eq!(entry(&storage).await, Some((1, true)));
}

#[tokio::test]
async fn a_cancel_confirms_what_it_published_and_otherwise_restores_the_entry() {
    use crate::orchestration::state::{CancelRunRequest, OrchestrationStateService};

    let (a, _) = two_workspaces().await;
    publish(&a, "a1").await;
    let service = OrchestrationStateService::new(a.clone());
    for (run_id, found, expected) in [("missing", false, 1), ("a1", true, 3)] {
        let request = CancelRunRequest {
            run_id: run_id.into(),
            reason: None,
            requested_by: "tester".into(),
        };
        assert_eq!(service.cancel_run(request).await.is_ok(), found);
        assert_eq!(entry(&a).await, Some((expected, true)), "{run_id}");
    }
}

/// After the lock record is lost, a publish keeps the higher epoch and confirms nothing.
#[tokio::test]
async fn a_publish_below_the_epoch_leaves_the_entry_open() {
    for earlier in [1, 3] {
        let (a, _) = two_workspaces().await;
        for index in 0..earlier {
            publish(&a, &format!("run_{index}")).await;
        }
        let lock_path = orchestration_compaction_lock_path();
        a.backend().delete(lock_path).await.expect("lose it");
        assert_eq!(publish(&a, "later").await.epoch, earlier);
        assert_eq!(entry(&a).await, Some((1, earlier == 1)));
    }
}

#[tokio::test]
async fn a_compaction_reports_published_only_at_its_own_fence() {
    let (a, _) = two_workspaces().await;
    let compactor = MicroCompactor::new(a.clone());
    let lock_path = orchestration_compaction_lock_path();
    publish(&a, "a1").await;
    publish(&a, "a2").await;
    let compact = async |paths: Vec<String>| {
        let guard = acquire(&a).await;
        let fence = guard.fencing_token().sequence();
        let result = compactor
            .compact_events_fenced(paths, fence, lock_path)
            .await;
        guard.release().await.expect("release");
        result.expect("compact").published
    };
    let mut event = sample_event("a3");
    event.workspace_id = "a".into();
    let path = LedgerWriter::event_path(&event);
    let ledger = LedgerWriter::new(a.clone());
    ledger.append(event).await.expect("append");
    assert!(compact(vec![path.clone()]).await);
    assert!(!compact(vec![path]).await, "already folded");
    assert!(compact(Vec::new()).await, "an empty one always publishes");

    a.backend().delete(lock_path).await.expect("lose it");
    assert!(!compact(Vec::new()).await, "the epoch stays higher");
    let guard = acquire(&a).await;
    let fence = guard.fencing_token().sequence();
    let compactor = MicroCompactor::new(a.clone());
    let fenced = fence_earlier_publishers(&compactor, None, fence).await;
    assert!(!fenced.unwrap());
}
