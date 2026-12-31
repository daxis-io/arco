use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::workspaces::{MAX_WORKSPACES, key};
use super::*;
use crate::storage::MemoryBackend;

const PATH: &str = "locks/shared.lock.json";
const TTL: Duration = Duration::from_secs(30);

/// The record type of released binaries.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OldRecord {
    #[serde(flatten)]
    info: LockInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acquisition_id: Option<Uuid>,
}

fn lock(backend: &Arc<MemoryBackend>, workspace: &str) -> DistributedLock<MemoryBackend> {
    DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", workspace)
}

async fn acquire(backend: &Arc<MemoryBackend>, workspace: &str) -> LockGuard<MemoryBackend> {
    lock(backend, workspace).acquire(TTL, 1).await.unwrap()
}

async fn stored(backend: &MemoryBackend) -> Value {
    serde_json::from_slice(&backend.get(PATH).await.unwrap()).unwrap()
}

async fn store(backend: &MemoryBackend, record: &(impl Serialize + Sync)) {
    let bytes = serde_json::to_vec(record).unwrap().into();
    backend
        .put(PATH, bytes, WritePrecondition::None)
        .await
        .unwrap();
}

async fn expire(backend: &MemoryBackend) {
    let mut record = stored(backend).await;
    record["expiresAt"] = json!("2026-01-01T00:00:00Z");
    store(backend, &record).await;
}

async fn append_of(backend: &Arc<MemoryBackend>, workspace: &str) -> Option<WorkspaceAppend> {
    let info = lock(backend, workspace).read_workspace_lock_info().await;
    info.unwrap().unwrap().append
}

#[allow(clippy::unnecessary_wraps)]
fn open(sequence: u64) -> Option<WorkspaceAppend> {
    Some(WorkspaceAppend {
        sequence,
        published: false,
    })
}

#[allow(clippy::unnecessary_wraps)]
fn published(sequence: u64) -> Option<WorkspaceAppend> {
    Some(WorkspaceAppend {
        sequence,
        published: true,
    })
}

#[tokio::test]
async fn an_acquisition_marks_its_workspace_open_and_release_closes_it_only_when_told() {
    let backend = Arc::new(MemoryBackend::new());
    let guard = acquire(&backend, "a").await;
    assert_eq!(append_of(&backend, "a").await, open(1));
    guard.release_published().await.unwrap();
    assert_eq!(append_of(&backend, "a").await, published(1));

    let guard = acquire(&backend, "a").await;
    assert_eq!(guard.preceding_append(), published(1));
    assert_eq!(append_of(&backend, "a").await, open(2));
    guard.release_unappended().await.unwrap();
    assert_eq!(append_of(&backend, "a").await, published(1));

    acquire(&backend, "a").await.release().await.unwrap();
    assert_eq!(append_of(&backend, "a").await, open(3));
    acquire(&backend, "b")
        .await
        .release_unappended()
        .await
        .unwrap();
    assert_eq!(append_of(&backend, "b").await, None);
}

#[tokio::test]
async fn every_rewrite_keeps_the_entries_of_other_workspaces() {
    let backend = Arc::new(MemoryBackend::new());
    acquire(&backend, "done")
        .await
        .release_published()
        .await
        .unwrap();
    acquire(&backend, "lost").await.release().await.unwrap();
    let check = async |step: &str| {
        assert_eq!(append_of(&backend, "done").await, published(1), "{step}");
        assert_eq!(append_of(&backend, "lost").await, open(2), "{step}");
    };

    let mut guard = acquire(&backend, "a").await;
    check("acquire").await;
    guard.extend(TTL).await.unwrap();
    check("extend").await;
    guard.release().await.unwrap();
    check("release").await;

    std::mem::forget(acquire(&backend, "a").await);
    lock(&backend, "b").force_break().await.unwrap();
    check("force break").await;
    assert_eq!(append_of(&backend, "a").await, open(4), "the broken holder");

    std::mem::forget(acquire(&backend, "b").await);
    expire(&backend).await;
    let identified = lock(&backend, "a").with_acquisition_identity();
    let mut guard = identified.acquire(TTL, 1).await.unwrap();
    check("takeover").await;
    assert_eq!(append_of(&backend, "b").await, open(5), "the dead holder");
    guard.renew_confirmed(TTL).await.unwrap();
    assert!(guard.settle_renewals(TTL).await.unwrap().is_none());
    check("confirmed renewal").await;
    guard.release_published().await.unwrap();
    check("release after a confirmed renewal").await;
    assert_eq!(append_of(&backend, "a").await, published(6));

    drop(acquire(&backend, "a").await);
    while stored(&backend).await["operation"].is_null()
        && lock(&backend, "a").is_locked().await.unwrap()
    {
        tokio::task::yield_now().await;
    }
    check("drop").await;
    assert_eq!(append_of(&backend, "a").await, open(7));
}

#[tokio::test]
async fn an_unconfirmed_renewal_that_landed_is_adopted_with_the_map() {
    let backend = Arc::new(MemoryBackend::new());
    acquire(&backend, "b")
        .await
        .release_published()
        .await
        .unwrap();
    let identified = lock(&backend, "a").with_acquisition_identity();
    let mut guard = identified.acquire(TTL, 1).await.unwrap();
    // The reply to this renewal was lost, but the write landed.
    let mut record = stored(&backend).await;
    record["expiresAt"] = json!(crate::wall_clock() + chrono::Duration::seconds(60));
    let body = Bytes::from(serde_json::to_vec(&record).unwrap());
    backend
        .put(PATH, body.clone(), WritePrecondition::None)
        .await
        .unwrap();
    guard.confirms_renewals = true;
    guard.unconfirmed_renewals.push(UnconfirmedRenewal {
        body,
        deadline: Instant::now() + TTL,
    });
    assert!(guard.settle_renewals(TTL).await.unwrap().is_some());
    guard.release_published().await.unwrap();
    assert_eq!(append_of(&backend, "b").await, published(1));
    assert_eq!(append_of(&backend, "a").await, published(2));
}

#[tokio::test]
async fn an_append_free_holder_never_marks_its_workspace_open() {
    let backend = Arc::new(MemoryBackend::new());
    let free = async || {
        lock(&backend, "a")
            .acquire_append_free(TTL, 1)
            .await
            .unwrap()
    };
    free().await.release().await.unwrap();
    assert_eq!(append_of(&backend, "a").await, None);
    acquire(&backend, "a")
        .await
        .release_published()
        .await
        .unwrap();
    std::mem::forget(free().await);
    expire(&backend).await;
    assert_eq!(append_of(&backend, "a").await, published(2));

    // It moved the epoch from 2 to 4, but only a settled workspace moves with it.
    free().await.release_republished(1).await.unwrap();
    assert_eq!(append_of(&backend, "a").await, published(2));
    free().await.release_republished(2).await.unwrap();
    assert_eq!(append_of(&backend, "a").await, published(5));
    acquire(&backend, "a").await.release().await.unwrap();
    free().await.release_republished(6).await.unwrap();
    assert_eq!(append_of(&backend, "a").await, open(6));
}

#[tokio::test]
async fn the_map_is_bounded_and_evicts_the_oldest_acquisition() {
    let backend = Arc::new(MemoryBackend::new());
    for index in 0..=MAX_WORKSPACES {
        let guard = acquire(&backend, &format!("w{index}")).await;
        guard.release().await.unwrap();
    }
    let record = stored(&backend).await;
    assert_eq!(
        record["workspaces"].as_object().unwrap().len(),
        MAX_WORKSPACES
    );
    assert_eq!(append_of(&backend, "w0").await, None);
    assert_eq!(append_of(&backend, "w1").await, open(2));

    // The longest entries still leave half of the record limit.
    let mut full = WorkspaceAppends::default();
    for index in 0..MAX_WORKSPACES {
        full.set(&key("t", &index.to_string()), open(u64::MAX));
    }
    let size = serde_json::to_vec(&full).unwrap().len();
    assert!(size <= BOUNDED_LOCK_RECORD_BYTES / 2, "{size}");
}

#[tokio::test]
async fn unusable_maps_are_dropped_and_the_lock_still_works() {
    let hash = key("t", "a");
    for map in [
        json!(7),
        json!({ &hash: 1 }),
        json!({ &hash: { "sequence": 1 } }),
        json!({ &hash: { "sequence": 1, "published": true, "later": 1 } }),
        // Sequences that no acquisition of this record can have had.
        json!({ &hash: { "sequence": 0, "published": true } }),
        json!({ &hash: { "sequence": 1, "published": true }, key("t", "x"): { "sequence": 9, "published": true } }),
        // Keys that are not a lowercase SHA-256 in hex.
        json!({ &hash: { "sequence": 1, "published": true }, "x": { "sequence": 1, "published": true } }),
        json!({ &hash: { "sequence": 1, "published": true }, &hash[1..]: { "sequence": 1, "published": true } }),
        json!({ &hash: { "sequence": 1, "published": true }, format!("{hash}0"): { "sequence": 1, "published": true } }),
        json!({ &hash: { "sequence": 1, "published": true }, "A".repeat(64): { "sequence": 1, "published": true } }),
        json!({ &hash: { "sequence": 1, "published": true }, "g".repeat(64): { "sequence": 1, "published": true } }),
        // A usable map in a record over the byte limit.
        json!({ &hash: { "sequence": 1, "published": true } }),
    ] {
        let backend = Arc::new(MemoryBackend::new());
        acquire(&backend, "a").await.release().await.unwrap();
        let mut record = stored(&backend).await;
        if map == json!({ &hash: { "sequence": 1, "published": true } }) {
            record["operation"] = json!("x".repeat(BOUNDED_LOCK_RECORD_BYTES));
        }
        record["workspaces"] = map.clone();
        store(&backend, &record).await;
        assert_eq!(append_of(&backend, "a").await, None, "{map}");
        acquire(&backend, "b").await.release().await.unwrap();
        assert_eq!(append_of(&backend, "a").await, None, "{map}");
        assert_eq!(append_of(&backend, "b").await, open(2), "{map}");
    }
}

#[tokio::test]
async fn a_lock_without_a_workspace_stores_the_old_record_bytes() {
    let backend = Arc::new(MemoryBackend::new());
    acquire(&backend, "a").await.release().await.unwrap();
    let plain = DistributedLock::new(backend.clone(), PATH).with_acquisition_identity();
    let guard = plain.acquire(TTL, 1).await.unwrap();
    let bytes = backend.get(PATH).await.unwrap();
    let old: OldRecord = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(bytes, serde_json::to_vec(&old).unwrap());
    assert_eq!(old.acquisition_id, guard.acquisition_id());
    guard.release().await.unwrap();
    assert!(stored(&backend).await.get("workspaces").is_none());
}

/// A store whose version tokens are content hashes, so identical bytes share one token.
/// Before each request it replaces the object with the next scripted content, as
/// a deletion and a restore between two requests would.
#[derive(Debug, Default)]
struct RepeatingEtags {
    body: Mutex<Option<Bytes>>,
    script: Mutex<VecDeque<Bytes>>,
    without_bound_reads: bool,
    failing_bound_reads: AtomicBool,
}

impl RepeatingEtags {
    fn next(&self) -> Option<Bytes> {
        let mut body = self.body.lock().unwrap();
        let next = self.script.lock().unwrap().pop_front();
        if next.is_some() {
            *body = next;
        }
        body.clone()
    }

    fn meta(path: &str, body: &Bytes) -> ObjectMeta {
        ObjectMeta {
            path: path.into(),
            size: body.len() as u64,
            version: hex::encode(Sha256::digest(body)),
            last_modified: None,
            etag: None,
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for RepeatingEtags {
    async fn get_bounded_with_meta(&self, path: &str, _: usize) -> Result<(Bytes, ObjectMeta)> {
        if self.without_bound_reads {
            return Err(Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        if self.failing_bound_reads.load(Relaxed) {
            return Err(Error::storage("throttled"));
        }
        let body = self.get(path).await?;
        let meta = Self::meta(path, &body);
        Ok((body, meta))
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        self.next().ok_or_else(|| Error::NotFound(path.into()))
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        Ok(self.next().map(|body| Self::meta(path, &body)))
    }

    async fn put(&self, path: &str, data: Bytes, on: WritePrecondition) -> Result<WriteResult> {
        // A creation of an existing object is refused in every state of the script.
        let current = match &on {
            WritePrecondition::DoesNotExist => self.body.lock().unwrap().clone(),
            _ => self.next(),
        };
        let current = current.map(|body| Self::meta(path, &body).version);
        let applies = match on {
            WritePrecondition::DoesNotExist => current.is_none(),
            WritePrecondition::MatchesVersion(version) => current.as_ref() == Some(&version),
            WritePrecondition::None => true,
        };
        if !applies {
            return Ok(WriteResult::PreconditionFailed {
                current_version: current.unwrap_or_default(),
            });
        }
        let version = Self::meta(path, &data).version;
        *self.body.lock().unwrap() = Some(data);
        Ok(WriteResult::Success { version })
    }

    async fn get_range(&self, _: &str, _: std::ops::Range<u64>) -> Result<Bytes> {
        Err(Error::UnsupportedOperation {
            operation: "get_range",
        })
    }

    async fn delete(&self, _: &str) -> Result<()> {
        Err(Error::UnsupportedOperation {
            operation: "delete",
        })
    }

    async fn list(&self, _: &str) -> Result<Vec<ObjectMeta>> {
        Err(Error::UnsupportedOperation { operation: "list" })
    }

    async fn signed_url(&self, _: &str, _: Duration) -> Result<String> {
        Err(Error::UnsupportedOperation {
            operation: "signed_url",
        })
    }
}

fn record_of(sequence: u64, holder: &str, append: Option<WorkspaceAppend>) -> Bytes {
    let mut info = LockInfo::new(holder, Duration::ZERO, sequence);
    info.expires_at = DateTime::UNIX_EPOCH;
    let mut record = serde_json::to_value(&info).unwrap();
    record["workspaces"] = json!({ key("t", "a"): append });
    serde_json::to_vec(&record).unwrap().into()
}

/// The current record says that `a` lost an append at 6. An older one, restored for a
/// moment between two requests, says that everything up to 5 is published.
#[tokio::test]
async fn a_record_swapped_between_two_requests_never_revives_an_older_entry() {
    let (current, older) = (record_of(7, "x", open(6)), record_of(5, "x", published(5)));
    for operation in ["take over", "acquire after", "force break"] {
        for without_bound_reads in [false, true] {
            let backend = Arc::new(RepeatingEtags {
                body: Mutex::new(Some(current.clone())),
                script: Mutex::new([&current, &older, &current].map(Clone::clone).into()),
                without_bound_reads,
                ..RepeatingEtags::default()
            });
            let lock = DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", "b");
            match operation {
                "take over" => {
                    let guard = lock.acquire(TTL, 5).await.expect("never blocked by this");
                    assert_eq!(guard.preceding_append(), None);
                    guard.release_published().await.unwrap();
                }
                "acquire after" => {
                    while lock.try_acquire_settled(TTL, 7).await.unwrap().is_none() {}
                }
                _ => while lock.force_break().await.is_err() {},
            }
            let label = format!("{operation}, without bound reads: {without_bound_reads}");
            let body = backend.body.lock().unwrap().clone().unwrap();
            let record = LockRecord::parse(&body).unwrap();
            let kept = record.append_of(Some(&key("t", "a")));
            assert_ne!(kept, published(5), "{label}");
            if !without_bound_reads {
                assert_eq!(kept, open(6), "{label}");
                let sequence = record.info.sequence_number;
                assert_eq!(sequence, if operation == "force break" { 7 } else { 8 });
            }
        }
    }
}

#[tokio::test]
async fn a_release_never_writes_back_an_older_record_of_the_same_holder() {
    let backend = Arc::new(RepeatingEtags::default());
    let lock = DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", "a");
    let first = lock.acquire(TTL, 1).await.unwrap();
    first.release_published().await.unwrap();
    let older = backend.body.lock().unwrap().clone().unwrap();
    let guard = lock.acquire(TTL, 1).await.unwrap();
    let own = backend.body.lock().unwrap().clone().unwrap();
    *backend.script.lock().unwrap() = [older, own].into();
    guard.release().await.unwrap();
    let restored = backend.next().unwrap();
    let record = LockRecord::parse(&restored).unwrap();
    assert_eq!(record.append_of(Some(&key("t", "a"))), open(2));
}

#[tokio::test]
async fn a_store_without_body_bound_reads_keeps_the_lock_but_no_evidence() {
    let backend = Arc::new(RepeatingEtags {
        without_bound_reads: true,
        ..RepeatingEtags::default()
    });
    let lock = |workspace| {
        DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", workspace)
    };
    for sequence in 1..4 {
        let mut guard = lock("a").acquire(TTL, 1).await.unwrap();
        assert_eq!(guard.fencing_token().sequence(), sequence);
        assert_eq!(guard.preceding_append(), None);
        guard.extend(TTL).await.unwrap();
        guard.release_published().await.unwrap();
        lock("b").force_break().await.unwrap();
        let info = lock("a").read_workspace_lock_info().await.unwrap().unwrap();
        assert!(info.info.is_expired());
        assert_eq!(info.append, None);
    }
}

/// Only a declared lack of support allows separate requests. After any other error they
/// could combine two records, so the operation fails and writes nothing.
#[tokio::test]
async fn a_failed_body_bound_read_is_not_a_reason_to_split_it() {
    let backend = Arc::new(RepeatingEtags::default());
    let lock = DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", "a");
    let guard = lock.acquire(TTL, 1).await.unwrap();
    guard.release_published().await.unwrap();
    let mut guard = lock.acquire(TTL, 1).await.unwrap();
    let held = backend.body.lock().unwrap().clone();
    backend.failing_bound_reads.store(true, Relaxed);
    assert!(guard.extend(TTL).await.is_err());
    assert!(lock.force_break().await.is_err());
    // A failed release drops the guard, which starts a last attempt.
    assert!(guard.release().await.is_err());
    dropped_guards_are_done(&backend).await;
    assert!(lock.acquire(TTL, 1).await.is_err());
    assert!(lock.try_acquire_after(TTL, 2).await.is_err());
    assert!(lock.try_acquire_settled(TTL, 2).await.is_err());
    assert_eq!(*backend.body.lock().unwrap(), held);
}

/// Waits for the cleanup that dropped guards spawned. Each one holds the backend, and
/// so do the test and its lock.
async fn dropped_guards_are_done(backend: &Arc<RepeatingEtags>) {
    let done = async {
        while Arc::strong_count(backend) > 2 {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), done)
        .await
        .expect("the cleanup ends");
}

/// The cleanup of a dropped guard ends the lease, unless its read fails for a reason
/// other than a declared lack of support.
#[tokio::test]
async fn a_dropped_guard_never_splits_a_failed_body_bound_read() {
    for fails in [true, false] {
        let backend = Arc::new(RepeatingEtags::default());
        let lock = DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", "a");
        let guard = lock.acquire(TTL, 1).await.unwrap();
        let held = backend.body.lock().unwrap().clone();
        backend.failing_bound_reads.store(fails, Relaxed);
        drop(guard);
        dropped_guards_are_done(&backend).await;
        assert_eq!(*backend.body.lock().unwrap() == held, fails);
    }
}

#[tokio::test]
async fn only_a_settled_acquisition_looks_past_another_workspace() {
    let backend = Arc::new(MemoryBackend::new());
    let lock = |name| DistributedLock::new(backend.clone(), PATH).with_workspace_appends("t", name);
    let guard = lock("a").acquire(TTL, 1).await.unwrap();
    guard.release_published().await.unwrap();
    lock("b")
        .acquire(TTL, 1)
        .await
        .unwrap()
        .release()
        .await
        .unwrap();
    assert!(lock("a").try_acquire_after(TTL, 1).await.unwrap().is_none());
    let guard = lock("a").try_acquire_settled(TTL, 1).await.unwrap();
    guard.expect("settled").release().await.unwrap();
    assert!(
        lock("a")
            .try_acquire_settled(TTL, 1)
            .await
            .unwrap()
            .is_none()
    );
    assert!(lock("a").try_acquire_after(TTL, 3).await.unwrap().is_some());
}

#[test]
fn workspace_keys_are_unambiguous_and_hide_the_names() {
    assert_ne!(key("ab", "c"), key("a", "bc"));
    assert_ne!(key("a", "b"), key("b", "a"));
    assert_eq!(key("tenant", "workspace").len(), 64);
    assert!(!key("tenant", "workspace").contains("tenant"));
}

#[test]
fn only_a_publication_at_the_epoch_outlives_a_later_acquisition() {
    assert!(is_settled(published(5), 9, 5));
    assert!(!is_settled(open(5), 9, 5));
    assert!(!is_settled(None, 9, 5));
    assert!(!is_settled(published(5), 9, 6));
    // The plain sequence comparison, unless an open entry contradicts it.
    assert!(is_settled(None, 5, 5));
    assert!(is_settled(open(5), 5, 5));
    assert!(is_settled(published(4), 5, 5));
    assert!(!is_settled(open(4), 5, 5));
}

/// One step that a workspace's writer, or an operator, can take.
#[derive(Debug, Clone, Copy)]
enum Step {
    Publish,
    PublishThenDie,
    AppendThenLose,
    DieAfterAcquire,
    Nothing,
    AppendFreeDie,
    AppendFreePublish,
    OldPublish,
    OldLose,
    ForceBreakHolder,
}

const STEPS: [Step; 10] = [
    Step::Publish,
    Step::PublishThenDie,
    Step::AppendThenLose,
    Step::DieAfterAcquire,
    Step::Nothing,
    Step::AppendFreeDie,
    Step::AppendFreePublish,
    Step::OldPublish,
    Step::OldLose,
    Step::ForceBreakHolder,
];

/// The state after some steps. `lost` means that the workspace may have an append that
/// no later publish of its own followed.
#[derive(Clone, Default)]
struct Model {
    record: Option<Bytes>,
    last: u64,
    epochs: [u64; 2],
    lost: [bool; 2],
    trace: Vec<(usize, Step)>,
}

/// Takes one step with the real lock, starting from the stored record of `model`.
async fn step(mut model: Model, who: usize, step: Step) -> (Model, Arc<MemoryBackend>) {
    let backend = Arc::new(MemoryBackend::new());
    if let Some(record) = model.record.take() {
        let condition = WritePrecondition::None;
        backend.put(PATH, record, condition).await.unwrap();
    }
    let lock = lock(&backend, ["a", "b"][who]);
    model.last += 1;
    model.trace.push((who, step));
    match step {
        Step::Publish => {
            let guard = lock.acquire(TTL, 1).await.unwrap();
            guard.release_published().await.unwrap();
        }
        Step::Nothing => {
            let guard = lock.acquire(TTL, 1).await.unwrap();
            guard.release_unappended().await.unwrap();
        }
        Step::AppendFreePublish => {
            let guard = lock.acquire_append_free(TTL, 1).await.unwrap();
            guard.release_republished(model.epochs[who]).await.unwrap();
        }
        Step::AppendFreeDie => {
            std::mem::forget(lock.acquire_append_free(TTL, 1).await.unwrap());
            expire(&backend).await;
        }
        Step::OldPublish | Step::OldLose => {
            let mut info = LockInfo::new("old", Duration::ZERO, model.last);
            if model.last > 1 {
                let bytes = backend.get(PATH).await.unwrap();
                let old: OldRecord = serde_json::from_slice(&bytes).unwrap();
                info.sequence_number = old.info.sequence_number + 1;
            }
            let acquisition_id = None;
            store(
                &backend,
                &OldRecord {
                    info,
                    acquisition_id,
                },
            )
            .await;
        }
        Step::ForceBreakHolder => {
            std::mem::forget(lock.acquire(TTL, 1).await.unwrap());
            lock.force_break().await.unwrap();
        }
        Step::PublishThenDie | Step::AppendThenLose | Step::DieAfterAcquire => {
            std::mem::forget(lock.acquire(TTL, 1).await.unwrap());
            expire(&backend).await;
        }
    }
    match step {
        Step::Publish | Step::PublishThenDie | Step::OldPublish => {
            (model.epochs[who], model.lost[who]) = (model.last, false);
        }
        Step::AppendFreePublish => model.epochs[who] = model.last,
        Step::Nothing | Step::AppendFreeDie => {}
        _ => model.lost[who] = true,
    }
    let bytes = backend.get(PATH).await.unwrap();
    let info: LockInfo = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(info.sequence_number, model.last, "{:?}", model.trace);
    model.record = Some(bytes);
    (model, backend)
}

/// Walks every sequence of four steps by two workspaces. The first step is always A's,
/// because the workspaces are interchangeable.
///
/// It proves one thing: while every append happens inside its own lease and the record
/// is never lost, a workspace whose newest appending acquisition did not publish is not
/// settled. An ordinary publish clears `lost` here, although an earlier batch may still
/// be missing. Late appends, a deleted or restored record and repeated version tokens
/// are not modelled; other tests cover the last two.
#[tokio::test]
async fn an_unpublished_newest_acquisition_is_never_settled_while_leases_and_record_hold() {
    let mut outlived = 0;
    let mut pending = vec![Model::default()];
    while let Some(model) = pending.pop() {
        let workspaces = if model.last == 0 { 1 } else { 2 };
        for (who, next) in (0..workspaces).flat_map(|who| STEPS.map(|next| (who, next))) {
            let (model, backend) = step(model.clone(), who, next).await;
            for (who, name) in ["a", "b"].into_iter().enumerate() {
                let epoch = model.epochs[who];
                let append = append_of(&backend, name).await;
                if epoch == 0 || !is_settled(append, model.last, epoch) {
                    continue;
                }
                outlived += u32::from(model.last != epoch);
                // Without an entry, the old rule decides and has its old blind spot: an
                // append-free publish hides a loss that only an old binary knew about.
                let old_rule = append.is_none() && model.last == epoch;
                let trace = &model.trace;
                assert!(
                    !model.lost[who] || old_rule,
                    "{name} in {trace:?}: {append:?}"
                );
            }
            if model.last < 4 {
                pending.push(model);
            }
        }
    }
    assert!(outlived > 0, "the map never helped");
}
