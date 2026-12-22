//! Lease renewal for ordinary claimed push compaction, on a virtual clock.
//!
//! Every test pins the lock's wall clock and pauses the runtime clock. They move together
//! unless a test sets them apart. Gates stop the call at one exact storage request, so no
//! test waits on real time and every conditional write is captured as it was sent.

// `FixedInputs` pins the clock to this test's thread, so its futures are not `Send`.
#![allow(clippy::future_not_send)]

use super::*;
use crate::orchestration::compactor::pointer::claim::{
    ConfirmedPeriod, LeaseIdentity, validate_lock,
};
use arco_core::LockInfo;
use arco_core::test_inputs::FixedInputs;
use std::cell::RefCell;
use std::sync::Mutex;
use tokio::sync::Notify;

/// Just over a third of the lock TTL, so each step fires exactly one renewal.
const STEP: Duration = Duration::from_millis(10_001);

thread_local! {
    /// A wall clock jump made by the backend inside the call's own poll.
    static WALL_JUMP: RefCell<Option<FixedInputs>> = const { RefCell::new(None) };
}

struct Clock {
    now: DateTime<Utc>,
    inputs: Option<FixedInputs>,
}

impl Clock {
    fn start() -> Self {
        let now = Utc::now();
        Self {
            now,
            inputs: Some(FixedInputs::at(now)),
        }
    }

    async fn advance(&mut self, by: Duration) {
        self.advance_to(by, self.now + by).await;
    }

    /// Moves the monotonic clock forward while the wall clock jumps to `wall`.
    async fn advance_to(&mut self, monotonic: Duration, wall: DateTime<Utc>) {
        drop(self.inputs.take());
        self.now = wall;
        self.inputs = Some(FixedInputs::at(self.now));
        tokio::time::advance(monotonic).await;
        settle().await;
    }

    async fn steps(&mut self, count: usize) {
        for _ in 0..count {
            self.advance(STEP).await;
        }
    }
}

/// Lets ready work finish. The memory backend never waits, so this needs no time.
async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

/// Fails a deadlocked test at once, because an idle paused clock jumps to the timeout.
async fn bounded<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_hours(24), work)
        .await
        .expect("the call and its driver must both finish")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    PointerRead,
    Snapshot,
    Publication,
    PublicationReply,
    Renewal,
    RenewalReply,
    /// Holds the reply of a lock read that storage already served.
    LockReadReply,
}

#[derive(Debug, Default)]
struct Gate {
    arrived: Notify,
    resume: Notify,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RenewalFault {
    ReadFails,
    SendFails,
    /// The reply is lost while the PUT stays deliverable.
    Delayed,
    ReplyLost,
    ReplyAndReadbackLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockWriteKind {
    Acquire,
    Renew,
    Release,
}

/// One lock PUT as sent, and the version it produced if storage applied it.
#[derive(Debug, Clone)]
struct LockWrite {
    kind: LockWriteKind,
    sequence: u64,
    acquisition: String,
    condition: WritePrecondition,
    version: Option<String>,
}

#[derive(Debug, Default)]
struct RenewalBackend {
    inner: MemoryBackend,
    gates: Mutex<HashMap<Step, Arc<Gate>>>,
    fault: Mutex<Option<RenewalFault>>,
    /// The last renewal PUT that reached the wire, for delivery at a later moment.
    in_flight: Mutex<Option<(Bytes, WritePrecondition)>>,
    lose_publication_reply: AtomicBool,
    /// Sets the wall clock when the next pointer read arrives, until `WALL_JUMP` is taken.
    jump_at_pointer_read: Mutex<Option<DateTime<Utc>>>,
    lock_unreadable: AtomicBool,
    lock_writes: Mutex<Vec<LockWrite>>,
    publications: Mutex<Vec<(WritePrecondition, WriteResult)>>,
}

impl RenewalBackend {
    fn hold(&self, step: Step) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.gates.lock().unwrap().insert(step, Arc::clone(&gate));
        gate
    }

    async fn pass(&self, step: Step) {
        let gate = self.gates.lock().unwrap().remove(&step);
        if let Some(gate) = gate {
            gate.arrived.notify_one();
            gate.resume.notified().await;
        }
    }

    fn fail_next_renewal(&self, fault: RenewalFault) {
        *self.fault.lock().unwrap() = Some(fault);
    }

    fn set_lock_unreadable(&self, unreadable: bool) {
        self.lock_unreadable.store(unreadable, Ordering::SeqCst);
    }

    /// Lets storage process the captured renewal PUT now, exactly as it was sent.
    async fn deliver_in_flight(&self) -> WriteResult {
        let (body, condition) = self.in_flight.lock().unwrap().take().unwrap();
        self.inner
            .put(orchestration_compaction_lock_path(), body, condition)
            .await
            .unwrap()
    }

    fn lock_writes(&self) -> Vec<LockWrite> {
        self.lock_writes.lock().unwrap().clone()
    }

    fn applied_lock_writes(&self) -> Vec<LockWrite> {
        let mut writes = self.lock_writes();
        writes.retain(|write| write.version.is_some());
        writes
    }

    fn publications(&self) -> Vec<(WritePrecondition, WriteResult)> {
        self.publications.lock().unwrap().clone()
    }

    async fn put_lock(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let info: LockInfo = serde_json::from_slice(&data).unwrap();
        // A seed that only restores the fencing floor is not an acquisition.
        let Some(acquisition) = acquisition_id(&data) else {
            return self.inner.put(path, data, condition).await;
        };
        let stored = self.inner.get(path).await.ok();
        let kind = if info.is_expired() {
            LockWriteKind::Release
        } else if stored.and_then(|stored| acquisition_id(&stored)).as_ref() == Some(&acquisition) {
            LockWriteKind::Renew
        } else {
            LockWriteKind::Acquire
        };
        let mut write = LockWrite {
            kind,
            sequence: info.sequence_number,
            acquisition,
            condition: condition.clone(),
            version: None,
        };
        let fault = if kind == LockWriteKind::Renew {
            *self.in_flight.lock().unwrap() = Some((data.clone(), condition.clone()));
            self.pass(Step::Renewal).await;
            self.fault.lock().unwrap().take()
        } else {
            None
        };
        if matches!(fault, Some(RenewalFault::SendFails | RenewalFault::Delayed)) {
            self.lock_writes.lock().unwrap().push(write);
            return Err(arco_core::Error::storage("renewal timed out"));
        }
        let result = self.inner.put(path, data, condition).await?;
        if let WriteResult::Success { version } = &result {
            write.version = Some(version.clone());
        }
        self.lock_writes.lock().unwrap().push(write);
        if kind == LockWriteKind::Renew {
            self.pass(Step::RenewalReply).await;
        }
        if fault == Some(RenewalFault::ReplyAndReadbackLost) {
            self.set_lock_unreadable(true);
        }
        if fault.is_some() {
            return Err(arco_core::Error::storage("renewal reply was lost"));
        }
        Ok(result)
    }
}

fn acquisition_id(record: &[u8]) -> Option<String> {
    let record: serde_json::Value = serde_json::from_slice(record).unwrap();
    record["acquisitionId"].as_str().map(str::to_owned)
}

#[async_trait]
impl StorageBackend for RenewalBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        true
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if path == orchestration_compaction_lock_path() {
            let read_fails = self
                .fault
                .lock()
                .unwrap()
                .take_if(|fault| *fault == RenewalFault::ReadFails)
                .is_some();
            if read_fails || self.lock_unreadable.load(Ordering::SeqCst) {
                return Err(arco_core::Error::storage("lock read failed"));
            }
        } else if path.ends_with(orchestration_manifest_pointer_path()) {
            let jump = self.jump_at_pointer_read.lock().unwrap().take();
            if let Some(wall) = jump {
                WALL_JUMP.set(Some(FixedInputs::at(wall)));
            }
            self.pass(Step::PointerRead).await;
        }
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let bytes = self.inner.get(path).await?;
        if path == orchestration_compaction_lock_path() {
            self.pass(Step::LockReadReply).await;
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
        if path == orchestration_compaction_lock_path() {
            return self.put_lock(path, data, precondition).await;
        }
        if path.contains("/state/orchestration/manifests/")
            && matches!(precondition, WritePrecondition::DoesNotExist)
        {
            self.pass(Step::Snapshot).await;
        }
        if path.ends_with(orchestration_manifest_pointer_path())
            && matches!(precondition, WritePrecondition::MatchesVersion(_))
        {
            let candidate = pointer::decode(data.clone()).unwrap();
            let before = pointer::decode(self.inner.get(path).await?).unwrap();
            if candidate.claim().is_some() && candidate.logical_bytes != before.logical_bytes {
                self.pass(Step::Publication).await;
                let result = self.inner.put(path, data, precondition.clone()).await?;
                self.publications
                    .lock()
                    .unwrap()
                    .push((precondition, result.clone()));
                self.pass(Step::PublicationReply).await;
                if self.lose_publication_reply.load(Ordering::SeqCst) {
                    return Err(arco_core::Error::storage("publication reply was lost"));
                }
                return Ok(result);
            }
        }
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

/// A selected workspace with one unpublished batch and a live push lease.
struct Fixture {
    clock: Clock,
    backend: Arc<RenewalBackend>,
    compactor: MicroCompactor,
    storage: ScopedStorage,
    prior: CompactionResult,
    paths: Vec<String>,
    lease: LockGuard<dyn StorageBackend>,
}

async fn fixture() -> Result<Fixture> {
    let clock = Clock::start();
    let backend = Arc::new(RenewalBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let prior = compactor.compact_events(vec![]).await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let lease = compactor.acquire_push_compaction_lease().await?;
    Ok(Fixture {
        clock,
        backend,
        compactor,
        storage,
        prior,
        paths,
        lease,
    })
}

/// Acquires the expired lease and claims the pointer, as a competing compactor would.
async fn take_over(
    compactor: &MicroCompactor,
) -> (LockGuard<dyn StorageBackend>, CompactionResult) {
    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    let claimed = compactor
        .compact_events_claimed_requiring(vec![], &BTreeSet::new(), &lease)
        .await
        .unwrap();
    (lease, claimed)
}

async fn is_current(
    storage: &ScopedStorage,
    lease: &LockGuard<dyn StorageBackend>,
) -> Result<bool> {
    Ok(DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    )
    .is_current_acquisition(
        lease.fencing_token().sequence(),
        lease.acquisition_id().unwrap(),
    )
    .await?)
}

async fn stored_lock(storage: &ScopedStorage) -> Result<(Bytes, String)> {
    let (bytes, meta) = storage
        .backend()
        .get_bounded_with_meta(orchestration_compaction_lock_path(), 4096)
        .await?;
    Ok((bytes, meta.version))
}

fn count(writes: &[LockWrite], kind: LockWriteKind) -> usize {
    writes.iter().filter(|write| write.kind == kind).count()
}

/// Every applied lock write kept one identity and named its predecessor's version.
fn assert_single_acquisition(writes: &[LockWrite]) {
    assert_eq!(writes[0].kind, LockWriteKind::Acquire);
    assert_eq!(count(writes, LockWriteKind::Acquire), 1);
    for pair in writes.windows(2) {
        assert_eq!(pair[1].sequence, pair[0].sequence);
        assert_eq!(pair[1].acquisition, pair[0].acquisition);
        assert!(
            matches!(
                &pair[1].condition,
                WritePrecondition::MatchesVersion(version)
                    if Some(version) == pair[0].version.as_ref()
            ),
            "{pair:?}"
        );
    }
}

fn assert_lease_refusal(error: &Error) {
    assert!(
        matches!(
            error,
            Error::Core(arco_core::Error::PreconditionFailed { .. })
        ),
        "{error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn renewal_carries_one_acquisition_and_one_publish_past_the_original_ttl() -> Result<()> {
    let mut f = fixture().await?;
    let sequence = f.lease.fencing_token().sequence();
    let acquisition = f.lease.acquisition_id();
    let gates = [Step::Snapshot, Step::Publication, Step::PublicationReply]
        .map(|step| f.backend.hold(step));
    let capabilities = BTreeSet::new();

    // Each request outlives the 30 second TTL on its own.
    let (acknowledged, ()) = bounded(async {
        tokio::join!(
            f.compactor
                .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease),
            async {
                for gate in &gates {
                    gate.arrived.notified().await;
                    f.clock.steps(4).await;
                    gate.resume.notify_one();
                }
            }
        )
    })
    .await;
    let acknowledged = acknowledged?;

    assert_eq!(acknowledged.recovered_publish_epoch, None);
    assert_ne!(
        acknowledged.compaction.manifest_revision,
        f.prior.manifest_revision
    );
    let publications = f.backend.publications();
    assert_eq!(publications.len(), 1);
    assert!(matches!(
        &publications[0].1,
        WriteResult::Success { version } if *version == acknowledged.compaction.pointer_version
    ));
    let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
    assert_eq!(
        selected.physical_version.as_ref(),
        Some(&acknowledged.compaction.pointer_version)
    );
    let lease = acknowledged.lease;
    assert_eq!(lease.fencing_token().sequence(), sequence);
    assert_eq!(lease.acquisition_id(), acquisition);
    assert_eq!(lease.version(), stored_lock(&f.storage).await?.1);
    assert!(is_current(&f.storage, &lease).await?);
    lease.release().await?;

    let writes = f.backend.applied_lock_writes();
    assert_single_acquisition(&writes);
    assert_eq!(count(&writes, LockWriteKind::Renew), 1 + 3 * 4);
    assert_eq!(count(&writes, LockWriteKind::Release), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_failed_renewal_keeps_the_acquisition_through_later_renewals_and_release() -> Result<()>
{
    for (fault, applied_renewals) in [
        (RenewalFault::ReadFails, 4),
        (RenewalFault::SendFails, 4),
        (RenewalFault::ReplyLost, 5),
        // The next tick recovers the landed renewal instead of sending another.
        (RenewalFault::ReplyAndReadbackLost, 4),
    ] {
        let mut f = fixture().await?;
        let staged = f.backend.hold(Step::Snapshot);
        let capabilities = BTreeSet::new();
        let (acknowledged, ()) = bounded(async {
            tokio::join!(
                f.compactor.compact_events_claimed_renewing_requiring(
                    f.paths,
                    &capabilities,
                    f.lease
                ),
                async {
                    staged.arrived.notified().await;
                    f.backend.fail_next_renewal(fault);
                    f.clock.steps(1).await;
                    assert!(f.backend.fault.lock().unwrap().is_none(), "{fault:?}");
                    f.backend.set_lock_unreadable(false);
                    // The original period ends during these steps.
                    f.clock.steps(3).await;
                    staged.resume.notify_one();
                }
            )
        })
        .await;
        let lease = acknowledged?.lease;
        assert_eq!(f.backend.publications().len(), 1, "{fault:?}");
        assert_eq!(lease.version(), stored_lock(&f.storage).await?.1);
        lease.release().await?;

        let writes = f.backend.applied_lock_writes();
        assert_single_acquisition(&writes);
        assert_eq!(
            count(&writes, LockWriteKind::Renew),
            applied_renewals,
            "{fault:?}"
        );
        assert_eq!(writes.last().unwrap().kind, LockWriteKind::Release);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_ended_confirmed_period_starts_no_pointer_write_while_the_record_is_live() -> Result<()>
{
    // The first gate stops before the claim PUT, the second before the publication PUT.
    for step in [Step::PointerRead, Step::Snapshot] {
        let mut f = fixture().await?;
        let gate = f.backend.hold(step);
        let capabilities = BTreeSet::new();
        let (result, ()) = bounded(async {
            tokio::join!(
                f.compactor.compact_events_claimed_renewing_requiring(
                    f.paths,
                    &capabilities,
                    f.lease
                ),
                async {
                    gate.arrived.notified().await;
                    // This renewal reaches storage, but the caller never learns that.
                    f.backend
                        .fail_next_renewal(RenewalFault::ReplyAndReadbackLost);
                    f.clock.steps(3).await;
                    f.backend.set_lock_unreadable(false);
                    // Only the local period has ended. A stored-record check would pass.
                    let (record, _) = stored_lock(&f.storage).await.unwrap();
                    let record: LockInfo = serde_json::from_slice(&record).unwrap();
                    assert!(!record.is_expired());
                    gate.resume.notify_one();
                }
            )
        })
        .await;
        let error = result.err().expect("the call must refuse");
        assert_lease_refusal(&error);
        assert!(
            error.to_string().contains("no live confirmed renewal"),
            "{step:?}: {error:?}"
        );
        assert!(f.backend.publications().is_empty(), "{step:?}");
        let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
        assert_eq!(
            selected.physical_version == Some(f.prior.pointer_version),
            step == Step::PointerRead,
            "the claim PUT must follow the same check"
        );
        assert_eq!(
            f.compactor
                .load_current_manifest_only()
                .await?
                .revision_ulid,
            f.prior.manifest_revision
        );

        // The failed call still found and released the renewal that landed.
        let writes = f.backend.applied_lock_writes();
        assert_single_acquisition(&writes);
        assert_eq!(count(&writes, LockWriteKind::Renew), 2);
        assert_eq!(writes.last().unwrap().kind, LockWriteKind::Release);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failed_first_renewal_starts_no_work_and_releases_the_lease() -> Result<()> {
    for fault in [
        RenewalFault::ReadFails,
        RenewalFault::SendFails,
        RenewalFault::ReplyAndReadbackLost,
    ] {
        let f = fixture().await?;
        f.backend.fail_next_renewal(fault);
        let result = bounded(f.compactor.compact_events_claimed_renewing_requiring(
            f.paths,
            &BTreeSet::new(),
            f.lease,
        ))
        .await;
        assert!(
            matches!(
                result.err(),
                Some(Error::Core(arco_core::Error::Storage { .. }))
            ),
            "{fault:?}"
        );
        // While reads fail the call cannot prove a release. Dropping the lease then
        // leaves one background cleanup, which runs once reads recover.
        let released = count(&f.backend.applied_lock_writes(), LockWriteKind::Release);
        let expected = usize::from(fault != RenewalFault::ReplyAndReadbackLost);
        assert_eq!(released, expected, "{fault:?}");
        f.backend.set_lock_unreadable(false);
        settle().await;
        let writes = f.backend.applied_lock_writes();
        assert_single_acquisition(&writes);
        assert_eq!(count(&writes, LockWriteKind::Release), 1, "{fault:?}");
        let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
        assert_eq!(selected.physical_version, Some(f.prior.pointer_version));
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_delayed_renewal_and_release_preserve_the_successor_lease() -> Result<()> {
    let mut f = fixture().await?;
    let staged = f.backend.hold(Step::Snapshot);
    let capabilities = BTreeSet::new();
    let (result, (successor, claimed, record)) = bounded(async {
        tokio::join!(
            f.compactor
                .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease),
            async {
                staged.arrived.notified().await;
                let renewal = f.backend.hold(Step::Renewal);
                f.clock.steps(1).await;
                renewal.arrived.notified().await;
                f.clock.advance(DEFAULT_LOCK_TTL).await;
                let (successor, claimed) = take_over(&f.compactor).await;
                let record = stored_lock(&f.storage).await.unwrap();

                renewal.resume.notify_one();
                settle().await;
                let writes = f.backend.lock_writes();
                let late = writes.last().unwrap();
                assert_eq!(late.kind, LockWriteKind::Renew);
                assert!(late.sequence < successor.fencing_token().sequence());
                assert_eq!(late.version, None, "storage must reject the actual PUT");
                staged.resume.notify_one();
                (successor, claimed, record)
            }
        )
    })
    .await;
    assert_lease_refusal(&result.err().expect("the superseded call must refuse"));
    assert!(f.backend.publications().is_empty());
    assert_eq!(claimed.manifest_revision, f.prior.manifest_revision);
    assert_eq!(
        stored_lock(&f.storage).await?,
        record,
        "the late renewal and release must not touch the successor"
    );
    assert!(is_current(&f.storage, &successor).await?);
    successor.release().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn takeover_rejects_a_delayed_publication_or_keeps_one_that_already_won() -> Result<()> {
    for step in [Step::Publication, Step::PublicationReply] {
        let mut f = fixture().await?;
        let gate = f.backend.hold(step);
        let capabilities = BTreeSet::new();
        let (result, (successor, claimed)) = bounded(async {
            tokio::join!(
                f.compactor.compact_events_claimed_renewing_requiring(
                    f.paths,
                    &capabilities,
                    f.lease
                ),
                async {
                    gate.arrived.notified().await;
                    f.backend.set_lock_unreadable(true);
                    f.clock.steps(4).await;
                    f.backend.set_lock_unreadable(false);
                    let taken = take_over(&f.compactor).await;
                    gate.resume.notify_one();
                    taken
                }
            )
        })
        .await;
        let Some(Error::ClaimedPushPublish {
            manifest_revision,
            status,
            ..
        }) = result.err()
        else {
            panic!("{step:?} must report its publication outcome");
        };
        let publications = f.backend.publications();
        assert_eq!(publications.len(), 1, "{step:?}");
        match (step, &publications[0].1) {
            (Step::Publication, WriteResult::PreconditionFailed { current_version }) => {
                assert_eq!(status, ClaimedPushPublishStatus::Rejected);
                assert_eq!(*current_version, claimed.pointer_version);
                assert_eq!(claimed.manifest_revision, f.prior.manifest_revision);
            }
            (Step::PublicationReply, WriteResult::Success { version }) => {
                assert_eq!(
                    status,
                    ClaimedPushPublishStatus::CommittedUnverified {
                        pointer_version: version.clone()
                    }
                );
                assert_eq!(claimed.manifest_revision, manifest_revision);
                assert_ne!(claimed.pointer_version, *version);
            }
            outcome => panic!("unexpected publication outcome: {outcome:?}"),
        }
        let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
        assert_eq!(selected.physical_version, Some(claimed.pointer_version));
        assert!(is_current(&f.storage, &successor).await?);
        assert_no_renewal_after_takeover(&f.backend.lock_writes());
        successor.release().await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_in_flight_renewal_settles_before_acknowledgment_or_release() -> Result<()> {
    for superseded in [false, true] {
        let mut f = fixture().await?;
        let staged = f.backend.hold(Step::Snapshot);
        let capabilities = BTreeSet::new();
        let returned = AtomicBool::new(false);
        let (result, successor) = bounded(async {
            tokio::join!(
                async {
                    let result = f
                        .compactor
                        .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease)
                        .await;
                    returned.store(true, Ordering::SeqCst);
                    result
                },
                async {
                    staged.arrived.notified().await;
                    let renewal = f.backend.hold(Step::Renewal);
                    f.clock.steps(1).await;
                    renewal.arrived.notified().await;
                    staged.resume.notify_one();
                    settle().await;
                    assert_eq!(f.backend.publications().len(), 1);
                    assert!(
                        !returned.load(Ordering::SeqCst),
                        "the renewal PUT is pending"
                    );
                    assert_eq!(
                        count(&f.backend.lock_writes(), LockWriteKind::Release),
                        0,
                        "release must wait for the renewal"
                    );
                    let successor = if superseded {
                        f.clock.advance(DEFAULT_LOCK_TTL).await;
                        Some(take_over(&f.compactor).await.0)
                    } else {
                        None
                    };
                    renewal.resume.notify_one();
                    successor
                }
            )
        })
        .await;
        let publications = f.backend.publications();
        assert_eq!(publications.len(), 1);
        let WriteResult::Success { version } = &publications[0].1 else {
            panic!("the publication must have been applied");
        };
        if let Some(successor) = successor {
            // The publication was verified under the old lease, which was then lost.
            assert!(matches!(
                result.err(),
                Some(Error::ClaimedPushPublish {
                    status: ClaimedPushPublishStatus::CommittedUnverified { pointer_version },
                    ..
                }) if pointer_version == *version
            ));
            assert!(is_current(&f.storage, &successor).await?);
            successor.release().await?;
        } else {
            let acknowledged = result?;
            assert_eq!(acknowledged.compaction.pointer_version, *version);
            assert_eq!(
                acknowledged.lease.version(),
                stored_lock(&f.storage).await?.1
            );
            acknowledged.lease.release().await?;
            assert_single_acquisition(&f.backend.applied_lock_writes());
        }
    }
    Ok(())
}

async fn stored_lease_is_live(storage: &ScopedStorage) -> Result<bool> {
    let record: LockInfo = serde_json::from_slice(&stored_lock(storage).await?.0).unwrap();
    Ok(!record.is_expired())
}

#[tokio::test(start_paused = true)]
async fn a_wall_clock_step_back_does_not_lengthen_a_renewed_period() -> Result<()> {
    let mut f = fixture().await?;
    let staged = f.backend.hold(Step::Snapshot);
    let capabilities = BTreeSet::new();
    let (result, ()) = bounded(async {
        tokio::join!(
            f.compactor
                .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease),
            async {
                staged.arrived.notified().await;
                let start = f.clock.now;
                let renewal = f.backend.hold(Step::Renewal);
                // Sent at 10 s on both clocks. The reply comes at 20 s, wall clock reset.
                f.clock.steps(1).await;
                renewal.arrived.notified().await;
                f.clock.advance_to(Duration::from_secs(10), start).await;
                renewal.resume.notify_one();
                settle().await;

                // At 41 s the renewal's own period is over, though the wall clock, and so
                // the stored record, says that 19 s remain.
                f.backend.set_lock_unreadable(true);
                let wall = start + Duration::from_secs(21);
                f.clock.advance_to(Duration::from_secs(21), wall).await;
                f.backend.set_lock_unreadable(false);
                assert!(stored_lease_is_live(&f.storage).await.unwrap());
                staged.resume.notify_one();
            }
        )
    })
    .await;
    assert_lease_refusal(&result.err().expect("the period is over"));
    assert!(f.backend.publications().is_empty());
    assert_single_acquisition(&f.backend.applied_lock_writes());
    assert!(!stored_lease_is_live(&f.storage).await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_first_renewal_confirmed_after_its_period_starts_no_work() -> Result<()> {
    let mut f = fixture().await?;
    let renewal = f.backend.hold(Step::Renewal);
    let capabilities = BTreeSet::new();
    let (result, ()) = bounded(async {
        tokio::join!(
            f.compactor
                .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease),
            async {
                renewal.arrived.notified().await;
                let start = f.clock.now;
                f.clock.advance_to(Duration::from_secs(31), start).await;
                renewal.resume.notify_one();
            }
        )
    })
    .await;
    assert_lease_refusal(&result.err().expect("the period is over"));
    assert!(f.backend.publications().is_empty());
    let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
    assert_eq!(selected.physical_version, Some(f.prior.pointer_version));
    assert!(!stored_lease_is_live(&f.storage).await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn acknowledgment_leaves_no_renewal_that_can_land_later() -> Result<()> {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Delivery {
        /// Between the last confirmation of the old record and the settling CAS.
        BeforeSettlingCas,
        AfterAcknowledgment,
        /// Settlement cannot reach a conclusion, so there is no acknowledgment.
        AfterIndeterminate,
    }
    for delivery in [
        Delivery::BeforeSettlingCas,
        Delivery::AfterAcknowledgment,
        Delivery::AfterIndeterminate,
    ] {
        let mut f = fixture().await?;
        let staged = f.backend.hold(Step::Snapshot);
        let capabilities = BTreeSet::new();
        let (result, delayed) = bounded(async {
            tokio::join!(
                f.compactor.compact_events_claimed_renewing_requiring(
                    f.paths,
                    &capabilities,
                    f.lease
                ),
                async {
                    staged.arrived.notified().await;
                    f.backend.fail_next_renewal(RenewalFault::Delayed);
                    f.clock.steps(1).await;
                    let delayed = f.backend.in_flight.lock().unwrap().clone();
                    let settling = f.backend.hold(Step::Renewal);
                    f.backend
                        .set_lock_unreadable(delivery == Delivery::AfterIndeterminate);
                    staged.resume.notify_one();
                    if delivery == Delivery::AfterIndeterminate {
                        return delayed;
                    }
                    settling.arrived.notified().await;
                    assert_eq!(f.backend.publications().len(), 1);
                    if delivery == Delivery::BeforeSettlingCas {
                        *f.backend.in_flight.lock().unwrap() = delayed.clone();
                        assert!(matches!(
                            f.backend.deliver_in_flight().await,
                            WriteResult::Success { .. }
                        ));
                    }
                    settling.resume.notify_one();
                    delayed
                }
            )
        })
        .await;
        assert_eq!(f.backend.publications().len(), 1, "{delivery:?}");
        if delivery == Delivery::AfterIndeterminate {
            assert!(matches!(
                result.err(),
                Some(Error::ClaimedPushPublish {
                    status: ClaimedPushPublishStatus::CommittedUnverified { .. },
                    ..
                })
            ));
            f.backend.set_lock_unreadable(false);
            settle().await;
        } else {
            let lease = result?.lease;
            assert_eq!(lease.version(), stored_lock(&f.storage).await?.1);
            if delivery == Delivery::AfterAcknowledgment {
                *f.backend.in_flight.lock().unwrap() = delayed.clone();
                assert!(matches!(
                    f.backend.deliver_in_flight().await,
                    WriteResult::PreconditionFailed { .. }
                ));
                assert_eq!(lease.version(), stored_lock(&f.storage).await?.1);
            }
            lease.release().await?;
        }
        assert!(!stored_lease_is_live(&f.storage).await?, "{delivery:?}");
        *f.backend.in_flight.lock().unwrap() = delayed;
        assert!(matches!(
            f.backend.deliver_in_flight().await,
            WriteResult::PreconditionFailed { .. }
        ));
        assert!(!stored_lease_is_live(&f.storage).await?, "{delivery:?}");
        assert_eq!(
            count(&f.backend.applied_lock_writes(), LockWriteKind::Acquire),
            1
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn failed_or_cancelled_calls_release_past_a_pending_renewal() -> Result<()> {
    for cancelled in [false, true] {
        for lands_first in [false, true] {
            let mut f = fixture().await?;
            f.backend
                .lose_publication_reply
                .store(true, Ordering::SeqCst);
            let reply = f.backend.hold(Step::PublicationReply);
            let capabilities = BTreeSet::new();
            let call = f.compactor.compact_events_claimed_renewing_requiring(
                f.paths,
                &capabilities,
                f.lease,
            );
            let driver = async {
                reply.arrived.notified().await;
                if cancelled {
                    // Stop inside the renewal request, after it was sent.
                    let renewal = f.backend.hold(Step::Renewal);
                    f.clock.steps(1).await;
                    renewal.arrived.notified().await;
                    return;
                }
                f.backend.fail_next_renewal(RenewalFault::Delayed);
                f.clock.steps(1).await;
                if lands_first {
                    assert!(matches!(
                        f.backend.deliver_in_flight().await,
                        WriteResult::Success { .. }
                    ));
                }
                reply.resume.notify_one();
            };
            if cancelled {
                bounded(async {
                    tokio::select! {
                        biased;
                        _ = call => panic!("the call must still be waiting"),
                        () = driver => {}
                    }
                })
                .await;
                // Cancelling did not retract the request. Storage may still apply it.
                if lands_first {
                    assert!(matches!(
                        f.backend.deliver_in_flight().await,
                        WriteResult::Success { .. }
                    ));
                }
                settle().await;
            } else {
                let (result, ()) = bounded(async { tokio::join!(call, driver) }).await;
                assert!(
                    matches!(
                        result.err(),
                        Some(Error::ClaimedPushPublish {
                            status: ClaimedPushPublishStatus::Unknown,
                            ..
                        })
                    ),
                    "cleanup must keep the publication outcome"
                );
            }
            assert!(!stored_lease_is_live(&f.storage).await?);
            let (successor, _) = take_over(&f.compactor).await;
            if !lands_first {
                assert!(matches!(
                    f.backend.deliver_in_flight().await,
                    WriteResult::PreconditionFailed { .. }
                ));
            }
            assert!(is_current(&f.storage, &successor).await?);
            assert_eq!(f.backend.publications().len(), 1);
            successor.release().await?;
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lock_read_overtaken_by_renewal_is_repeated_but_never_hides_a_takeover() -> Result<()> {
    // The read is the last check before the pointer PUT, or the first one after it.
    for step in [Step::Snapshot, Step::PublicationReply] {
        for superseded in [false, true] {
            let mut f = fixture().await?;
            let before_read = f.backend.hold(step);
            let published = usize::from(step == Step::PublicationReply);
            let capabilities = BTreeSet::new();
            let (result, successor) = bounded(async {
                tokio::join!(
                    f.compactor.compact_events_claimed_renewing_requiring(
                        f.paths,
                        &capabilities,
                        f.lease
                    ),
                    async {
                        before_read.arrived.notified().await;
                        let read = f.backend.hold(Step::LockReadReply);
                        before_read.resume.notify_one();
                        read.arrived.notified().await;
                        // The held reply carries the first record, which expires meanwhile.
                        // At least one renewal is confirmed during the read in both cases.
                        let successor = if superseded {
                            f.clock.steps(1).await;
                            f.backend.set_lock_unreadable(true);
                            f.clock.steps(4).await;
                            f.backend.set_lock_unreadable(false);
                            Some(take_over(&f.compactor).await.0)
                        } else {
                            f.clock.steps(4).await;
                            None
                        };
                        assert_eq!(f.backend.publications().len(), published);
                        read.resume.notify_one();
                        successor
                    }
                )
            })
            .await;
            if let Some(successor) = successor {
                let error = result.err().expect("the lease was lost");
                if step == Step::Snapshot {
                    assert_lease_refusal(&error);
                } else {
                    assert_committed_unverified(&error);
                }
                assert_eq!(f.backend.publications().len(), published);
                assert!(is_current(&f.storage, &successor).await?);
                assert_no_renewal_after_takeover(&f.backend.lock_writes());
                successor.release().await?;
            } else {
                result?.lease.release().await?;
                assert_eq!(f.backend.publications().len(), 1);
                assert_single_acquisition(&f.backend.applied_lock_writes());
            }
        }
    }
    Ok(())
}

fn assert_committed_unverified(error: &Error) {
    assert!(
        matches!(
            error,
            Error::ClaimedPushPublish {
                status: ClaimedPushPublishStatus::CommittedUnverified { .. },
                ..
            }
        ),
        "{error:?}"
    );
}

/// The successor in these tests never renews, so any later renewal is the old holder's.
fn assert_no_renewal_after_takeover(writes: &[LockWrite]) {
    let takeover = writes
        .iter()
        .rposition(|write| write.kind == LockWriteKind::Acquire && write.version.is_some())
        .unwrap();
    assert_eq!(count(&writes[takeover..], LockWriteKind::Renew), 0);
}

async fn object_paths(storage: &ScopedStorage) -> Result<BTreeSet<String>> {
    Ok(storage
        .backend()
        .list("")
        .await?
        .into_iter()
        .map(|meta| meta.path)
        .collect())
}

#[tokio::test(start_paused = true)]
async fn a_first_renewal_confirmed_past_its_wall_expiry_starts_no_work() -> Result<()> {
    for reply_lost in [false, true] {
        let mut f = fixture().await?;
        let start = f.clock.now;
        if reply_lost {
            f.backend.fail_next_renewal(RenewalFault::ReplyLost);
        }
        let reply = f.backend.hold(Step::RenewalReply);
        let _preflight = f.backend.hold(Step::PointerRead);
        let objects = object_paths(&f.storage).await?;
        let capabilities = BTreeSet::new();
        let (result, ()) = bounded(async {
            tokio::join!(
                f.compactor.compact_events_claimed_renewing_requiring(
                    f.paths,
                    &capabilities,
                    f.lease
                ),
                async {
                    reply.arrived.notified().await;
                    let late = start + Duration::from_secs(31);
                    f.clock.advance_to(Duration::from_secs(1), late).await;
                    reply.resume.notify_one();
                    settle().await;
                    f.clock.advance_to(Duration::from_secs(1), start).await;
                }
            )
        })
        .await;
        assert_lease_refusal(&result.err().expect("the confirmation was late"));
        assert!(
            f.backend
                .gates
                .lock()
                .unwrap()
                .contains_key(&Step::PointerRead),
            "preflight must not read the pointer"
        );
        f.backend.gates.lock().unwrap().clear();
        assert_eq!(object_paths(&f.storage).await?, objects);
        let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
        assert_eq!(selected.physical_version, Some(f.prior.pointer_version));

        // The release holds although the wall clock is back inside the renewed period.
        let writes = f.backend.applied_lock_writes();
        assert_single_acquisition(&writes);
        assert_eq!(count(&writes, LockWriteKind::Renew), 1);
        assert_eq!(count(&writes, LockWriteKind::Release), 1);
        assert!(!stored_lease_is_live(&f.storage).await?);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_recovered_renewal_authorizes_work_that_a_later_failure_cannot_revoke() -> Result<()> {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Finish {
        Acknowledged,
        Unsettled,
        PublicationUnknown,
    }
    for finish in [
        Finish::Acknowledged,
        Finish::Unsettled,
        Finish::PublicationUnknown,
    ] {
        let mut f = fixture().await?;
        let staged = f.backend.hold(Step::Snapshot);
        let capabilities = BTreeSet::new();
        let (result, second) = bounded(async {
            tokio::join!(
                f.compactor.compact_events_claimed_renewing_requiring(
                    f.paths,
                    &capabilities,
                    f.lease
                ),
                async {
                    staged.arrived.notified().await;
                    // R1 lands at 10 s, but its reply and its readback are lost.
                    f.backend
                        .fail_next_renewal(RenewalFault::ReplyAndReadbackLost);
                    f.clock.steps(1).await;
                    f.backend.set_lock_unreadable(false);
                    // At 20 s R1 is read back. A renewal sent now would fail.
                    f.backend.fail_next_renewal(RenewalFault::Delayed);
                    f.clock.steps(1).await;
                    assert_eq!(
                        *f.backend.fault.lock().unwrap(),
                        Some(RenewalFault::Delayed),
                        "recovering R1 must not depend on R2"
                    );
                    // At 30 s the first period is over, R2 is unresolved, and R1 holds to 40 s.
                    f.clock.steps(1).await;
                    assert!(f.backend.fault.lock().unwrap().is_none());
                    let second = f.backend.in_flight.lock().unwrap().clone();
                    f.backend.set_lock_unreadable(finish == Finish::Unsettled);
                    f.backend
                        .lose_publication_reply
                        .store(finish == Finish::PublicationUnknown, Ordering::SeqCst);
                    staged.resume.notify_one();
                    second
                }
            )
        })
        .await;
        assert_eq!(f.backend.publications().len(), 1, "{finish:?}");
        assert!(matches!(
            f.backend.publications()[0].1,
            WriteResult::Success { .. }
        ));
        match finish {
            Finish::Acknowledged => {
                let lease = result?.lease;
                assert_eq!(lease.version(), stored_lock(&f.storage).await?.1);
                lease.release().await?;
            }
            Finish::Unsettled => {
                assert_committed_unverified(&result.err().expect("R2 can still land"));
                f.backend.set_lock_unreadable(false);
                settle().await;
            }
            Finish::PublicationUnknown => assert!(matches!(
                result.err(),
                Some(Error::ClaimedPushPublish {
                    status: ClaimedPushPublishStatus::Unknown,
                    ..
                })
            )),
        }
        assert_single_acquisition(&f.backend.applied_lock_writes());
        *f.backend.in_flight.lock().unwrap() = second;
        assert!(matches!(
            f.backend.deliver_in_flight().await,
            WriteResult::PreconditionFailed { .. }
        ));
        assert!(!stored_lease_is_live(&f.storage).await?, "{finish:?}");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn settlement_sends_no_renewal_after_the_period_ends() -> Result<()> {
    let mut f = fixture().await?;
    let staged = f.backend.hold(Step::Snapshot);
    let capabilities = BTreeSet::new();
    let (result, ()) = bounded(async {
        tokio::join!(
            f.compactor
                .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease),
            async {
                staged.arrived.notified().await;
                f.backend.fail_next_renewal(RenewalFault::Delayed);
                let renewal = f.backend.hold(Step::Renewal);
                f.clock.steps(1).await;
                renewal.arrived.notified().await;
                staged.resume.notify_one();
                settle().await;
                assert_eq!(f.backend.publications().len(), 1);
                // Only the monotonic clock passes the deadline, so the record looks live.
                let wall = f.clock.now;
                f.clock.advance_to(Duration::from_secs(31), wall).await;
                renewal.resume.notify_one();
            }
        )
    })
    .await;
    assert_committed_unverified(&result.err().expect("the lease was lost"));
    let writes = f.backend.lock_writes();
    assert_eq!(
        count(&writes, LockWriteKind::Renew),
        2,
        "the first renewal and the one already in flight"
    );
    assert_eq!(writes.last().unwrap().kind, LockWriteKind::Release);
    assert!(matches!(
        f.backend.deliver_in_flight().await,
        WriteResult::PreconditionFailed { .. }
    ));
    assert!(!stored_lease_is_live(&f.storage).await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_period_the_scheduler_saw_end_starts_no_work_after_a_clock_rollback() -> Result<()> {
    let mut f = fixture().await?;
    // The first poll of the work moves the wall clock past the confirmed expiry. The
    // scheduler runs next in that same poll, before anything can restore the clock.
    let late = f.clock.now + Duration::from_secs(31);
    *f.backend.jump_at_pointer_read.lock().unwrap() = Some(late);
    let preflight = f.backend.hold(Step::PointerRead);
    let capabilities = BTreeSet::new();
    let (result, ()) = bounded(async {
        tokio::join!(
            f.compactor
                .compact_events_claimed_renewing_requiring(f.paths, &capabilities, f.lease),
            async {
                preflight.arrived.notified().await;
                drop(WALL_JUMP.take().expect("the wall clock jumped"));
                // Both clocks are inside the period again when the scheduler wakes.
                f.clock.advance(Duration::from_secs(2)).await;
                assert!(stored_lease_is_live(&f.storage).await.unwrap());
                preflight.resume.notify_one();
            }
        )
    })
    .await;
    assert_lease_refusal(&result.err().expect("the scheduler saw the period end"));
    assert!(f.backend.publications().is_empty());
    let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
    assert_eq!(selected.physical_version, Some(f.prior.pointer_version));

    // No renewal follows the one that started the call, and the lease is released.
    let writes = f.backend.lock_writes();
    assert_single_acquisition(&writes);
    assert_eq!(count(&writes, LockWriteKind::Renew), 1);
    assert_eq!(count(&writes, LockWriteKind::Release), 1);
    assert!(!stored_lease_is_live(&f.storage).await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_period_seen_to_end_authorizes_no_publication_or_acknowledgment() -> Result<()> {
    for step in [Step::Snapshot, Step::PublicationReply] {
        let mut f = fixture().await?;
        let period = ConfirmedPeriod::new(f.lease.renew_confirmed(DEFAULT_LOCK_TTL).await?);
        let identity = LeaseIdentity::renewing(&f.lease, &period);
        let gate = f.backend.hold(step);
        let capabilities = BTreeSet::new();
        let (result, ()) = bounded(async {
            tokio::join!(
                f.compactor
                    .compact_claimed(f.paths, &capabilities, identity, None),
                async {
                    gate.arrived.notified().await;
                    let start = f.clock.now;
                    let late = start + Duration::from_secs(31);
                    f.clock.advance_to(Duration::from_secs(1), late).await;
                    assert_eq!(period.remaining(), Duration::ZERO);
                    let back = start + Duration::from_secs(2);
                    f.clock.advance_to(Duration::from_secs(1), back).await;
                    gate.resume.notify_one();
                }
            )
        })
        .await;
        let error = result.err().expect("the period was seen to end");
        if step == Step::Snapshot {
            assert_lease_refusal(&error);
            assert!(f.backend.publications().is_empty());
        } else {
            assert_committed_unverified(&error);
            assert_eq!(f.backend.publications().len(), 1);
        }
        // Only the local period refused. The stored record alone still looks live.
        assert!(is_current(&f.storage, &f.lease).await?);
        f.lease.release().await?;
        assert!(!stored_lease_is_live(&f.storage).await?);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn observing_a_period_ends_only_the_period_that_is_over() -> Result<()> {
    let mut f = fixture().await?;
    let start = f.clock.now;
    let period = ConfirmedPeriod::new(f.lease.renew_confirmed(DEFAULT_LOCK_TTL).await?);
    f.clock.advance(Duration::from_secs(10)).await;
    let newer = f.lease.renew_confirmed(DEFAULT_LOCK_TTL).await?;
    period.renew(newer.clone())?;

    // The first period is over at 31 s. Observing that leaves the newer one intact.
    f.clock.advance(Duration::from_secs(21)).await;
    assert_eq!(period.remaining(), Duration::from_secs(9));
    period.check()?;

    // At 41 s on the wall clock the newer one is over too, for every later reader.
    let late = start + Duration::from_secs(41);
    f.clock.advance_to(Duration::from_secs(1), late).await;
    assert_eq!(period.remaining(), Duration::ZERO);
    let back = start + Duration::from_secs(32);
    f.clock.advance_to(Duration::from_secs(1), back).await;
    assert!(!newer.info.is_expired());
    assert_eq!(period.remaining(), Duration::ZERO);
    assert_lease_refusal(&period.check().expect_err("retired"));
    assert_lease_refusal(&period.renew(newer).expect_err("retired"));
    let identity = LeaseIdentity::renewing(&f.lease, &period);
    let refused = validate_lock(&f.storage, identity).await;
    assert_lease_refusal(&refused.expect_err("retired"));
    f.lease.release().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_expired_lock_read_ends_a_period_that_is_also_over() -> Result<()> {
    let mut f = fixture().await?;
    let start = f.clock.now;
    let period = ConfirmedPeriod::new(f.lease.renew_confirmed(DEFAULT_LOCK_TTL).await?);
    let identity = LeaseIdentity::renewing(&f.lease, &period);
    let read = f.backend.hold(Step::LockReadReply);
    let (result, ()) = bounded(async {
        tokio::join!(validate_lock(&f.storage, identity), async {
            read.arrived.notified().await;
            // A renewal overtakes the read, so its expired reply would allow another read.
            f.clock.advance(Duration::from_secs(10)).await;
            let newer = f.lease.renew_confirmed(DEFAULT_LOCK_TTL).await.unwrap();
            period.renew(newer).unwrap();
            let late = start + Duration::from_secs(41);
            f.clock.advance_to(Duration::from_secs(1), late).await;
            let reread = f.backend.hold(Step::LockReadReply);
            read.resume.notify_one();
            settle().await;
            let back = start + Duration::from_secs(12);
            f.clock.advance_to(Duration::from_secs(1), back).await;
            reread.resume.notify_one();
        })
    })
    .await;
    assert_lease_refusal(&result.expect_err("the read saw both periods end"));
    f.backend.gates.lock().unwrap().clear();
    assert!(is_current(&f.storage, &f.lease).await?);
    f.lease.release().await?;
    Ok(())
}
