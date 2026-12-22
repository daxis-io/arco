//! Lease renewal for ordinary claimed push compaction, on a virtual clock.
//!
//! Every test pins the lock's wall clock and pauses the runtime clock, then moves both
//! together. Gates stop the call at one exact storage request, so no test waits on real
//! time and every conditional write is captured as it was sent.

// `FixedInputs` pins the clock to this test's thread, so its futures are not `Send`.
#![allow(clippy::future_not_send)]

use super::*;
use arco_core::LockInfo;
use arco_core::test_inputs::FixedInputs;
use std::sync::Mutex;
use tokio::sync::Notify;

/// Just over a third of the lock TTL, so each step fires exactly one renewal.
const STEP: Duration = Duration::from_millis(10_001);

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
        drop(self.inputs.take());
        self.now += by;
        self.inputs = Some(FixedInputs::at(self.now));
        tokio::time::advance(by).await;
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
            self.pass(Step::Renewal).await;
            self.fault.lock().unwrap().take()
        } else {
            None
        };
        if fault == Some(RenewalFault::SendFails) {
            self.lock_writes.lock().unwrap().push(write);
            return Err(arco_core::Error::storage("renewal was not sent"));
        }
        let result = self.inner.put(path, data, condition).await?;
        if let WriteResult::Success { version } = &result {
            write.version = Some(version.clone());
        }
        self.lock_writes.lock().unwrap().push(write);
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
            self.pass(Step::PointerRead).await;
        }
        self.inner.get_bounded_with_meta(path, max_bytes).await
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
        (RenewalFault::ReplyAndReadbackLost, 5),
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
        f.backend.set_lock_unreadable(false);
        let selected = pointer::read(&f.storage, ReadPointer::Claim).await?;
        assert_eq!(selected.physical_version, Some(f.prior.pointer_version));
        let released = count(&f.backend.applied_lock_writes(), LockWriteKind::Release);
        // With reads still failing, the landed renewal cannot be adopted. The release
        // condition is then stale, and the lease is left to expire.
        let expected = usize::from(fault != RenewalFault::ReplyAndReadbackLost);
        assert_eq!(released, expected, "{fault:?}");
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
