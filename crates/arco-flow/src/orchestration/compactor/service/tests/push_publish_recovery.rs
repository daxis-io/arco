use super::super::durable_push::JOURNAL_PATH;
use super::super::push_recovery::{ClaimedPushAttempt, ClaimedPushCompaction};
use super::*;
use std::sync::Mutex;

#[derive(Debug, Clone)]
struct PointerPut {
    path: String,
    bytes: Bytes,
    condition: WritePrecondition,
}

impl PointerPut {
    async fn deliver(&self, storage: &impl StorageBackend) -> arco_core::Result<WriteResult> {
        storage
            .put(&self.path, self.bytes.clone(), self.condition.clone())
            .await
    }
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    LosePublication {
        apply: bool,
    },
    LoseThen(AfterLoss),
    ConfirmAfterExpiry,
    RejectPublication,
    LoseClaim,
    ExpireAfterClaim,
    ExpireReadingCandidate,
    UnusableClaimToken,
    DeliverBeforeClaim,
    DeliverAfterClaim,
    DelaySeal,
    DeliverDelayedSeal,
    #[cfg(feature = "test-utils")]
    ExitAfterPublication,
}

#[derive(Debug, Clone, Copy)]
enum AfterLoss {
    DeliverAfterClaim,
    LoseClaim,
    LoseReplacement,
}

#[derive(Debug, Clone, Copy)]
enum LockFault {
    RefuseAcquire,
    PauseRelease(u64),
}

#[derive(Debug)]
struct RecoveryBackend<B = MemoryBackend> {
    inner: B,
    fault: Mutex<Option<Fault>>,
    original: Mutex<Option<PointerPut>>,
    late_result: Mutex<Option<WriteResult>>,
    delayed_seal: Mutex<Option<PointerPut>>,
    publications: AtomicUsize,
    claims: AtomicUsize,
    unsupported: AtomicBool,
    lock_fault: Mutex<Option<LockFault>>,
    releasing: tokio::sync::Notify,
    resume_release: tokio::sync::Notify,
    journal_fault: Mutex<Option<JournalFault>>,
    delayed_journal: Mutex<Option<PointerPut>>,
    deliver_admission_before_abandon: AtomicBool,
    journal_unreadable: AtomicBool,
    last_publication: Mutex<Option<PointerPut>>,
    fail_snapshot_reply: AtomicBool,
}

#[derive(Debug)]
struct JournalFault {
    field: &'static str,
    apply: bool,
}

impl Default for RecoveryBackend {
    fn default() -> Self {
        Self::with_inner(MemoryBackend::default())
    }
}

impl<B: StorageBackend> RecoveryBackend<B> {
    fn with_inner(inner: B) -> Self {
        Self {
            inner,
            fault: Mutex::default(),
            original: Mutex::default(),
            late_result: Mutex::default(),
            delayed_seal: Mutex::default(),
            publications: AtomicUsize::default(),
            claims: AtomicUsize::default(),
            unsupported: AtomicBool::default(),
            lock_fault: Mutex::default(),
            releasing: tokio::sync::Notify::new(),
            resume_release: tokio::sync::Notify::new(),
            journal_fault: Mutex::default(),
            delayed_journal: Mutex::default(),
            deliver_admission_before_abandon: AtomicBool::default(),
            journal_unreadable: AtomicBool::default(),
            last_publication: Mutex::default(),
            fail_snapshot_reply: AtomicBool::default(),
        }
    }

    fn arm(&self, fault: Fault) {
        assert!(self.fault.lock().unwrap().replace(fault).is_none());
    }

    fn original(&self) -> PointerPut {
        self.original
            .lock()
            .unwrap()
            .clone()
            .expect("actual original pointer PUT")
    }

    async fn expire(&self) -> arco_core::Result<()> {
        let path = orchestration_compaction_lock_path();
        let (bytes, meta) = self.inner.get_bounded_with_meta(path, 4096).await?;
        let mut lease: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        lease["expiresAt"] = serde_json::json!(DateTime::<Utc>::UNIX_EPOCH);
        assert!(matches!(
            self.inner
                .put(
                    path,
                    serde_json::to_vec(&lease).unwrap().into(),
                    WritePrecondition::MatchesVersion(meta.version)
                )
                .await?,
            WriteResult::Success { .. }
        ));
        Ok(())
    }

    async fn inject_lock_fault(
        &self,
        bytes: &Bytes,
        condition: &WritePrecondition,
    ) -> arco_core::Result<()> {
        let fault = {
            let mut fault = self.lock_fault.lock().unwrap();
            match (*fault, condition) {
                (Some(LockFault::RefuseAcquire), WritePrecondition::DoesNotExist) => fault.take(),
                (Some(LockFault::PauseRelease(sequence)), WritePrecondition::MatchesVersion(_)) => {
                    let info: arco_core::LockInfo = serde_json::from_slice(bytes).unwrap();
                    if info.sequence_number == sequence && info.is_expired() {
                        fault.take()
                    } else {
                        None
                    }
                }
                _ => None,
            }
        };
        match fault {
            Some(LockFault::RefuseAcquire) => {
                return Err(arco_core::Error::storage(
                    "injected lease acquisition refusal",
                ));
            }
            Some(LockFault::PauseRelease(_)) => {
                self.releasing.notify_one();
                self.resume_release.notified().await;
            }
            None => {}
        }
        Ok(())
    }
}

#[async_trait]
impl<B: StorageBackend> StorageBackend for RecoveryBackend<B> {
    fn has_non_reusable_version_cas(&self) -> bool {
        !self.unsupported.load(Ordering::SeqCst) && self.inner.has_non_reusable_version_cas()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if path.ends_with(JOURNAL_PATH) && self.journal_unreadable.load(Ordering::SeqCst) {
            return Err(arco_core::Error::storage("injected unreadable journal"));
        }
        let object = self.inner.get_bounded_with_meta(path, max).await?;
        if path.contains("/state/orchestration/manifests/") {
            let expire = {
                let mut fault = self.fault.lock().unwrap();
                if matches!(*fault, Some(Fault::ExpireReadingCandidate)) {
                    fault.take();
                    true
                } else {
                    false
                }
            };
            if expire {
                self.expire().await?;
            }
        }
        Ok(object)
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    #[allow(clippy::too_many_lines)] // Fault order follows the intercepted backing-store PUT.
    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if path.ends_with(JOURNAL_PATH) {
            if self
                .deliver_admission_before_abandon
                .swap(false, Ordering::SeqCst)
            {
                let (_, body): (String, String) = serde_json::from_slice(&bytes).unwrap();
                let record: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(record["abandoned"], true);
                let delayed = self.delayed_journal.lock().unwrap().take().unwrap();
                assert!(matches!(
                    (&condition, &delayed.condition),
                    (WritePrecondition::MatchesVersion(a), WritePrecondition::MatchesVersion(b))
                        if a == b
                ));
                assert!(matches!(
                    delayed.deliver(&self.inner).await?,
                    WriteResult::Success { .. }
                ));
            }
            let fault = {
                let mut fault = self.journal_fault.lock().unwrap();
                let matches_phase = fault.as_ref().is_some_and(|armed| {
                    let (_, body): (String, String) = serde_json::from_slice(&bytes).unwrap();
                    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
                    !body[armed.field].is_null()
                });
                if matches_phase { fault.take() } else { None }
            };
            if let Some(fault) = fault {
                let put = PointerPut {
                    path: path.into(),
                    bytes,
                    condition,
                };
                if fault.apply {
                    assert!(matches!(
                        put.deliver(&self.inner).await?,
                        WriteResult::Success { .. }
                    ));
                }
                *self.delayed_journal.lock().unwrap() = Some(put);
                return Err(arco_core::Error::storage("injected journal PUT reply loss"));
            }
        }
        if path.contains("/state/orchestration/manifests/")
            && self.fail_snapshot_reply.swap(false, Ordering::SeqCst)
        {
            assert!(matches!(
                self.inner.put(path, bytes, condition).await?,
                WriteResult::Success { .. }
            ));
            return Err(arco_core::Error::storage(
                "injected staged snapshot reply loss",
            ));
        }
        if path == orchestration_compaction_lock_path() {
            self.inject_lock_fault(&bytes, &condition).await?;
            return self.inner.put(path, bytes, condition).await;
        }
        if !path.ends_with(orchestration_manifest_pointer_path())
            || !matches!(condition, WritePrecondition::MatchesVersion(_))
        {
            return self.inner.put(path, bytes, condition).await;
        }
        let candidate = pointer::decode(bytes.clone()).unwrap();
        if candidate.claim().is_none() {
            return self.inner.put(path, bytes, condition).await;
        }
        let selected = pointer::decode(self.inner.get(path).await?).unwrap();
        let publication = candidate.logical_bytes != selected.logical_bytes;
        if publication {
            self.publications.fetch_add(1, Ordering::SeqCst);
            *self.last_publication.lock().unwrap() = Some(PointerPut {
                path: path.into(),
                bytes: bytes.clone(),
                condition: condition.clone(),
            });
            self.original
                .lock()
                .unwrap()
                .get_or_insert_with(|| PointerPut {
                    path: path.into(),
                    bytes: bytes.clone(),
                    condition: condition.clone(),
                });
        } else {
            self.claims.fetch_add(1, Ordering::SeqCst);
        }
        let fault = {
            let mut fault = self.fault.lock().unwrap();
            match *fault {
                Some(
                    Fault::LosePublication { .. }
                    | Fault::LoseThen(_)
                    | Fault::ConfirmAfterExpiry
                    | Fault::RejectPublication,
                ) if publication => fault.take(),
                #[cfg(feature = "test-utils")]
                Some(Fault::ExitAfterPublication) if publication => fault.take(),
                Some(
                    Fault::LoseClaim
                    | Fault::ExpireAfterClaim
                    | Fault::UnusableClaimToken
                    | Fault::DeliverBeforeClaim
                    | Fault::DeliverAfterClaim
                    | Fault::DelaySeal
                    | Fault::DeliverDelayedSeal,
                ) if !publication => fault.take(),
                _ => None,
            }
        };
        let lost_reply = || arco_core::Error::storage("lost pointer PUT reply");
        match fault {
            Some(Fault::LosePublication { apply: false }) => return Err(lost_reply()),
            Some(Fault::LoseThen(after)) => {
                self.arm(match after {
                    AfterLoss::DeliverAfterClaim => Fault::DeliverAfterClaim,
                    AfterLoss::LoseClaim => Fault::LoseClaim,
                    AfterLoss::LoseReplacement => Fault::LosePublication { apply: true },
                });
                return Err(lost_reply());
            }
            Some(Fault::DelaySeal) => {
                *self.delayed_seal.lock().unwrap() = Some(PointerPut {
                    path: path.into(),
                    bytes,
                    condition,
                });
                return Err(lost_reply());
            }
            Some(Fault::DeliverDelayedSeal) => {
                let delayed = self.delayed_seal.lock().unwrap().take().unwrap();
                assert!(matches!(
                    delayed.deliver(&self.inner).await?,
                    WriteResult::Success { .. }
                ));
            }
            Some(Fault::RejectPublication) => {
                let before = self.inner.get(path).await?;
                self.inner
                    .put(path, before, WritePrecondition::None)
                    .await?;
            }
            Some(Fault::DeliverBeforeClaim) => {
                let late = self.original().deliver(&self.inner).await?;
                *self.late_result.lock().unwrap() = Some(late);
            }
            _ => {}
        }
        let result = self.inner.put(path, bytes, condition.clone()).await?;
        match fault {
            #[cfg(feature = "test-utils")]
            Some(Fault::ExitAfterPublication) => {
                assert!(matches!(result, WriteResult::Success { .. }));
                std::process::exit(42);
            }
            Some(Fault::LosePublication { apply: true } | Fault::LoseClaim) => {
                assert!(matches!(result, WriteResult::Success { .. }));
                Err(lost_reply())
            }
            Some(Fault::ExpireAfterClaim | Fault::ConfirmAfterExpiry) => {
                self.expire().await?;
                Ok(result)
            }
            Some(Fault::UnusableClaimToken) => Ok(WriteResult::Success {
                version: "*".into(),
            }),
            Some(Fault::DeliverAfterClaim) => {
                let original = self.original();
                let (
                    WritePrecondition::MatchesVersion(sealed),
                    WritePrecondition::MatchesVersion(original_version),
                ) = (condition, &original.condition)
                else {
                    panic!("both operations must use CAS")
                };
                assert_eq!(&sealed, original_version);
                let late = original.deliver(&self.inner).await?;
                *self.late_result.lock().unwrap() = Some(late);
                Ok(result)
            }
            _ => Ok(result),
        }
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

async fn capture(
    compactor: &MicroCompactor,
    paths: Vec<String>,
    lease: &LockGuard<dyn StorageBackend>,
) -> Result<ClaimedPushAttempt> {
    let ClaimedPushCompaction::Unverified(attempt) = compactor
        .compact_events_claimed_attempt_requiring(paths, &BTreeSet::new(), lease)
        .await?
    else {
        panic!("expected an unverified original PUT");
    };
    Ok(attempt)
}

fn assert_unknown(error: &Error) {
    assert!(
        matches!(
            error,
            Error::ClaimedPushPublish {
                status: ClaimedPushPublishStatus::Unknown,
                ..
            }
        ),
        "{error:?}"
    );
}

fn bucket_lock(storage: &ScopedStorage) -> DistributedLock<dyn StorageBackend> {
    DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    )
    .with_acquisition_identity()
}

async fn assert_bucket_released(storage: &ScopedStorage, sequence: u64) -> Result<()> {
    // A single CAS attempt before the current-thread runtime can poll a spawned Drop task.
    bucket_lock(storage)
        .try_acquire_after(DEFAULT_LOCK_TTL, sequence)
        .await?
        .expect("the wrapper must release its lease before returning the error")
        .release()
        .await?;
    Ok(())
}

async fn assert_original_outcome(
    storage: &ScopedStorage,
    backend: &RecoveryBackend,
    error: &Error,
    expected: ClaimedPushPublishStatus,
) -> Result<()> {
    let original = pointer::decode(backend.original().bytes)?;
    let original = original.selected()?;
    let snapshot: OrchestrationManifest =
        serde_json::from_slice(&storage.get_raw(&original.manifest_path).await?).unwrap();
    let Error::ClaimedPushPublish {
        manifest_id,
        manifest_revision,
        status,
        source,
    } = error
    else {
        panic!("expected the original publication outcome, got {error:?}");
    };
    assert_eq!(manifest_id, &snapshot.manifest_id);
    assert_eq!(manifest_revision, &snapshot.revision_ulid);
    assert_eq!(status, &expected);
    if expected == ClaimedPushPublishStatus::Unknown {
        assert!(source.to_string().contains("lost pointer PUT reply"));
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_acknowledges_applied_original_under_fresh_claim() -> Result<()> {
    for fault in [
        Fault::LosePublication { apply: true },
        Fault::ConfirmAfterExpiry,
    ] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let prior = compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let lease_a = compactor.acquire_push_compaction_lease().await?;
        backend.arm(fault);
        let attempt = capture(&compactor, paths, &lease_a).await?;
        if matches!(fault, Fault::ConfirmAfterExpiry) {
            assert!(matches!(
                attempt.error(),
                Error::ClaimedPushPublish {
                    status: ClaimedPushPublishStatus::CommittedUnverified { .. },
                    ..
                }
            ));
        } else {
            assert_unknown(attempt.error());
        }
        let lease_epoch = lease_a.fencing_token().sequence();
        lease_a.release().await?;

        let original = pointer::decode(backend.original().bytes)?;
        let original_selected = pointer::read(&storage, ReadPointer::Claim).await?;
        let lease_b = compactor.acquire_push_compaction_lease().await?;
        let result = compactor.resolve_claimed_push(attempt, &lease_b).await?;
        let now = pointer::read(&storage, ReadPointer::Claim).await?;
        assert_eq!(now.decoded.logical_bytes, original.logical_bytes);
        assert_eq!(
            now.decoded.claim().unwrap().1,
            lease_b.acquisition_id().unwrap().to_string()
        );
        assert_eq!(
            now.physical_version.as_deref(),
            Some(result.compaction.pointer_version.as_str())
        );
        assert_ne!(original_selected.physical_version, now.physical_version);
        assert_eq!(result.publish_epoch, lease_epoch);
        assert!(!result.compaction.published);
        assert_eq!(result.compaction.events_processed, 2);
        let (manifest, state) = compactor.load_state().await?;
        assert_eq!(
            result.compaction.manifest_id,
            original.selected()?.manifest_id
        );
        assert_eq!(result.compaction.manifest_revision, manifest.revision_ulid);
        assert_eq!(
            manifest.previous_manifest_path,
            Some(orchestration_manifest_snapshot_path(&prior.manifest_id))
        );
        assert_eq!(
            result.compaction.delta_id.as_deref(),
            Some(manifest.l0_deltas[0].delta_id.as_str())
        );
        assert_eq!(state.runs.len(), 1);
        assert_eq!(state.tasks.len(), 2);
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
        assert_eq!(
            storage
                .list_meta(arco_core::FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
                .await?
                .len(),
            2
        );
        lease_b.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_seals_exact_precondition_before_replacement() -> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let prior = compactor.compact_events(vec![]).await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let lease_a = compactor.acquire_push_compaction_lease().await?;
    backend.arm(Fault::LosePublication { apply: false });
    let attempt = capture(&compactor, paths, &lease_a).await?;
    assert_unknown(attempt.error());
    lease_a.release().await?;
    let original = backend.original();
    let pointer_a = pointer::decode(original.bytes)?.selected()?.clone();
    let staged_bytes = storage.get_raw(&pointer_a.manifest_path).await?;
    let staged: OrchestrationManifest = serde_json::from_slice(&staged_bytes).unwrap();
    assert_eq!(
        compactor.load_current_manifest_only().await?.revision_ulid,
        prior.manifest_revision
    );

    let lease_b = compactor.acquire_push_compaction_lease().await?;
    backend.arm(Fault::DeliverAfterClaim);
    let result = compactor.resolve_claimed_push(attempt, &lease_b).await?;
    assert!(matches!(
        *backend.late_result.lock().unwrap(),
        Some(WriteResult::PreconditionFailed { .. })
    ));
    let (manifest, state) = compactor.load_state().await?;
    assert_eq!(
        manifest.previous_manifest_path,
        Some(orchestration_manifest_snapshot_path(&prior.manifest_id))
    );
    assert_eq!(
        manifest.manifest_id,
        next_manifest_id(&staged.manifest_id).unwrap()
    );
    assert_ne!(manifest.revision_ulid, staged.revision_ulid);
    assert_eq!(manifest.revision_ulid, result.compaction.manifest_revision);
    assert_eq!(result.publish_epoch, lease_b.fencing_token().sequence());
    assert_eq!(
        storage.get_raw(&pointer_a.manifest_path).await?,
        staged_bytes
    );
    assert_eq!(manifest.publication_witness, staged.publication_witness);
    assert_eq!(manifest.l0_deltas.len(), 1);
    assert_eq!(manifest.l0_deltas[0].delta_id, staged.l0_deltas[0].delta_id);
    assert_eq!(
        manifest.l0_deltas[0].tables.all(),
        staged.l0_deltas[0].tables.all()
    );
    assert_eq!(state.runs.len(), 1);
    assert_eq!(state.tasks.len(), 2);
    assert_eq!(backend.publications.load(Ordering::SeqCst), 2);
    assert_eq!(
        storage
            .list_meta(arco_core::FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
            .await?
            .len(),
        2
    );
    lease_b.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_wrapper_acknowledges_with_the_resolving_lease() -> Result<()> {
    for applied in [None, Some(true), Some(false)] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let mut predecessor = compactor.compact_events(vec![]).await?;
        let sealed = applied == Some(false);
        if sealed {
            let paths = write_events(
                &storage,
                vec![make_fresh_run_triggered_event("retained", 1)],
            )
            .await?;
            predecessor = compactor.compact_events(paths).await?;
        }
        let paths = write_basic_compaction_events(&storage).await?;
        let initial = compactor.acquire_push_compaction_lease().await?;
        let original_epoch = initial.fencing_token().sequence();
        let original_id = initial.acquisition_id();
        if let Some(applied) = applied {
            backend.arm(if applied {
                Fault::LosePublication { apply: true }
            } else {
                Fault::LoseThen(AfterLoss::DeliverAfterClaim)
            });
        }
        let acknowledged = compactor
            .compact_events_claimed_recovering_requiring(paths, &BTreeSet::new(), initial)
            .await?;
        let acknowledged_sequence = acknowledged.lease.fencing_token().sequence();
        let acknowledged_id = acknowledged.lease.acquisition_id();
        if applied.is_some() {
            assert!(acknowledged_sequence > original_epoch);
            assert_ne!(acknowledged_id, original_id);
        } else {
            assert_eq!(acknowledged_sequence, original_epoch);
            assert_eq!(acknowledged_id, original_id);
        }
        assert!(
            bucket_lock(&storage)
                .is_current_acquisition(acknowledged_sequence, acknowledged_id.unwrap())
                .await?
        );
        let epoch = if sealed {
            acknowledged_sequence
        } else {
            original_epoch
        };
        assert_eq!(acknowledged.recovered_publish_epoch, applied.map(|_| epoch));
        let head = pointer::read(&storage, ReadPointer::Claim).await?;
        assert_eq!(head.decoded.selected()?.epoch, epoch);
        assert_eq!(
            head.physical_version,
            Some(acknowledged.compaction.pointer_version)
        );
        assert_eq!(
            backend.publications.load(Ordering::SeqCst),
            if sealed { 2 } else { 1 }
        );
        if sealed {
            assert!(matches!(
                *backend.late_result.lock().unwrap(),
                Some(WriteResult::PreconditionFailed { .. })
            ));
            let (manifest, projection) = compactor.load_state().await?;
            assert_eq!(
                manifest.previous_manifest_path,
                Some(orchestration_manifest_snapshot_path(
                    &predecessor.manifest_id
                ))
            );
            assert!(projection.runs.contains_key("retained"));
            assert_eq!(projection.runs.len(), 2);
        }
        acknowledged.lease.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_refuses_unverified_takeover() -> Result<()> {
    for fault in [
        Fault::LoseClaim,
        Fault::ExpireAfterClaim,
        Fault::UnusableClaimToken,
        Fault::DeliverBeforeClaim,
    ] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let prior = compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let lease_a = compactor.acquire_push_compaction_lease().await?;
        backend.arm(Fault::LosePublication { apply: false });
        let attempt = capture(&compactor, paths, &lease_a).await?;
        lease_a.release().await?;
        let lease_b = compactor.acquire_push_compaction_lease().await?;
        backend.arm(fault);
        assert_unknown(
            &compactor
                .resolve_claimed_push(attempt, &lease_b)
                .await
                .unwrap_err(),
        );
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
        let selected = compactor.load_current_manifest_only().await?;
        if matches!(fault, Fault::DeliverBeforeClaim) {
            assert!(matches!(
                *backend.late_result.lock().unwrap(),
                Some(WriteResult::Success { .. })
            ));
            assert_ne!(selected.revision_ulid, prior.manifest_revision);
        } else {
            assert_eq!(selected.revision_ulid, prior.manifest_revision);
        }
        lease_b.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_refuses_aba_or_superseding_head() -> Result<()> {
    for restore in [true, false] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let lease_a = compactor.acquire_push_compaction_lease().await?;
        backend.arm(Fault::LosePublication { apply: !restore });
        let attempt = capture(&compactor, paths, &lease_a).await?;
        lease_a.release().await?;
        let lease_b = compactor.acquire_push_compaction_lease().await?;
        if restore {
            let path = orchestration_manifest_pointer_path();
            let predecessor = storage.get_raw(path).await?;
            assert!(matches!(
                backend.original().deliver(&backend.inner).await?,
                WriteResult::Success { .. }
            ));
            storage
                .put_raw(path, predecessor, WritePrecondition::None)
                .await?;
        } else {
            let paths =
                write_events(&storage, vec![make_fresh_run_triggered_event("other", 1)]).await?;
            compactor
                .compact_events_claimed_requiring(paths, &BTreeSet::new(), &lease_b)
                .await?;
        }
        let path = orchestration_manifest_pointer_path();
        let before = storage.get_raw(path).await?;
        let claims = backend.claims.load(Ordering::SeqCst);
        assert_unknown(
            &compactor
                .resolve_claimed_push(attempt, &lease_b)
                .await
                .unwrap_err(),
        );
        assert_eq!(storage.get_raw(path).await?, before);
        assert_eq!(backend.claims.load(Ordering::SeqCst), claims);
        lease_b.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_checks_live_lease_after_reading_positive_evidence() -> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    compactor.compact_events(vec![]).await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let lease_a = compactor.acquire_push_compaction_lease().await?;
    backend.arm(Fault::LosePublication { apply: true });
    let attempt = capture(&compactor, paths, &lease_a).await?;
    lease_a.release().await?;

    let lease_b = compactor.acquire_push_compaction_lease().await?;
    backend.arm(Fault::ExpireReadingCandidate);
    assert_unknown(
        &compactor
            .resolve_claimed_push(attempt, &lease_b)
            .await
            .unwrap_err(),
    );
    assert!(backend.fault.lock().unwrap().is_none());
    assert_eq!(backend.claims.load(Ordering::SeqCst), 2);
    assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    lease_b.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_refuses_missing_snapshot_or_batch_already_in_predecessor()
-> Result<()> {
    for missing_snapshot in [true, false] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let mut paths = write_basic_compaction_events(&storage).await?;
        if missing_snapshot {
            compactor.compact_events(vec![]).await?;
        } else {
            compactor.compact_events(paths.clone()).await?;
            paths.extend(
                write_events(&storage, vec![make_fresh_run_triggered_event("other", 1)]).await?,
            );
        }
        let lease_a = compactor.acquire_push_compaction_lease().await?;
        backend.arm(Fault::LosePublication { apply: false });
        let attempt = capture(&compactor, paths, &lease_a).await?;
        lease_a.release().await?;
        if missing_snapshot {
            let original = pointer::decode(backend.original().bytes)?;
            storage.delete(&original.selected()?.manifest_path).await?;
        }
        let lease_b = compactor.acquire_push_compaction_lease().await?;
        assert_unknown(
            &compactor
                .resolve_claimed_push(attempt, &lease_b)
                .await
                .unwrap_err(),
        );
        assert_eq!(backend.claims.load(Ordering::SeqCst), 1);
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
        lease_b.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_returns_second_ambiguity_without_another_replacement() -> Result<()>
{
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    compactor.compact_events(vec![]).await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let lease_a = compactor.acquire_push_compaction_lease().await?;
    let sequence_a = lease_a.fencing_token().sequence();
    backend.arm(Fault::LoseThen(AfterLoss::LoseReplacement));
    let error = compactor
        .compact_events_claimed_recovering_requiring(paths, &BTreeSet::new(), lease_a)
        .await
        .err()
        .expect("replacement PUT reply was lost");
    assert_bucket_released(&storage, sequence_a + 1).await?;
    assert_unknown(&error);
    let selected = compactor.load_current_manifest_only().await?;
    assert!(
        matches!(error, Error::ClaimedPushPublish { manifest_revision, .. } if manifest_revision == selected.revision_ulid)
    );
    assert_eq!(backend.publications.load(Ordering::SeqCst), 2);
    assert!(matches!(
        backend.original().deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_preserves_rejection_and_unsupported_ambiguity() -> Result<()> {
    for unsupported in [false, true] {
        let backend = Arc::new(RecoveryBackend::default());
        backend.unsupported.store(unsupported, Ordering::SeqCst);
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let lease = compactor.acquire_push_compaction_lease().await?;
        let sequence = lease.fencing_token().sequence();
        backend.arm(if unsupported {
            Fault::LosePublication { apply: false }
        } else {
            Fault::RejectPublication
        });
        let error = compactor
            .compact_events_claimed_recovering_requiring(paths, &BTreeSet::new(), lease)
            .await
            .err()
            .expect("the original PUT cannot be acknowledged");
        assert_bucket_released(&storage, sequence).await?;
        let expected = if unsupported {
            ClaimedPushPublishStatus::Unknown
        } else {
            ClaimedPushPublishStatus::Rejected
        };
        assert_original_outcome(&storage, &backend, &error, expected).await?;
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_wrapper_releases_after_refused_recovery() -> Result<()> {
    for (refuse_acquisition, repeat_event) in [(true, false), (false, true), (false, false)] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let mut paths = write_basic_compaction_events(&storage).await?;
        if repeat_event {
            compactor.compact_events(paths.clone()).await?;
            paths.extend(
                write_events(&storage, vec![make_fresh_run_triggered_event("other", 1)]).await?,
            );
        } else {
            compactor.compact_events(vec![]).await?;
        }
        let lease_a = compactor.acquire_push_compaction_lease().await?;
        let sequence_a = lease_a.fencing_token().sequence();
        if refuse_acquisition {
            *backend.lock_fault.lock().unwrap() = Some(LockFault::RefuseAcquire);
        }
        backend.arm(if refuse_acquisition || repeat_event {
            Fault::LosePublication { apply: false }
        } else {
            Fault::LoseThen(AfterLoss::LoseClaim)
        });
        let error = compactor
            .compact_events_claimed_recovering_requiring(paths, &BTreeSet::new(), lease_a)
            .await
            .err()
            .expect("recovery must refuse");
        assert_bucket_released(&storage, sequence_a + u64::from(!refuse_acquisition)).await?;
        assert_original_outcome(
            &storage,
            &backend,
            &error,
            ClaimedPushPublishStatus::Unknown,
        )
        .await?;
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
        assert_eq!(
            backend.claims.load(Ordering::SeqCst),
            if refuse_acquisition || repeat_event {
                1
            } else {
                2
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_wrapper_preserves_a_concurrent_lease_during_error_cleanup()
-> Result<()> {
    for recovering in [false, true] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let lease_a = compactor.acquire_push_compaction_lease().await?;
        let releasing_sequence = lease_a.fencing_token().sequence() + u64::from(recovering);
        *backend.lock_fault.lock().unwrap() = Some(LockFault::PauseRelease(releasing_sequence));
        backend.arm(if recovering {
            Fault::LoseThen(AfterLoss::LoseClaim)
        } else {
            Fault::RejectPublication
        });

        let capabilities = BTreeSet::new();
        let request =
            compactor.compact_events_claimed_recovering_requiring(paths, &capabilities, lease_a);
        tokio::pin!(request);
        tokio::select! {
            biased;
            _ = &mut request => panic!("the wrapper returned before attempting its release CAS"),
            () = backend.releasing.notified() => {}
        }

        backend.expire().await?;
        let lock = bucket_lock(&storage);
        let successor = lock
            .try_acquire_after(DEFAULT_LOCK_TTL, releasing_sequence)
            .await?
            .expect("the concurrent owner must acquire the expired lease");
        backend.resume_release.notify_one();
        let error = request
            .await
            .err()
            .expect("the wrapper must preserve the original error");
        let (_, meta) = storage
            .backend()
            .get_bounded_with_meta(orchestration_compaction_lock_path(), 4096)
            .await?;
        assert_eq!(meta.version, successor.version());
        assert!(
            lock.is_current_acquisition(
                successor.fencing_token().sequence(),
                successor.acquisition_id().unwrap()
            )
            .await?
        );
        let expected = if recovering {
            ClaimedPushPublishStatus::Unknown
        } else {
            ClaimedPushPublishStatus::Rejected
        };
        assert_original_outcome(&storage, &backend, &error, expected).await?;
        successor.release().await?;
    }
    Ok(())
}

fn next_operation(prior: Ulid) -> Ulid {
    Ulid::from(u128::from(prior) + 1)
}

fn assert_indeterminate<T: std::fmt::Debug>(result: Result<T>) -> Error {
    let error = result.expect_err("durable acknowledgement must fail closed");
    assert!(
        matches!(error, Error::DurablePushIndeterminate { .. }),
        "{error:?}"
    );
    error
}

async fn durable_fixture() -> Result<(
    MicroCompactor,
    ScopedStorage,
    Arc<RecoveryBackend>,
    Vec<String>,
)> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    compactor
        .start_durable_claimed_push(Ulid::from(1_u128), vec![], &BTreeSet::new())
        .await?;
    backend.publications.store(0, Ordering::SeqCst);
    backend.original.lock().unwrap().take();
    let paths = write_basic_compaction_events(&storage).await?;
    Ok((compactor, storage, backend, paths))
}

#[tokio::test]
async fn durable_push_recovers_exact_original_receipt_and_rejects_replay() -> Result<()> {
    let (compactor, storage, backend, paths) = durable_fixture().await?;
    let operation = Ulid::new();
    backend.arm(Fault::LosePublication { apply: true });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths.clone(), &BTreeSet::new())
            .await,
    );
    drop(compactor);

    let observation = pointer::read(&storage, ReadPointer::Claim).await?;
    let selected = observation.decoded.selected()?;
    let snapshot: OrchestrationManifest =
        serde_json::from_slice(&storage.get_raw(&selected.manifest_path).await?).unwrap();
    let rebuilt = MicroCompactor::new(storage.clone());
    let result = rebuilt.recover_durable_claimed_push(operation).await?;
    assert!(!result.published, "an earlier attempt published it");
    assert_eq!(result.manifest_id, snapshot.manifest_id);
    assert_eq!(result.manifest_revision, snapshot.revision_ulid);
    assert_eq!(
        result.pointer_version,
        observation.physical_version.unwrap()
    );
    assert_eq!(result.events_processed as usize, paths.len());
    assert_eq!(
        result.delta_id.as_deref(),
        snapshot
            .l0_deltas
            .last()
            .map(|delta| delta.delta_id.as_str())
    );
    let retry = MicroCompactor::new(storage.clone())
        .recover_durable_claimed_push(operation)
        .await?;
    assert_eq!(result.pointer_version, retry.pointer_version);
    assert_eq!(result.manifest_revision, retry.manifest_revision);
    assert_eq!(result.delta_id, retry.delta_id);
    assert_indeterminate(
        rebuilt
            .start_durable_claimed_push(next_operation(operation), paths, &BTreeSet::new())
            .await,
    );
    assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    let (manifest, fold) = rebuilt.load_state().await?;
    assert_eq!(manifest.revision_ulid, result.manifest_revision);
    assert_eq!(fold.runs.len(), 1);
    Ok(())
}

#[tokio::test]
async fn durable_push_recovers_a_lost_seal_reply_and_rejects_the_actual_original_put() -> Result<()>
{
    let (compactor, storage, backend, paths) = durable_fixture().await?;
    let operation = Ulid::new();
    backend.arm(Fault::LoseThen(AfterLoss::LoseClaim));
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths.clone(), &BTreeSet::new())
            .await,
    );
    let original = backend.original();
    let predecessor = pointer::read(&storage, ReadPointer::Claim)
        .await?
        .decoded
        .logical_bytes;
    let rebuilt = MicroCompactor::new(storage.clone());
    let lease = rebuilt.acquire_push_compaction_lease().await?;
    assert_indeterminate(
        rebuilt
            .compact_events_claimed_requiring(paths, &BTreeSet::new(), &lease)
            .await,
    );
    lease.release().await?;

    assert_indeterminate(rebuilt.recover_durable_claimed_push(operation).await);
    assert_eq!(
        pointer::read(&storage, ReadPointer::Claim)
            .await?
            .decoded
            .logical_bytes,
        predecessor
    );
    assert!(matches!(
        original.deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));
    let next = MicroCompactor::new(storage.clone());
    let result = next.recover_durable_claimed_push(operation).await?;
    let next_again = MicroCompactor::new(storage.clone());
    assert!(matches!(
        original.deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));
    assert_eq!(
        next_again
            .recover_durable_claimed_push(operation)
            .await?
            .manifest_revision,
        result.manifest_revision
    );
    let selected = next_again.load_state().await?;
    assert_eq!(selected.0.manifest_id, result.manifest_id);
    assert_eq!(selected.1.runs.len(), 1);
    assert_eq!(backend.publications.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn durable_push_spends_replacement_before_put_and_seals_it_after_unapplied_loss() -> Result<()>
{
    for applied in [false, true] {
        let (compactor, storage, backend, paths) = durable_fixture().await?;
        let operation = Ulid::new();
        backend.arm(Fault::LosePublication { apply: false });
        assert_indeterminate(
            compactor
                .start_durable_claimed_push(operation, paths, &BTreeSet::new())
                .await,
        );
        let predecessor = pointer::read(&storage, ReadPointer::Claim)
            .await?
            .decoded
            .logical_bytes;
        backend.arm(Fault::LosePublication { apply: applied });
        assert_indeterminate(
            MicroCompactor::new(storage.clone())
                .recover_durable_claimed_push(operation)
                .await,
        );
        let replacement = backend.last_publication.lock().unwrap().clone().unwrap();
        let rebuilt = MicroCompactor::new(storage.clone());
        if applied {
            let observation = pointer::read(&storage, ReadPointer::Claim).await?;
            let result = rebuilt.recover_durable_claimed_push(operation).await?;
            assert_eq!(observation.physical_version, Some(result.pointer_version));
            assert_eq!(
                pointer::decode(replacement.bytes)?.selected()?.manifest_id,
                result.manifest_id
            );
        } else {
            assert_indeterminate(rebuilt.recover_durable_claimed_push(operation).await);
            assert!(matches!(
                replacement.deliver(&backend.inner).await?,
                WriteResult::PreconditionFailed { .. }
            ));
            assert_indeterminate(
                MicroCompactor::new(storage.clone())
                    .recover_durable_claimed_push(operation)
                    .await,
            );
            assert_eq!(
                pointer::read(&storage, ReadPointer::Claim)
                    .await?
                    .decoded
                    .logical_bytes,
                predecessor
            );
        }
        assert!(matches!(
            backend.original().deliver(&backend.inner).await?,
            WriteResult::PreconditionFailed { .. }
        ));
        assert_eq!(backend.publications.load(Ordering::SeqCst), 2);
    }
    Ok(())
}

#[tokio::test]
async fn durable_push_partial_journal_transitions_never_submit_unconfirmed_puts() -> Result<()> {
    for (phase, apply) in [
        ("original", true),
        ("original", false),
        ("replacement", true),
        ("replacement", false),
    ] {
        let (compactor, storage, backend, paths) = durable_fixture().await?;
        let operation = Ulid::new();
        if phase == "replacement" {
            backend.arm(Fault::LosePublication { apply: false });
            assert_indeterminate(
                compactor
                    .start_durable_claimed_push(operation, paths.clone(), &BTreeSet::new())
                    .await,
            );
        }
        *backend.journal_fault.lock().unwrap() = Some(JournalFault {
            field: phase,
            apply,
        });
        let rebuilt = MicroCompactor::new(storage.clone());
        let result = if phase == "original" {
            rebuilt
                .start_durable_claimed_push(operation, paths, &BTreeSet::new())
                .await
        } else {
            rebuilt.recover_durable_claimed_push(operation).await
        };
        assert_indeterminate(result);
        assert_eq!(
            backend.publications.load(Ordering::SeqCst),
            usize::from(phase == "replacement")
        );
        let delayed = backend.delayed_journal.lock().unwrap().clone().unwrap();
        let rebuilt = MicroCompactor::new(storage.clone());
        let recovery = rebuilt.recover_durable_claimed_push(operation).await;
        if phase == "original" && apply {
            assert_eq!(recovery?.events_processed, 2);
        } else {
            assert_indeterminate(recovery);
        }
        if phase == "replacement" || apply {
            assert!(matches!(
                delayed.deliver(&backend.inner).await?,
                WriteResult::PreconditionFailed { .. }
            ));
        }
        let expected = usize::from(phase == "replacement" || apply && phase == "original");
        assert_eq!(backend.publications.load(Ordering::SeqCst), expected);
    }
    Ok(())
}

#[tokio::test]
async fn durable_push_abandonment_wins_against_the_exact_original_admission() -> Result<()> {
    for pending in [false, true] {
        let (compactor, storage, backend, paths) = if pending {
            let backend = Arc::new(RecoveryBackend::default());
            let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
            let paths = write_basic_compaction_events(&storage).await?;
            (compactor, storage, backend, paths)
        } else {
            durable_fixture().await?
        };
        let operation = Ulid::new();
        *backend.journal_fault.lock().unwrap() = Some(JournalFault {
            field: "original",
            apply: false,
        });
        assert_indeterminate(
            compactor
                .start_durable_claimed_push(operation, paths, &BTreeSet::new())
                .await,
        );
        let admission = backend.delayed_journal.lock().unwrap().take().unwrap();
        let (_, body): (String, String) = serde_json::from_slice(&admission.bytes).unwrap();
        let evidence: serde_json::Value = serde_json::from_str(&body).unwrap();
        let staged = pointer::decode(Bytes::copy_from_slice(
            evidence["original"]["candidate"]
                .as_str()
                .unwrap()
                .as_bytes(),
        ))?;
        let staged_path = &staged.selected()?.manifest_path;
        let staged_bytes = storage.get_raw(staged_path).await?;
        let before = storage
            .get_bounded_with_meta(orchestration_manifest_pointer_path(), 4096)
            .await?;

        let foreign = ScopedStorage::new(backend.clone(), "foreign", "workspace")?;
        MicroCompactor::provision_workspace(&foreign).await?;
        foreign
            .put_raw(
                JOURNAL_PATH,
                storage.get_raw(JOURNAL_PATH).await?,
                WritePrecondition::DoesNotExist,
            )
            .await?;
        assert_indeterminate(
            MicroCompactor::new(foreign)
                .abandon_durable_claimed_push(operation)
                .await,
        );
        assert_indeterminate(
            compactor
                .abandon_durable_claimed_push(next_operation(operation))
                .await,
        );

        compactor.abandon_durable_claimed_push(operation).await?;
        assert!(matches!(
            admission.deliver(&backend.inner).await?,
            WriteResult::PreconditionFailed { .. }
        ));
        let terminal = storage
            .get_bounded_with_meta(JOURNAL_PATH, 256 * 1024)
            .await?;
        compactor.abandon_durable_claimed_push(operation).await?;
        assert_eq!(
            terminal.1.version,
            storage
                .get_bounded_with_meta(JOURNAL_PATH, 256 * 1024)
                .await?
                .1
                .version
        );
        let after = storage
            .get_bounded_with_meta(orchestration_manifest_pointer_path(), 4096)
            .await?;
        assert_eq!(before.0, after.0);
        assert_eq!(before.1.version, after.1.version);
        assert_eq!(backend.publications.load(Ordering::SeqCst), 0);
        assert_indeterminate(compactor.recover_durable_claimed_push(operation).await);

        let paths = write_events(&storage, make_history_run_events(8)).await?;
        assert_indeterminate(
            compactor
                .start_durable_claimed_push(operation, paths.clone(), &BTreeSet::new())
                .await,
        );
        let successor = compactor
            .start_durable_claimed_push(next_operation(operation), paths, &BTreeSet::new())
            .await?;
        let (selected, fold) = compactor.load_state().await?;
        assert_eq!(selected.manifest_id, successor.manifest_id);
        assert_ne!(staged.selected()?.manifest_id, selected.manifest_id);
        assert_ne!(selected.previous_manifest_path.as_ref(), Some(staged_path));
        assert_eq!(fold.runs.len(), 1);
        assert!(fold.runs.contains_key("run_008"));
        assert_eq!(storage.get_raw(staged_path).await?, staged_bytes);
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
        assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
    }
    Ok(())
}

#[tokio::test]
async fn durable_push_original_admission_wins_against_abandonment() -> Result<()> {
    for lose_replacement in [false, true] {
        let (compactor, storage, backend, paths) = durable_fixture().await?;
        let operation = Ulid::new();
        *backend.journal_fault.lock().unwrap() = Some(JournalFault {
            field: "original",
            apply: false,
        });
        assert_indeterminate(
            compactor
                .start_durable_claimed_push(operation, paths, &BTreeSet::new())
                .await,
        );
        let original = backend.delayed_journal.lock().unwrap().clone().unwrap();
        let before = pointer::read(&storage, ReadPointer::Claim).await?;
        backend
            .deliver_admission_before_abandon
            .store(true, Ordering::SeqCst);
        assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
        assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
        assert_eq!(storage.get_raw(JOURNAL_PATH).await?, original.bytes);
        let after = pointer::read(&storage, ReadPointer::Claim).await?;
        assert_eq!(before.physical_version, after.physical_version);
        assert_eq!(backend.publications.load(Ordering::SeqCst), 0);

        if lose_replacement {
            backend.arm(Fault::LosePublication { apply: false });
            assert_indeterminate(compactor.recover_durable_claimed_push(operation).await);
            assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
            assert_indeterminate(compactor.recover_durable_claimed_push(operation).await);
            assert_indeterminate(compactor.recover_durable_claimed_push(operation).await);
        } else {
            let receipt = compactor.recover_durable_claimed_push(operation).await?;
            assert_eq!(receipt.events_processed, 2);
            assert_eq!(compactor.load_state().await?.1.runs.len(), 1);
            assert_eq!(
                compactor
                    .recover_durable_claimed_push(operation)
                    .await?
                    .pointer_version,
                receipt.pointer_version
            );
        }
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
async fn durable_push_abandonment_reconciles_only_an_exact_terminal_reply() -> Result<()> {
    for apply in [false, true] {
        let (compactor, storage, backend, paths) = durable_fixture().await?;
        let operation = Ulid::new();
        *backend.journal_fault.lock().unwrap() = Some(JournalFault {
            field: "operation",
            apply: true,
        });
        assert_indeterminate(
            compactor
                .start_durable_claimed_push(operation, paths.clone(), &BTreeSet::new())
                .await,
        );
        let reservation = backend.delayed_journal.lock().unwrap().take().unwrap();
        *backend.journal_fault.lock().unwrap() = Some(JournalFault {
            field: "abandoned",
            apply,
        });
        let result = compactor.abandon_durable_claimed_push(operation).await;
        let stale_terminal = backend.delayed_journal.lock().unwrap().take().unwrap();
        if apply {
            result?;
        } else {
            assert_indeterminate(result);
            assert_indeterminate(
                compactor
                    .start_durable_claimed_push(
                        next_operation(operation),
                        paths.clone(),
                        &BTreeSet::new(),
                    )
                    .await,
            );
            compactor.abandon_durable_claimed_push(operation).await?;
        }
        let successor = next_operation(operation);
        let receipt = compactor
            .start_durable_claimed_push(successor, paths, &BTreeSet::new())
            .await?;
        for old in [reservation, stale_terminal] {
            assert!(matches!(
                old.deliver(&backend.inner).await?,
                WriteResult::PreconditionFailed { .. }
            ));
        }
        assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
        assert_eq!(
            MicroCompactor::new(storage)
                .recover_durable_claimed_push(successor)
                .await?
                .pointer_version,
            receipt.pointer_version
        );
    }
    Ok(())
}

#[tokio::test]
async fn durable_push_abandonment_preserves_the_successor_lease_during_delayed_release()
-> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let operation = Ulid::new();
    *backend.journal_fault.lock().unwrap() = Some(JournalFault {
        field: "operation",
        apply: true,
    });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, vec![], &BTreeSet::new())
            .await,
    );
    let lock = bucket_lock(&storage);
    let releasing_sequence = lock
        .read_lock_info()
        .await?
        .expect("reservation lease floor")
        .sequence_number
        + 1;
    *backend.lock_fault.lock().unwrap() = Some(LockFault::PauseRelease(releasing_sequence));
    let abandonment = compactor.abandon_durable_claimed_push(operation);
    tokio::pin!(abandonment);
    tokio::select! {
        biased;
        result = &mut abandonment => panic!("abandonment returned before releasing: {result:?}"),
        () = backend.releasing.notified() => {}
    }

    backend.expire().await?;
    let successor = lock
        .try_acquire_after(DEFAULT_LOCK_TTL, releasing_sequence)
        .await?
        .expect("successor must acquire the expired abandonment lease");
    backend.resume_release.notify_one();
    abandonment.await?;
    assert!(
        lock.is_current_acquisition(
            successor.fencing_token().sequence(),
            successor.acquisition_id().unwrap()
        )
        .await?
    );
    successor.release().await?;
    compactor
        .start_durable_claimed_push(next_operation(operation), vec![], &BTreeSet::new())
        .await?;
    Ok(())
}

#[tokio::test]
async fn durable_push_separates_preflight_refusal_from_reservation_reply_loss() -> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let operation = Ulid::new();
    let missing = compactor
        .start_durable_claimed_push(operation, vec!["missing".into()], &BTreeSet::new())
        .await;
    assert!(
        matches!(missing, Err(Error::DurablePushNotStarted { .. })),
        "{missing:?}"
    );
    assert!(storage.head_raw(JOURNAL_PATH).await?.is_none());

    *backend.journal_fault.lock().unwrap() = Some(JournalFault {
        field: "operation",
        apply: false,
    });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, vec![], &BTreeSet::new())
            .await,
    );
    let late_reservation = backend.delayed_journal.lock().unwrap().take().unwrap();
    assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
    let next = next_operation(operation);
    compactor
        .start_durable_claimed_push(next, vec![], &BTreeSet::new())
        .await?;
    assert!(matches!(
        late_reservation.deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));
    assert_indeterminate(compactor.abandon_durable_claimed_push(operation).await);
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, vec![], &BTreeSet::new())
            .await,
    );
    Ok(())
}

#[tokio::test]
async fn durable_push_fails_closed_on_staged_replacement_without_admission() -> Result<()> {
    let (compactor, storage, backend, paths) = durable_fixture().await?;
    let operation = Ulid::new();
    backend.arm(Fault::LosePublication { apply: false });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths, &BTreeSet::new())
            .await,
    );
    backend.fail_snapshot_reply.store(true, Ordering::SeqCst);
    assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    let selected = pointer::read(&storage, ReadPointer::Claim)
        .await?
        .decoded
        .logical_bytes;
    let error = assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    assert!(error.to_string().contains("snapshot"), "{error:?}");
    assert_eq!(
        pointer::read(&storage, ReadPointer::Claim)
            .await?
            .decoded
            .logical_bytes,
        selected
    );
    assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn durable_push_refuses_missing_corrupt_unreadable_and_overbound_evidence() -> Result<()> {
    for fault in [
        "missing",
        "malformed",
        "checksum",
        "schema",
        "foreign",
        "unreadable",
        "size",
        "candidate",
    ] {
        let (compactor, storage, backend, paths) = durable_fixture().await?;
        let operation = Ulid::new();
        backend.arm(Fault::LosePublication { apply: false });
        assert_indeterminate(
            compactor
                .start_durable_claimed_push(operation, paths.clone(), &BTreeSet::new())
                .await,
        );
        let selected = pointer::read(&storage, ReadPointer::Claim).await?;
        match fault {
            "missing" => storage.delete(JOURNAL_PATH).await?,
            "unreadable" => backend.journal_unreadable.store(true, Ordering::SeqCst),
            "candidate" => {
                let proposal = pointer::decode(backend.original().bytes)?;
                storage.delete(&proposal.selected()?.manifest_path).await?;
            }
            _ => {
                let bytes = match fault {
                    "malformed" => Bytes::from_static(b"{"),
                    "size" => Bytes::from(vec![b'x'; 256 * 1024 + 1]),
                    _ => {
                        let raw = storage.get_raw(JOURNAL_PATH).await?;
                        let (mut checksum, body): (String, String) =
                            serde_json::from_slice(&raw).unwrap();
                        let mut value: serde_json::Value = serde_json::from_str(&body).unwrap();
                        match fault {
                            "schema" => value["format"] = serde_json::json!(2),
                            "foreign" => value["workspace"] = serde_json::json!("foreign"),
                            _ => value["operation"] = serde_json::json!(Ulid::new().to_string()),
                        }
                        let body = value.to_string();
                        if fault != "checksum" {
                            checksum = sha256_prefixed(body.as_bytes());
                        }
                        serde_json::to_vec(&(checksum, body)).unwrap().into()
                    }
                };
                storage
                    .put_raw(JOURNAL_PATH, bytes, WritePrecondition::None)
                    .await?;
            }
        }
        let rebuilt = MicroCompactor::new(storage.clone());
        assert_indeterminate(rebuilt.recover_durable_claimed_push(operation).await);
        assert_indeterminate(rebuilt.abandon_durable_claimed_push(operation).await);
        assert_indeterminate(
            rebuilt
                .start_durable_claimed_push(operation, paths, &BTreeSet::new())
                .await,
        );
        assert_eq!(
            pointer::read(&storage, ReadPointer::Claim)
                .await?
                .physical_version,
            selected.physical_version
        );
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
async fn durable_push_terminal_cas_preserves_concurrent_successor_and_releases_lease() -> Result<()>
{
    let (compactor, storage, backend, paths) = durable_fixture().await?;
    let operation = Ulid::new();
    *backend.journal_fault.lock().unwrap() = Some(JournalFault {
        field: "receipt_version",
        apply: false,
    });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths, &BTreeSet::new())
            .await,
    );
    let stale_terminal = backend.delayed_journal.lock().unwrap().clone().unwrap();
    let read = MicroCompactor::new(storage.clone());
    let receipt = read.recover_durable_claimed_push(operation).await?;
    let paths = write_events(&storage, make_history_run_events(8)).await?;
    let successor = next_operation(operation);
    let result = read
        .start_durable_claimed_push(successor, paths, &BTreeSet::new())
        .await?;
    assert_ne!(receipt.manifest_revision, result.manifest_revision);
    assert!(matches!(
        stale_terminal.deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));
    let later_paths = write_events(&storage, make_history_run_events(9)).await?;
    let stale_start = assert_indeterminate(
        read.start_durable_claimed_push(operation, later_paths, &BTreeSet::new())
            .await,
    );
    assert!(
        stale_start
            .to_string()
            .contains("must advance the durable push ULID")
    );
    assert_indeterminate(read.recover_durable_claimed_push(operation).await);
    assert_eq!(
        read.recover_durable_claimed_push(successor)
            .await?
            .pointer_version,
        result.pointer_version
    );
    let lease = read.acquire_push_compaction_lease().await?;
    lease.release().await?;
    Ok(())
}

async fn assert_exact_genesis_receipt(
    storage: &ScopedStorage,
    before: &pointer::PointerObservation,
    result: &CompactionResult,
) -> Result<()> {
    let selected = before.decoded.selected()?;
    let expected: OrchestrationManifest =
        serde_json::from_slice(&storage.get_raw(&selected.manifest_path).await?).unwrap();
    assert!(selected.parent_pointer_hash.is_none());
    assert!(expected.previous_manifest_path.is_none());
    assert!(expected.replay.as_ref().unwrap().from_genesis);
    assert_eq!(result.manifest_id, selected.manifest_id);
    assert_eq!(result.manifest_revision, expected.revision_ulid);
    assert_eq!(
        Some(result.pointer_version.as_str()),
        before.physical_version.as_deref()
    );
    assert_eq!(expected.l0_deltas.len(), 1);
    assert_eq!(
        result.delta_id.as_deref(),
        Some(expected.l0_deltas[0].delta_id.as_str())
    );
    assert_eq!(expected.publication_witness.unwrap().events.len(), 2);
    assert_eq!(result.events_processed, 2);
    assert_eq!(result.visibility_status, CompactionVisibility::Visible);
    assert!(!result.repair_pending);

    let after = pointer::read(storage, ReadPointer::Claim).await?;
    assert_eq!(after.physical_version, before.physical_version);
    assert_eq!(after.decoded.logical_bytes, before.decoded.logical_bytes);
    Ok(())
}

#[tokio::test]
async fn durable_push_recovers_first_replacement_after_applied_reply_loss() -> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let operation = Ulid::new();
    let paths = write_basic_compaction_events(&storage).await?;
    backend.arm(Fault::LosePublication { apply: false });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths, &BTreeSet::new())
            .await,
    );
    let pending = pointer::read(&storage, ReadPointer::Claim).await?;
    assert!(matches!(pending.decoded.logical, LogicalPointer::Pending));
    let original = backend.original();

    backend.arm(Fault::LosePublication { apply: true });
    assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    let before = pointer::read(&storage, ReadPointer::Claim).await?;
    let abandoned = pointer::decode(original.bytes.clone())?;
    let abandoned = abandoned.selected()?;
    assert_ne!(
        before.decoded.selected()?.manifest_id,
        abandoned.manifest_id
    );
    let original_manifest: OrchestrationManifest =
        serde_json::from_slice(&storage.get_raw(&abandoned.manifest_path).await?).unwrap();
    assert_eq!(original_manifest.l0_deltas.len(), 1);

    let rebuilt = MicroCompactor::new(storage.clone());
    let recovered = rebuilt.recover_durable_claimed_push(operation).await?;
    assert_exact_genesis_receipt(&storage, &before, &recovered).await?;
    assert_eq!(
        recovered.delta_id.as_deref(),
        Some(original_manifest.l0_deltas[0].delta_id.as_str())
    );
    assert_eq!(rebuilt.load_state().await?.1.runs.len(), 1);
    assert!(matches!(
        original.deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));

    let repeated = MicroCompactor::new(storage.clone())
        .recover_durable_claimed_push(operation)
        .await?;
    assert_exact_genesis_receipt(&storage, &before, &repeated).await?;
    assert_eq!(backend.publications.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn push_publish_recovery_request_capture_still_excludes_pending() -> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let lease = compactor.acquire_push_compaction_lease().await?;
    backend.arm(Fault::LosePublication { apply: false });
    let error = compactor
        .compact_events_claimed_recovering_requiring(paths, &BTreeSet::new(), lease)
        .await
        .err()
        .expect("request-local recovery requires a selected predecessor");
    assert_unknown(&error);
    assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
    assert!(matches!(
        pointer::read(&storage, ReadPointer::Claim)
            .await?
            .decoded
            .logical,
        LogicalPointer::Pending
    ));
    assert!(storage.head_raw(JOURNAL_PATH).await?.is_none());
    Ok(())
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn durable_push_recovers_after_subprocess_exits_inside_original_put() -> Result<()> {
    use crate::orchestration::persistent_flow_backend::PersistentFlowBackend;
    use std::path::Path;
    use std::process::Command;

    const FILE: &str = "ARCO_TEST_DURABLE_PUSH_STATE";
    const ROLE: &str = "ARCO_TEST_DURABLE_PUSH_ROLE";
    let operation = Ulid::from(42_u128);
    let open = |path: &Path| PersistentFlowBackend::open(path).map(RecoveryBackend::with_inner);

    if let Some(path) = std::env::var_os(FILE) {
        let backend = Arc::new(open(Path::new(&path))?);
        if std::env::var(ROLE).as_deref() == Ok("publish") {
            let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
            let events = write_basic_compaction_events(&storage).await?;
            backend.arm(Fault::ExitAfterPublication);
            compactor
                .start_durable_claimed_push(operation, events, &BTreeSet::new())
                .await?;
            panic!("publishing process returned from the original pointer PUT");
        }
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        let before = pointer::read(&storage, ReadPointer::Claim).await?;
        let compactor = MicroCompactor::new(storage.clone());
        let result = compactor.recover_durable_claimed_push(operation).await?;
        assert_exact_genesis_receipt(&storage, &before, &result).await?;
        assert_eq!(compactor.load_state().await?.1.runs.len(), 1);
        assert_eq!(backend.publications.load(Ordering::SeqCst), 0);
        return Ok(());
    }

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("push.json");
    let executable = std::env::current_exe().unwrap();
    let test = format!(
        "{}::durable_push_recovers_after_subprocess_exits_inside_original_put",
        module_path!().trim_start_matches("arco_flow::")
    );
    let run = |role| {
        Command::new(&executable)
            .args(["--exact", &test, "--nocapture"])
            .env(FILE, &path)
            .env(ROLE, role)
            .output()
            .unwrap()
    };
    let writer = run("publish");
    assert_eq!(writer.status.code(), Some(42), "{writer:?}");
    open(&path)?.expire().await?;
    let recover = run("recover");
    assert!(recover.status.success(), "{recover:?}");
    assert!(
        String::from_utf8_lossy(&recover.stdout).contains("1 passed"),
        "{recover:?}"
    );
    Ok(())
}

#[tokio::test]
async fn durable_push_reconstructs_a_missing_lease_above_the_journal_floor() -> Result<()> {
    let (compactor, storage, backend, paths) = durable_fixture().await?;
    let operation = Ulid::new();
    backend.arm(Fault::LosePublication { apply: false });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths, &BTreeSet::new())
            .await,
    );
    *backend.journal_fault.lock().unwrap() = Some(JournalFault {
        field: "owner",
        apply: true,
    });
    assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    let (_, journal): (String, String) =
        serde_json::from_slice(&storage.get_raw(JOURNAL_PATH).await?).unwrap();
    let journal: serde_json::Value = serde_json::from_str(&journal).unwrap();
    let journal_floor = journal["owner"][0].as_u64().unwrap();
    let before = pointer::read(&storage, ReadPointer::Claim).await?;
    assert!(journal_floor > before.decoded.claim().unwrap().0.get());
    backend
        .inner
        .delete(orchestration_compaction_lock_path())
        .await?;
    let result = MicroCompactor::new(storage.clone())
        .recover_durable_claimed_push(operation)
        .await?;
    let after = pointer::read(&storage, ReadPointer::Claim).await?;
    assert!(after.decoded.claim().unwrap().0.get() > journal_floor);
    assert_eq!(after.physical_version, Some(result.pointer_version));
    Ok(())
}

#[tokio::test]
async fn durable_push_blocks_legacy_bootstrap_after_reservation_reply_loss() -> Result<()> {
    let backend = Arc::new(RecoveryBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let operation = Ulid::new();
    *backend.journal_fault.lock().unwrap() = Some(JournalFault {
        field: "operation",
        apply: true,
    });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, vec![], &BTreeSet::new())
            .await,
    );
    let before = pointer::read(&storage, ReadPointer::Claim).await?;
    assert!(matches!(before.decoded.logical, LogicalPointer::Pending));
    assert!(before.decoded.claim().is_none());
    assert_indeterminate(compactor.compact_events(vec![]).await);
    assert_indeterminate(
        crate::orchestration::state::require_claim_aware_workspace_pointer(&storage).await,
    );
    assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    assert!(matches!(
        MicroCompactor::provision_workspace(&storage).await,
        Err(Error::Configuration { .. })
    ));

    assert_worker_pull_reservation_refusal(&storage).await?;
    let reconciler = OrchestrationReconciler::new(storage.clone());
    let report = reconciler.check().await?;
    assert_indeterminate(reconciler.repair(&report).await);

    let (source, source_storage) = create_test_compactor().await?;
    source
        .compact_events(write_basic_compaction_events(&source_storage).await?)
        .await?;
    let cut = source.export_selected_cut().await?;
    let keys = storage.list("state/orchestration/").await?;
    let lease = compactor.acquire_push_compaction_lease().await?;
    assert_indeterminate(
        compactor
            .compact_events_claimed_requiring(vec![], &BTreeSet::new(), &lease)
            .await,
    );
    assert_indeterminate(
        compactor
            .restore_selected_cut(
                &cut,
                before.physical_version.as_deref(),
                lease.fencing_token().sequence(),
                orchestration_compaction_lock_path(),
            )
            .await,
    );
    lease.release().await?;
    assert_eq!(storage.list("state/orchestration/").await?, keys);
    let selected = pointer::read(&storage, ReadPointer::Claim).await?;
    assert_eq!(selected.physical_version, before.physical_version);
    assert_eq!(selected.decoded.logical_bytes, before.decoded.logical_bytes);
    assert_eq!(backend.publications.load(Ordering::SeqCst), 0);
    Ok(())
}

async fn assert_worker_pull_reservation_refusal(storage: &ScopedStorage) -> Result<()> {
    use crate::orchestration::accepted_plan::AcceptedRunPlan;
    use crate::orchestration::worker_pull::{PullError, WorkerPull, WorkerPullConfig};

    let mut run = make_run_triggered_event();
    run.event_id = Ulid::from(1_u128).to_string();
    let mut tasks = make_plan_created_event();
    tasks.event_id = Ulid::from(2_u128).to_string();
    let plan = AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        task_payloads: BTreeMap::from([
            ("extract".into(), serde_json::json!({})),
            ("transform".into(), serde_json::json!({})),
        ]),
        events: vec![run, tasks],
    };
    WorkerPull::validate_plan(&plan).unwrap();
    for claims in [false, true] {
        let host = WorkerPull::new(
            storage.clone(),
            WorkerPullConfig {
                permits: 1,
                callback_base_url: "http://127.0.0.1:8090".into(),
                claim_key: [42; 32].into(),
                control_token: "test-control-credential-123456789".into(),
                sessions: BTreeMap::from([(
                    "left".into(),
                    "test-session-credential-123456789".into(),
                )]),
            },
        )
        .unwrap();
        let host = if claims {
            host.with_pointer_takeover_fence()
        } else {
            host
        };
        let result = host.accept_plan(&plan).await;
        assert!(
            matches!(
                result,
                Err(PullError::Authority(Error::DurablePushIndeterminate { .. }))
            ),
            "{result:?}"
        );
        let result = host.claim("left", "request").await;
        assert!(
            matches!(
                result,
                Err(PullError::Authority(Error::DurablePushIndeterminate { .. }))
            ),
            "{result:?}"
        );
    }
    assert!(
        storage
            .head_raw("accepted_plans/plan_01.json")
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn durable_push_recognizes_an_older_seal_that_wins_during_another_takeover() -> Result<()> {
    let (compactor, storage, backend, paths) = durable_fixture().await?;
    let operation = Ulid::new();
    backend.arm(Fault::LosePublication { apply: false });
    assert_indeterminate(
        compactor
            .start_durable_claimed_push(operation, paths, &BTreeSet::new())
            .await,
    );
    backend.arm(Fault::DelaySeal);
    assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    backend.arm(Fault::DeliverDelayedSeal);
    assert_indeterminate(
        MicroCompactor::new(storage.clone())
            .recover_durable_claimed_push(operation)
            .await,
    );
    let receipt = MicroCompactor::new(storage.clone())
        .recover_durable_claimed_push(operation)
        .await?;
    assert!(matches!(
        backend.original().deliver(&backend.inner).await?,
        WriteResult::PreconditionFailed { .. }
    ));
    assert_eq!(
        pointer::read(&storage, ReadPointer::Claim)
            .await?
            .physical_version,
        Some(receipt.pointer_version)
    );
    assert_eq!(backend.publications.load(Ordering::SeqCst), 2);
    Ok(())
}
