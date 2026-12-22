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
    async fn deliver(&self, storage: &MemoryBackend) -> arco_core::Result<WriteResult> {
        storage
            .put(&self.path, self.bytes.clone(), self.condition.clone())
            .await
    }
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    LosePublication { apply: bool },
    LoseThenDeliverAfterClaim,
    ConfirmAfterExpiry,
    RejectPublication,
    LoseClaim,
    ExpireAfterClaim,
    ExpireReadingCandidate,
    UnusableClaimToken,
    DeliverBeforeClaim,
    DeliverAfterClaim,
}

#[derive(Debug, Default)]
struct RecoveryBackend {
    inner: MemoryBackend,
    fault: Mutex<Option<Fault>>,
    original: Mutex<Option<PointerPut>>,
    late_result: Mutex<Option<WriteResult>>,
    publications: AtomicUsize,
    claims: AtomicUsize,
    unsupported: AtomicBool,
}

impl RecoveryBackend {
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

    async fn expire(&self, pointer_key: &str) -> arco_core::Result<()> {
        let root = pointer_key
            .strip_suffix(orchestration_manifest_pointer_path())
            .unwrap();
        let path = format!("{root}{}", orchestration_compaction_lock_path());
        let (bytes, meta) = self.inner.get_bounded_with_meta(&path, 4096).await?;
        let mut lease: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        lease["expiresAt"] = serde_json::json!(DateTime::<Utc>::UNIX_EPOCH);
        assert!(matches!(
            self.inner
                .put(
                    &path,
                    serde_json::to_vec(&lease).unwrap().into(),
                    WritePrecondition::MatchesVersion(meta.version)
                )
                .await?,
            WriteResult::Success { .. }
        ));
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for RecoveryBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        !self.unsupported.load(Ordering::SeqCst) && self.inner.has_non_reusable_version_cas()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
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
                self.expire(&self.original().path).await?;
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

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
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
                    | Fault::LoseThenDeliverAfterClaim
                    | Fault::ConfirmAfterExpiry
                    | Fault::RejectPublication,
                ) if publication => fault.take(),
                Some(
                    Fault::LoseClaim
                    | Fault::ExpireAfterClaim
                    | Fault::UnusableClaimToken
                    | Fault::DeliverBeforeClaim
                    | Fault::DeliverAfterClaim,
                ) if !publication => fault.take(),
                _ => None,
            }
        };
        let lost_reply = || arco_core::Error::storage("lost pointer PUT reply");
        match fault {
            Some(Fault::LosePublication { apply: false }) => return Err(lost_reply()),
            Some(Fault::LoseThenDeliverAfterClaim) => {
                self.arm(Fault::DeliverAfterClaim);
                return Err(lost_reply());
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
            Some(Fault::LosePublication { apply: true } | Fault::LoseClaim) => {
                assert!(matches!(result, WriteResult::Success { .. }));
                Err(lost_reply())
            }
            Some(Fault::ExpireAfterClaim | Fault::ConfirmAfterExpiry) => {
                self.expire(path).await?;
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
    for applied in [true, false] {
        let backend = Arc::new(RecoveryBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let initial = compactor.acquire_push_compaction_lease().await?;
        let original_epoch = initial.fencing_token().sequence();
        let original_id = initial.acquisition_id();
        backend.arm(if applied {
            Fault::LosePublication { apply: true }
        } else {
            Fault::LoseThenDeliverAfterClaim
        });
        let acknowledged = compactor
            .compact_events_claimed_recovering_requiring(paths, &BTreeSet::new(), initial)
            .await?;
        let replacement_epoch = acknowledged.lease.fencing_token().sequence();
        assert!(replacement_epoch > original_epoch);
        assert_ne!(acknowledged.lease.acquisition_id(), original_id);
        let epoch = if applied {
            original_epoch
        } else {
            replacement_epoch
        };
        assert_eq!(acknowledged.recovered_publish_epoch, Some(epoch));
        let head = pointer::read(&storage, ReadPointer::Claim).await?;
        assert_eq!(head.decoded.selected()?.epoch, epoch);
        assert_eq!(
            head.physical_version,
            Some(acknowledged.compaction.pointer_version)
        );
        assert_eq!(
            backend.publications.load(Ordering::SeqCst),
            if applied { 1 } else { 2 }
        );
        if !applied {
            assert!(matches!(
                *backend.late_result.lock().unwrap(),
                Some(WriteResult::PreconditionFailed { .. })
            ));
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
    backend.arm(Fault::LosePublication { apply: false });
    let attempt = capture(&compactor, paths, &lease_a).await?;
    lease_a.release().await?;

    let lease_b = compactor.acquire_push_compaction_lease().await?;
    backend.arm(Fault::LosePublication { apply: true });
    let error = compactor
        .resolve_claimed_push(attempt, &lease_b)
        .await
        .unwrap_err();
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
    lease_b.release().await?;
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
        backend.arm(if unsupported {
            Fault::LosePublication { apply: false }
        } else {
            Fault::RejectPublication
        });
        let error = compactor
            .compact_events_claimed_attempt_requiring(paths, &BTreeSet::new(), &lease)
            .await
            .unwrap_err();
        if unsupported {
            assert_unknown(&error);
        } else {
            assert!(matches!(
                error,
                Error::ClaimedPushPublish {
                    status: ClaimedPushPublishStatus::Rejected,
                    ..
                }
            ));
        }
        assert_eq!(backend.publications.load(Ordering::SeqCst), 1);
        lease.release().await?;
    }
    Ok(())
}
