use super::*;
use crate::orchestration::compactor::OrchestrationReconciler;
use arco_core::LockInfo;
use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    LoseClaimReply,
    LoseSnapshotReply,
    ExpireAfterSnapshot,
    ExpireInPointerPut,
    LosePointerReply { applied: bool },
}

#[derive(Debug, Default)]
struct DelayedPointerBackend {
    inner: MemoryBackend,
    armed: AtomicBool,
    pause_after_put: AtomicBool,
    fault: Mutex<Option<Fault>>,
    publication_puts: AtomicUsize,
    arrived: Notify,
    resume: Notify,
    delayed: Mutex<Option<(String, Bytes, WritePrecondition)>>,
    outcome: Mutex<Option<WriteResult>>,
    lock_acquisitions: AtomicUsize,
}

#[async_trait]
impl StorageBackend for DelayedPointerBackend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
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
            let lease: LockInfo = serde_json::from_slice(&data).unwrap();
            let result = self.inner.put(path, data, precondition).await?;
            if matches!(result, WriteResult::Success { .. }) && !lease.is_expired() {
                self.lock_acquisitions.fetch_add(1, Ordering::SeqCst);
            }
            return Ok(result);
        }
        if path.contains("/state/orchestration/manifests/")
            && matches!(precondition, WritePrecondition::DoesNotExist)
        {
            let fault = {
                let mut armed = self.fault.lock().unwrap();
                armed
                    .filter(|fault| {
                        matches!(fault, Fault::ExpireAfterSnapshot | Fault::LoseSnapshotReply)
                    })
                    .and_then(|_| armed.take())
            };
            let written = self.inner.put(path, data, precondition).await?;
            match fault {
                Some(Fault::LoseSnapshotReply) => {
                    return Err(arco_core::Error::storage("lost snapshot reply"));
                }
                Some(Fault::ExpireAfterSnapshot) => expire_lease(&self.inner).await?,
                _ => {}
            }
            return Ok(written);
        }
        if !path.ends_with(orchestration_manifest_pointer_path())
            || !matches!(precondition, WritePrecondition::MatchesVersion(_))
        {
            return self.inner.put(path, data, precondition).await;
        }

        let candidate = pointer::decode(data.clone()).unwrap();
        let before = pointer::decode(self.inner.get(path).await?).unwrap();
        let publication =
            candidate.claim().is_some() && candidate.logical_bytes != before.logical_bytes;
        let fault = {
            let mut armed = self.fault.lock().unwrap();
            armed
                .filter(|fault| match fault {
                    Fault::LoseClaimReply => candidate.claim().is_some() && !publication,
                    Fault::ExpireInPointerPut | Fault::LosePointerReply { .. } => publication,
                    _ => false,
                })
                .and_then(|_| armed.take())
        };
        if publication {
            self.publication_puts.fetch_add(1, Ordering::SeqCst);
        }
        if fault == Some(Fault::ExpireInPointerPut) {
            expire_lease(&self.inner).await?;
        }
        if fault == Some(Fault::LosePointerReply { applied: false }) {
            return Err(arco_core::Error::storage("lost pointer reply"));
        }
        let pause = publication && self.armed.swap(false, Ordering::SeqCst);
        let after_put = self.pause_after_put.load(Ordering::SeqCst);
        if pause {
            *self.delayed.lock().unwrap() = Some((path.into(), data.clone(), precondition.clone()));
            if !after_put {
                self.arrived.notify_one();
                self.resume.notified().await;
            }
        }
        let result = self.inner.put(path, data, precondition).await?;
        if pause {
            *self.outcome.lock().unwrap() = Some(result.clone());
            if after_put {
                self.arrived.notify_one();
                self.resume.notified().await;
            }
        }
        if matches!(
            fault,
            Some(Fault::LoseClaimReply | Fault::LosePointerReply { .. })
        ) {
            assert!(matches!(result, WriteResult::Success { .. }));
            return Err(arco_core::Error::storage("lost pointer reply"));
        }
        Ok(result)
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

async fn expire_lease(backend: &dyn StorageBackend) -> arco_core::Result<()> {
    let path = orchestration_compaction_lock_path();
    let (bytes, meta) = backend.get_bounded_with_meta(path, 4096).await?;
    let mut lease: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(lease["acquisitionId"].is_string());
    lease["expiresAt"] = serde_json::json!(DateTime::<Utc>::UNIX_EPOCH);
    let written = backend
        .put(
            path,
            serde_json::to_vec(&lease).unwrap().into(),
            WritePrecondition::MatchesVersion(meta.version),
        )
        .await?;
    assert!(matches!(written, WriteResult::Success { .. }));
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn push_pointer_takeover_rejects_delayed_publication() -> Result<()> {
    let backend = Arc::new(DelayedPointerBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
    let first = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
    let second = first.clone().with_lease_expiry_fold_support(true);
    let pointer_path = orchestration_manifest_pointer_path();
    MicroCompactor::provision_workspace(&storage).await?;
    let stable_paths = write_basic_compaction_events(&storage).await?;
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let legacy_guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await?;
    let stable = first
        .compact_events_fenced(
            stable_paths,
            legacy_guard.fencing_token().sequence(),
            orchestration_compaction_lock_path(),
        )
        .await?;
    legacy_guard.release().await?;
    let raw = storage.get_raw(pointer_path).await?;
    let _: OrchestrationManifestPointer = serde_json::from_slice(&raw).unwrap();
    let logical_bytes = Bytes::from([b" \n".as_slice(), &raw, b"\t"].concat());
    assert!(matches!(
        storage
            .put_raw(
                pointer_path,
                logical_bytes.clone(),
                WritePrecondition::MatchesVersion(stable.pointer_version),
            )
            .await?,
        WriteResult::Success { .. }
    ));
    let retained = first.export_selected_cut().await?;
    let manifest = first.load_current_manifest_only().await?;
    let abandoned = make_fresh_run_triggered_event("abandoned", 1);
    let paths = write_events(&storage, vec![abandoned]).await?;
    let lease_a = first.acquire_push_compaction_lease().await?;
    let capabilities = BTreeSet::new();

    backend.armed.store(true, Ordering::SeqCst);
    let (late, (winner, lease_b, proposed)) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            first.compact_events_claimed_requiring(paths, &capabilities, &lease_a),
            async {
                backend.arrived.notified().await;
                let (key, candidate, condition) = backend.delayed.lock().unwrap().take().unwrap();
                let (bytes, meta) = storage.get_bounded_with_meta(pointer_path, usize::MAX).await.unwrap();
                let pinned = pointer::decode(bytes).unwrap();
                let proposal = pointer::decode(candidate).unwrap();
                assert_eq!(key, meta.path);
                assert!(matches!(condition, WritePrecondition::MatchesVersion(version) if version == meta.version));
                assert_eq!(proposal.claim(), pinned.claim());
                assert_eq!(pinned.logical_bytes, logical_bytes);
                assert_ne!(proposal.logical_bytes, logical_bytes);
                assert_eq!(
                    proposal.selected().unwrap().parent_pointer_hash,
                    Some(sha256_prefixed(&logical_bytes))
                );

                expire_lease(storage.backend().as_ref()).await.unwrap();
                let lease_b = second.acquire_push_compaction_lease().await.unwrap();
                let winner = second
                    .compact_events_claimed_requiring(vec![], &capabilities, &lease_b)
                    .await
                    .unwrap();
                assert_ne!(winner.pointer_version, meta.version);
                backend.resume.notify_one();
                (winner, lease_b, proposal)
            }
        )
    })
    .await
    .expect("test must reach the actual pointer PUT and release it");

    assert!(matches!(
        late,
        Err(Error::ClaimedPushPublish { status: ClaimedPushPublishStatus::Rejected, ref manifest_id, .. })
            if *manifest_id == proposed.selected()?.manifest_id
    ));
    assert!(matches!(
        backend.outcome.lock().unwrap().as_ref(),
        Some(WriteResult::PreconditionFailed { current_version })
            if *current_version == winner.pointer_version
    ));
    assert_eq!(winner.events_processed, 0);
    assert_eq!(winner.manifest_id, manifest.manifest_id);
    assert_eq!(winner.manifest_revision, manifest.revision_ulid);
    assert_eq!(winner.visibility_status, CompactionVisibility::Visible);
    let readback = pointer::read(&storage, ReadPointer::Claim).await?;
    assert_eq!(readback.physical_version, Some(winner.pointer_version));
    assert_eq!(
        readback.decoded.claim().unwrap().0.get(),
        lease_b.fencing_token().sequence()
    );
    assert_eq!(
        readback.decoded.claim().unwrap().1,
        lease_b.acquisition_id().unwrap().to_string()
    );
    assert_eq!(readback.decoded.logical_bytes, logical_bytes);
    assert_eq!(readback.decoded.selected()?.epoch, manifest.epoch);
    // The cut includes the exact logical pointer, all selected objects and the projection digest.
    assert_eq!(second.export_selected_cut().await?, retained);

    let staged_path = &proposed.selected()?.manifest_path;
    let staged: OrchestrationManifest =
        serde_json::from_slice(&storage.get_raw(staged_path).await?).unwrap();
    let staged_delta = staged.l0_deltas.last().unwrap();
    assert!(
        !manifest
            .l0_deltas
            .iter()
            .any(|delta| delta.delta_id == staged_delta.delta_id)
    );
    let reconciler = OrchestrationReconciler::new(storage.clone());
    let report = reconciler.check().await?;
    assert!(report.orphan_manifest_snapshots.contains(staged_path));
    assert!(
        report
            .orphan_l0_dirs
            .contains(&orchestration_l0_dir(&staged_delta.delta_id))
    );
    assert!(matches!(
        reconciler.repair(&report).await,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message == crate::error::CLAIMED_MANIFEST_POINTER
    ));
    lease_a.release().await?;
    assert!(
        lock.is_current_acquisition(
            lease_b.fencing_token().sequence(),
            lease_b.acquisition_id().unwrap(),
        )
        .await?
    );
    lease_b.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_requires_exact_pending_and_refuses_expired_lease() -> Result<()> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let compactor = MicroCompactor::new(storage.clone());
    let pointer_path = orchestration_manifest_pointer_path();
    let capabilities = BTreeSet::new();
    assert!(matches!(
        compactor.acquire_push_compaction_lease().await,
        Err(Error::MissingManifestPointer { .. })
    ));
    assert!(
        storage
            .backend()
            .head(orchestration_compaction_lock_path())
            .await?
            .is_none()
    );
    MicroCompactor::provision_workspace(&storage).await?;
    let pending = storage.get_raw(pointer_path).await?;
    assert_eq!(pending.as_ref(), pointer::PENDING);
    let expired = compactor.acquire_push_compaction_lease().await?;
    expire_lease(storage.backend().as_ref()).await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let error = compactor
        .compact_events_claimed_requiring(paths.clone(), &capabilities, &expired)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Core(arco_core::Error::PreconditionFailed { message })
            if message == "orchestration lease acquisition is no longer live"
    ));
    assert_eq!(storage.get_raw(pointer_path).await?, pending);
    assert!(
        storage
            .list("state/orchestration/manifests/")
            .await?
            .is_empty()
    );
    let live = compactor.acquire_push_compaction_lease().await?;
    let legacy_path = arco_core::FlowPaths::orchestration_manifest_path();
    storage
        .put_raw(
            legacy_path,
            Bytes::from_static(b"{"),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    assert!(matches!(
        compactor
            .compact_events_claimed_requiring(vec![], &capabilities, &live)
            .await,
        Err(Error::Serialization { .. })
    ));
    assert_eq!(storage.get_raw(pointer_path).await?, pending);
    storage.delete(legacy_path).await?;
    let (_, meta) = storage.get_bounded_with_meta(pointer_path, 4096).await?;
    let noncanonical_pending = Bytes::from([b" ".as_slice(), &pending].concat());
    let WriteResult::Success { version } = storage
        .put_raw(
            pointer_path,
            noncanonical_pending,
            WritePrecondition::MatchesVersion(meta.version),
        )
        .await?
    else {
        unreachable!("fixture has exclusive access to the pointer");
    };
    assert!(matches!(
        compactor
            .compact_events_claimed_requiring(vec![], &capabilities, &live)
            .await,
        Err(Error::Serialization { .. })
    ));
    assert!(matches!(
        storage
            .put_raw(
                pointer_path,
                pending,
                WritePrecondition::MatchesVersion(version)
            )
            .await?,
        WriteResult::Success { .. },
    ));
    let published = compactor
        .compact_events_claimed_requiring(paths, &capabilities, &live)
        .await?;
    let readback = pointer::read(&storage, ReadPointer::Claim).await?;
    assert_eq!(readback.physical_version, Some(published.pointer_version));
    assert_eq!(readback.decoded.selected()?.parent_pointer_hash, None);
    assert_eq!(
        readback.decoded.selected()?.epoch,
        live.fencing_token().sequence()
    );
    assert_eq!(
        readback.decoded.selected()?.manifest_id,
        published.manifest_id
    );

    storage.delete(pointer_path).await?;
    assert!(matches!(
        compactor
            .compact_events_claimed_requiring(vec![], &capabilities, &live)
            .await,
        Err(Error::MissingManifestPointer { .. })
    ));
    assert!(storage.head_raw(pointer_path).await?.is_none());
    live.release().await?;
    expired.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_reconciles_lost_claim_reply() -> Result<()> {
    let backend = Arc::new(DelayedPointerBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let selected = compactor
        .compact_events(write_basic_compaction_events(&storage).await?)
        .await?;
    let retained = compactor.export_selected_cut().await?;
    let guard = compactor.acquire_push_compaction_lease().await?;
    *backend.fault.lock().unwrap() = Some(Fault::LoseClaimReply);
    let claimed = compactor
        .compact_events_claimed_requiring(vec![], &BTreeSet::new(), &guard)
        .await?;
    assert_ne!(claimed.pointer_version, selected.pointer_version);
    assert_eq!(claimed.manifest_revision, selected.manifest_revision);
    assert_eq!(backend.publication_puts.load(Ordering::SeqCst), 0);
    assert_eq!(compactor.export_selected_cut().await?, retained);
    guard.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_distinguishes_stage_expiry_and_ambiguous_publish() -> Result<()> {
    for fault in [
        Fault::LoseSnapshotReply,
        Fault::ExpireAfterSnapshot,
        Fault::ExpireInPointerPut,
        Fault::LosePointerReply { applied: false },
        Fault::LosePointerReply { applied: true },
    ] {
        let backend = Arc::new(DelayedPointerBackend::default());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let prior = compactor.compact_events(vec![]).await?;
        let guard = compactor.acquire_push_compaction_lease().await?;
        *backend.fault.lock().unwrap() = Some(fault);
        let paths = write_basic_compaction_events(&storage).await?;
        let error = compactor
            .compact_events_claimed_requiring(paths, &BTreeSet::new(), &guard)
            .await
            .unwrap_err();
        let selected = compactor.load_current_manifest_only().await?;
        let observation = pointer::read(&storage, ReadPointer::Claim).await?;
        assert!(backend.fault.lock().unwrap().is_none(), "{fault:?}");
        match fault {
            Fault::LoseSnapshotReply | Fault::ExpireAfterSnapshot => {
                assert!(matches!(error, Error::Core(_)), "{fault:?}: {error:?}");
                assert_eq!(backend.publication_puts.load(Ordering::SeqCst), 0);
                assert_eq!(selected.revision_ulid, prior.manifest_revision);
            }
            Fault::ExpireInPointerPut | Fault::LosePointerReply { .. } => {
                let Error::ClaimedPushPublish {
                    manifest_id,
                    manifest_revision,
                    status,
                    ..
                } = error
                else {
                    panic!("expected pointer publication outcome for {fault:?}, got {error:?}");
                };
                let staged: OrchestrationManifest = serde_json::from_slice(
                    &storage
                        .get_raw(&orchestration_manifest_snapshot_path(&manifest_id))
                        .await?,
                )
                .unwrap();
                assert_eq!(manifest_revision, staged.revision_ulid);
                let expected = if fault == Fault::ExpireInPointerPut {
                    ClaimedPushPublishStatus::CommittedUnverified {
                        pointer_version: observation.physical_version.unwrap(),
                    }
                } else {
                    ClaimedPushPublishStatus::Unknown
                };
                assert_eq!(status, expected);
                assert_eq!(backend.publication_puts.load(Ordering::SeqCst), 1);
                if fault == (Fault::LosePointerReply { applied: false }) {
                    assert_eq!(selected.revision_ulid, prior.manifest_revision);
                } else {
                    assert_eq!(selected.revision_ulid, manifest_revision);
                }
            }
            Fault::LoseClaimReply => unreachable!(),
        }
        guard.release().await?;
    }
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_cannot_ack_a_confirmed_put_after_a_new_claim() -> Result<()> {
    let backend = Arc::new(DelayedPointerBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let prior = compactor.compact_events(vec![]).await?;
    let lease_a = compactor.acquire_push_compaction_lease().await?;
    let paths = write_basic_compaction_events(&storage).await?;
    let capabilities = BTreeSet::new();
    backend.pause_after_put.store(true, Ordering::SeqCst);
    backend.armed.store(true, Ordering::SeqCst);
    let (late, (new_lease, winner, committed_version)) =
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                compactor.compact_events_claimed_requiring(paths, &capabilities, &lease_a),
                async {
                    backend.arrived.notified().await;
                    let Some(WriteResult::Success { version }) =
                        backend.outcome.lock().unwrap().take()
                    else {
                        panic!("A must complete its actual conditional pointer PUT");
                    };
                    expire_lease(storage.backend().as_ref()).await.unwrap();
                    let new_lease = compactor.acquire_push_compaction_lease().await.unwrap();
                    let winner = compactor
                        .compact_events_claimed_requiring(vec![], &capabilities, &new_lease)
                        .await
                        .unwrap();
                    backend.resume.notify_one();
                    (new_lease, winner, version)
                }
            )
        })
        .await
        .expect("test must reach the committed PUT and release its response");
    assert_ne!(winner.manifest_revision, prior.manifest_revision);
    assert_ne!(winner.pointer_version, committed_version);
    assert!(matches!(
        late,
        Err(Error::ClaimedPushPublish {
            manifest_id, manifest_revision,
            status: ClaimedPushPublishStatus::CommittedUnverified { pointer_version }, ..
        }) if manifest_id == winner.manifest_id
            && manifest_revision == winner.manifest_revision
            && pointer_version == committed_version
    ));
    assert_eq!(backend.publication_puts.load(Ordering::SeqCst), 1);
    lease_a.release().await?;
    new_lease.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_refuses_unsupported_work_before_claim() -> Result<()> {
    let (emitting, storage) = create_emitting_test_compactor().await?;
    let emitting = emitting.with_lease_expiry_fold_support(false);
    let raw_only = emitting
        .clone()
        .with_delta_tombstones(DeltaTombstoneMode::Understand);
    let persisted = emitting
        .clone()
        .with_durability_mode(DurabilityMode::Persisted);
    let prior = emitting
        .compact_events(write_basic_compaction_events(&storage).await?)
        .await?;
    assert!(matches!(
        persisted.acquire_push_compaction_lease().await,
        Err(Error::Configuration { message }) if message.contains("visible durability")
    ));
    let guard = emitting.acquire_push_compaction_lease().await?;
    let pointer_path = orchestration_manifest_pointer_path();
    let (raw, meta) = storage
        .get_bounded_with_meta(pointer_path, usize::MAX)
        .await?;
    assert_eq!(meta.version, prior.pointer_version);
    assert!(pointer::decode(raw.clone())?.claim().is_none());

    let incompatible = emitting.load_current_manifest_only().await?;
    assert!(incompatible.declares_delete_channel());
    let unsupported = BTreeSet::from(["future.fold.v1".into()]);
    let mut event = make_fresh_run_triggered_event("unsupported", 2);
    event.fold_capabilities.insert("future.fold.v1".into());
    let paths = write_events(&storage, vec![event]).await?;
    let not_ready = BTreeSet::from([crate::orchestration::compactor::LEASE_EXPIRY_V1.to_owned()]);
    for (compactor, paths, capabilities, expected) in [
        (&emitting, vec![], unsupported, "does not implement"),
        (
            &emitting,
            paths,
            BTreeSet::new(),
            "events require fold capability",
        ),
        (&emitting, vec![], not_ready, "is not ready"),
        (&raw_only, vec![], BTreeSet::new(), "tombstone emission"),
        (&persisted, vec![], BTreeSet::new(), "visible durability"),
    ] {
        let error = compactor
            .compact_events_claimed_requiring(paths, &capabilities, &guard)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error:?}");
        let (unchanged, after) = storage
            .get_bounded_with_meta(pointer_path, usize::MAX)
            .await?;
        assert_eq!(unchanged, raw);
        assert_eq!(after.version, meta.version);
    }

    let legacy = emitting
        .compact_events_fenced(
            vec![],
            guard.fencing_token().sequence(),
            orchestration_compaction_lock_path(),
        )
        .await?;
    assert_ne!(legacy.pointer_version, meta.version);
    guard.release().await?;
    let guard = emitting.acquire_push_compaction_lease().await?;
    let (_, selected_meta) = storage
        .get_bounded_with_meta(pointer_path, usize::MAX)
        .await?;
    let snapshot_path = orchestration_manifest_snapshot_path(&legacy.manifest_id);
    storage
        .put_raw(
            &snapshot_path,
            Bytes::from_static(b"{"),
            WritePrecondition::None,
        )
        .await?;
    assert!(matches!(
        emitting
            .compact_events_claimed_requiring(vec![], &BTreeSet::new(), &guard)
            .await,
        Err(Error::Serialization { .. })
    ));
    assert_eq!(
        storage.head_raw(pointer_path).await?.unwrap().version,
        selected_meta.version
    );
    guard.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_refuses_live_low_floor_and_recovers_missing_lease() -> Result<()> {
    let (compactor, storage) = create_test_compactor().await?;
    let lock_path = orchestration_compaction_lock_path();
    let backend = storage.backend();
    let seed = LockInfo::new("fixture", Duration::ZERO, 41_000);
    assert!(matches!(
        backend
            .put(
                lock_path,
                serde_json::to_vec(&seed).unwrap().into(),
                WritePrecondition::DoesNotExist
            )
            .await?,
        WriteResult::Success { .. }
    ));
    let old = compactor.acquire_push_compaction_lease().await?;
    let selected = compactor
        .compact_events_claimed_requiring(vec![], &BTreeSet::new(), &old)
        .await?;
    old.release().await?;
    let floor = compactor.load_current_manifest_only().await?.epoch;
    assert_eq!(floor, 41_001);
    let low = LockInfo::new("live-low", DEFAULT_LOCK_TTL, 1);
    let lock_meta = backend.head(lock_path).await?.unwrap();
    let WriteResult::Success { version } = backend
        .put(
            lock_path,
            serde_json::to_vec(&low).unwrap().into(),
            WritePrecondition::MatchesVersion(lock_meta.version),
        )
        .await?
    else {
        unreachable!("fixture has exclusive access to the lock");
    };

    assert!(matches!(
        compactor.acquire_push_compaction_lease().await,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message.contains("live below the pointer claim floor")
    ));
    assert_eq!(backend.head(lock_path).await?.unwrap().version, version);
    let prior = pointer::read(&storage, ReadPointer::Claim).await?;
    assert_eq!(
        prior.physical_version.as_deref(),
        Some(selected.pointer_version.as_str())
    );

    backend.delete(lock_path).await?;
    let recovered = compactor.acquire_push_compaction_lease().await?;
    assert_eq!(recovered.fencing_token().sequence(), floor + 1);
    let acknowledged = compactor
        .compact_events_claimed_requiring(vec![], &BTreeSet::new(), &recovered)
        .await?;
    assert_eq!(acknowledged.manifest_revision, selected.manifest_revision);
    let after = pointer::read(&storage, ReadPointer::Claim).await?;
    assert_eq!(after.decoded.logical_bytes, prior.decoded.logical_bytes);
    assert_ne!(after.physical_version, prior.physical_version);
    recovered.release().await?;
    Ok(())
}

#[tokio::test]
async fn push_pointer_takeover_recovers_expired_lease_below_claim_floor() -> Result<()> {
    let backend = Arc::new(DelayedPointerBackend::default());
    let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
    let selected = compactor.compact_events(vec![]).await?;
    let pointer_path = orchestration_manifest_pointer_path();
    let raw = storage.get_raw(pointer_path).await?;
    let logical_bytes = Bytes::from([b" \n".as_slice(), &raw, b"\t"].concat());
    assert!(matches!(
        storage
            .put_raw(
                pointer_path,
                logical_bytes.clone(),
                WritePrecondition::MatchesVersion(selected.pointer_version),
            )
            .await?,
        WriteResult::Success { .. }
    ));

    let lock_path = orchestration_compaction_lock_path();
    let mut expired = LockInfo::new("fixture", Duration::ZERO, 41_000);
    expired.expires_at = DateTime::<Utc>::UNIX_EPOCH;
    assert!(matches!(
        backend
            .put(
                lock_path,
                serde_json::to_vec(&expired).unwrap().into(),
                WritePrecondition::DoesNotExist,
            )
            .await?,
        WriteResult::Success { .. }
    ));
    let high = compactor.acquire_push_compaction_lease().await?;
    let capabilities = BTreeSet::new();
    compactor
        .compact_events_claimed_requiring(vec![], &capabilities, &high)
        .await?;
    high.release().await?;
    let prior = pointer::read(&storage, ReadPointer::Claim).await?;
    let floor = prior.decoded.claim().unwrap().0.get();
    assert_eq!(floor, 41_001);
    assert!(prior.decoded.selected()?.epoch < floor);
    let retained = compactor.export_selected_cut().await?;

    expired.sequence_number = 1;
    let lock_version = backend.head(lock_path).await?.unwrap().version;
    assert!(matches!(
        backend
            .put(
                lock_path,
                serde_json::to_vec(&expired).unwrap().into(),
                WritePrecondition::MatchesVersion(lock_version),
            )
            .await?,
        WriteResult::Success { .. }
    ));
    backend.lock_acquisitions.store(0, Ordering::SeqCst);
    let recovered = compactor.acquire_push_compaction_lease().await?;
    assert_eq!(recovered.fencing_token().sequence(), floor + 1);
    let acknowledged = compactor
        .compact_events_claimed_requiring(vec![], &capabilities, &recovered)
        .await?;
    let after = pointer::read(&storage, ReadPointer::Claim).await?;
    let acquisition_id = recovered.acquisition_id().unwrap().to_string();
    assert_eq!(
        after.decoded.claim().map(|(seq, id)| (seq.get(), id)),
        Some((floor + 1, acquisition_id.as_str()))
    );
    assert_ne!(after.physical_version, prior.physical_version);
    assert_eq!(after.physical_version, Some(acknowledged.pointer_version));
    assert_eq!(after.decoded.logical_bytes, logical_bytes);
    assert_eq!(compactor.export_selected_cut().await?, retained);
    assert_eq!(backend.lock_acquisitions.load(Ordering::SeqCst), 1);
    assert_eq!(backend.publication_puts.load(Ordering::SeqCst), 0);
    recovered.release().await?;
    Ok(())
}
