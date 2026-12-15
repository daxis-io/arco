use super::*;
use crate::orchestration::compactor::OrchestrationReconciler;
use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct DelayedPointerBackend {
    inner: MemoryBackend,
    armed: AtomicBool,
    arrived: Notify,
    resume: Notify,
    delayed: Mutex<Option<(String, Bytes, WritePrecondition)>>,
    outcome: Mutex<Option<WriteResult>>,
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
        if path.ends_with(orchestration_manifest_pointer_path())
            && self.armed.load(Ordering::SeqCst)
            && pointer::decode(data.clone()).unwrap().logical_bytes
                != pointer::decode(self.inner.get(path).await?)
                    .unwrap()
                    .logical_bytes
            && self.armed.swap(false, Ordering::SeqCst)
        {
            *self.delayed.lock().unwrap() = Some((path.into(), data.clone(), precondition.clone()));
            self.arrived.notify_one();
            self.resume.notified().await;
            let result = self.inner.put(path, data, precondition).await?;
            *self.outcome.lock().unwrap() = Some(result.clone());
            return Ok(result);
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

async fn expire_lease(storage: &ScopedStorage) -> Result<()> {
    let backend = storage.backend();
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

                expire_lease(&storage).await.unwrap();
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
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message == "claimed push compaction lost the pointer CAS"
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
    expire_lease(&storage).await?;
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
