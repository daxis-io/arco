use super::*;
use crate::orchestration::compactor::pointer::{DecodedPointer, LogicalPointer, ReadPointer, read};
use crate::orchestration_manifest_pointer_path;
use axum::response::IntoResponse as _;
use sha2::Digest as _;

fn fixture() -> (Arc<FaultBackend>, WorkerPull, WorkerPull) {
    let backend =
        Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())).with_bound_pointer_reads());
    let clock = ManualClock::new();
    let first = clock.attach(
        WorkerPull::new(backend.scope(), config())
            .unwrap()
            .with_pointer_takeover_fence(),
    );
    let second = clock.attach(
        WorkerPull::new(backend.scope(), config())
            .unwrap()
            .with_pointer_takeover_fence(),
    );
    (backend, first, second)
}

pub(super) fn lock(storage: &ScopedStorage) -> DistributedLock<dyn StorageBackend> {
    DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    )
    .with_acquisition_identity()
}

pub(super) async fn current(storage: &ScopedStorage) -> (DecodedPointer, String) {
    let observed = read(storage, ReadPointer::Claim).await.unwrap();
    (observed.decoded, observed.physical_version.unwrap())
}

async fn expire_lease(backend: &FaultBackend) {
    let path = orchestration_compaction_lock_path();
    let (bytes, meta) = backend
        .inner
        .get_bounded_with_meta(path, 4096)
        .await
        .unwrap();
    let mut lease: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(lease["acquisitionId"].is_string());
    lease["expiresAt"] = serde_json::json!(DateTime::<Utc>::UNIX_EPOCH);
    assert!(matches!(
        backend
            .put(
                path,
                serde_json::to_vec(&lease).unwrap().into(),
                WritePrecondition::MatchesVersion(meta.version)
            )
            .await
            .unwrap(),
        WriteResult::Success { .. },
    ));
}

fn assert_precondition(result: &PullResult<String>, expected: &str) {
    assert!(
        matches!(result, Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message }))) if message == expected),
        "{result:?}"
    );
}

#[tokio::test]
async fn pointer_takeover_fences_delayed_worker_pull_put() {
    Box::pin(assert_delayed_put_loses(false)).await;
}

#[tokio::test]
async fn pointer_takeover_recovers_high_floor_after_lock_deletion() {
    Box::pin(assert_delayed_put_loses(true)).await;
}

#[tokio::test]
async fn pointer_takeover_floor_seed_cannot_replace_a_concurrent_live_lease() {
    let (backend, host, _) = fixture();
    let path = orchestration_compaction_lock_path();
    let high = LockInfo::new("prior-holder", Duration::ZERO, 41_000);
    backend
        .put(
            path,
            serde_json::to_vec(&high).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let stable = plan("stable", 1);
    let revision = host.accept_plan(&stable).await.unwrap();
    let (previous, version) = current(&host.storage).await;
    backend.delete(path).await.unwrap();

    let lock = lock(&host.storage);
    backend.arm(Fault::PauseLockFloor);
    let (late, concurrent) = tokio::join!(host.accept_plan(&stable), async {
        tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
            .await
            .unwrap();
        let concurrent = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
        backend.resume.notify_one();
        concurrent
    });
    assert_precondition(&late, "orchestration lock changed during floor recovery");
    assert!(
        lock.is_current_acquisition(1, concurrent.acquisition_id().unwrap())
            .await
            .unwrap()
    );
    assert_eq!(current(&host.storage).await.1, version);
    concurrent.release().await.unwrap();

    backend.take_lock_acquisitions();
    assert_eq!(host.accept_plan(&stable).await.unwrap(), revision);
    assert_eq!(backend.take_lock_acquisitions(), 1);
    let (recovered, changed_version) = current(&host.storage).await;
    assert_eq!(recovered.logical_bytes, previous.logical_bytes);
    assert_eq!(recovered.claim().unwrap().0.get(), 41_002);
    assert_ne!(changed_version, version);
}

#[tokio::test]
async fn durable_wake_draft_takes_pointer_claims_across_lock_record_loss() {
    let backend =
        Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())).with_bound_pointer_reads());
    // A direct Flow caller enables durable wakes without asking for the takeover fence.
    let host = WorkerPull::new(backend.scope(), config())
        .unwrap()
        .with_durable_wake_draft();
    assert!(host.pointer_claims_enabled());

    let path = orchestration_compaction_lock_path();
    let high = LockInfo::new("prior-holder", Duration::ZERO, 41_000);
    backend
        .put(
            path,
            serde_json::to_vec(&high).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    host.accept_plan(&plan("first", 1)).await.unwrap();
    let (first, _) = current(&host.storage).await;
    let first_fence = first.claim().unwrap().0.get();
    assert_eq!(first_fence, 41_001);
    let first_id = first.selected().unwrap().manifest_id.clone();

    // A lost lock record would restart the fence, and with it the manifest ID. The claim
    // floor keeps the next proposal above every claimed one, so no ID is reissued.
    backend.delete(path).await.unwrap();
    host.accept_plan(&plan("second", 1)).await.unwrap();
    let (second, _) = current(&host.storage).await;
    assert!(second.claim().unwrap().0.get() > first_fence);
    let second_id = second.selected().unwrap().manifest_id.clone();
    assert!(second_id > first_id, "{second_id} must follow {first_id}");

    // Both acceptances carry their wake and a selection proof under the claimed fences.
    // The pointer is claimed, so read the selected manifest through the claim-aware path.
    let selected = host
        .compactor
        .manifest_for_pointer(&second.logical)
        .await
        .unwrap();
    assert_eq!(selected.manifest_id, second_id);
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.accepted_runs.len(), 2);
    assert!(
        authority
            .accepted_runs
            .values()
            .all(|identity| identity.wake_marked && identity.wake.is_some())
    );
    assert_eq!(authority.wake_selections.len(), 2);
}

async fn assert_delayed_put_loses(delete_lock: bool) {
    let (backend, first, second) = fixture();
    if delete_lock {
        let high = LockInfo::new("prior-holder", Duration::ZERO, 41_000);
        backend
            .put(
                orchestration_compaction_lock_path(),
                serde_json::to_vec(&high).unwrap().into(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
    }
    let stable = plan("stable", 1);
    first.accept_plan(&stable).await.unwrap();
    let grant = grant(first.claim("left", "first").await.unwrap());
    let (selected, _) = first.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.receipts["first"].generation, grant.generation);
    backend.take_lock_acquisitions();

    backend.arm(Fault::ArmPausePublication);
    let abandoned = plan("abandoned", 1);
    let (late, winner_version) = tokio::join!(first.accept_plan(&abandoned), async {
        tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
            .await
            .unwrap();
        // This is A's actual final PUT, with the bytes and CAS token it already chose.
        let (path, candidate, condition) = backend.delayed_put.lock().unwrap().take().unwrap();
        let (before, before_version) = current(&first.storage).await;
        let before_digest = Sha256::digest(
            first
                .storage
                .get_raw(orchestration_manifest_pointer_path())
                .await
                .unwrap(),
        );
        assert!(path.ends_with(orchestration_manifest_pointer_path()));
        assert_eq!(
            path,
            first
                .storage
                .head_raw(orchestration_manifest_pointer_path())
                .await
                .unwrap()
                .unwrap()
                .path
        );
        let proposed = crate::orchestration::compactor::pointer::decode(candidate).unwrap();
        assert_eq!(proposed.claim(), before.claim());
        assert_ne!(proposed.logical_bytes, before.logical_bytes);
        assert!(
            matches!(condition, WritePrecondition::MatchesVersion(version) if version == before_version)
        );

        let predecessor = before.claim().unwrap().0.get();
        if delete_lock {
            assert!(predecessor > 41_000);
            backend
                .delete(orchestration_compaction_lock_path())
                .await
                .unwrap();
        } else {
            lock(&second.storage).force_break().await.unwrap();
        }
        assert_eq!(
            second.accept_plan(&stable).await.unwrap(),
            selected.revision_ulid
        );

        let (after, after_version) = current(&second.storage).await;
        assert_eq!(after.claim().unwrap().0.get(), predecessor + 1);
        assert_eq!(after.logical_bytes, before.logical_bytes);
        assert_ne!(after.claim(), before.claim());
        assert_ne!(after_version, before_version);
        assert_ne!(
            Sha256::digest(
                second
                    .storage
                    .get_raw(orchestration_manifest_pointer_path())
                    .await
                    .unwrap()
            ),
            before_digest,
        );
        assert_eq!(after.selected().unwrap().manifest_id, selected.manifest_id);
        assert_eq!(after.selected().unwrap().epoch, selected.epoch);
        let visible = second.compactor.load_current_manifest_only().await.unwrap();
        assert_eq!(visible.revision_ulid, selected.revision_ulid);
        assert_eq!(
            visible.previous_manifest_path,
            selected.previous_manifest_path
        );
        assert_eq!(
            serde_json::to_value(&visible.watermarks).unwrap(),
            serde_json::to_value(&selected.watermarks).unwrap()
        );
        assert_eq!(visible.worker_pull.unwrap().receipts, authority.receipts);

        backend.resume.notify_one();
        (before_version, after_version)
    });
    assert_precondition(&late, PULL_RECHECK);
    assert_eq!(backend.take_lock_acquisitions(), 2);
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().last().unwrap(),
        (WritePrecondition::MatchesVersion(expected), WriteResult::PreconditionFailed { current_version })
            if expected == &winner_version.0 && current_version == &winner_version.1
    ));
    let (visible, fold) = second.compactor.load_state().await.unwrap();
    assert_eq!(visible.revision_ulid, selected.revision_ulid);
    let state = visible.worker_pull.unwrap();
    assert_eq!(state.receipts, authority.receipts);
    assert!(!state.accepted_runs.contains_key("abandoned"));
    assert!(!fold.runs.contains_key("abandoned"));
}

#[tokio::test]
async fn pointer_takeover_orders_a_publication_that_lands_before_the_claim() {
    let (backend, first, second) = fixture();
    first.accept_plan(&plan("stable", 1)).await.unwrap();
    backend.arm(Fault::ArmPausePublication);
    let candidate = plan("already-landed", 1);
    let (late, next) = tokio::join!(first.accept_plan(&candidate), async {
        backend.arrived.notified().await;
        let next_lock = lock(&second.storage);
        next_lock.force_break().await.unwrap();
        let next = next_lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
        backend.resume.notify_one();
        next
    });
    // A's PUT won before B claimed, but A already lost its lock and cannot acknowledge.
    assert_precondition(&late, "orchestration lease acquisition is no longer live");
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().last(),
        Some((_, WriteResult::Success { .. }))
    ));
    let (prior, prior_version) = current(&second.storage).await;
    let claimed = ClaimedPointer::acquire(&second.storage, &next)
        .await
        .unwrap();
    assert_eq!(claimed.decoded.logical_bytes, prior.logical_bytes);
    assert_ne!(claimed.version, prior_version);
    let (_, fold) = second.compactor.load_state().await.unwrap();
    assert!(fold.runs.contains_key("already-landed"));
    next.release().await.unwrap();
}

#[tokio::test]
async fn pointer_takeover_refuses_old_acknowledgement_even_when_batch_is_visible() {
    let (backend, first, second) = fixture();
    first.accept_plan(&plan("stable", 1)).await.unwrap();
    backend.arm(Fault::ArmPausePublicationAck);
    let candidate = plan("published", 1);
    let (late, selected) = tokio::join!(first.accept_plan(&candidate), async {
        backend.arrived.notified().await;
        let (published, old_version) = current(&first.storage).await;
        lock(&second.storage).force_break().await.unwrap();
        let revision = second.accept_plan(&candidate).await.unwrap();
        let (claimed, new_version) = current(&second.storage).await;
        assert_eq!(published.logical_bytes, claimed.logical_bytes);
        assert_ne!(new_version, old_version);
        backend.resume.notify_one();
        revision
    });
    assert_precondition(
        &late,
        "orchestration pointer no longer matches the pinned claim",
    );
    assert_eq!(
        second
            .compactor
            .load_current_manifest_only()
            .await
            .unwrap()
            .revision_ulid,
        selected
    );
}

#[tokio::test]
async fn pointer_takeover_pending_resume_renewal_and_recreated_sequence() {
    let (backend, host, _) = fixture();
    let lock = lock(&host.storage);
    let mut first = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    let (pending, original_version) = current(&host.storage).await;
    assert!(matches!(pending.logical, LogicalPointer::Pending));

    {
        let claimed = ClaimedPointer::acquire(&host.storage, &first)
            .await
            .unwrap();
        assert_eq!(claimed.decoded.logical_bytes, pending.logical_bytes);
        assert_ne!(claimed.version, original_version);
        assert!(host.compactor.visible_manifest().await.unwrap().is_none());
    }
    let (_, claimed_version) = current(&host.storage).await;
    first.extend(Duration::from_secs(5)).await.unwrap();
    let cached = ClaimedPointer::acquire(&host.storage, &first)
        .await
        .unwrap();
    assert_eq!(cached.version, claimed_version);
    assert_eq!(backend.pointer_writes.lock().unwrap().len(), 1);

    backend
        .delete(orchestration_compaction_lock_path())
        .await
        .unwrap();
    let recreated = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    assert_eq!(
        first.fencing_token().sequence(),
        recreated.fencing_token().sequence()
    );
    assert_ne!(first.acquisition_id(), recreated.acquisition_id());
    assert!(
        ClaimedPointer::acquire(&host.storage, &recreated)
            .await
            .is_err()
    );
    assert!(cached.verify(&host.storage, &cached.version).await.is_err());
    recreated.release().await.unwrap();

    let next = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    let replacement = ClaimedPointer::acquire(&host.storage, &next).await.unwrap();
    assert_ne!(replacement.version, claimed_version);
    assert!(cached.verify(&host.storage, &cached.version).await.is_err());
    assert!(
        cached
            .verify(&host.storage, &replacement.version)
            .await
            .is_err()
    );
    assert!(
        ClaimedPointer::acquire(&host.storage, &first)
            .await
            .is_err()
    );
    next.release().await.unwrap();

    host.accept_plan(&plan("initial", 1)).await.unwrap();
    let (selected, _) = current(&host.storage).await;
    assert!(selected.selected().unwrap().parent_pointer_hash.is_none());
}

#[tokio::test]
async fn pointer_takeover_hashes_exact_historical_parent_bytes() {
    let (backend, first, second) = fixture();
    let high = LockInfo::new("historical-holder", Duration::ZERO, 1000);
    backend
        .put(
            orchestration_compaction_lock_path(),
            serde_json::to_vec(&high).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let legacy = WorkerPull::new(first.storage.clone(), config()).unwrap();
    let raw_plan = plan("raw", 1);
    legacy.accept_plan(&raw_plan).await.unwrap();
    let path = orchestration_manifest_pointer_path();
    let raw = first.storage.get_raw(path).await.unwrap();
    let historical = Bytes::from([b" \r\n".as_slice(), &raw, b"\t"].concat());
    first
        .storage
        .put_raw(path, historical.clone(), WritePrecondition::None)
        .await
        .unwrap();

    // A recreated lease starts below the already published epoch and cannot claim it.
    backend
        .delete(orchestration_compaction_lock_path())
        .await
        .unwrap();
    let below_floor = lock(&first.storage)
        .acquire(DEFAULT_LOCK_TTL, 1)
        .await
        .unwrap();
    assert!(matches!(
        ClaimedPointer::acquire(&first.storage, &below_floor).await,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message == "orchestration lease did not advance the pointer claim"
    ));
    assert_precondition(
        &first.accept_plan(&raw_plan).await,
        "orchestration lock is live below the pointer claim floor",
    );
    assert_eq!(first.storage.get_raw(path).await.unwrap(), historical);

    expire_lease(&backend).await;
    first.accept_plan(&raw_plan).await.unwrap();
    let (claimed, _) = current(&first.storage).await;
    assert_eq!(claimed.logical_bytes, historical);
    assert_eq!(claimed.claim().unwrap().0.get(), 1002);
    assert!(legacy.advance().await.is_err());
    assert!(legacy.compactor.compact_events(vec![]).await.is_err());

    second.accept_plan(&plan("next", 1)).await.unwrap();
    let (next, _) = current(&second.storage).await;
    assert_eq!(
        next.selected().unwrap().parent_pointer_hash,
        Some(format!("sha256:{:x}", Sha256::digest(&historical)))
    );
}

#[tokio::test]
async fn pointer_takeover_refuses_expired_identity_without_replacement() {
    let (backend, host, _) = fixture();
    let lock = lock(&host.storage);
    let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    let sequence = guard.fencing_token().sequence();
    let id = guard.acquisition_id().unwrap();
    assert!(lock.is_current_acquisition(sequence, id).await.unwrap());
    expire_lease(&backend).await;
    assert!(!lock.is_current_acquisition(sequence, id).await.unwrap());
    assert!(matches!(
        ClaimedPointer::acquire(&host.storage, &guard).await,
        Err(Error::Core(arco_core::Error::PreconditionFailed { message }))
            if message == "orchestration lease acquisition is no longer live"
    ));
    assert!(backend.pointer_writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn pointer_takeover_checks_expiry_at_publication_and_acknowledgement() {
    for fault in [Fault::PausePreparedSnapshot, Fault::ArmPausePublicationAck] {
        let (backend, host, _) = fixture();
        host.accept_plan(&plan("stable", 1)).await.unwrap();
        backend.arm(fault);
        let candidate = plan("expires", 1);
        let (late, paused_version) = tokio::join!(host.accept_plan(&candidate), async {
            tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
                .await
                .unwrap();
            let (_, version) = current(&host.storage).await;
            expire_lease(&backend).await;
            backend.resume.notify_one();
            version
        });
        let (_, version) = current(&host.storage).await;
        assert_eq!(version, paused_version);
        let (_, fold) = host.compactor.load_state().await.unwrap();
        match fault {
            Fault::PausePreparedSnapshot => {
                assert!(
                    matches!(
                        &late, Err(PullError::Authority(Error::Core(arco_core::Error::Storage { message, .. })))
                            if message.ends_with("orchestration lease acquisition is no longer live")
                    ),
                    "{late:?}"
                );
                assert!(!fold.runs.contains_key("expires"));
            }
            Fault::ArmPausePublicationAck => {
                assert_precondition(&late, "orchestration lease acquisition is no longer live");
                assert!(fold.runs.contains_key("expires"));
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn pointer_takeover_native_delta_finish_recovers_and_replays() {
    let (backend, host, _) = fixture();
    let table = "9122e377-55dd-4a31-9e54-3e37bb2e5a0b";
    let clock = ManualClock::new();
    let host = clock.attach(host.with_native_delta_table(table.into()));
    let (_, intent) = Box::pin(select_replacement_native_intent(&host, &clock, table)).await;
    clock.jump(60);
    backend
        .delete(orchestration_compaction_lock_path())
        .await
        .unwrap();
    let log = DeltaLogIdentity {
        version: 1,
        path: "delta/1.json".into(),
        object_version: "log-version".into(),
        etag: Some("log-etag".into()),
        sha256: "b".repeat(64),
    };
    let receipt = host.finish_native_delta(&intent, &log).await.unwrap();
    let (published, version) = current(&host.storage).await;
    assert_eq!(
        host.finish_native_delta(&intent, &log).await.unwrap(),
        receipt
    );
    let (replayed, new_version) = current(&host.storage).await;
    assert_eq!(replayed.logical_bytes, published.logical_bytes);
    assert_ne!(new_version, version);
    assert!(host.pending_native_delta().await.unwrap().is_none());
    let selected = host.compactor.load_current_manifest_only().await.unwrap();
    assert_eq!(selected.worker_pull.unwrap().permits, [None]);
}

#[tokio::test]
async fn pointer_takeover_reconciles_own_lost_reply_and_rejects_a_newer_claim() {
    let (backend, first, second) = fixture();
    let stable = plan("stable", 1);
    first.accept_plan(&stable).await.unwrap();
    let initial = backend.pointer_writes.lock().unwrap().len();
    backend.arm(Fault::After);
    let stable_revision = first.accept_plan(&stable).await.unwrap();
    assert_eq!(backend.pointer_writes.lock().unwrap().len(), initial + 1);

    backend.arm(Fault::PauseLostClaimReply);
    let (late, winner) = tokio::join!(first.accept_plan(&stable), async {
        backend.arrived.notified().await;
        lock(&second.storage).force_break().await.unwrap();
        let result = second.accept_plan(&stable).await.unwrap();
        backend.resume.notify_one();
        result
    });
    assert!(late.is_err());
    assert_eq!(winner, stable_revision);
    assert_eq!(backend.pointer_writes.lock().unwrap().len(), initial + 3);
}

#[tokio::test]
async fn pointer_takeover_refuses_missing_unsupported_and_unusable_tokens() {
    let (backend, host, _) = fixture();
    let path = orchestration_manifest_pointer_path();
    backend.arm(Fault::UnchangedClaimToken);
    assert!(host.advance().await.is_err());
    assert_eq!(backend.pointer_writes.lock().unwrap().len(), 1);
    assert!(host.compactor.visible_manifest().await.unwrap().is_none());

    backend.pointer_writes.lock().unwrap().clear();
    host.storage.delete(path).await.unwrap();
    let error = host.advance().await.unwrap_err();
    assert!(error.missing_manifest_pointer_message().is_some());
    assert!(backend.pointer_writes.lock().unwrap().is_empty());
    assert!(host.storage.head_raw(path).await.unwrap().is_none());

    for blank_pointer_token in [false, true] {
        let mut backend = FaultBackend::new(Arc::new(MemoryBackend::new()));
        backend.bind_pointer_reads = blank_pointer_token;
        backend.blank_pointer_token = blank_pointer_token;
        let backend = Arc::new(backend);
        let host = WorkerPull::new(backend.scope(), config())
            .unwrap()
            .with_pointer_takeover_fence();
        assert!(host.advance().await.is_err());
        assert!(backend.pointer_writes.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn pointer_takeover_refuses_exhausted_lease_and_keeps_ambiguous_acquisition_held() {
    let (backend, host, _) = fixture();
    let lock_path = orchestration_compaction_lock_path();
    backend.arm(Fault::LoseLockAcquisitionReply);
    assert!(host.advance().await.is_err());
    assert!(lock(&host.storage).is_locked().await.unwrap());
    assert_eq!(backend.take_lock_acquisitions(), 1);
    assert!(backend.pointer_writes.lock().unwrap().is_empty());

    let exhausted = LockInfo::new("exhausted", Duration::ZERO, u64::MAX);
    backend
        .put(
            lock_path,
            serde_json::to_vec(&exhausted).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        host.advance()
            .await
            .unwrap_err()
            .to_string()
            .contains("sequence exhausted")
    );
    assert!(backend.pointer_writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn pointer_takeover_stale_advance_loses_to_a_winning_claim_publication() {
    let (backend, first, second) = fixture();
    first.accept_plan(&plan("ready", 1)).await.unwrap();
    let (before_state, _) = first.compactor.load_state().await.unwrap();
    let before_watermarks = serde_json::to_value(&before_state.watermarks).unwrap();
    let (before, before_version) = current(&first.storage).await;
    backend.take_lock_acquisitions();

    backend.arm(Fault::ArmPausePublication);
    let (late, winner) = tokio::join!(first.advance(), async {
        tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
            .await
            .unwrap();
        // The stale advance's final selected-pointer PUT, with the candidate and CAS it chose.
        let (path, candidate, condition) = backend.delayed_put.lock().unwrap().take().unwrap();
        assert!(path.ends_with(orchestration_manifest_pointer_path()));
        // The advance's own lock acquisition claims the pointer first, so its CAS is conditional
        // on the version observed at the pause, not the pre-advance version.
        let (_, paused_version) = current(&first.storage).await;
        assert_ne!(paused_version, before_version);
        assert!(
            matches!(condition, WritePrecondition::MatchesVersion(version) if version == paused_version)
        );
        let proposed = crate::orchestration::compactor::pointer::decode(candidate).unwrap();
        assert_ne!(proposed.logical_bytes, before.logical_bytes);

        // The winner takes the fence over the paused writer, then commits a distinct revision
        // with a claimed receipt and advanced watermarks.
        lock(&second.storage).force_break().await.unwrap();
        second.accept_plan(&plan("winner", 1)).await.unwrap();
        // "winner" is only the request ID. The claim's recovery publication dispatches every
        // admitted ready task, then grants the oldest eligible row, which may be the original
        // "ready" dispatch. The receipt must bind to whichever row the grant names.
        let granted = grant(second.claim("right", "winner").await.unwrap());
        let (winning, winning_fold) = second.compactor.load_state().await.unwrap();
        let (_, winning_pointer_version) = current(&second.storage).await;
        assert_ne!(winning.revision_ulid, before_state.revision_ulid);
        let winning_watermarks = serde_json::to_value(&winning.watermarks).unwrap();
        assert_ne!(winning_watermarks, before_watermarks);
        let winning_authority = winning.worker_pull.as_ref().unwrap();
        assert!(winning_authority.accepted_runs.contains_key("winner"));
        let winning_receipt = winning_authority.receipts.get("winner").unwrap();
        assert_eq!(winning_receipt.dispatch.run_id, granted.envelope.run_id);
        assert!(matches!(
            granted.envelope.run_id.as_str(),
            "ready" | "winner"
        ));
        // The newly admitted run's own dispatch is selected before the stale write resumes.
        // A selected outbox that held only the original ready dispatch fails the exact-one check.
        let admitted: Vec<_> = winning_fold
            .dispatch_outbox
            .values()
            .filter(|row| row.run_id == "winner" && row.task_key == "task-000")
            .collect();
        assert_eq!(admitted.len(), 1);
        let ready: Vec<_> = winning_fold
            .dispatch_outbox
            .values()
            .filter(|row| row.run_id == "ready" && row.task_key == "task-000")
            .collect();
        assert_eq!(ready.len(), 1);
        assert_ne!(admitted[0].dispatch_id, ready[0].dispatch_id);
        // Full selected rows and receipts, keyed for deterministic ordering, not just counts.
        let winning_outbox: BTreeMap<String, Value> = winning_fold
            .dispatch_outbox
            .iter()
            .map(|(id, row)| (id.clone(), serde_json::to_value(row).unwrap()))
            .collect();
        let winning_receipts = serde_json::to_value(&winning_authority.receipts).unwrap();
        let winning_revision = winning.revision_ulid.clone();
        let granted_run = granted.envelope.run_id.clone();
        // Discard the winner's lock traffic so the post-resume count isolates the stale writer.
        backend.take_lock_acquisitions();

        backend.resume.notify_one();
        (
            paused_version,
            winning_revision,
            winning_pointer_version,
            winning_watermarks,
            winning_receipts,
            winning_outbox,
            granted_run,
        )
    });
    let (
        paused_version,
        winning_revision,
        winning_pointer_version,
        winning_watermarks,
        winning_receipts,
        winning_outbox,
        granted_run,
    ) = winner;

    // The stale advance fails closed with PULL_RECHECK and does not re-decide or reacquire.
    assert!(matches!(
        late,
        Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message })))
            if message == PULL_RECHECK
    ));
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().last().unwrap(),
        (WritePrecondition::MatchesVersion(expected), WriteResult::PreconditionFailed { current_version })
            if expected == &paused_version && current_version == &winning_pointer_version
    ));
    assert_eq!(backend.take_lock_acquisitions(), 0);

    // The winning pointer, revision, receipt map, watermarks, and full selected outbox survive
    // the stale write unchanged.
    let (visible, fold) = second.compactor.load_state().await.unwrap();
    assert_eq!(current(&second.storage).await.1, winning_pointer_version);
    assert_eq!(visible.revision_ulid, winning_revision);
    assert_eq!(
        serde_json::to_value(&visible.watermarks).unwrap(),
        winning_watermarks
    );
    let authority = visible.worker_pull.as_ref().unwrap();
    assert_eq!(
        serde_json::to_value(&authority.receipts).unwrap(),
        winning_receipts
    );
    assert_eq!(
        authority.receipts.get("winner").unwrap().dispatch.run_id,
        granted_run
    );
    let visible_outbox: BTreeMap<String, Value> = fold
        .dispatch_outbox
        .iter()
        .map(|(id, row)| (id.clone(), serde_json::to_value(row).unwrap()))
        .collect();
    assert_eq!(visible_outbox, winning_outbox);
    assert!(
        visible_outbox
            .values()
            .any(|row| row["run_id"] == "winner" && row["task_key"] == "task-000")
    );
}

#[tokio::test]
async fn claimed_worker_pull_selection_refuses_push_before_claim() {
    let (_, host, _) = fixture();
    host.accept_plan(&plan("pull-only", 1)).await.unwrap();
    let storage = &host.storage;
    let compactor =
        MicroCompactor::new(storage.clone()).with_delta_tombstones(DeltaTombstoneMode::Emit);
    let path = orchestration_manifest_pointer_path();
    let (before, meta) = storage
        .get_bounded_with_meta(path, usize::MAX)
        .await
        .unwrap();
    assert!(matches!(
        compactor.acquire_push_compaction_lease().await,
        Err(Error::Configuration { message }) if message == "worker pull owns compaction for this workspace"
    ));

    let guard = lock(storage).acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    assert!(matches!(
        compactor.compact_events_claimed_requiring(Vec::new(), &BTreeSet::new(), &guard).await,
        Err(Error::Configuration { message }) if message == "worker pull owns compaction for this workspace"
    ));
    let (after, after_meta) = storage
        .get_bounded_with_meta(path, usize::MAX)
        .await
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(after_meta.version, meta.version);
    guard.release().await.unwrap();
}

#[tokio::test]
async fn pointer_takeover_refuses_a_protected_manifest_before_it_claims() {
    let (backend, host, second) = fixture();
    let stable = plan("stable", 1);
    host.accept_plan(&stable).await.unwrap();
    let pointer = orchestration_manifest_pointer_path();
    let (selected, version) = current(&host.storage).await;
    let LogicalPointer::Selected(logical) = &selected.logical else {
        panic!("no manifest is selected");
    };
    let stored = host.storage.get_raw(&logical.manifest_path).await.unwrap();
    let mut manifest: Value = serde_json::from_slice(&stored).unwrap();
    manifest["protected_origin_id"] = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
    host.storage
        .put_raw(
            &logical.manifest_path,
            manifest.to_string().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let bytes = host.storage.get_raw(pointer).await.unwrap();
    backend.pointer_writes.lock().unwrap().clear();

    let refusals = [
        host.accept_plan(&stable).await.map(drop),
        host.accept_plan(&plan("later", 1)).await.map(drop),
        host.advance().await.map(drop),
        second.advance().await.map(drop),
    ];
    for refusal in refusals {
        let error = refusal.expect_err("changed a protected workspace");
        assert!(
            matches!(
                &error,
                PullError::Authority(Error::ProtectedWorkspace { .. })
            ),
            "{error:?}"
        );
        // 503 would ask the worker to retry for ever.
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["code"], crate::error::PROTECTED_WORKSPACE_CODE);
    }
    assert!(backend.pointer_writes.lock().unwrap().is_empty());
    assert_eq!(host.storage.get_raw(pointer).await.unwrap(), bytes);
    assert_eq!(current(&host.storage).await.1, version);
}

#[tokio::test]
async fn pointer_takeover_reads_the_manifest_once_and_before_the_claim() {
    let (backend, host, _) = fixture();
    host.accept_plan(&plan("stable", 1)).await.unwrap();
    let guard = lock(&host.storage)
        .acquire(DEFAULT_LOCK_TTL, 1)
        .await
        .unwrap();
    backend.take_authority_calls();

    let (claim, manifest) = host.claim_pointer(&guard).await.unwrap();
    assert_eq!(
        backend.take_authority_calls(),
        [
            "read pointer",
            "read manifest",
            "write pointer",
            "read pointer"
        ]
    );
    let revision = manifest.revision_ulid.clone();
    let (loaded, fold) = Box::pin(host.load_locked_projection(None, Some((&claim, manifest))))
        .await
        .unwrap();
    // The claim's manifest is used again, so only the claim itself is checked.
    assert_eq!(backend.take_authority_calls(), ["read pointer"]);
    assert_eq!(loaded.revision_ulid, revision);
    assert!(fold.runs.contains_key("stable"));
    guard.release().await.unwrap();
}
