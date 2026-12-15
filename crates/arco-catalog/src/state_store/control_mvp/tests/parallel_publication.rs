use super::*;
use futures::poll;

fn artifact_paths(store: &ControlMvpStateStore, txn: &ControlMvpTxn) -> Vec<String> {
    [
        store.paths.tx_object(&txn.tx_id),
        store.paths.l0_segment_object(&txn.tx_id),
        store.paths.segment_index(&txn.tx_id),
        store.paths.manifest_object(&txn.manifest_id),
    ]
    .into_iter()
    .map(|path| format!("{}/{path}", store.storage.scope().prefix()))
    .collect()
}

async fn assert_unpublished(
    backend: &PauseCheckpointPutBackend,
    store: &ControlMvpStateStore,
    before: &Bytes,
) {
    assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);
    assert_eq!(
        &store
            .storage
            .get(&store.paths.current_pointer())
            .await
            .unwrap(),
        before
    );
    assert!(store.get(b"new").await.unwrap().is_none());
}

async fn collect_orphans(store: &ControlMvpStateStore) {
    ControlMvpMaintenanceWorker::new(
        store.retention.as_legacy_scoped().unwrap().clone(),
        store.scope.clone(),
    )
    .unwrap()
    .collect_gc_at(Utc::now() + ChronoDuration::days(8), Vec::new())
    .await
    .unwrap();
}

#[cfg(not(feature = "experimental-parallel-publication"))]
#[tokio::test]
async fn parallel_publication_is_serial_by_default_and_stops_after_first_failure() {
    for failure in [false, true] {
        let (backend, store, before, _) = native_head_store().await;
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"new", Bytes::from_static(b"native"))
            .await
            .unwrap();
        let paths = artifact_paths(&store, &txn);
        let mut gates: Vec<_> = paths
            .iter()
            .map(|path| backend.arm_artifact(path.clone()))
            .collect();
        if failure {
            *backend.fail_artifact.lock().unwrap() = Some(paths[0].clone());
        }
        let previous_puts = backend.put_attempts.load(Ordering::SeqCst);
        let mut commit = Box::pin(txn.commit());
        while !gates.is_empty() {
            assert!(poll!(commit.as_mut()).is_pending());
            let (mut reached, release) = gates.remove(0);
            reached.try_recv().unwrap();
            for (reached, _) in &mut gates {
                assert!(reached.try_recv().is_err());
            }
            assert_unpublished(&backend, &store, &before).await;
            release.send(()).unwrap();
            if failure {
                break;
            }
        }
        if failure {
            assert!(commit.await.is_err());
            assert_eq!(
                backend.put_attempts.load(Ordering::SeqCst) - previous_puts,
                1
            );
            assert_unpublished(&backend, &store, &before).await;
            collect_orphans(&store).await;
        } else {
            commit.await.unwrap();
            assert_eq!(
                backend.put_attempts.load(Ordering::SeqCst) - previous_puts,
                5
            );
            assert_eq!(
                store.get(b"new").await.unwrap(),
                Some(Bytes::from_static(b"native"))
            );
        }
    }
}

#[cfg(feature = "experimental-parallel-publication")]
#[tokio::test]
async fn parallel_publication_waits_for_every_artifact_before_head() {
    let (backend, store, before, _) = native_head_store().await;
    let mut txn = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    txn.put(b"new", Bytes::from_static(b"published"))
        .await
        .unwrap();
    let paths = artifact_paths(&store, &txn);
    let mut gates: Vec<_> = paths
        .iter()
        .map(|path| backend.arm_artifact(path.clone()))
        .collect();
    let (mut manifest_reached, manifest_release) = gates.pop().unwrap();
    let previous_puts = backend.put_attempts.load(Ordering::SeqCst);
    let mut commit = Box::pin(txn.commit());
    assert!(poll!(commit.as_mut()).is_pending());
    for (reached, _) in &mut gates {
        assert!(
            reached.try_recv().is_ok(),
            "all three child uploads must start before any completes"
        );
    }
    assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);

    assert!(manifest_reached.try_recv().is_err());
    // The manifest cannot become a young GC root while the index is pending.
    let (_, last) = gates.remove(2);
    for (_, release) in gates {
        release.send(()).unwrap();
    }
    assert!(poll!(commit.as_mut()).is_pending());
    assert_unpublished(&backend, &store, &before).await;
    assert!(backend.inner.head(&paths[3]).await.unwrap().is_none());

    last.send(()).unwrap();
    assert!(poll!(commit.as_mut()).is_pending());
    manifest_reached.try_recv().unwrap();
    assert_unpublished(&backend, &store, &before).await;
    manifest_release.send(()).unwrap();
    commit.await.unwrap();
    assert_eq!(backend.head_puts.load(Ordering::SeqCst), 2);
    assert_eq!(
        backend.put_attempts.load(Ordering::SeqCst) - previous_puts,
        5
    );
    assert_eq!(
        store.get(b"new").await.unwrap(),
        Some(Bytes::from_static(b"published"))
    );
    assert_eq!(
        store.get(b"key").await.unwrap(),
        Some(Bytes::from_static(b"value"))
    );
}

#[cfg(feature = "experimental-parallel-publication")]
#[tokio::test]
async fn parallel_publication_drains_failed_uploads_without_advancing_head() {
    for collision in [false, true] {
        for failed in 0..4 {
            let (backend, store, before, _) = native_head_store().await;
            let mut txn = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            txn.put(b"new", Bytes::from_static(b"unpublished"))
                .await
                .unwrap();
            let paths = artifact_paths(&store, &txn);
            if collision {
                backend
                    .inner
                    .put(
                        &paths[failed],
                        Bytes::from_static(b"different"),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .unwrap();
            } else {
                *backend.fail_artifact.lock().unwrap() = Some(paths[failed].clone());
            }
            let mut gates: Vec<_> = paths
                .iter()
                .map(|path| backend.arm_artifact(path.clone()))
                .collect();
            let (mut manifest_reached, manifest_release) = gates.pop().unwrap();
            let previous_puts = backend.put_attempts.load(Ordering::SeqCst);
            let mut commit = Box::pin(txn.commit());
            assert!(poll!(commit.as_mut()).is_pending());
            for (reached, _) in &mut gates {
                reached.try_recv().unwrap();
            }
            if failed < 3 {
                let (_, fail) = gates.remove(failed);
                fail.send(()).unwrap();
                // A failed upload cannot abandon other requests or reach the manifest.
                assert!(poll!(commit.as_mut()).is_pending());
                assert_eq!(backend.head_puts.load(Ordering::SeqCst), 1);
                for (_, release) in gates {
                    release.send(()).unwrap();
                }
            } else {
                for (_, release) in gates {
                    release.send(()).unwrap();
                }
                assert!(poll!(commit.as_mut()).is_pending());
                manifest_reached.try_recv().unwrap();
                manifest_release.send(()).unwrap();
            }
            assert!(
                commit.await.is_err(),
                "artifact={failed}, collision={collision}"
            );
            assert_eq!(
                backend.put_attempts.load(Ordering::SeqCst) - previous_puts,
                if failed < 3 { 3 } else { 4 }
            );
            assert_unpublished(&backend, &store, &before).await;
            for (position, path) in paths.iter().enumerate() {
                assert_eq!(
                    backend.inner.head(path).await.unwrap().is_some(),
                    (position < 3 && (collision || position != failed))
                        || (position == 3 && failed == 3 && collision)
                );
            }
            // A deliberately preexisting malformed manifest is outside this failure.
            if !(collision && failed == 3) {
                collect_orphans(&store).await;
            }
            // A later attempt uses its own candidates; orphans cannot count as a commit.
            let mut retry = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            retry
                .put(b"new", Bytes::from_static(b"retried"))
                .await
                .unwrap();
            retry.commit().await.unwrap();
            assert_eq!(
                store.get(b"new").await.unwrap(),
                Some(Bytes::from_static(b"retried"))
            );
        }
    }
}

#[cfg(feature = "experimental-parallel-publication")]
#[tokio::test]
async fn parallel_publication_cancellation_does_not_detach_head_publication() {
    for at_manifest in [false, true] {
        let (backend, store, before, _) = native_head_store().await;
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.put(b"new", Bytes::from_static(b"unpublished"))
            .await
            .unwrap();
        let paths = artifact_paths(&store, &txn);
        let mut gates: Vec<_> = paths
            .iter()
            .map(|path| backend.arm_artifact(path.clone()))
            .collect();
        let (mut manifest_reached, manifest_release) = gates.pop().unwrap();
        let mut commit = Box::pin(txn.commit());
        assert!(poll!(commit.as_mut()).is_pending());
        for (reached, _) in &mut gates {
            reached.try_recv().unwrap();
        }
        let pending = if at_manifest {
            for (_, release) in gates {
                release.send(()).unwrap();
            }
            assert!(poll!(commit.as_mut()).is_pending());
            manifest_reached.try_recv().unwrap();
            manifest_release
        } else {
            let (_, pending) = gates.remove(2);
            for (_, release) in gates {
                release.send(()).unwrap();
            }
            pending
        };
        assert!(poll!(commit.as_mut()).is_pending());
        drop(commit);
        assert!(
            pending.send(()).is_err(),
            "the upload must remain owned by the canceled commit"
        );
        assert_unpublished(&backend, &store, &before).await;
        assert!(backend.inner.head(&paths[3]).await.unwrap().is_none());
        collect_orphans(&store).await;
    }
}

#[cfg(feature = "experimental-parallel-publication")]
#[tokio::test]
async fn parallel_publication_still_waits_for_optional_anchor_dependencies() {
    for directory in [false, true] {
        for failure in [false, true] {
            let (backend, store, before, _) = native_head_store().await;
            let store = store.with_checkpoint_interval(NonZeroU64::new(1).unwrap());
            let mut txn = store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap();
            txn.put(b"new", Bytes::from_static(b"anchored"))
                .await
                .unwrap();
            let manifest_path = artifact_paths(&store, &txn).pop().unwrap();
            let state_id = state_segment_id_for_manifest(&txn.manifest_id, 0);
            let relative_path = if directory {
                store.paths.segment_index(&state_id)
            } else {
                store.paths.state_object(&state_id)
            };
            let path = format!("{}/{relative_path}", store.storage.scope().prefix());
            let (mut reached, release) = backend.arm_artifact(path.clone());
            if failure {
                *backend.fail_artifact.lock().unwrap() = Some(path);
            }
            let mut commit = Box::pin(txn.commit());
            assert!(poll!(commit.as_mut()).is_pending());
            reached.try_recv().unwrap();
            assert_unpublished(&backend, &store, &before).await;
            assert!(backend.inner.head(&manifest_path).await.unwrap().is_none());
            release.send(()).unwrap();
            let result = commit.await;
            if failure {
                assert!(result.is_err());
                assert_unpublished(&backend, &store, &before).await;
                assert!(backend.inner.head(&manifest_path).await.unwrap().is_none());
                collect_orphans(&store).await;
            } else {
                result.unwrap();
                assert_eq!(backend.head_puts.load(Ordering::SeqCst), 2);
                assert_eq!(
                    store.get(b"new").await.unwrap(),
                    Some(Bytes::from_static(b"anchored"))
                );
            }
        }
    }
}
