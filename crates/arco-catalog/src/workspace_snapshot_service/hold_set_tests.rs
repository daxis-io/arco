//! A bounded snapshot that is refused or interrupted must not keep the retention lock.
#![allow(clippy::unwrap_used, clippy::panic, reason = "test assertions")]

use std::sync::Arc;

use arco_core::{DistributedLock, ScopedStorage};
use bytes::Bytes;
use chrono::{Duration, Utc};
use serde_json::Value;

use super::*;
use crate::managed_delta_holds::tests::workspace::{
    Probe, State, enrolled_r2, never_enrolled, plain, root_vector, witnessed,
};
use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
use crate::state_store::{
    ArcoStateTxn as _, ControlMvpStateStore, DurableAuthorityBinding, StateScope, TxnOptions,
};

#[derive(Debug)]
struct Nothing;

#[async_trait]
impl ProjectionWatermarkProvider for Nothing {
    async fn capture(&self, _: &DomainAuthorityReference) -> Result<ProjectionWatermarkCut> {
        ProjectionWatermarkCut::new(vec![], vec![], vec![])
    }
    async fn capture_bounded(
        &self,
        authority: &DomainAuthorityReference,
        _: &mut WorkspaceCaptureIo<'_>,
    ) -> Result<ProjectionWatermarkCut> {
        ProjectionWatermarkProvider::capture(self, authority).await
    }
}

#[async_trait]
impl EventArchiveProvider for Nothing {
    async fn capture(&self, authority: &DomainAuthorityReference) -> Result<EventArchiveCapture> {
        EventArchiveCapture::new(DomainEventArchive::empty(authority.domain())?, vec![])
    }
    async fn capture_bounded(
        &self,
        authority: &DomainAuthorityReference,
        _: &mut WorkspaceCaptureIo<'_>,
    ) -> Result<EventArchiveCapture> {
        EventArchiveProvider::capture(self, authority).await
    }
}

/// A workspace with one bounded domain in this hold state.
struct Fixture {
    backend: Arc<Probe>,
    storage: ScopedStorage,
    service: WorkspaceSnapshotService,
}

impl Fixture {
    async fn new(state: &State) -> Self {
        let (backend, storage) = Probe::workspace();
        let scope = StateScope::new("tenant", "workspace", "catalog");
        let store = ControlMvpStateStore::new_synthetic_bounded(storage.clone(), scope.clone())
            .unwrap()
            .with_durable_authority_binding(DurableAuthorityBinding::new([41; 32]));
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        txn.set_logical_operation("hold-set", "test", &"ab".repeat(32))
            .unwrap();
        txn.put(b"key", Bytes::from_static(b"value")).await.unwrap();
        txn.commit_v2().await.unwrap();
        let store = Arc::new(store);
        let (nothing, archive) = (Arc::new(Nothing), Arc::new(Nothing));
        let binding =
            WorkspaceDomainBinding::new(scope, store.clone(), store, nothing, archive).unwrap();
        let scope = WorkspaceScope::new("tenant", "workspace").unwrap();
        let registry = WorkspaceDomainRegistry::new(scope, vec![binding]).unwrap();
        let service = WorkspaceSnapshotService::new(storage.clone(), registry).unwrap();
        state.install(&storage).await;
        Self {
            backend,
            storage,
            service,
        }
    }

    async fn create(&self) -> Result<WorkspaceSnapshot> {
        let now = Utc::now();
        let request = CreateWorkspaceSnapshotRequest::new(
            "snap_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "pin_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            now,
            now + Duration::days(2),
            None,
        )
        .unwrap();
        self.service.create_snapshot(&request).await
    }

    /// One attempt without a wait, so a lock that only its lease would free is an error.
    async fn assert_unlocked(&self, case: &str) {
        let guard = DistributedLock::new(Arc::new(self.storage.clone()), RETENTION_GC_LOCK_PATH)
            .acquire(RETENTION_GC_LOCK_TTL, 1)
            .await
            .unwrap_or_else(|error| panic!("{case}: the lock is still held: {error}"));
        guard.release().await.unwrap();
    }
}

fn sound() -> State {
    enrolled_r2(root_vector("03-renewed.json"))
}

fn at_floor() -> State {
    let state = sound();
    let enrollment: Value = serde_json::from_slice(state.enrollment().unwrap()).unwrap();
    let floor = enrollment.get("epoch_floor").unwrap().as_u64().unwrap();
    state.with_epoch(witnessed(floor, &root_vector("03-renewed.json")))
}

#[tokio::test]
async fn a_bounded_snapshot_keeps_the_hold_set() {
    for state in [never_enrolled().remove(1), sound()] {
        let fixture = Fixture::new(&state).await;
        fixture.create().await.unwrap();
        fixture.assert_unlocked("created").await;
    }
}

#[tokio::test]
async fn a_refused_claim_of_a_bounded_snapshot_releases_the_lock() {
    for (state, denied, refusal) in [
        (at_floor(), None, "belongs to another enrollment"),
        (sound(), Some("enrollment"), "denied"),
        (never_enrolled().remove(1), Some("enrollment"), "denied"),
        (never_enrolled().remove(2), None, "already in flight"),
    ] {
        let case = format!("{refusal}, denied {denied:?}");
        let fixture = Fixture::new(&state).await;
        fixture.backend.deny(denied);
        let error = fixture.create().await.unwrap_err().to_string();
        assert!(error.contains(refusal), "{case}: {error}");
        fixture.assert_unlocked(&case).await;
    }
}

/// The release fails too, because another process damaged the lock record.
#[tokio::test]
async fn a_failed_release_does_not_hide_why_the_claim_was_refused() {
    let fixture = Fixture::new(&sound()).await;
    fixture.backend.deny(Some("enrollment"));
    let damaged = vec![(RETENTION_GC_LOCK_PATH, b"damaged".to_vec())];
    fixture.backend.arrive("GET enrollment", damaged);
    let error = fixture.create().await.unwrap_err().to_string();
    assert!(error.contains("denied"), "{error}");
}

/// A foreign epoch arrives before each write of the epoch in turn. The last one is the
/// settlement of a complete snapshot.
#[tokio::test]
async fn a_failed_settlement_of_a_bounded_snapshot_releases_the_lock() {
    let counted = Fixture::new(&never_enrolled().remove(1)).await;
    counted.backend.take();
    counted.create().await.unwrap();
    let requests = counted.backend.take();
    let writes = requests.iter().filter(|request| *request == "PUT epoch");
    let writes = writes.count();
    assert!(writes >= 2, "{requests:?}");
    for write in 0..writes {
        let case = format!("epoch write {write} of {writes}");
        let fixture = Fixture::new(&never_enrolled().remove(1)).await;
        let foreign = vec![(RETENTION_MUTATION_EPOCH_PATH, plain(99, true))];
        fixture.backend.arrive_after(write, "PUT epoch", foreign);
        assert!(fixture.create().await.is_err(), "{case}");
        let epoch = fixture.storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
        assert_eq!(epoch.unwrap(), plain(99, true), "{case}");
        fixture.assert_unlocked(&case).await;
    }
}
