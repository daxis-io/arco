use std::ops::Range;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use arco_core::storage::{MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition};
use arco_core::{Result as CoreResult, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Semaphore;

use super::*;
use crate::state_store::principal_authority::IdentityMutation;
use crate::state_store::{ArcoStateTxn, TxnOptions};

const TENANT: &str = "acme";
const ISSUER: &str = "https://issuer.example";

/// Records every read, and can fail one or hold the next head response.
#[derive(Default)]
struct TestBackend {
    inner: MemoryBackend,
    reads: StdMutex<Vec<String>>,
    fail_read: StdMutex<Option<usize>>,
    hold_head: StdMutex<bool>,
    held: Gate,
    release: Gate,
}

/// Lets one waiter pass for each time it is opened.
struct Gate(Semaphore);

impl Default for Gate {
    fn default() -> Self {
        Self(Semaphore::new(0))
    }
}

impl Gate {
    fn open(&self) {
        self.0.add_permits(1);
    }

    async fn pass(&self) {
        self.0.acquire().await.unwrap().forget();
    }
}

impl TestBackend {
    /// Fails the read with this index, counted from the next [`Self::reads`].
    /// The request reaches the store, but its response is lost.
    fn lose_read(&self, index: usize) {
        *self.fail_read.lock().unwrap() = Some(index);
    }

    fn hold_next_head(&self) {
        *self.hold_head.lock().unwrap() = true;
    }

    /// Returns the paths read since the last call.
    fn reads(&self) -> Vec<String> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }

    fn record(&self, path: &str) -> CoreResult<()> {
        let index = {
            let mut reads = self.reads.lock().unwrap();
            reads.push(path.to_string());
            reads.len() - 1
        };
        if *self.fail_read.lock().unwrap() == Some(index) {
            *self.fail_read.lock().unwrap() = None;
            return Err(arco_core::Error::storage("response was lost"));
        }
        Ok(())
    }

    async fn overwrite(&self, path: &str, bytes: Bytes) {
        self.inner
            .put(path, bytes, WritePrecondition::None)
            .await
            .unwrap();
    }
}

#[async_trait]
impl StorageBackend for TestBackend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> CoreResult<(Bytes, ObjectMeta)> {
        let result = self.inner.get_bounded_with_meta(path, max_bytes).await;
        let hold = std::mem::take(&mut *self.hold_head.lock().unwrap());
        if hold {
            self.held.open();
            self.release.pass().await;
        }
        self.record(path)?;
        result
    }

    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        let result = self.inner.get(path).await;
        self.record(path)?;
        result
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        let result = self.inner.get_range(path, range).await;
        self.record(path)?;
        result
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        let result = self.inner.head(path).await;
        self.record(path)?;
        result
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn kernel(backend: &Arc<TestBackend>, tenant: &str) -> ControlMvpStateStore {
    ControlMvpStateStore::new_identity_principals(
        IdentityStorage::new(backend.clone(), tenant).unwrap(),
    )
    .unwrap()
}

fn reader(backend: &Arc<TestBackend>, tenant: &str) -> TenantIdentityReader {
    TenantIdentityReader::new(IdentityStorage::new(backend.clone(), tenant).unwrap()).unwrap()
}

fn head_path(backend: &Arc<TestBackend>, tenant: &str) -> String {
    let head = kernel(backend, tenant).paths().current_pointer();
    format!("tenant={tenant}/identity/{head}")
}

/// A moment strictly before every later clock reading.
fn moment() -> Instant {
    let now = Instant::now();
    while Instant::now() <= now {}
    now
}

/// Commits these exact log bytes as the next revision, then forgets the reads.
async fn publish_bytes(backend: &Arc<TestBackend>, log: Vec<u8>) {
    let mut txn = kernel(backend, TENANT)
        .begin_control_txn(TxnOptions::new(None))
        .await
        .unwrap();
    txn.put(PRINCIPAL_EVENTS_KEY, Bytes::from(log))
        .await
        .unwrap();
    txn.commit().await.unwrap();
    backend.reads();
}

async fn publish(backend: &Arc<TestBackend>, log: &[IdentityEvent]) {
    publish_bytes(backend, serde_json::to_vec(log).unwrap()).await;
}

fn event(sequence: u64, principal_id: &str, mutation: IdentityMutation) -> IdentityEvent {
    IdentityEvent {
        tenant_id: TENANT.into(),
        origin: None,
        sequence,
        event_id: format!("identity-{sequence}"),
        principal_id: principal_id.into(),
        mutation,
    }
}

fn onboard(sequence: u64, id: &str) -> IdentityEvent {
    event(
        sequence,
        id,
        IdentityMutation::Onboard {
            name: format!("name of {id}"),
            kind: PrincipalKind::User,
            issuer: ISSUER.into(),
            subject: format!("subject-{id}"),
        },
    )
}

fn create_group(sequence: u64, id: &str) -> IdentityEvent {
    event(
        sequence,
        id,
        IdentityMutation::Create {
            name: format!("name of {id}"),
            kind: PrincipalKind::Group,
        },
    )
}

fn disable(sequence: u64, id: &str) -> IdentityEvent {
    event(
        sequence,
        id,
        IdentityMutation::Disable {
            principal_id: id.into(),
        },
    )
}

fn join_groups(sequence: u64, id: &str, revision: u64, groups: &[&str]) -> IdentityEvent {
    event(
        sequence,
        id,
        IdentityMutation::ReviseMembership {
            principal_id: id.into(),
            expected_revision: revision,
            group_ids: groups.iter().map(|group| (*group).to_string()).collect(),
        },
    )
}

/// A warm reader over a log with one active user, and that log.
async fn warm(backend: &Arc<TestBackend>) -> (TenantIdentityReader, Vec<IdentityEvent>) {
    let log = vec![onboard(1, "alice")];
    publish(backend, &log).await;
    let reader = reader(backend, TENANT);
    let cut = reader.read_after(moment()).await.ok().unwrap();
    assert!(is_active(&cut, "alice"));
    backend.reads();
    (reader, log)
}

fn is_active(cut: &TenantIdentityCut, id: &str) -> bool {
    matches!(cut.principal(id), TenantPrincipal::Active { .. })
}

#[tokio::test]
async fn unchanged_identity_costs_one_request_and_a_change_five() {
    let backend = Arc::new(TestBackend::default());
    let mut log = vec![create_group(1, "editors"), onboard(2, "alice")];
    publish(&backend, &log[..1]).await;
    publish(&backend, &log).await;
    let reader = reader(&backend, TENANT);

    let first = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(backend.reads().len(), 5);
    assert_eq!(first.sequence(), 2);
    assert_eq!(first.revision().scope().tenant_id(), TENANT);

    let same = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(backend.reads(), [head_path(&backend, TENANT)]);
    assert_eq!(same.sequence(), first.sequence());
    assert_eq!(same.revision(), first.revision());

    log.push(join_groups(3, "alice", 0, &["editors"]));
    publish(&backend, &log).await;
    let changed = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(backend.reads().len(), 5);
    assert_eq!(changed.sequence(), 3);
    assert_ne!(changed.revision(), first.revision());
    let alice = TenantPrincipal::Active {
        principal_id: "alice",
        kind: PrincipalKind::User,
        membership_revision: 1,
        groups: vec!["editors"],
    };
    assert_eq!(changed.principal("alice"), alice);
    assert_eq!(changed.subject(ISSUER, "subject-alice"), alice);

    log.push(disable(4, "editors"));
    publish(&backend, &log).await;
    let cut = reader.read_after(moment()).await.ok().unwrap();
    assert!(matches!(
        cut.principal("alice"),
        TenantPrincipal::Active { groups, .. } if groups.is_empty()
    ));
}

#[tokio::test]
async fn a_moved_writer_fence_keeps_the_snapshot_and_its_sequence() {
    let backend = Arc::new(TestBackend::default());
    let (reader, _) = warm(&backend).await;
    let path = head_path(&backend, TENANT);
    let original = backend.inner.get(&path).await.unwrap();
    let mut head: serde_json::Value = serde_json::from_slice(&original).unwrap();
    head["writer_epoch"] = 7.into();
    backend
        .overwrite(&path, serde_json::to_vec(&head).unwrap().into())
        .await;
    let cut = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(cut.sequence(), 1);
    assert_eq!(backend.reads().len(), 1);

    backend.overwrite(&path, original).await;
    assert!(reader.read_after(moment()).await.is_err());
}

#[tokio::test]
async fn disabled_and_unknown_principals_are_never_active() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    let before = reader.read_after(moment()).await.ok().unwrap();

    log.push(disable(2, "alice"));
    publish(&backend, &log).await;
    let disabled = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(disabled.principal("alice"), TenantPrincipal::Disabled);
    assert_eq!(
        disabled.subject(ISSUER, "subject-alice"),
        TenantPrincipal::Disabled
    );
    assert_eq!(disabled.principal("mallory"), TenantPrincipal::Unknown);
    assert_eq!(
        disabled.subject("https://other.example", "subject-alice"),
        TenantPrincipal::Unknown
    );
    assert_ne!(disabled.sequence(), before.sequence());

    // The stored format has no event that enables a principal again. Access can
    // only return through a new principal, and that advances the sequence too.
    log.push(onboard(3, "alice-again"));
    publish(&backend, &log).await;
    let again = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(again.principal("alice"), TenantPrincipal::Disabled);
    assert!(is_active(&again, "alice-again"));
    assert_eq!(again.sequence(), 3);
}

#[tokio::test]
async fn an_event_kind_this_reader_does_not_know_is_an_error() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    log.push(disable(2, "alice"));
    let text = serde_json::to_string(&log).unwrap();
    assert!(text.contains("\"Disable\""));
    publish_bytes(&backend, text.replace("\"Disable\"", "\"Enable\"").into()).await;
    assert!(reader.read_after(moment()).await.is_err());
}

#[tokio::test]
async fn callers_share_a_refresh_only_if_it_started_late_enough() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    let early = moment();
    backend.hold_next_head();
    let (first, joined, late, late_too) = tokio::join!(
        reader.read_after(early),
        reader.read_after(early),
        async {
            // The first response is already on its way when the disable lands.
            backend.held.pass().await;
            log.push(disable(2, "alice"));
            publish(&backend, &log).await;
            let after_disable = moment();
            backend.release.open();
            reader.read_after(after_disable).await
        },
        async {
            while log_len(&backend).await < 2 {
                tokio::task::yield_now().await;
            }
            reader.read_after(moment()).await
        },
    );
    let (first, joined) = (first.ok().unwrap(), joined.ok().unwrap());
    assert!(is_active(&first, "alice"));
    assert!(Arc::ptr_eq(&first, &joined));
    for cut in [late.ok().unwrap(), late_too.ok().unwrap()] {
        assert_eq!(cut.principal("alice"), TenantPrincipal::Disabled);
    }
    // One head for the pair that shared, and at most one for each late caller.
    let head = head_path(&backend, TENANT);
    let heads = backend.reads().iter().filter(|path| **path == head).count();
    assert!((2..=3).contains(&heads), "{heads}");
}

/// Commits that the stored head selects, read without counting.
async fn log_len(backend: &Arc<TestBackend>) -> u64 {
    let bytes = backend
        .inner
        .get(&head_path(backend, TENANT))
        .await
        .unwrap();
    let head: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    head["logical_sequence"].as_u64().unwrap()
}

#[tokio::test]
async fn many_waiting_callers_share_one_replay_of_a_change() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    log.push(disable(2, "alice"));
    publish(&backend, &log).await;
    let after = moment();
    let cuts = futures::future::join_all((0..32).map(|_| reader.read_after(after))).await;
    assert_eq!(backend.reads().len(), 5);
    for cut in cuts {
        assert_eq!(
            cut.ok().unwrap().principal("alice"),
            TenantPrincipal::Disabled
        );
    }
}

#[tokio::test]
async fn waiting_callers_share_a_failure_and_a_later_call_retries() {
    let backend = Arc::new(TestBackend::default());
    let (reader, _) = warm(&backend).await;
    let after = moment();
    backend.hold_next_head();
    backend.lose_read(0);
    let (first, joined, ()) =
        tokio::join!(reader.read_after(after), reader.read_after(after), async {
            backend.held.pass().await;
            backend.release.open();
        });
    assert!(first.is_err() && joined.is_err());
    assert_eq!(backend.reads().len(), 1);

    // The same old moment does not pin the retry to the old failure.
    assert!(reader.read_after(after).await.is_ok());
    assert_eq!(backend.reads().len(), 1);
}

#[tokio::test]
async fn a_dropped_refresh_does_not_block_or_answer_the_next_caller() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    let after = moment();
    backend.hold_next_head();
    let stuck = tokio::time::timeout(Duration::from_millis(20), reader.read_after(after)).await;
    assert!(stuck.is_err());

    log.push(disable(2, "alice"));
    publish(&backend, &log).await;
    let cut = reader.read_after(after).await.ok().unwrap();
    assert_eq!(cut.principal("alice"), TenantPrincipal::Disabled);
}

#[tokio::test]
async fn a_moment_that_has_not_happened_is_refused_without_a_request() {
    let backend = Arc::new(TestBackend::default());
    let (reader, _) = warm(&backend).await;
    let future = Instant::now() + Duration::from_secs(3600);
    assert!(reader.read_after(future).await.is_err());
    assert!(backend.reads().is_empty());
}

#[tokio::test]
async fn a_lost_read_at_every_step_is_an_error_and_then_recovers() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    log.push(disable(2, "alice"));
    publish(&backend, &log).await;
    for step in 0..5 {
        backend.lose_read(step);
        let error = reader.read_after(moment()).await.err().unwrap();
        // One fixed text: no reason, path or principal.
        assert_eq!(error.to_string(), "tenant identity is unavailable");
        assert_eq!(format!("{error:?}"), "TenantIdentityUnavailable");
        assert_eq!(backend.reads().len(), step + 1);
    }
    let cut = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(cut.principal("alice"), TenantPrincipal::Disabled);
}

#[tokio::test]
async fn every_damaged_or_missing_object_is_an_error() {
    let backend = Arc::new(TestBackend::default());
    publish(&backend, &[onboard(1, "alice")]).await;
    assert!(reader(&backend, TENANT).read_after(moment()).await.is_ok());
    let paths = backend.reads();
    assert_eq!(paths.len(), 5);
    for path in &paths {
        let original = backend.inner.get(path).await.unwrap();
        let damaged: Vec<u8> = original.iter().map(|byte| !byte).collect();
        backend.overwrite(path, damaged.into()).await;
        let result = reader(&backend, TENANT).read_after(moment()).await;
        assert!(result.is_err(), "damaged {path}");
        backend.inner.delete(path).await.unwrap();
        let result = reader(&backend, TENANT).read_after(moment()).await;
        assert!(result.is_err(), "missing {path}");
        backend.overwrite(path, original).await;
    }
    assert!(reader(&backend, TENANT).read_after(moment()).await.is_ok());
}

#[tokio::test]
async fn a_missing_or_damaged_head_is_an_error_on_a_warm_reader() {
    let backend = Arc::new(TestBackend::default());
    let (reader, _) = warm(&backend).await;
    let path = head_path(&backend, TENANT);
    let original = backend.inner.get(&path).await.unwrap();
    backend.inner.delete(&path).await.unwrap();
    assert!(reader.read_after(moment()).await.is_err());
    backend.overwrite(&path, Bytes::from_static(b"{}")).await;
    assert!(reader.read_after(moment()).await.is_err());
    backend.overwrite(&path, original).await;
    assert!(reader.read_after(moment()).await.is_ok());
}

#[tokio::test]
async fn a_warm_reader_refuses_a_rollback_and_a_replaced_history() {
    let backend = Arc::new(TestBackend::default());
    let (reader, log) = warm(&backend).await;
    let path = head_path(&backend, TENANT);
    let old_head = backend.inner.get(&path).await.unwrap();
    let disabled = [log.clone(), vec![disable(2, "alice")]].concat();
    publish(&backend, &disabled).await;
    assert!(reader.read_after(moment()).await.is_ok());
    let new_head = backend.inner.get(&path).await.unwrap();

    backend.overwrite(&path, old_head.clone()).await;
    assert!(reader.read_after(moment()).await.is_err());
    // The refusal does not lower the floor.
    assert!(reader.read_after(moment()).await.is_err());
    backend.overwrite(&path, new_head).await;
    let cut = reader.read_after(moment()).await.ok().unwrap();
    assert_eq!(cut.principal("alice"), TenantPrincipal::Disabled);

    // Another history grows past the old sequence without the disable.
    backend.overwrite(&path, old_head).await;
    let fork = [log, vec![onboard(2, "bob"), onboard(3, "carol")]].concat();
    publish(&backend, &fork[..2]).await;
    assert!(reader.read_after(moment()).await.is_err());
    publish(&backend, &fork).await;
    assert!(reader.read_after(moment()).await.is_err());
}

#[tokio::test]
async fn other_tenants_data_is_refused() {
    let backend = Arc::new(TestBackend::default());
    publish(&backend, &[onboard(1, "alice")]).await;
    let other = reader(&backend, "other");
    assert!(other.read_after(moment()).await.is_err());

    // Copy the whole authority of one tenant below the other one.
    let objects = backend.inner.list("tenant=acme/identity/").await.unwrap();
    assert!(objects.len() >= 5);
    for object in objects {
        let bytes = backend.inner.get(&object.path).await.unwrap();
        let copy = object.path.replacen("tenant=acme/", "tenant=other/", 1);
        backend.overwrite(&copy, bytes).await;
    }
    assert!(other.read_after(moment()).await.is_err());
}

#[tokio::test]
async fn an_event_of_another_tenant_in_the_own_log_is_refused() {
    let backend = Arc::new(TestBackend::default());
    let (reader, mut log) = warm(&backend).await;
    let mut foreign = onboard(2, "bob");
    foreign.tenant_id = "other".into();
    log.push(foreign);
    publish(&backend, &log).await;
    assert!(reader.read_after(moment()).await.is_err());
}

#[tokio::test]
async fn events_that_do_not_match_the_head_sequence_are_refused() {
    let backend = Arc::new(TestBackend::default());
    let (reader, log) = warm(&backend).await;
    publish(&backend, &log).await;
    assert!(reader.read_after(moment()).await.is_err());
}

#[tokio::test]
async fn a_log_above_the_bound_is_refused_before_it_is_read() {
    let backend = Arc::new(TestBackend::default());
    let name = "n".repeat(usize::try_from(MAX_IDENTITY_LOG_BYTES).unwrap());
    let kind = PrincipalKind::User;
    publish(
        &backend,
        &[event(1, "alice", IdentityMutation::Create { name, kind })],
    )
    .await;
    let result = reader(&backend, TENANT).read_after(moment()).await;
    assert!(result.is_err());
    assert_eq!(backend.reads().len(), 4);
}
