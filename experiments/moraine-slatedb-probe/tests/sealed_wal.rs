//! Focused correctness gates for the attached sealed-slot WAL owner.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "small deterministic protocol tests"
)]

use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arco_core::storage::{
    ClassifiedBytes, ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, MemoryBackend, Result as ArcoResult, ScopedStorage};
use async_trait::async_trait;
use bytes::Bytes;
use moraine_slatedb_probe::ProbeError;
use moraine_slatedb_probe::attached_writer::AttachedWalWriter;
use moraine_slatedb_probe::journal::Change;
use moraine_slatedb_probe::sealed_wal::{SealedWalGc, SealedWalOwner, SealedWalReader};

#[derive(Debug)]
struct FailAfterSlotPutBackend {
    inner: Arc<MemoryBackend>,
    fail_once: AtomicBool,
}

impl FailAfterSlotPutBackend {
    fn new() -> Self {
        Self {
            inner: Arc::new(MemoryBackend::new()),
            fail_once: AtomicBool::new(true),
        }
    }
}

#[async_trait]
impl StorageBackend for FailAfterSlotPutBackend {
    async fn get(&self, path: &str) -> ArcoResult<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> ArcoResult<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> ArcoResult<ClassifiedBytes> {
        self.inner.get_range_with_ownership(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> ArcoResult<WriteResult> {
        let result = self.inner.put(path, data, precondition).await?;
        if path.contains("sealed-wal/v2/slots/")
            && self.fail_once.swap(false, Ordering::AcqRel)
            && matches!(result, WriteResult::Success { .. })
        {
            return Err(Error::storage("injected response loss after slot PUT"));
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> ArcoResult<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> ArcoResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> ArcoResult<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> ArcoResult<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> ArcoResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn put(key: &str, value: &str) -> Change {
    Change::Put {
        key: key.to_string(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }
}

fn storage() -> ScopedStorage {
    ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "sealed-wal-tenant",
        "sealed-wal-workspace",
    )
    .expect("scoped storage")
}

fn response_loss_storage() -> ScopedStorage {
    ScopedStorage::new(
        Arc::new(FailAfterSlotPutBackend::new()),
        "sealed-wal-tenant",
        "sealed-wal-response-loss",
    )
    .expect("scoped storage")
}

#[tokio::test]
async fn takeover_seals_stale_owner_and_replays_receipts() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut first = SealedWalOwner::attach(storage.clone(), "catalog", "claim-a")
        .await
        .expect("first attach");
    let first_result = first
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");
    let second_changes = vec![put("customers", "table-2")];
    let second_result = first
        .append("r2", second_changes.clone())
        .await
        .expect("r2");

    let mut successor = SealedWalOwner::attach(storage.clone(), "catalog", "claim-b")
        .await
        .expect("successor attach");
    assert_eq!(successor.next_slot(), 0);

    let stale = first.append("r3", vec![put("stale", "must-fail")]).await;
    assert!(matches!(stale, Err(ProbeError::CasConflict(_))));

    let replay = successor
        .append("r2", second_changes)
        .await
        .expect("replay");
    assert!(replay.duplicate);
    assert_eq!(replay.token, second_result.token);

    let third = successor
        .append("r3", vec![put("returns", "table-3")])
        .await
        .expect("r3");
    assert!(!third.duplicate);
    assert_eq!(third.token.logical_revision, 3);
    assert_eq!(first_result.token.logical_revision, 1);
}

#[tokio::test]
async fn batch_append_uses_one_slot_and_preserves_exact_tokens() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage.clone(), "catalog", "batch-a")
        .await
        .expect("attach");

    let commits = owner
        .append_batch(vec![
            ("r1".to_string(), vec![put("orders", "table-1")]),
            ("r2".to_string(), vec![put("customers", "table-2")]),
            ("r3".to_string(), vec![put("returns", "table-3")]),
        ])
        .await
        .expect("batch");
    assert_eq!(commits.len(), 3);
    assert_eq!(owner.next_slot(), 1);
    assert_eq!(commits[0].token.slot, commits[1].token.slot);
    assert_eq!(commits[0].token.batch_index, 0);
    assert_eq!(commits[1].token.batch_index, 1);
    assert_eq!(commits[2].token.batch_index, 2);
    assert_eq!(commits[0].token.logical_revision, 1);
    assert_eq!(commits[2].token.logical_revision, 3);

    let reader = SealedWalReader::new(storage, "catalog");
    let state = reader.read_at(&commits[1].token).await.expect("exact read");
    assert!(state.contains_key("orders"));
    assert!(state.contains_key("customers"));
    assert!(!state.contains_key("returns"));
}

#[tokio::test]
async fn batch_append_coalesces_identical_request_ids() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage, "catalog", "duplicate-a")
        .await
        .expect("attach");

    let commits = owner
        .append_batch(vec![
            ("same-request".to_string(), vec![put("orders", "table-1")]),
            ("same-request".to_string(), vec![put("orders", "table-1")]),
        ])
        .await
        .expect("identical duplicate request IDs must coalesce");
    assert_eq!(commits.len(), 2);
    assert_eq!(commits[0].token, commits[1].token);
    assert_eq!(owner.next_slot(), 1);
}

#[tokio::test]
async fn batch_append_rejects_duplicate_request_ids_with_changed_payload() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage, "catalog", "duplicate-conflict")
        .await
        .expect("attach");

    let error = owner
        .append_batch(vec![
            ("same-request".to_string(), vec![put("orders", "table-1")]),
            ("same-request".to_string(), vec![put("orders", "table-2")]),
        ])
        .await
        .expect_err("changed duplicate request IDs must fail");
    assert!(
        matches!(error, ProbeError::Invariant(message) if message.contains("different payload"))
    );
    assert_eq!(owner.next_slot(), 0);
}

#[tokio::test]
async fn lost_slot_response_recovers_reordered_requests_and_allows_progress() {
    let storage = response_loss_storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage, "catalog", "response-loss")
        .await
        .expect("attach");
    let error = owner
        .append_batch(vec![
            ("r1".to_string(), vec![put("orders", "table-1")]),
            ("r2".to_string(), vec![put("customers", "table-2")]),
        ])
        .await
        .expect_err("injected response loss must reach the caller");
    assert!(matches!(error, ProbeError::Core(_)));

    let recovered = owner
        .append_batch(vec![
            ("r2".to_string(), vec![put("customers", "table-2")]),
            ("r1".to_string(), vec![put("orders", "table-1")]),
        ])
        .await
        .expect("reordered retry must recover the occupied slot");
    assert!(recovered.iter().all(|commit| commit.duplicate));
    assert_eq!(recovered[0].token.logical_revision, 2);
    assert_eq!(recovered[1].token.logical_revision, 1);
    assert_eq!(owner.next_slot(), 1);

    let later = owner
        .append("r3", vec![put("returns", "table-3")])
        .await
        .expect("owner must progress after recovery");
    assert_eq!(later.token.logical_revision, 3);
}

#[tokio::test]
async fn lost_slot_response_adopts_an_unrelated_orphan_before_progress() {
    let storage = response_loss_storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage, "catalog", "response-loss-unrelated")
        .await
        .expect("attach");
    owner
        .append_batch(vec![
            ("r1".to_string(), vec![put("orders", "table-1")]),
            ("r2".to_string(), vec![put("customers", "table-2")]),
        ])
        .await
        .expect_err("injected response loss must reach the caller");

    let later = owner
        .append("r3", vec![put("returns", "table-3")])
        .await
        .expect("unrelated request must adopt the valid orphan and progress");
    assert_eq!(later.token.logical_revision, 3);
    assert_eq!(owner.next_slot(), 2);
}

#[tokio::test]
async fn successor_replays_a_lost_response_from_the_previous_epoch() {
    let storage = response_loss_storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut first = SealedWalOwner::attach(storage.clone(), "catalog", "lost-ack-owner")
        .await
        .expect("first attach");
    first
        .append_batch(vec![
            ("r1".to_string(), vec![put("orders", "table-1")]),
            ("r2".to_string(), vec![put("customers", "table-2")]),
        ])
        .await
        .expect_err("injected response loss must reach the caller");

    let mut successor = SealedWalOwner::attach(storage.clone(), "catalog", "lost-ack-successor")
        .await
        .expect("successor attach");
    let replay = successor
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("successor replay");
    assert!(replay.duplicate);
    assert_eq!(replay.token.logical_revision, 1);
    let state = SealedWalReader::new(storage, "catalog")
        .read_at(&replay.token)
        .await
        .expect("replayed token read");
    assert_eq!(state.get("orders"), Some(&Bytes::from_static(b"table-1")));
}

#[tokio::test]
async fn attached_writer_isolates_an_invalid_request_from_a_valid_batch_peer() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let owner = SealedWalOwner::attach(storage, "catalog", "scheduler-poison")
        .await
        .expect("attach");
    let writer = AttachedWalWriter::new(owner, 2, Duration::from_secs(30), 2).expect("scheduler");

    let invalid = writer.submit("".to_string(), vec![put("bad", "bad")]);
    let valid = writer.submit("r1".to_string(), vec![put("orders", "table-1")]);
    let (invalid, valid) = tokio::join!(invalid, valid);
    assert!(invalid.is_err(), "invalid request must remain rejected");
    assert_eq!(
        valid
            .expect("valid peer must not be poisoned")
            .token
            .logical_revision,
        1
    );
    writer.close().await.expect("close");
}

#[tokio::test]
async fn attached_writer_flushes_by_count_and_returns_individual_tokens() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let owner = SealedWalOwner::attach(storage, "catalog", "scheduler-count")
        .await
        .expect("attach");
    let writer = AttachedWalWriter::new(owner, 2, Duration::from_secs(30), 4).expect("scheduler");

    let left = writer.submit("r1".to_string(), vec![put("orders", "table-1")]);
    let right = writer.submit("r2".to_string(), vec![put("customers", "table-2")]);
    let (left, right) = tokio::join!(left, right);
    let left = left.expect("left commit");
    let right = right.expect("right commit");
    assert_eq!(left.token.slot, right.token.slot);
    assert_ne!(left.token.batch_index, right.token.batch_index);
    assert_eq!(left.token.logical_revision, 1);
    assert_eq!(right.token.logical_revision, 2);
    writer.close().await.expect("close");
}

#[tokio::test]
async fn attached_writer_flushes_by_age_and_drains_on_close() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let owner = SealedWalOwner::attach(storage, "catalog", "scheduler-age")
        .await
        .expect("attach");
    let writer = AttachedWalWriter::new(owner, 8, Duration::from_millis(2), 8).expect("scheduler");

    let started = std::time::Instant::now();
    let commit = writer
        .submit("r1".to_string(), vec![put("orders", "table-1")])
        .await
        .expect("commit");
    assert!(started.elapsed() >= Duration::from_millis(1));
    assert_eq!(commit.token.logical_revision, 1);
    writer.close().await.expect("close");
}

#[tokio::test]
async fn attached_writer_rejects_invalid_configuration() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let owner = SealedWalOwner::attach(storage, "catalog", "scheduler-invalid")
        .await
        .expect("attach");
    assert!(AttachedWalWriter::new(owner, 0, Duration::from_secs(1), 1).is_err());
}

#[tokio::test]
async fn attached_writer_rejects_oversized_mutations_before_admission() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let owner = SealedWalOwner::attach(storage, "catalog", "scheduler-bytes")
        .await
        .expect("attach");
    let writer = AttachedWalWriter::new_with_limits(owner, 2, Duration::from_secs(1), 2, 64, 128)
        .expect("scheduler");

    let error = writer
        .submit(
            "large".to_string(),
            vec![Change::Put {
                key: "orders".to_string(),
                value: Bytes::from(vec![b'x'; 128]),
            }],
        )
        .await
        .expect_err("oversized mutation must be rejected before queue admission");
    assert!(error.contains("byte bound"));
    writer.close().await.expect("close");
}

#[tokio::test]
async fn exact_reads_survive_successive_takeovers() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut first_owner = SealedWalOwner::attach(storage.clone(), "catalog", "reader-a")
        .await
        .expect("first attach");
    let first = first_owner
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");
    let mut second_owner = SealedWalOwner::attach(storage.clone(), "catalog", "reader-b")
        .await
        .expect("second attach");
    let second = second_owner
        .append("r2", vec![put("customers", "table-2")])
        .await
        .expect("r2");
    let reader = SealedWalReader::new(storage.clone(), "catalog");

    let first_state = reader.read_at(&first.token).await.expect("read r1");
    assert_eq!(first_state.len(), 1);
    assert_eq!(
        first_state.get("orders"),
        Some(&Bytes::from_static(b"table-1"))
    );
    assert!(!first_state.contains_key("customers"));

    let second_state = reader.read_at(&second.token).await.expect("read r2");
    assert_eq!(second_state.len(), 2);
    assert_eq!(
        second_state.get("customers"),
        Some(&Bytes::from_static(b"table-2"))
    );

    second_owner
        .append("r3", vec![put("returns", "table-3")])
        .await
        .expect("r3");
    let _empty_owner = SealedWalOwner::attach(storage.clone(), "catalog", "reader-empty")
        .await
        .expect("empty takeover");
    let retained_state = reader
        .read_at(&second.token)
        .await
        .expect("read retained r2");
    assert_eq!(retained_state, second_state);
}

#[tokio::test]
async fn same_head_claimers_share_seal_but_only_one_wins_head_cas() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut owner = SealedWalOwner::attach(storage.clone(), "catalog", "claim-a")
        .await
        .expect("first attach");
    owner
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");

    let left = SealedWalOwner::prepare_attach(storage.clone(), "catalog", "claim-b")
        .await
        .expect("left prepare");
    let right = SealedWalOwner::prepare_attach(storage, "catalog", "claim-c")
        .await
        .expect("right prepare");
    let (left, right) = tokio::join!(left.publish(), right.publish());
    match (left, right) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => {
            assert!(matches!(error, ProbeError::CasConflict(_)));
        }
        (Ok(_), Ok(_)) => panic!("both same-HEAD claimers won"),
        (Err(left), Err(right)) => panic!("both claimers failed: {left}; {right}"),
    }
}

#[tokio::test]
async fn claim_nonce_cannot_escape_slot_namespace() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let error = match SealedWalOwner::attach(storage, "catalog", "../outside").await {
        Err(error) => error,
        Ok(_) => panic!("unsafe claim must fail"),
    };
    assert!(matches!(error, ProbeError::Invariant(_)));
}

#[tokio::test]
async fn sealed_wal_gc_fences_writers_and_reclaims_only_unselected_slots() {
    let storage = storage();
    SealedWalOwner::initialize(storage.clone(), "catalog")
        .await
        .expect("init");
    let mut first_owner = SealedWalOwner::attach(storage.clone(), "catalog", "gc-a")
        .await
        .expect("first attach");
    first_owner
        .append("r1", vec![put("orders", "table-1")])
        .await
        .expect("r1");
    let mut second_owner = SealedWalOwner::attach(storage.clone(), "catalog", "gc-b")
        .await
        .expect("second attach");
    second_owner
        .append("r2", vec![put("customers", "table-2")])
        .await
        .expect("r2");

    let selected_slot = "sealed-wal/v2/slots/1-gc-a/00000000000000000000.json";
    let orphan_slot = "sealed-wal/v2/slots/orphan/00000000000000000000.json";
    let second_orphan_slot = "sealed-wal/v2/slots/orphan-2/00000000000000000000.json";
    let selected_bytes = storage.get_raw(selected_slot).await.expect("selected slot");
    assert!(matches!(
        storage
            .put_raw(orphan_slot, selected_bytes, WritePrecondition::DoesNotExist,)
            .await
            .expect("orphan slot upload"),
        WriteResult::Success { .. }
    ));

    let gc = SealedWalGc::new(storage.clone(), "catalog");
    let stale_plan = gc.prepare().await.expect("prepare stale GC");
    let second_bytes = storage.get_raw(selected_slot).await.expect("selected slot");
    assert!(matches!(
        storage
            .put_raw(
                second_orphan_slot,
                second_bytes,
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("second orphan slot upload"),
        WriteResult::Success { .. }
    ));
    let error = gc
        .arm(stale_plan)
        .await
        .expect_err("stale GC plan must lose the HEAD race");
    assert!(error.to_string().contains("inventory changed"));

    gc.arm(gc.prepare().await.expect("prepare GC"))
        .await
        .expect("arm GC");
    let restarted_gc = SealedWalGc::new(storage.clone(), "catalog");
    let lease = restarted_gc
        .recover()
        .await
        .expect("recover GC")
        .expect("persisted fence");
    let error = second_owner
        .append("r4", vec![put("refunds", "table-4")])
        .await
        .expect_err("fenced writer must be blocked");
    assert!(error.to_string().contains("reclamation fence"));

    restarted_gc
        .delete_candidate(&lease, orphan_slot)
        .await
        .expect("delete orphan slot");
    restarted_gc
        .delete_candidate(&lease, second_orphan_slot)
        .await
        .expect("delete second orphan slot");
    restarted_gc.release(lease).await.expect("release GC");
    assert!(
        storage
            .head_raw(orphan_slot)
            .await
            .expect("orphan HEAD")
            .is_none()
    );
    assert!(
        storage
            .head_raw(selected_slot)
            .await
            .expect("selected HEAD")
            .is_some()
    );

    let after_gc = second_owner
        .append("r3", vec![put("returns", "table-3")])
        .await;
    assert!(after_gc.is_ok(), "write after GC failed: {after_gc:?}");
}
