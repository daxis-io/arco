//! Two workspaces share one bucket and its orchestration compaction lock.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::*;

/// The lock record exactly as released binaries read and write it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OldRecord {
    #[serde(flatten)]
    info: OldInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acquisition_id: Option<Uuid>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OldInfo {
    holder_id: String,
    expires_at: chrono::DateTime<Utc>,
    acquired_at: chrono::DateTime<Utc>,
    #[serde(default)]
    sequence_number: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
}

async fn two_workspaces() -> (ScopedStorage, ScopedStorage) {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let a = ScopedStorage::new(backend.clone(), "tenant", "a").expect("storage");
    let b = ScopedStorage::new(backend, "tenant", "b").expect("storage");
    MicroCompactor::provision_workspace(&a).await.expect("a");
    MicroCompactor::provision_workspace(&b).await.expect("b");
    (a, b)
}

async fn edit_record(storage: &ScopedStorage, edit: impl FnOnce(&mut Value)) {
    let path = orchestration_compaction_lock_path();
    let bytes = storage.backend().get(path).await.expect("lock record");
    let mut record = serde_json::from_slice(&bytes).expect("lock JSON");
    edit(&mut record);
    let bytes = serde_json::to_vec(&record).expect("lock JSON").into();
    storage
        .backend()
        .put(path, bytes, WritePrecondition::None)
        .await
        .expect("write lock record");
}

/// Lets the lease of a dead holder run out. The holder writes nothing more.
async fn expire(storage: &ScopedStorage) {
    edit_record(storage, |record| {
        record["expiresAt"] = json!("2026-01-01T00:00:00Z");
    })
    .await;
}

async fn acquire_and_die(storage: &ScopedStorage) {
    std::mem::forget(acquire(storage).await);
    expire(storage).await;
}

/// An old binary acquires the lock and releases or loses it.
async fn old_acquisition(storage: &ScopedStorage) -> u64 {
    let path = orchestration_compaction_lock_path();
    let bytes = storage.backend().get(path).await.expect("lock record");
    let mut record: OldRecord = serde_json::from_slice(&bytes).expect("old binaries parse it");
    record.info.holder_id = "old".into();
    record.info.sequence_number += 1;
    record.info.expires_at = Utc::now() - chrono::Duration::seconds(1);
    record.acquisition_id = None;
    let bytes = serde_json::to_vec(&record).expect("lock JSON").into();
    storage
        .backend()
        .put(path, bytes, WritePrecondition::None)
        .await
        .expect("write lock record");
    record.info.sequence_number
}

/// Current by the entry of this workspace only, after another acquisition.
const BY_ENTRY: LedgerFreshness = LedgerFreshness::CurrentForWorkspace;

async fn freshness(storage: &ScopedStorage) -> LedgerFreshness {
    orchestration_ledger_freshness(storage, &load_manifest(storage).await).await
}

#[tokio::test]
async fn another_workspaces_publish_leaves_an_idle_workspace_current() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    publish(&b, "b1").await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
    assert_eq!(freshness(&b).await, LedgerFreshness::Current);

    // Neither a live holder nor a dead one in B says anything about A.
    let guard = acquire(&b).await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
    assert_eq!(freshness(&b).await, LedgerFreshness::Stale);
    std::mem::forget(guard);
    expire(&b).await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
    assert_eq!(freshness(&b).await, LedgerFreshness::Stale);
}

#[tokio::test]
async fn a_holder_that_died_after_acquiring_stays_open_past_another_publish() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    acquire_and_die(&a).await;
    publish(&b, "b1").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    assert_eq!(freshness(&b).await, LedgerFreshness::Current);

    publish(&a, "a2").await;
    publish(&b, "b2").await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
}

#[tokio::test]
async fn an_unpublished_append_stays_open_past_another_publish() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    let guard = acquire(&a).await;
    let mut event = sample_event("lost");
    event.workspace_id = "a".into();
    LedgerWriter::new(a.clone())
        .append(event)
        .await
        .expect("append");
    guard.release().await.expect("release");
    publish(&b, "b1").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
}

#[tokio::test]
async fn an_old_binary_drops_the_map_and_never_makes_a_workspace_current() {
    let (a, b) = two_workspaces().await;
    // New, then an old acquisition that may have appended to A, then new for B only.
    publish(&a, "a1").await;
    old_acquisition(&a).await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    publish(&b, "b1").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    acquire_and_die(&b).await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    // A's own publish under a new binary is evidence again.
    publish(&a, "a2").await;
    publish(&b, "b2").await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
}

#[tokio::test]
async fn a_new_binary_takes_no_evidence_from_an_old_record() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    publish(&b, "b1").await;
    // Old, then new. The old acquisition was B's, but its record cannot say so.
    old_acquisition(&b).await;
    acquire(&b).await.release().await.expect("release");
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    publish(&b, "b2").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    assert_eq!(freshness(&b).await, LedgerFreshness::Current);
}

#[tokio::test]
async fn a_malformed_map_falls_back_to_the_sequence_comparison() {
    let future = json!({ "k": { "sequence": 99, "published": true } });
    for map in [
        json!("x"),
        json!([1]),
        json!({ "k": 7 }),
        future,
        Value::Null,
    ] {
        let (a, b) = two_workspaces().await;
        publish(&b, "b1").await;
        publish(&a, "a1").await;
        edit_record(&a, |record| record["workspaces"] = map).await;
        assert_eq!(freshness(&a).await, LedgerFreshness::Current);
        assert_eq!(freshness(&b).await, LedgerFreshness::Stale);
        // The lock itself still works, and only the next writer is recorded.
        publish(&b, "b2").await;
        assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
        assert_eq!(freshness(&b).await, LedgerFreshness::Current);
    }
}

#[tokio::test]
async fn a_guarded_publish_needs_the_exact_sequence_not_only_an_entry() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    publish(&b, "b1").await;
    let guarded = async |run: &str| {
        let mut event = sample_event(run);
        event.workspace_id = "a".into();
        publish_unless_hiding(
            &LedgerWriter::new(a.clone()),
            &MicroCompactor::new(a.clone()),
            None,
            Vec::new(),
            vec![event],
            |_| false,
        )
        .await
        .expect("publish or decline")
    };
    // The entry vouches for A, but this publish would make the sequence exact again.
    assert_eq!(freshness(&a).await, BY_ENTRY);
    assert!(!guarded("a2").await);
    assert_eq!(freshness(&a).await, BY_ENTRY);
    publish(&a, "a2").await;
    assert!(guarded("a2b").await);

    acquire_and_die(&a).await;
    publish(&b, "b2").await;
    assert!(!guarded("a3").await);
    // Declining must not make the gap look closed.
    publish(&b, "b3").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    assert!(!guarded("a4").await);
}

#[tokio::test]
async fn planning_admits_work_after_another_workspace_published() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    publish(&b, "b1").await;
    let ledger = LedgerWriter::new(a.clone());
    let (cut, fold, fresh) = load_backfill_cut(&ledger, &MicroCompactor::new(a.clone()), None)
        .await
        .expect("cut");
    assert_eq!(fresh, BY_ENTRY);
    let event = |run: &str| {
        let mut event = sample_event(run);
        event.workspace_id = "a".into();
        vec![event]
    };
    assert!(
        append_events_at_epoch(&ledger, None, event("a2"), &cut, &fold)
            .await
            .expect("admit")
    );
    publish(&b, "b2").await;
    assert!(
        !append_events_at_epoch(&ledger, None, event("a3"), &cut, &fold)
            .await
            .expect("refuse an outdated cut")
    );
}

#[tokio::test]
async fn an_append_free_holder_that_dies_leaves_its_workspace_current() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    let guard = orchestration_compaction_lock(&a)
        .acquire_append_free(DEFAULT_LOCK_TTL, 1)
        .await
        .expect("acquire");
    std::mem::forget(guard);
    assert_eq!(freshness(&a).await, BY_ENTRY);
    expire(&a).await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
    publish(&b, "b1").await;
    assert_eq!(freshness(&a).await, BY_ENTRY);
}

#[tokio::test]
async fn capability_refreshes_keep_a_workspace_current_but_never_hide_its_gap() {
    let (a, b) = two_workspaces().await;
    let compactor = MicroCompactor::new(a.clone()).with_lease_expiry_fold_support(true);
    let capabilities = BTreeSet::from([LEASE_EXPIRY_V1.to_owned()]);
    let refresh = async |barrier: bool| {
        if barrier {
            establish_fold_capability_barrier(&a, &compactor, None, &capabilities).await
        } else {
            publish_lease_expiry_marker(&a, &compactor).await
        }
        .expect("refresh");
    };
    for barrier in [false, true] {
        publish(&a, "a1").await;
        refresh(barrier).await;
        publish(&b, "b1").await;
        assert_eq!(freshness(&a).await, BY_ENTRY, "{barrier}");

        acquire_and_die(&a).await;
        refresh(barrier).await;
        assert_eq!(freshness(&a).await, LedgerFreshness::Stale, "{barrier}");
        publish(&b, "b2").await;
        assert_eq!(freshness(&a).await, LedgerFreshness::Stale, "{barrier}");
    }
}

#[tokio::test]
async fn a_failed_admission_check_appends_nothing_and_keeps_the_workspace_current() {
    let storage = memory_storage();
    publish(&storage, "seed").await;
    let refused =
        append_checked_events_and_compact(&LedgerWriter::new(storage.clone()), None, async |_| {
            Err(crate::error::Error::dispatch("refused"))
        })
        .await;
    assert!(refused.is_err());
    assert_eq!(freshness(&storage).await, BY_ENTRY);
}

#[tokio::test]
async fn an_evicted_workspace_falls_back_to_the_sequence_comparison() {
    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    for index in 0..256 {
        let name = format!("w{index}");
        let other = ScopedStorage::new(a.backend().clone(), "tenant", &name).expect("storage");
        acquire(&other).await.release().await.expect("release");
        let expected = if index < 255 {
            BY_ENTRY
        } else {
            LedgerFreshness::Stale
        };
        assert_eq!(freshness(&a).await, expected, "{index}");
    }
    publish(&b, "b1").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Stale);
    publish(&a, "a2").await;
    assert_eq!(freshness(&a).await, LedgerFreshness::Current);
}

#[tokio::test]
async fn cancels_keep_a_workspace_current_whether_or_not_they_append() {
    use crate::orchestration::state::{CancelRunRequest, OrchestrationStateService};

    let (a, b) = two_workspaces().await;
    publish(&a, "a1").await;
    let service = OrchestrationStateService::new(a.clone());
    for (run_id, found) in [("missing", false), ("a1", true)] {
        let request = CancelRunRequest {
            run_id: run_id.into(),
            reason: None,
            requested_by: "tester".into(),
        };
        assert_eq!(service.cancel_run(request).await.is_ok(), found);
        publish(&b, run_id).await;
        assert_eq!(freshness(&a).await, BY_ENTRY, "{run_id}");
    }
}

async fn event_count(storage: &ScopedStorage) -> usize {
    let events = storage.list("ledger/orchestration/").await.expect("list");
    events.len()
}

/// After the lock record is lost, its sequence climbs through old epochs again, so an
/// entry can name an epoch that an older manifest also has.
#[tokio::test]
async fn an_obsolete_cut_is_never_admitted_after_the_lock_record_is_lost() {
    for publishes_between in [2, 0] {
        let (a, b) = two_workspaces().await;
        let cut = publish(&a, "cut").await;
        assert_eq!(cut.epoch, 1);
        for index in 0..publishes_between {
            publish(&a, &format!("change_{index}")).await;
        }
        let lock_path = orchestration_compaction_lock_path();
        a.backend().delete(lock_path).await.expect("lose it");
        let newer = publish(&a, "winner").await;
        assert_eq!(newer.epoch, 1 + publishes_between);
        assert_ne!(newer.revision_ulid, cut.revision_ulid);

        let lock = orchestration_compaction_lock(&a);
        let record = lock.read_workspace_lock_info().await.unwrap().unwrap();
        assert_eq!(record.info.sequence_number, 1);
        // Only a publication at its own fence is evidence.
        let append = record.append.expect("entry");
        assert_eq!(append.published, publishes_between == 0);
        publish(&b, "sibling").await;

        let before = event_count(&a).await;
        let fold = FoldState::new();
        let mut stale = sample_event("stale_plan");
        stale.workspace_id = "a".into();
        let ledger = LedgerWriter::new(a.clone());
        let admitted =
            append_events_at_epoch(&ledger, None, vec![stale.clone()], &cut, &fold).await;
        assert!(!admitted.expect("refuse"), "{publishes_between}");
        let admitted =
            append_events_on_entry(&ledger, None, vec![], vec![stale], &cut, &fold).await;
        assert!(!admitted.expect("refuse"), "{publishes_between}");
        assert_eq!(event_count(&a).await, before);
        let expected = if publishes_between == 0 {
            BY_ENTRY
        } else {
            LedgerFreshness::Stale
        };
        assert_eq!(freshness(&a).await, expected);
    }
}

#[tokio::test]
async fn a_compaction_reports_published_only_at_its_own_fence() {
    let (a, _) = two_workspaces().await;
    let compactor = MicroCompactor::new(a.clone());
    let lock_path = orchestration_compaction_lock_path();
    publish(&a, "a1").await;
    publish(&a, "a2").await;
    let compact = async |paths: Vec<String>| {
        let guard = acquire(&a).await;
        let fence = guard.fencing_token().sequence();
        let result = compactor
            .compact_events_fenced(paths, fence, lock_path)
            .await;
        guard.release().await.expect("release");
        result.expect("compact").published
    };
    let mut event = sample_event("a3");
    event.workspace_id = "a".into();
    let path = LedgerWriter::event_path(&event);
    let ledger = LedgerWriter::new(a.clone());
    ledger.append(event).await.expect("append");
    assert!(compact(vec![path.clone()]).await);
    assert!(!compact(vec![path]).await, "already folded");
    assert!(compact(Vec::new()).await, "an empty one always publishes");

    a.backend().delete(lock_path).await.expect("lose it");
    assert!(!compact(Vec::new()).await, "the epoch stays higher");
    let guard = acquire(&a).await;
    let fence = guard.fencing_token().sequence();
    assert!(!fence_earlier_publishers(&a, None, fence).await.unwrap());
}

/// What a sweep saw before it waited for the lock may have changed when it gets it.
#[tokio::test]
async fn a_repair_that_relies_on_an_entry_checks_it_again_under_the_lock() {
    for change in ["nothing", "a publish", "an unpublished append"] {
        let (a, b) = two_workspaces().await;
        let planned = publish(&a, "a1").await;
        publish(&b, "b1").await;
        assert_eq!(freshness(&a).await, BY_ENTRY);
        match change {
            "a publish" => drop(publish(&a, "a2").await),
            "an unpublished append" => acquire_and_die(&a).await,
            _ => {}
        }
        publish(&b, "b2").await;
        let (before, fresh) = (event_count(&a).await, freshness(&a).await);
        let mut repair = sample_event("repair");
        repair.workspace_id = "a".into();
        let ledger = LedgerWriter::new(a.clone());
        let admitted = append_events_on_entry(
            &ledger,
            None,
            vec![],
            vec![repair],
            &planned,
            &FoldState::new(),
        )
        .await;
        let expected = change == "nothing";
        assert_eq!(admitted.expect("decide"), expected, "{change}");
        assert_eq!(event_count(&a).await, before + usize::from(expected));
        if !expected {
            assert_eq!(freshness(&a).await, fresh, "{change}");
        }
    }
}

/// An empty repair makes the lock sequence exact, but folds nothing. A lagging sweep
/// afterwards still finds the watermark old, which withholds a legacy expiry.
#[tokio::test]
async fn an_empty_repair_never_refreshes_the_watermark() {
    let (a, b) = two_workspaces().await;
    let before = publish(&a, "a1").await;
    acquire_and_die(&a).await;
    publish(&b, "b1").await;
    let (_, _, freshness, repaired) = load_repaired_cut(
        &LedgerWriter::new(a.clone()),
        &MicroCompactor::new(a.clone()),
        None,
        |_| true,
    )
    .await
    .expect("repair");
    assert!(repaired);
    assert_eq!(freshness, LedgerFreshness::Current);
    let after = load_manifest(&a).await;
    assert!(after.epoch > before.epoch);
    assert_eq!(
        after.watermarks.last_processed_at,
        before.watermarks.last_processed_at
    );
}
