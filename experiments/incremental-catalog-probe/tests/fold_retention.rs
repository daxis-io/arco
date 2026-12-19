//! Advisory fold-retention reachability: simulated, read-only, zero deletes.
//!
//! Pins and in-flight folds are explicit fixture state; the experiment has no
//! durable pin or publisher registry. Reported keys are never deletion authority.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_core::ScopedStorage;
use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_incremental_catalog_probe::{
    Authority, Error, FoldIntent, Outcome, Protection, Refusal, RetentionPlan, Token,
};
use async_trait::async_trait;
use bytes::Bytes;
use support::Backend;
use tokio::sync::oneshot;

const HEAD: &str = "experiments/indexed-journal-v3/head.json";

/// Delegating backend that counts deletes and can degrade or pause listing.
#[derive(Default)]
struct Spy {
    inner: Arc<Backend>,
    deletes: AtomicU64,
    fail_list: AtomicBool,
    stuck_cursor: AtomicBool,
    head_applied: AtomicU64,
    fail_read: Mutex<Option<String>>,
    hide: Mutex<Option<String>>,
    list_pause: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

impl Spy {
    fn storage(self: &Arc<Self>) -> ScopedStorage {
        ScopedStorage::new(self.clone(), "tenant", "workspace").unwrap()
    }
    fn arm_list(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, seen) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        *self.list_pause.lock().unwrap() = Some((reached, wait));
        (seen, release)
    }
    async fn objects(&self) -> Vec<(String, String, u64)> {
        let mut all: Vec<_> = self
            .inner
            .inner
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|m| (m.path, m.version, m.size))
            .collect();
        all.sort();
        all
    }
}

#[async_trait]
impl StorageBackend for Spy {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        limit: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.inner.get_bounded_with_meta(path, limit).await
    }
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        if let Some(blocked) = self.fail_read.lock().unwrap().as_ref()
            && path.ends_with(blocked.as_str())
        {
            return Err(arco_core::Error::storage("selected payload unreadable"));
        }
        self.inner.get_range(path, range).await
    }
    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }
    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if !path.ends_with("/head.json") {
            return self.inner.put(path, bytes, precondition).await;
        }
        // Count HEAD publications that were applied, even when the response is lost.
        let before = self.inner.head(path).await?.map(|m| m.version);
        let result = self.inner.put(path, bytes, precondition).await;
        let after = self.inner.head(path).await?.map(|m| m.version);
        if before != after {
            self.head_applied.fetch_add(1, Ordering::SeqCst);
        }
        result
    }
    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        let pause = self.list_pause.lock().unwrap().take();
        if let Some((reached, release)) = pause {
            reached.send(()).unwrap();
            release.await.unwrap();
        }
        if self.fail_list.load(Ordering::SeqCst) {
            return Err(arco_core::Error::storage("listing unavailable"));
        }
        let mut page = self.inner.list_page(prefix, after, limit).await?;
        if self.stuck_cursor.load(Ordering::SeqCst) {
            page.next_start_after = after
                .map(str::to_string)
                .or_else(|| page.objects.last().map(|m| m.path.clone()));
        }
        if let Some(hidden) = self.hide.lock().unwrap().as_ref() {
            page.objects.retain(|m| !m.path.ends_with(hidden.as_str()));
        }
        Ok(page)
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

async fn selected_packs(storage: &ScopedStorage) -> Vec<String> {
    let head: serde_json::Value =
        serde_json::from_slice(&storage.get_raw(HEAD).await.unwrap()).unwrap();
    head["packs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["path"].as_str().unwrap().to_string())
        .collect()
}

struct Fixture {
    spy: Arc<Spy>,
    storage: ScopedStorage,
    authority: Authority,
    initial: arco_incremental_catalog_probe::Token,
    cuts: Vec<Outcome>,
    inputs: Vec<String>,
}

/// Two selected packs (revisions 1 and 2) over a fixture with standalone pages.
async fn fixture() -> Fixture {
    let spy = Arc::new(Spy::default());
    let storage = spy.storage();
    let authority = Authority::new(storage.clone());
    let initial = authority.initialize_fixture("catalog", 100).await.unwrap();
    let mut cuts = Vec::new();
    for name in ["one", "two"] {
        cuts.push(
            authority
                .create_schema("catalog", name, name)
                .await
                .unwrap(),
        );
        authority.pack().await.unwrap();
    }
    let inputs = selected_packs(&storage).await;
    assert_eq!(inputs.len(), 2);
    Fixture {
        spy,
        storage,
        authority,
        initial,
        cuts,
        inputs,
    }
}

fn keys(plan: &RetentionPlan) -> BTreeSet<String> {
    plan.reclaimable.iter().cloned().collect()
}

fn set(paths: &[String]) -> BTreeSet<String> {
    paths.iter().cloned().collect()
}

fn assert_no_keys(plan: &RetentionPlan, why: Refusal) {
    assert_eq!(plan.refusal, Some(why));
    assert!(plan.reclaimable.is_empty());
    assert_eq!(plan.work.put_attempts, 0);
}

/// Plans while proving the planner issued no PUT attempt, delete or object change.
async fn guarded(
    spy: &Arc<Spy>,
    authority: &Authority,
    pins: &[Token],
    intents: &[FoldIntent],
) -> RetentionPlan {
    let objects = spy.objects().await;
    let puts = spy.inner.counts.put.load(Ordering::SeqCst);
    let deletes = spy.deletes.load(Ordering::SeqCst);
    let plan = authority.plan_fold_retention(pins, intents).await;
    assert_eq!(
        spy.inner.counts.put.load(Ordering::SeqCst),
        puts,
        "planner attempted a PUT"
    );
    assert_eq!(spy.deletes.load(Ordering::SeqCst), deletes);
    assert_eq!(plan.work.put_attempts, 0);
    assert_eq!(spy.objects().await, objects);
    plan
}

async fn pack_objects(storage: &ScopedStorage) -> BTreeSet<String> {
    storage
        .list_meta("experiments/indexed-journal-v3/packs")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path.as_str().to_string())
        .collect()
}

async fn value(authority: &Authority, token: &Token, key: &str) -> Option<Vec<u8>> {
    authority.get_at(token, key).await.unwrap().0
}

#[tokio::test]
async fn pinned_reader_resolves_exact_result_and_receipt_after_fold() {
    let f = fixture().await;
    let key = "schema/name/catalog/one";
    let receipt = "receipt/one";
    let before = value(&f.authority, &f.cuts[0].token, key).await;
    let before_receipt = value(&f.authority, &f.cuts[0].token, receipt).await;
    assert_eq!(before.as_deref(), Some(f.cuts[0].schema.id.as_bytes()));
    assert!(before_receipt.is_some());
    let intent = FoldIntent::begin();
    assert!(intent.consolidate(&f.authority).await.is_ok());
    assert!(intent.release(&f.authority).await);
    let output = selected_packs(&f.storage).await;
    assert_eq!(output.len(), 1);

    // A cold reader pinned before the fold reads only the folded output.
    let reader = Authority::new(f.storage.clone());
    f.spy.inner.paths.lock().unwrap().clear();
    assert_eq!(value(&reader, &f.cuts[0].token, key).await, before);
    assert_eq!(
        value(&reader, &f.cuts[0].token, receipt).await,
        before_receipt
    );
    assert!(
        value(&reader, &f.cuts[1].token, "schema/name/catalog/two")
            .await
            .is_some()
    );
    assert!(
        value(&reader, &f.initial, "catalog/catalog")
            .await
            .is_some()
    );
    // The old token excludes the newer schema and its receipt, before and after the fold.
    for key in ["schema/name/catalog/two", "receipt/two"] {
        assert!(value(&reader, &f.cuts[0].token, key).await.is_none());
    }
    let read = f.spy.inner.paths.lock().unwrap().clone();
    assert!(read.iter().any(|p| p.ends_with(&output[0])));
    for input in &f.inputs {
        assert!(
            !read.iter().any(|p| p.ends_with(input)),
            "pinned read touched fold input {input}"
        );
    }
    // The original request replays to the original revision and schema result.
    let replay = reader.create_schema("catalog", "one", "one").await.unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.token, f.cuts[0].token);
    assert_eq!(replay.schema, f.cuts[0].schema);

    let plan = guarded(
        &f.spy,
        &f.authority,
        &[f.cuts[0].token.clone(), f.initial.clone()],
        &[intent],
    )
    .await;
    assert_eq!(plan.refusal, None);
    assert_eq!(keys(&plan), set(&f.inputs));
    assert!(plan.unverified.is_empty());
    let kept = &plan.protected[&output[0]];
    assert!(kept.contains(&Protection::SelectedHead) && kept.contains(&Protection::DurableRoot));
    assert!(kept.contains(&Protection::FixturePin));
    assert!(plan.protected.contains_key(HEAD));
    assert!(plan.protected.keys().any(|p| p.contains("/pages/")));
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn selected_roots_pins_and_open_fold_candidates_stay_protected() {
    let f = fixture().await;
    // Before any fold every object is selected: nothing is a candidate.
    let plan = guarded(&f.spy, &f.authority, &[f.cuts[0].token.clone()], &[]).await;
    assert_eq!(plan.refusal, None);
    assert!(plan.reclaimable.is_empty() && plan.unverified.is_empty());
    for input in &f.inputs {
        assert!(plan.protected[input].contains(&Protection::SelectedHead));
        assert!(plan.protected[input].contains(&Protection::DurableRoot));
    }
    // Pins must equal a retained root; none of these do.
    let other = Arc::new(Spy::default());
    let stranger = Authority::new(ScopedStorage::new(other.clone(), "tenant", "other").unwrap());
    let foreign = stranger.initialize_fixture("catalog", 1).await.unwrap();
    // Same scope, divergent lineage: a well-formed token that this root never selected.
    let lineage = Authority::new(other_lineage_storage().await.0);
    let divergent = lineage
        .create_schema("catalog", "divergent", "divergent")
        .await
        .unwrap()
        .token;
    // Same revision and identity, altered state digest.
    let mut forged = serde_json::to_value(&f.cuts[0].token).unwrap();
    forged["state"]["digest"] = serde_json::json!("0".repeat(64));
    let forged: Token = serde_json::from_value(forged).unwrap();
    for pin in [foreign, divergent, forged] {
        let plan = guarded(&f.spy, &f.authority, &[pin], &[]).await;
        assert_no_keys(&plan, Refusal::PinNotRetained);
    }

    // Fold, but keep an unreleased intent open: all candidates stay protected.
    let intent = FoldIntent::begin();
    f.authority.consolidate().await.unwrap();
    let plan = guarded(&f.spy, &f.authority, &[], &[intent]).await;
    assert_no_keys(&plan, Refusal::FoldInFlight);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

/// A divergent same-scope lineage whose fixture rows match but whose revisions differ.
async fn other_lineage_storage() -> (ScopedStorage, Arc<Spy>) {
    let other = Arc::new(Spy::default());
    let storage = other.storage();
    Authority::new(storage.clone())
        .initialize_fixture("catalog", 100)
        .await
        .unwrap();
    (storage, other)
}

#[tokio::test]
async fn held_cas_overlap_makes_no_candidate_input_eligible() {
    let f = fixture().await;
    let (reached, release) = f.spy.inner.arm("/head.json", false);
    let intent = FoldIntent::begin();
    let task = tokio::spawn({
        let (a, intent) = (f.authority.clone(), intent.clone());
        async move { intent.consolidate(&a).await }
    });
    reached.await.unwrap();
    // The CAS has been applied but its response is held: the writer is unresolved.
    assert!(
        !intent.release(&f.authority).await,
        "held CAS must not release"
    );
    let held = guarded(&f.spy, &f.authority, &[], std::slice::from_ref(&intent)).await;
    assert_no_keys(&held, Refusal::FoldInFlight);
    for input in &f.inputs {
        assert!(!held.reclaimable.contains(input));
    }
    // Without the fixture intent the same bytes look reclaimable; the intent is the guard.
    let unguarded = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_eq!(keys(&unguarded), set(&f.inputs));

    release.send(()).unwrap();
    assert!(task.await.unwrap().is_ok());
    assert!(intent.release(&f.authority).await);
    let after = guarded(&f.spy, &f.authority, &[f.cuts[1].token.clone()], &[intent]).await;
    assert_eq!(after.refusal, None);
    assert_eq!(keys(&after), set(&f.inputs));
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn lost_ack_replay_keeps_identity_and_applies_one_head_publication() {
    let f = fixture().await;
    let applied = f.spy.head_applied.load(Ordering::SeqCst);
    let receipt_before = value(&f.authority, &f.cuts[1].token, "receipt/two").await;
    assert!(receipt_before.is_some());
    let (reached, release) = f.spy.inner.arm("/head.json", true);
    let intent = FoldIntent::begin();
    let task = tokio::spawn({
        let (a, intent) = (f.authority.clone(), intent.clone());
        async move { intent.consolidate(&a).await }
    });
    reached.await.unwrap();
    release.send(()).unwrap();
    assert!(task.await.unwrap().is_ok(), "replay acknowledges the fold");
    assert!(intent.release(&f.authority).await);
    assert_eq!(f.spy.head_applied.load(Ordering::SeqCst), applied + 1);
    let reader = Authority::new(f.storage.clone());
    let again = reader.create_schema("catalog", "two", "two").await.unwrap();
    assert!(again.duplicate);
    assert_eq!(again.token, f.cuts[1].token);
    assert_eq!(again.token.logical_id(), f.cuts[1].token.logical_id());
    assert_eq!(again.schema, f.cuts[1].schema);
    // Recovery and replay performed no second applied HEAD publication.
    assert_eq!(f.spy.head_applied.load(Ordering::SeqCst), applied + 1);
    let output = selected_packs(&f.storage).await;
    assert_eq!(output.len(), 1);
    assert!(!f.inputs.contains(&output[0]));
    assert_eq!(
        value(&reader, &f.cuts[1].token, "receipt/two").await,
        receipt_before
    );
    let plan = guarded(&f.spy, &f.authority, &[], &[intent]).await;
    assert_eq!(keys(&plan), set(&f.inputs));
    assert!(plan.protected[&output[0]].contains(&Protection::SelectedHead));
}

#[tokio::test]
async fn unresolved_fold_stays_protected_against_unrelated_outcomes() {
    let f = fixture().await;
    let intent = FoldIntent::begin();
    f.spy.inner.fail_head.store(true, Ordering::SeqCst);
    let unresolved = intent.consolidate(&f.authority).await;
    assert!(matches!(unresolved, Err(Error::Ambiguous)));
    assert!(!intent.release(&f.authority).await);

    // Unrelated definite loss and unrelated successes do not resolve this attempt.
    let stale = f
        .authority
        .prepare_create("catalog", "stale", "stale")
        .await
        .unwrap();
    Authority::new(f.storage.clone())
        .create_schema("catalog", "unrelated", "unrelated")
        .await
        .unwrap();
    assert!(matches!(
        f.authority.publish(stale).await,
        Err(Error::Conflict)
    ));
    f.authority.pack().await.unwrap();
    assert!(!intent.release(&f.authority).await && intent.is_open());
    let plan = guarded(&f.spy, &f.authority, &[], std::slice::from_ref(&intent)).await;
    assert_no_keys(&plan, Refusal::FoldInFlight);

    // The ambiguous original cannot be overwritten or retried through the same intent.
    assert!(matches!(
        intent.clone().consolidate(&f.authority).await,
        Err(Error::Invalid(_))
    ));
    assert!(!intent.release(&f.authority).await && intent.is_open());

    // The original CAS never applied. A later, distinct fold selects the identical
    // content-addressed output; that equivalence is reachability, not evidence about
    // the original attempt, so the original stays open permanently.
    let fresh = FoldIntent::begin();
    assert!(fresh.consolidate(&f.authority).await.is_ok());
    assert!(
        fresh.release(&f.authority).await,
        "fresh intent closes on its own evidence"
    );
    let other = Authority::new(f.storage.clone());
    for authority in [&f.authority, &other] {
        assert!(!intent.release(authority).await);
    }
    assert!(
        intent.is_open(),
        "equivalent selection must not clear the original"
    );
    let plan = guarded(&f.spy, &f.authority, &[], &[intent.clone(), fresh.clone()]).await;
    assert_no_keys(&plan, Refusal::FoldInFlight);
    // The fresh intent alone, independently closed, leaves the inputs advisory.
    let plan = guarded(&f.spy, &f.authority, &[], &[fresh]).await;
    assert_eq!(plan.refusal, None);
    assert_eq!(keys(&plan), set(&f.inputs));
    assert!(plan.unverified.is_empty());
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn single_use_intent_rejects_overlap_reuse_wrong_authority_and_cancellation() {
    let f = fixture().await;
    let (reached, release) = f.spy.inner.arm("/packs/", false);
    let intent = FoldIntent::begin();
    let task = tokio::spawn({
        let (a, intent) = (f.authority.clone(), intent.clone());
        async move { intent.consolidate(&a).await }
    });
    reached.await.unwrap();
    // Overlapping clone: rejected before any storage effect.
    let puts = f.spy.inner.counts.put.load(Ordering::SeqCst);
    assert!(matches!(
        intent.clone().consolidate(&f.authority).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(f.spy.inner.counts.put.load(Ordering::SeqCst), puts);
    // Release while Running is refused.
    assert!(!intent.release(&f.authority).await && intent.is_open());
    release.send(()).unwrap();
    assert!(task.await.unwrap().is_ok());
    // Reuse after the attempt was recorded is rejected, even by another authority.
    let other = Authority::new(f.storage.clone());
    for authority in [&f.authority, &other] {
        assert!(matches!(
            intent.consolidate(authority).await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(!intent.release(&other).await && intent.is_open());
    assert!(intent.release(&f.authority).await && !intent.is_open());
    // Reuse after closure is rejected; release stays idempotent.
    assert!(matches!(
        intent.consolidate(&f.authority).await,
        Err(Error::Invalid(_))
    ));
    assert!(intent.release(&f.authority).await);
    assert!(
        !intent.release(&other).await,
        "closed success is bound to the original authority"
    );

    // A cancelled invocation never records evidence and stays open permanently.
    let g = fixture().await;
    let (reached, _hold) = g.spy.inner.arm("/packs/", false);
    let doomed = FoldIntent::begin();
    let task = tokio::spawn({
        let (a, doomed) = (g.authority.clone(), doomed.clone());
        async move { doomed.consolidate(&a).await }
    });
    reached.await.unwrap();
    task.abort();
    assert!(task.await.is_err());
    assert!(doomed.is_open() && !doomed.release(&g.authority).await);
    assert!(matches!(
        doomed.consolidate(&g.authority).await,
        Err(Error::Invalid(_))
    ));
    let plan = guarded(&g.spy, &g.authority, &[], &[doomed]).await;
    assert_no_keys(&plan, Refusal::FoldInFlight);
}

#[tokio::test]
async fn staged_output_before_cas_then_forced_conflict_revalidates_without_loss() {
    let f = fixture().await;
    let old_head = f.storage.get_raw(HEAD).await.unwrap();
    let packs_before = pack_objects(&f.storage).await;
    let (reached, release) = f.spy.inner.arm("/packs/", false);
    let intent = FoldIntent::begin();
    let task = tokio::spawn({
        let (a, intent) = (f.authority.clone(), intent.clone());
        async move { intent.consolidate(&a).await }
    });
    reached.await.unwrap();

    // Phase barrier: output staged, old HEAD still selected byte-for-byte.
    assert_eq!(f.storage.get_raw(HEAD).await.unwrap(), old_head);
    assert_eq!(selected_packs(&f.storage).await, f.inputs);
    let staged: Vec<_> = pack_objects(&f.storage)
        .await
        .difference(&packs_before)
        .cloned()
        .collect();
    assert_eq!(staged.len(), 1, "exactly one staged output");
    let staged_bytes = f.storage.get_raw(&staged[0]).await.unwrap();
    assert!(!intent.release(&f.authority).await);
    let guard = guarded(&f.spy, &f.authority, &[], std::slice::from_ref(&intent)).await;
    assert_no_keys(&guard, Refusal::FoldInFlight);
    // The authenticated plan sees the staged object as an exact, fully covered orphan.
    let view = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_eq!(keys(&view), set(&staged));

    // Force a definite CAS loss.
    let winner = Authority::new(f.storage.clone())
        .create_schema("catalog", "winner", "winner")
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(matches!(task.await.unwrap(), Err(Error::Conflict)));
    assert!(intent.release(&f.authority).await);
    assert_eq!(f.storage.get_raw(&staged[0]).await.unwrap(), staged_bytes);
    assert_eq!(selected_packs(&f.storage).await, f.inputs);

    // Revalidation: the fresh attempt re-derives the same output and keeps the winner.
    let receipt_before = value(
        &Authority::new(f.storage.clone()),
        &winner.token,
        "receipt/winner",
    )
    .await;
    assert!(receipt_before.is_some());
    let retry = FoldIntent::begin();
    assert!(retry.consolidate(&f.authority).await.is_ok());
    assert!(retry.release(&f.authority).await);
    assert_eq!(selected_packs(&f.storage).await, staged);
    let reader = Authority::new(f.storage.clone());
    assert_eq!(
        value(&reader, &winner.token, "schema/name/catalog/winner")
            .await
            .as_deref(),
        Some(winner.schema.id.as_bytes())
    );
    assert_eq!(
        value(&reader, &winner.token, "receipt/winner").await,
        receipt_before
    );
    let replay = reader
        .create_schema("catalog", "winner", "winner")
        .await
        .unwrap();
    assert!(replay.duplicate && replay.token == winner.token && replay.schema == winner.schema);
    let plan = guarded(
        &f.spy,
        &f.authority,
        std::slice::from_ref(&winner.token),
        &[retry],
    )
    .await;
    assert_eq!(keys(&plan), set(&f.inputs));
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unreadable_root_incomplete_inventory_or_moving_authority_yield_no_keys() {
    // Missing root.
    let spy = Arc::new(Spy::default());
    let plan = guarded(&spy, &Authority::new(spy.storage()), &[], &[]).await;
    assert_no_keys(&plan, Refusal::RootUnreadable);

    let f = fixture().await;
    f.authority.consolidate().await.unwrap();
    let baseline = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_eq!(baseline.refusal, None);
    assert_eq!(keys(&baseline), set(&f.inputs));
    let page = baseline
        .protected
        .keys()
        .find(|p| p.contains("/pages/"))
        .unwrap()
        .clone();
    let selected = selected_packs(&f.storage).await.pop().unwrap();

    // Inventory cannot be listed.
    f.spy.fail_list.store(true, Ordering::SeqCst);
    let plan = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_no_keys(&plan, Refusal::InventoryIncomplete);
    f.spy.fail_list.store(false, Ordering::SeqCst);

    // A non-advancing cursor is rejected instead of looping.
    f.spy.stuck_cursor.store(true, Ordering::SeqCst);
    let plan = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_no_keys(&plan, Refusal::InventoryIncomplete);
    f.spy.stuck_cursor.store(false, Ordering::SeqCst);

    // Listing silently omits HEAD, a selected pack, or a reachable standalone page.
    for omitted in [HEAD.to_string(), selected.clone(), page] {
        let baseline = guarded(&f.spy, &f.authority, &[], &[]).await;
        assert_eq!(keys(&baseline), set(&f.inputs), "baseline before {omitted}");
        *f.spy.hide.lock().unwrap() = Some(omitted);
        let plan = guarded(&f.spy, &f.authority, &[], &[]).await;
        assert_no_keys(&plan, Refusal::InventoryIncomplete);
        *f.spy.hide.lock().unwrap() = None;
    }

    // A selected payload cannot be read by a cold reader.
    let cold = Authority::new(f.storage.clone());
    let baseline = guarded(&f.spy, &cold, &[], &[]).await;
    assert_eq!(keys(&baseline), set(&f.inputs));
    *f.spy.fail_read.lock().unwrap() = Some(selected);
    let plan = guarded(&f.spy, &Authority::new(f.storage.clone()), &[], &[]).await;
    assert_no_keys(&plan, Refusal::InventoryIncomplete);
    *f.spy.fail_read.lock().unwrap() = None;
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);

    // Authority changes while candidates are being determined.
    let puts = f.spy.inner.counts.put.load(Ordering::SeqCst);
    let (reached, release) = f.spy.arm_list();
    let task = tokio::spawn({
        let a = f.authority.clone();
        async move { a.plan_fold_retention(&[], &[]).await }
    });
    reached.await.unwrap();
    Authority::new(f.storage.clone())
        .create_schema("catalog", "moving", "moving")
        .await
        .unwrap();
    release.send(()).unwrap();
    let plan = task.await.unwrap();
    assert_no_keys(&plan, Refusal::AuthorityChanged);
    assert_eq!(
        f.spy.inner.counts.put.load(Ordering::SeqCst),
        puts + 1,
        "only the concurrent writer's one HEAD put; the planner issued none"
    );
    let settled = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_eq!(keys(&settled), set(&f.inputs));

    // Corrupt HEAD is unreadable and still writes nothing.
    f.spy
        .inner
        .inner
        .put(
            &format!("tenant=tenant/workspace=workspace/{HEAD}"),
            Bytes::from_static(b"{"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let plan = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_no_keys(&plan, Refusal::RootUnreadable);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unselected_objects_without_coverage_proof_are_retained_not_reported() {
    let f = fixture().await;
    f.authority.consolidate().await.unwrap();
    // A well-formed pack from a divergent lineage in the same scope.
    let (storage, _other) = other_lineage_storage().await;
    let lineage = Authority::new(storage.clone());
    lineage
        .create_schema("catalog", "divergent", "divergent")
        .await
        .unwrap();
    lineage.pack().await.unwrap();
    let path = selected_packs(&storage).await.pop().unwrap();
    let bytes = storage.get_raw(&path).await.unwrap();
    let full = format!("tenant=tenant/workspace=workspace/{path}");
    f.spy
        .inner
        .inner
        .put(&full, bytes, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    // Corrupt and non-pack strays.
    let stray = format!(
        "tenant=tenant/workspace=workspace/experiments/indexed-journal-v3/packs/{}.bin",
        "0".repeat(64)
    );
    f.spy
        .inner
        .inner
        .put(&stray, Bytes::from_static(b"junk"), WritePrecondition::None)
        .await
        .unwrap();
    let page = "tenant=tenant/workspace=workspace/experiments/indexed-journal-v3/pages/stray.json";
    f.spy
        .inner
        .inner
        .put(page, Bytes::from_static(b"{}"), WritePrecondition::None)
        .await
        .unwrap();
    let plan = guarded(&f.spy, &f.authority, &[], &[]).await;
    assert_eq!(plan.refusal, None);
    assert_eq!(keys(&plan), set(&f.inputs));
    assert_eq!(plan.unverified.len(), 3);
    assert!(plan.unverified.contains(&path));
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}
