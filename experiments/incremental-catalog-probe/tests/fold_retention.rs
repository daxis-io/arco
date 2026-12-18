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
    Authority, Error, FoldIntent, Outcome, Protection, Refusal, RetentionPlan,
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
        self.inner.put(path, bytes, precondition).await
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

#[tokio::test]
async fn pinned_reader_resolves_exact_result_and_receipt_after_fold() {
    let f = fixture().await;
    let key = "schema/name/catalog/one";
    let receipt = "receipt/one";
    let before = f.authority.get_at(&f.cuts[0].token, key).await.unwrap().0;
    let before_receipt = f
        .authority
        .get_at(&f.cuts[0].token, receipt)
        .await
        .unwrap()
        .0;
    assert!(before.is_some() && before_receipt.is_some());
    let mut intent = FoldIntent::begin();
    let folded = f.authority.consolidate().await;
    assert!(intent.release(&folded));
    let output = &selected_packs(&f.storage).await;
    assert_eq!(output.len(), 1);

    // A cold reader pinned before the fold reads only the folded output.
    let reader = Authority::new(f.storage.clone());
    f.spy.inner.paths.lock().unwrap().clear();
    for (token, key) in [
        (&f.cuts[0].token, key),
        (&f.cuts[0].token, receipt),
        (&f.cuts[1].token, "schema/name/catalog/two"),
    ] {
        let value = reader.get_at(token, key).await.unwrap().0;
        assert!(value.is_some());
    }
    assert_eq!(
        reader.get_at(&f.cuts[0].token, key).await.unwrap().0,
        before
    );
    assert_eq!(
        reader.get_at(&f.cuts[0].token, receipt).await.unwrap().0,
        before_receipt
    );
    assert!(reader.get_at(&f.initial, "catalog/catalog").await.is_ok());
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

    let plan = f
        .authority
        .plan_fold_retention(&[f.cuts[0].token.clone(), f.initial.clone()], &[intent])
        .await;
    assert_eq!(plan.refusal, None);
    assert_eq!(keys(&plan), set(&f.inputs));
    assert!(plan.unverified.is_empty());
    let kept = &plan.protected[&output[0]];
    assert!(kept.contains(&Protection::SelectedHead) && kept.contains(&Protection::DurableRoot));
    assert!(kept.contains(&Protection::FixturePin));
    assert!(plan.protected.contains_key(HEAD));
    assert!(plan.protected.keys().any(|p| p.contains("/pages/")));
    assert_eq!(plan.work.put_attempts, 0);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn selected_roots_pins_and_open_fold_candidates_stay_protected() {
    let f = fixture().await;
    let before = f.spy.objects().await;
    // Before any fold every object is selected: nothing is a candidate.
    let plan = f
        .authority
        .plan_fold_retention(&[f.cuts[0].token.clone()], &[])
        .await;
    assert_eq!(plan.refusal, None);
    assert!(plan.reclaimable.is_empty() && plan.unverified.is_empty());
    for input in &f.inputs {
        assert!(plan.protected[input].contains(&Protection::SelectedHead));
        assert!(plan.protected[input].contains(&Protection::DurableRoot));
    }
    // An unretained pin fails closed.
    let other = Spy::default();
    let other = Arc::new(other);
    let stranger = Authority::new(ScopedStorage::new(other.clone(), "tenant", "other").unwrap());
    let foreign = stranger.initialize_fixture("catalog", 1).await.unwrap();
    let plan = f.authority.plan_fold_retention(&[foreign], &[]).await;
    assert_no_keys(&plan, Refusal::PinNotRetained);
    assert_eq!(f.spy.objects().await, before);

    // Fold, but keep the intent open: all candidates stay protected.
    let intent = FoldIntent::begin();
    f.authority.consolidate().await.unwrap();
    let plan = f
        .authority
        .plan_fold_retention(&[], &[intent.clone()])
        .await;
    assert_no_keys(&plan, Refusal::FoldInFlight);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn held_cas_overlap_makes_no_candidate_input_eligible() {
    let f = fixture().await;
    let (reached, release) = f.spy.inner.arm("/head.json", false);
    let mut intent = FoldIntent::begin();
    let task = tokio::spawn({
        let a = f.authority.clone();
        async move { a.consolidate().await }
    });
    reached.await.unwrap();
    // The CAS has been applied but its response is held: the writer is unresolved.
    let before = f.spy.objects().await;
    let held = f
        .authority
        .plan_fold_retention(&[], std::slice::from_ref(&intent))
        .await;
    assert_no_keys(&held, Refusal::FoldInFlight);
    for input in &f.inputs {
        assert!(!held.reclaimable.contains(input));
    }
    assert_eq!(f.spy.objects().await, before);
    // Without the fixture intent the same bytes look reclaimable; the intent is the guard.
    let unguarded = f.authority.plan_fold_retention(&[], &[]).await;
    assert_eq!(keys(&unguarded), set(&f.inputs));

    release.send(()).unwrap();
    let outcome = task.await.unwrap();
    assert!(intent.release(&outcome));
    let after = f
        .authority
        .plan_fold_retention(&[f.cuts[1].token.clone()], &[intent])
        .await;
    assert_eq!(after.refusal, None);
    assert_eq!(keys(&after), set(&f.inputs));
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn lost_ack_replay_keeps_identity_and_unresolved_publication_protects() {
    // Acknowledged through replay: original identity preserved, intent releasable.
    let f = fixture().await;
    let (reached, release) = f.spy.inner.arm("/head.json", true);
    let mut intent = FoldIntent::begin();
    let task = tokio::spawn({
        let a = f.authority.clone();
        async move { a.consolidate().await }
    });
    reached.await.unwrap();
    release.send(()).unwrap();
    let replayed = task.await.unwrap();
    assert!(replayed.is_ok());
    assert!(intent.release(&replayed));
    let reader = Authority::new(f.storage.clone());
    let again = reader.create_schema("catalog", "two", "two").await.unwrap();
    assert!(again.duplicate);
    assert_eq!(again.token, f.cuts[1].token);
    assert_eq!(again.token.logical_id(), f.cuts[1].token.logical_id());
    assert_eq!(
        f.authority
            .plan_fold_retention(&[], &[intent])
            .await
            .reclaimable
            .len(),
        2
    );

    // Unresolved: the ACK is not provable, so the intent stays open and protects.
    let f = fixture().await;
    let mut intent = FoldIntent::begin();
    f.spy.inner.fail_head.store(true, Ordering::SeqCst);
    let unresolved = f.authority.consolidate().await;
    assert!(matches!(unresolved, Err(Error::Ambiguous)));
    assert!(!intent.release(&unresolved) && intent.is_open());
    let plan = f
        .authority
        .plan_fold_retention(&[], std::slice::from_ref(&intent))
        .await;
    assert_no_keys(&plan, Refusal::FoldInFlight);
    // Resolution by a fresh, revalidated attempt releases it.
    let retry = f.authority.consolidate().await;
    assert!(intent.release(&retry));
    let plan = f.authority.plan_fold_retention(&[], &[intent]).await;
    assert_eq!(keys(&plan), set(&f.inputs));

    // Definite CAS loss revalidates; its orphan output is not mistaken for an input.
    let f = fixture().await;
    let (reached, release) = f.spy.inner.arm("/packs/", false);
    let mut intent = FoldIntent::begin();
    let task = tokio::spawn({
        let a = f.authority.clone();
        async move { a.consolidate().await }
    });
    reached.await.unwrap();
    Authority::new(f.storage.clone())
        .create_schema("catalog", "winner", "winner")
        .await
        .unwrap();
    release.send(()).unwrap();
    let lost = task.await.unwrap();
    assert!(matches!(lost, Err(Error::Conflict)));
    assert!(intent.release(&lost));
    let orphan_output = f.authority.plan_fold_retention(&[], &[]).await;
    assert_eq!(orphan_output.refusal, None);
    assert_eq!(
        keys(&orphan_output).len(),
        1,
        "loser output is the only orphan"
    );
    assert!(keys(&orphan_output).is_disjoint(&set(&f.inputs)));
    let mut again = FoldIntent::begin();
    let retry = f.authority.consolidate().await;
    assert!(again.release(&retry));
    let plan = f.authority.plan_fold_retention(&[], &[again]).await;
    assert_eq!(keys(&plan), set(&f.inputs));
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unreadable_root_incomplete_inventory_or_moving_authority_yield_no_keys() {
    // Missing root.
    let spy = Arc::new(Spy::default());
    let plan = Authority::new(spy.storage())
        .plan_fold_retention(&[], &[])
        .await;
    assert_no_keys(&plan, Refusal::RootUnreadable);

    let f = fixture().await;
    f.authority.consolidate().await.unwrap();
    let before = f.spy.objects().await;
    let ready = f.authority.plan_fold_retention(&[], &[]).await;
    assert_eq!(keys(&ready), set(&f.inputs));

    // Inventory cannot be listed.
    f.spy.fail_list.store(true, Ordering::SeqCst);
    let plan = f.authority.plan_fold_retention(&[], &[]).await;
    assert_no_keys(&plan, Refusal::InventoryIncomplete);
    f.spy.fail_list.store(false, Ordering::SeqCst);

    // Inventory silently omits a selected object.
    let selected = selected_packs(&f.storage).await.pop().unwrap();
    *f.spy.hide.lock().unwrap() = Some(selected);
    let plan = f.authority.plan_fold_retention(&[], &[]).await;
    assert_no_keys(&plan, Refusal::InventoryIncomplete);
    *f.spy.hide.lock().unwrap() = None;

    // Neither degraded plan wrote anything.
    assert_eq!(f.spy.objects().await, before);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);

    // Authority changes while candidates are being determined.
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
    let settled = f.authority.plan_fold_retention(&[], &[]).await;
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
    let frozen = f.spy.objects().await;
    let plan = f.authority.plan_fold_retention(&[], &[]).await;
    assert_no_keys(&plan, Refusal::RootUnreadable);
    assert_eq!(f.spy.objects().await, frozen);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unselected_objects_without_coverage_proof_are_retained_not_reported() {
    let f = fixture().await;
    f.authority.consolidate().await.unwrap();
    // A well-formed pack from a divergent lineage in the same scope.
    let other = Arc::new(Spy::default());
    let lineage = Authority::new(other.storage());
    lineage.initialize_fixture("catalog", 100).await.unwrap();
    lineage
        .create_schema("catalog", "divergent", "divergent")
        .await
        .unwrap();
    lineage.pack().await.unwrap();
    let path = selected_packs(&other.storage()).await.pop().unwrap();
    let bytes = other.storage().get_raw(&path).await.unwrap();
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
    let before = f.spy.objects().await;
    let plan = f.authority.plan_fold_retention(&[], &[]).await;
    assert_eq!(plan.refusal, None);
    assert_eq!(keys(&plan), set(&f.inputs));
    assert_eq!(plan.unverified.len(), 3);
    assert!(plan.unverified.contains(&path));
    assert_eq!(f.spy.objects().await, before);
    assert_eq!(f.spy.deletes.load(Ordering::SeqCst), 0);
}
