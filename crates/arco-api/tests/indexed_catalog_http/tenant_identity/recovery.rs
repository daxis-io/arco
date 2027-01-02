//! What the queue does after a HEAD write whose outcome nobody knows. The test
//! decides when the delayed original reaches the store, so no case needs a sleep.

use super::*;
use crate::faults::{Faults, Kind, LateWrite, Outcome, Pause as Hold};
use arco_catalog::CatalogError;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::catalog_authority::IndexedCatalogQueue;
use arco_uc::permissions::{CompiledPermissionSource, RequestMarker};
use futures::FutureExt;
use futures::future::join_all;

#[path = "recovery/wire.rs"]
mod wire;

const COLLEAGUE: &str = "tenant-login";

fn etag(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Replaces an object whose bytes still have this hash. The wrapped store
/// compares its own version, so nothing can change in between.
async fn replace(
    data: &Backend,
    path: &str,
    bytes: Bytes,
    expected: &str,
) -> arco_core::Result<WriteResult> {
    let (current, meta) = data.inner.get_bounded_with_meta(path, 1 << 20).await?;
    if etag(&current) != expected {
        return Ok(WriteResult::PreconditionFailed {
            current_version: etag(&current),
        });
    }
    data.put(path, bytes, WritePrecondition::MatchesVersion(meta.version))
        .await
}

/// Versions that depend on the bytes alone, as R2 and S3 compare them. Equal
/// bytes bring an old version back, which the counter of the memory store hides.
struct Etags(Arc<Backend>);

#[async_trait]
impl StorageBackend for Etags {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.0.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let (bytes, mut meta) = self.0.get_bounded_with_meta(path, max_bytes).await?;
        meta.version = etag(&bytes);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.0.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let version = etag(&data);
        let answer = match precondition {
            WritePrecondition::MatchesVersion(expected) => {
                replace(&self.0, path, data, &expected).await?
            }
            other => self.0.put(path, data, other).await?,
        };
        Ok(match answer {
            WriteResult::Success { .. } => WriteResult::Success { version },
            refused @ WriteResult::PreconditionFailed { .. } => refused,
        })
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.0.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.0.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<arco_core::storage::ListPage> {
        self.0.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let Some(mut meta) = self.0.head(path).await? else {
            return Ok(None);
        };
        meta.version = etag(&self.0.inner.get(path).await?);
        Ok(Some(meta))
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.0.signed_url(path, expiry).await
    }
}

/// One queued server whose HEAD writes can be lost, held and delivered late.
/// Peers and operators use `store` directly and are not in the log.
struct Recovery {
    store: Metastore,
    faults: Arc<Faults>,
    server: Router,
}

impl Recovery {
    async fn new(content_versions: bool) -> Self {
        let store = Metastore::registered(true).await;
        let data = store.data.clone();
        if content_versions {
            Self::over(store, Arc::new(Etags(data))).await
        } else {
            Self::over(store, data).await
        }
    }

    async fn over(store: Metastore, data: Arc<dyn StorageBackend>) -> Self {
        let faults = Arc::new(Faults::new(data, 1));
        let server = serve(&store, &faults).await;
        Self {
            store,
            faults,
            server,
        }
    }

    async fn create(&self, who: &str, label: &str, name: &str) -> Answer {
        create(&self.server, who, label, name).await
    }

    /// The caller is told that the outcome is unknown. The returned write has
    /// not reached the store yet.
    async fn lose(&self, who: &str, label: &str, name: &str) -> LateWrite {
        let sent = self.writes().len();
        let late = self.faults.fail_write_and_land_later(HEAD, 1);
        assert_unknown(&self.create(who, label, name).await);
        assert_eq!(self.writes().len(), sent + 1, "one write and no retry");
        late
    }

    /// What the store did with each HEAD write of the server, in sending order.
    fn writes(&self) -> Vec<&'static str> {
        let log = self.faults.log().into_iter();
        log.filter(|sent| sent.kind == Kind::ConditionalPut && sent.path.ends_with(HEAD))
            .map(|sent| match sent.store.as_slice() {
                [] => "undelivered",
                [Outcome::Ok] => "landed",
                [Outcome::Refused] => "refused",
                [Outcome::Error(_)] => "failed",
                other => panic!("delivered more than once: {other:?}"),
            })
            .collect()
    }

    /// Exactly these keys took effect, each once and in this order.
    async fn assert_committed(&self, labels: &[&str]) {
        let (audit, receipts) = self.store.selected().await;
        let found: Vec<_> = audit.iter().map(|row| row["receipt"].clone()).collect();
        let expected: Vec<_> = labels.iter().map(|label| json!(key(label))).collect();
        assert_eq!(found, expected);
        assert_eq!(receipts, labels.len());
    }
}

/// Another server process with a queue over the same storage.
async fn serve(store: &Metastore, faults: &Arc<Faults>) -> Router {
    let mut config = store.tenant_config();
    config.indexed_catalog_queue = true;
    Box::pin(
        Server::with_storage_backend(config, faults.clone())
            .open_indexed_catalog(store.registry.clone()),
    )
    .await
    .unwrap()
    .test_router()
}

/// Runs `request` until its HEAD write is about to reach the store.
async fn held<T: std::fmt::Debug>(hold: &mut Hold, request: impl Future<Output = T>) {
    tokio::select! {
        reached = hold.reached() => reached.unwrap(),
        answer = request => panic!("answered without a HEAD write: {answer:?}"),
    }
}

fn assert_created(answer: &Answer) {
    assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);
}

fn assert_unknown(answer: &Answer) {
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        answer.body.get("code").unwrap(),
        "CATALOG_AUTHORITY_UNKNOWN_OUTCOME"
    );
    assert!(answer.retry_after);
}

// ============================================================================
// The original against a follower
// ============================================================================

#[tokio::test]
async fn a_delayed_original_is_dead_once_a_follower_published() {
    for content_versions in [false, true] {
        let case = Recovery::new(content_versions).await;
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        assert_created(&case.create(SUBJECT, "k2", "inventory").await);
        original.land().await.unwrap();
        assert_eq!(case.writes(), ["refused", "landed"]);
        case.assert_committed(&["k2"]).await;

        let retried = case.create(SUBJECT, "k1", "sales").await;
        assert_created(&retried);
        assert_eq!(case.create(SUBJECT, "k1", "sales").await, retried);
        assert_eq!(case.writes(), ["refused", "landed", "landed"]);
        case.assert_committed(&["k2", "k1"]).await;
    }
}

#[tokio::test]
async fn a_follower_conflicts_with_an_original_that_lands_first() {
    for content_versions in [false, true] {
        let case = Recovery::new(content_versions).await;
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        let mut hold = case.faults.pause_before_write(HEAD, 1);
        let mut follower = Box::pin(case.create(SUBJECT, "k2", "inventory"));
        held(&mut hold, &mut follower).await;
        // Both writes name the same base. The original can still use it.
        assert_eq!(case.writes(), ["undelivered", "undelivered"]);
        original.land().await.unwrap();
        hold.release();
        assert_created(&follower.await);
        assert_eq!(case.writes(), ["landed", "refused", "landed"]);

        let replay = case.create(SUBJECT, "k1", "sales").await;
        assert_created(&replay);
        let peer = case.store.tenant_server().await;
        assert_eq!(get(&peer, SUBJECT, "sales").await.raw, replay.raw);
        assert_eq!(case.writes().len(), 3, "a replay wrote");
        case.assert_committed(&["k1", "k2"]).await;
    }
}

#[tokio::test]
async fn another_writer_can_win_over_the_original_and_the_follower() {
    let case = Recovery::new(true).await;
    let peer = case.store.tenant_server().await;
    let mut original = case.lose(SUBJECT, "k1", "sales").await;
    let mut hold = case.faults.pause_before_write(HEAD, 1);
    let mut follower = Box::pin(case.create(SUBJECT, "k2", "inventory"));
    held(&mut hold, &mut follower).await;
    assert_created(&create(&peer, SUBJECT, "k3", "peer").await);
    hold.release();
    assert_created(&follower.await);
    original.land().await.unwrap();
    assert_created(&case.create(SUBJECT, "k1", "sales").await);
    assert_eq!(case.writes(), ["refused", "refused", "landed", "landed"]);
    case.assert_committed(&["k3", "k2", "k1"]).await;
}

#[tokio::test]
async fn only_one_of_several_unknown_writes_can_land() {
    for content_versions in [false, true] {
        let case = Recovery::new(content_versions).await;
        let creates = [("k1", "a"), ("k2", "b"), ("k3", "c")];
        let mut late = Vec::new();
        for (label, name) in creates {
            late.push(case.lose(SUBJECT, label, name).await);
        }
        for write in late.iter_mut().rev() {
            write.land().await.unwrap();
        }
        assert_eq!(case.writes(), ["refused", "refused", "landed"]);
        case.assert_committed(&["k3"]).await;
        for (label, name) in creates {
            assert_created(&case.create(SUBJECT, label, name).await);
        }
        assert_eq!(case.writes()[3..], ["landed", "landed"]);
        case.assert_committed(&["k3", "k1", "k2"]).await;
    }
}

#[tokio::test]
async fn a_follower_that_loses_its_reply_is_still_proved() {
    let case = Recovery::new(true).await;
    let mut original = case.lose(SUBJECT, "k1", "sales").await;
    case.faults.lose_reply(HEAD, 1);
    assert_created(&case.create(SUBJECT, "k2", "inventory").await);
    original.land().await.unwrap();
    assert!(case.faults.unfired().is_empty());
    assert_eq!(case.writes(), ["refused", "landed"]);
    case.assert_committed(&["k2"]).await;
}

/// The cases above rely on HEAD bytes that never repeat. Show that the content
/// versions of this file would let the original land if they did.
#[tokio::test]
async fn repeated_head_bytes_revive_a_delayed_write_only_on_content_versions() {
    for (content_versions, outcome) in [(false, "refused"), (true, "landed")] {
        let case = Recovery::new(content_versions).await;
        let indexed = &case.store.indexed;
        let base = indexed.get_raw(arco_indexed_state::HEAD).await.unwrap();
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        let peer = case.store.tenant_server().await;
        assert_created(&create(&peer, SUBJECT, "k2", "inventory").await);
        case.store.restore_root(base).await;
        original.land().await.unwrap();
        assert_eq!(case.writes(), [outcome]);
    }
}

// ============================================================================
// The same key or name while the original is delayed
// ============================================================================

async fn retry_races_the_original(restart: bool) {
    for original_first in [true, false] {
        let case = Recovery::new(true).await;
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        let server = if restart {
            serve(&case.store, &case.faults).await
        } else {
            case.server.clone()
        };
        let mut hold = case.faults.pause_before_write(HEAD, 1);
        let mut retry = Box::pin(create(&server, SUBJECT, "k1", "sales"));
        held(&mut hold, &mut retry).await;
        if original_first {
            original.land().await.unwrap();
        }
        hold.release();
        let answer = retry.await;
        assert_created(&answer);
        if !original_first {
            original.land().await.unwrap();
        }
        let outcomes = if original_first {
            ["landed", "refused"]
        } else {
            ["refused", "landed"]
        };
        assert_eq!(case.writes(), outcomes);
        case.assert_committed(&["k1"]).await;
        assert_eq!(create(&server, SUBJECT, "k1", "sales").await, answer);
        let peer = case.store.tenant_server().await;
        assert_eq!(get(&peer, SUBJECT, "sales").await.raw, answer.raw);
        assert_eq!(case.writes().len(), 2, "a replay wrote");
    }
}

#[tokio::test]
async fn a_retry_on_the_same_server_creates_once_in_either_order() {
    retry_races_the_original(false).await;
}

#[tokio::test]
async fn a_retry_on_a_restarted_server_creates_once_in_either_order() {
    retry_races_the_original(true).await;
}

#[tokio::test]
async fn one_key_with_another_request_never_gets_the_originals_result() {
    for original_first in [true, false] {
        let case = Recovery::new(true).await;
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        let mut hold = case.faults.pause_before_write(HEAD, 1);
        let mut other = Box::pin(case.create(SUBJECT, "k1", "other"));
        held(&mut hold, &mut other).await;
        if original_first {
            original.land().await.unwrap();
        }
        hold.release();
        let other = other.await;
        if !original_first {
            original.land().await.unwrap();
        }
        let retried = case.create(SUBJECT, "k1", "sales").await;
        let (owner, loser, absent) = if original_first {
            assert_eq!(case.writes(), ["landed", "refused"]);
            (("sales", &retried), &other, "other")
        } else {
            assert_eq!(case.writes(), ["refused", "landed"]);
            (("other", &other), &retried, "sales")
        };
        assert_created(owner.1);
        assert_eq!(owner.1.body["name"], owner.0);
        assert_eq!(loser.status, StatusCode::PRECONDITION_FAILED);
        assert!(!loser.raw.contains(owner.1.body["id"].as_str().unwrap()));
        let hidden = get(&case.server, SUBJECT, absent).await;
        assert_eq!(hidden.status, StatusCode::NOT_FOUND);
        case.assert_committed(&["k1"]).await;
    }
}

#[tokio::test]
async fn another_caller_can_take_the_name_in_the_group_of_the_retry() {
    for original_first in [true, false] {
        let case = Recovery::new(true).await;
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        let mut hold = case.faults.pause_before_write(HEAD, 1);
        // The last member always writes. A split group would need one more PUT.
        let mut group = Box::pin(join_all([
            case.create(COLLEAGUE, "k2", "sales"),
            case.create(SUBJECT, "k1", "sales"),
            case.create(SUBJECT, "k3", "extra"),
        ]));
        held(&mut hold, &mut group).await;
        if original_first {
            original.land().await.unwrap();
        }
        hold.release();
        let answers = group.await;
        if !original_first {
            original.land().await.unwrap();
        }
        let (winner, loser) = if original_first {
            assert_eq!(case.writes(), ["landed", "refused", "landed"]);
            case.assert_committed(&["k1", "k3"]).await;
            (&answers[1], &answers[0])
        } else {
            assert_eq!(case.writes(), ["refused", "landed"]);
            case.assert_committed(&["k2", "k3"]).await;
            (&answers[0], &answers[1])
        };
        assert_created(winner);
        assert_created(&answers[2]);
        assert_eq!(loser.status, StatusCode::CONFLICT, "{}", loser.body);
        let sales = get(&case.server, SUBJECT, "sales").await;
        assert_eq!(sales.body["id"], winner.body["id"]);
    }
}

#[tokio::test]
async fn one_key_twice_in_the_next_group_creates_once() {
    let case = Recovery::new(true).await;
    let mut original = case.lose(SUBJECT, "k1", "sales").await;
    // The last member always writes. A split group would need one more PUT.
    let answers = join_all([
        case.create(SUBJECT, "k1", "sales"),
        case.create(SUBJECT, "k1", "sales"),
        case.create(SUBJECT, "k2", "extra"),
    ])
    .await;
    assert_created(&answers[0]);
    assert_eq!(answers[0], answers[1]);
    assert_created(&answers[2]);
    original.land().await.unwrap();
    assert_eq!(case.writes(), ["refused", "landed"]);
    case.assert_committed(&["k1", "k2"]).await;
}

// ============================================================================
// Access, history and limits
// ============================================================================

#[tokio::test]
async fn a_revoke_kills_the_original_and_refuses_only_its_caller() {
    let store = Metastore::registered(true).await;
    store
        .change_identity(IdentityCommand::Onboard {
            id: "bob".into(),
            subject: "bob-login".into(),
            kind: PrincipalKind::User,
        })
        .await;
    store.creator("bob").await;
    let data = Arc::new(Etags(store.data.clone()));
    let case = Recovery::over(store, data).await;
    let mut original = case.lose("bob-login", "k1", "sales").await;
    case.store
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let retried = case.create("bob-login", "k1", "sales").await;
    assert_eq!(retried.status, StatusCode::FORBIDDEN, "{}", retried.body);
    original.land().await.unwrap();
    assert_created(&case.create(SUBJECT, "k2", "inventory").await);
    assert_eq!(case.writes(), ["refused", "landed"]);
    case.assert_committed(&["k2"]).await;
}

/// Only the evidence is missing, so nobody is told that the create is refused.
#[tokio::test]
async fn unavailable_permissions_are_no_answer_about_the_original() {
    let case = Recovery::new(true).await;
    let direct = case.store.tenant_server().await;
    let mut original = case.lose(SUBJECT, "k1", "sales").await;
    let workspace = ScopedStorage::new(case.store.data.clone(), TENANT, WORKSPACE).unwrap();
    let marker = workspace.get_raw(FORMAT_MARKER_PATH).await.unwrap();
    workspace.delete(FORMAT_MARKER_PATH).await.unwrap();
    case.store.take_calls();
    for server in [&case.server, &direct] {
        let retried = create(server, SUBJECT, "k1", "sales").await;
        assert_eq!(
            retried.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{}",
            retried.body
        );
        assert_eq!(
            retried.body.get("code").unwrap(),
            "CATALOG_AUTHORITY_UNAVAILABLE"
        );
        assert!(retried.retry_after);
        // A caller without any access gets the same answer.
        assert_eq!(create(server, "stranger", "k2", "new").await, retried);
    }
    case.store.assert_read_only();
    assert_eq!(case.writes(), ["undelivered"]);

    original.land().await.unwrap();
    workspace
        .put_raw(FORMAT_MARKER_PATH, marker, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let replay = case.create(SUBJECT, "k1", "sales").await;
    assert_created(&replay);
    assert_eq!(
        create(&direct, SUBJECT, "k1", "sales").await.raw,
        replay.raw
    );
    assert_eq!(get(&direct, SUBJECT, "sales").await.raw, replay.raw);
    assert_eq!(case.writes(), ["landed"]);
    case.assert_committed(&["k1"]).await;
}

/// The documented exception. Identity has its own HEAD, so a disable does not
/// settle the original: its caller gets 403 although the write can still land.
#[tokio::test]
async fn a_disabled_caller_is_refused_while_the_original_can_still_land() {
    for original_first in [true, false] {
        let case = Recovery::new(true).await;
        let mut original = case.lose(SUBJECT, "k1", "sales").await;
        case.store.disable().await;
        let refused = case.create(SUBJECT, "k1", "sales").await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.body);
        if original_first {
            original.land().await.unwrap();
        }
        assert_created(&case.create(COLLEAGUE, "k2", "inventory").await);
        if original_first {
            assert_eq!(case.writes(), ["landed", "landed"]);
            case.assert_committed(&["k1", "k2"]).await;
        } else {
            original.land().await.unwrap();
            assert_eq!(case.writes(), ["refused", "landed"]);
            case.assert_committed(&["k2"]).await;
        }
        assert_eq!(case.create(SUBJECT, "k1", "sales").await, refused);
        assert_eq!(case.writes().len(), 2);
    }
}

/// The base and the original are in separate packs. Only the original's own
/// retry needs the second one.
#[tokio::test]
async fn unreadable_history_of_the_original_does_not_stop_other_creates() {
    let case = Recovery::new(true).await;
    let engine = case.store.engine();
    assert_created(&case.create(SUBJECT, "k0", "seed").await);
    engine.pack().await.unwrap();
    let mut original = case.lose(SUBJECT, "k1", "sales").await;
    original.land().await.unwrap();
    engine.pack().await.unwrap();
    let packs = engine.selected_pack_paths().await.unwrap().1;
    assert_eq!(packs.len(), 2);
    // Puts the current pages back into HEAD.
    let peer = case.store.tenant_server().await;
    assert_created(&create(&peer, SUBJECT, "k2", "peer").await);

    let unreadable = &case.store.data.fail_next_range;
    *unreadable.lock().unwrap() = Some(packs[1].clone());
    assert_created(&case.create(SUBJECT, "k3", "inventory").await);
    assert!(unreadable.lock().unwrap().is_some(), "read by the follower");
    let failed = case.create(SUBJECT, "k1", "sales").await;
    assert!(
        unreadable.lock().unwrap().is_none(),
        "the fault never fired"
    );
    assert_eq!(failed.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(failed.body["code"], "CATALOG_AUTHORITY_UNAVAILABLE");

    let replay = case.create(SUBJECT, "k1", "sales").await;
    assert_created(&replay);
    assert_eq!(get(&peer, SUBJECT, "sales").await.raw, replay.raw);
    assert_eq!(case.writes(), ["landed", "landed", "landed"]);
    case.assert_committed(&["k0", "k1", "k2", "k3"]).await;
}

#[tokio::test]
async fn a_full_pack_list_after_an_unknown_write_asks_for_maintenance() {
    let case = Recovery::new(true).await;
    let engine = case.store.engine();
    // Maintenance leaves the last place. The ninth commit after it takes that one.
    for number in 0..24_u8 {
        let mut txn = engine.begin_points().await.unwrap();
        txn.put("seed", vec![number]).await.unwrap();
        txn.publish().await.unwrap();
        if number < 15 {
            engine.pack().await.unwrap();
        }
    }
    assert_eq!(engine.selected_pack_paths().await.unwrap().1.len(), 16);
    // HEAD keeps eight unpacked revisions. Leave room for one.
    for number in 0..7 {
        let name = format!("c{number}");
        assert_created(&case.create(SUBJECT, &name, &name).await);
    }
    let mut original = case.lose(SUBJECT, "k1", "sales").await;
    assert_created(&case.create(SUBJECT, "k2", "inventory").await);
    let full = case.create(SUBJECT, "k3", "orders").await;
    assert_eq!(full.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        full.body["code"],
        "CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE"
    );
    original.land().await.unwrap();
    assert_eq!(case.writes()[7..], ["refused", "landed"]);

    engine.checkpoint().await.unwrap();
    assert_created(&case.create(SUBJECT, "k3", "orders").await);
    assert_created(&case.create(SUBJECT, "k1", "sales").await);
    assert_eq!(case.writes()[9..], ["landed", "landed"]);
    let (_, receipts) = case.store.selected().await;
    assert_eq!(receipts, 10);
}

// ============================================================================
// Idle, shutdown and the operator's view
// ============================================================================

#[tokio::test(start_paused = true)]
async fn an_unknown_write_causes_no_request_while_the_queue_is_idle() {
    let case = Recovery::new(true).await;
    let _original = case.lose(SUBJECT, "k1", "sales").await;
    let requests = case.faults.log().len();
    case.store.take_calls();
    tokio::time::advance(Duration::from_hours(1)).await;
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert_eq!(case.faults.log().len(), requests);
    let none = (Counts::default(), Counts::default());
    assert_eq!(case.store.take_calls(), none);
}

/// Opens the queue without HTTP. Its callers then wait on nothing but the
/// reply, so the test can poll one outside the runtime of the worker.
async fn bare_queue(case: &Recovery) -> Arc<IndexedCatalogQueue> {
    let (catalog, source) = Box::pin(publication::open(
        case.store.registry.clone(),
        case.faults.clone(),
        BUCKET,
        case.store.operation_id,
    ))
    .await;
    let source = Arc::new(source);
    IndexedCatalogQueue::new(Arc::new(catalog), move || {
        let source = source.clone();
        let marker = Arc::new(RequestMarker::default());
        move |scope, pin| {
            let (source, marker) = (source.clone(), marker.clone());
            async move { source.enforcing_for_request(&scope, &pin, &marker).await }
        }
    })
    .unwrap()
}

#[test]
fn a_runtime_shutdown_is_unknown_and_a_new_binding_recovers() {
    let caller = || CatalogCaller::new(SUBJECT, scope(), Some(IdentityBinding::new(ISSUER, "sub")));
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    };
    let home = runtime();
    for landed in [false, true] {
        let (case, queue) = home.block_on(Box::pin(async {
            let case = Recovery::new(true).await;
            let queue = bare_queue(&case).await;
            (case, queue)
        }));
        let mut hold = if landed {
            case.faults.pause_after_write(HEAD, 1)
        } else {
            case.faults.pause_before_write(HEAD, 1)
        };
        let doomed = runtime();
        let id = key("k1");
        let mut call = Box::pin(queue.create_catalog("sales", caller(), &id));
        {
            let _worker = doomed.enter();
            assert!(call.as_mut().now_or_never().is_none());
        }
        home.block_on(held(&mut hold, &mut call));
        drop(doomed);
        let answer = home.block_on(call);
        assert!(
            matches!(answer, Err(CatalogError::AmbiguousAuthorityOutcome { .. })),
            "{answer:?}"
        );
        // Stopped is permanent for this binding, as before.
        let next = home.block_on(queue.create_catalog("next", caller(), &key("k2")));
        assert!(matches!(next, Err(CatalogError::LockContended { .. })));

        home.block_on(Box::pin(async {
            let server = serve(&case.store, &case.faults).await;
            assert_created(&create(&server, SUBJECT, "k1", "sales").await);
            case.assert_committed(&["k1"]).await;
        }));
        if landed {
            assert_eq!(case.writes(), ["landed"]);
        } else {
            assert_eq!(case.writes(), ["undelivered", "landed"]);
        }
    }
}

#[tokio::test]
async fn only_an_outcome_that_stays_unknown_is_counted() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _recording = metrics::set_default_local_recorder(&recorder);
    let counted = || {
        let series = "arco_state_store_ambiguous_outcomes_total{domain=\"indexed_catalog\"}";
        let text = handle.render();
        text.lines()
            .find_map(|line| line.strip_prefix(series))
            .map(|count| count.trim().to_owned())
    };
    let case = Recovery::new(true).await;
    case.faults.lose_reply(HEAD, 1);
    assert_created(&case.create(SUBJECT, "k0", "proved").await);
    assert!(case.faults.unfired().is_empty());
    assert_eq!(counted(), None);
    let _original = case.lose(SUBJECT, "k1", "sales").await;
    assert_eq!(counted().as_deref(), Some("1"));
    assert_created(&case.create(SUBJECT, "k2", "inventory").await);
    assert_eq!(counted().as_deref(), Some("1"));

    // One write for two callers is one outcome.
    let _group = case.faults.fail_write_and_land_later(HEAD, 1);
    let sent = case.writes().len();
    for answer in join_all([
        case.create(SUBJECT, "k3", "orders"),
        case.create(COLLEAGUE, "k4", "returns"),
    ])
    .await
    {
        assert_unknown(&answer);
    }
    assert_eq!(case.writes().len(), sent + 1);
    assert_eq!(counted().as_deref(), Some("2"));

    // The write landed and its reply was lost. Then the read of HEAD for the
    // proof fails.
    let unreadable = &case.store.data.fail_next_head;
    let mut hold = case.faults.pause_before_write(HEAD, 1);
    let mut request = Box::pin(case.create(SUBJECT, "k5", "stock"));
    held(&mut hold, &mut request).await;
    case.store.data.arm(Fault::LostAnswer);
    unreadable.store(true, Ordering::Relaxed);
    hold.release();
    assert_unknown(&request.await);
    assert!(
        !unreadable.load(Ordering::Relaxed),
        "the proof read no HEAD"
    );
    assert_eq!(counted().as_deref(), Some("3"));
    assert_created(&case.create(SUBJECT, "k5", "stock").await);
    case.assert_committed(&["k0", "k2", "k5"]).await;
    assert_eq!(counted().as_deref(), Some("3"));
}
