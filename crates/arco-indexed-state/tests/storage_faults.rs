//! Tests of the storage delay and fault wrapper in `support/faults.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/faults.rs"]
mod faults;

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{
    BytesBackingOwnership, ClassifiedBytes, ListPage, ObjectMeta, StorageBackend,
    WritePrecondition, WriteResult,
};
use arco_core::{Error, MemoryBackend, Result, ScopedStorage};
use arco_indexed_state::{Authority, Error as EngineError, Resolution, Token};
use async_trait::async_trait;
use bytes::Bytes;
use faults::{Delay, Faults, Kind, LateWrite, Outcome, Pause};
use tokio::time::{Instant, timeout};

const HEAD: &str = "/indexed/head";

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

/// A wrapper without delays, and the store below it.
fn wrapped() -> (Arc<MemoryBackend>, Faults) {
    let inner = Arc::new(MemoryBackend::new());
    (inner.clone(), Faults::new(inner, 1))
}

async fn create(store: &dyn StorageBackend, path: &str, body: &'static str) -> Result<WriteResult> {
    store
        .put(path, body.into(), WritePrecondition::DoesNotExist)
        .await
}

fn version(result: Result<WriteResult>) -> String {
    match result.unwrap() {
        WriteResult::Success { version } => version,
        refused @ WriteResult::PreconditionFailed { .. } => panic!("{refused:?}"),
    }
}

fn refused(result: &Result<WriteResult>) -> bool {
    matches!(result, Ok(WriteResult::PreconditionFailed { .. }))
}

/// Waits until the pause holds its write. A rule that matches nothing fails the test
/// by name, and in paused time at once.
async fn held(faults: &Faults, pause: &mut Pause) {
    match timeout(ms(60_000), pause.reached()).await {
        Ok(reached) => reached.unwrap(),
        Err(_) => panic!("no write was held, unmatched: {:?}", faults.unfired()),
    }
}

/// Lands a late write, bounded in the same way.
async fn land(faults: &Faults, late: &mut LateWrite) -> Result<WriteResult> {
    match timeout(ms(60_000), late.land()).await {
        Ok(landing) => landing,
        Err(_) => panic!(
            "timed out waiting for the late write, unmatched: {:?}",
            faults.unfired()
        ),
    }
}

/// How long each request of one kind took.
fn times(faults: &Faults, kind: Kind) -> Vec<Duration> {
    let log = faults.log();
    let of_kind = log.iter().filter(|request| request.kind == kind);
    of_kind
        .map(|request| request.end.unwrap() - request.start)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn delays_repeat_by_seed_and_do_not_depend_on_other_kinds() {
    let samples: Vec<_> = (1..=50).map(|step| ms(step * 2)).collect();
    let mut runs = Vec::new();
    for (seed, mixed) in [(7, false), (7, true), (8, false)] {
        let faults = Faults::new(Arc::new(MemoryBackend::new()), seed)
            .with_delay(Kind::Get, Delay::Samples(samples.clone()))
            .with_delay(Kind::Head, Delay::Samples(samples.clone()));
        for round in 0..20 {
            for _ in 0..round % 3 {
                if mixed {
                    faults.head("a").await.unwrap();
                }
            }
            let _ = faults.get("a").await;
        }
        for _ in 0..20 {
            faults.head("a").await.unwrap();
        }
        let mut heads = times(&faults, Kind::Head);
        heads.truncate(20);
        runs.push((times(&faults, Kind::Get), heads));
    }
    assert_eq!(runs[0], runs[1], "other requests changed the delays");
    assert_ne!(runs[0].0, runs[2].0, "the seed is not used");
    assert_ne!(runs[0].0, runs[0].1, "two kinds share their draws");
    assert!(runs[0].0.iter().all(|delay| samples.contains(delay)));
}

#[tokio::test(start_paused = true)]
async fn every_operation_takes_the_delay_of_its_kind() {
    let kinds = [
        Kind::Get,
        Kind::RangeGet,
        Kind::Head,
        Kind::CreatePut,
        Kind::ConditionalPut,
        Kind::Other,
    ];
    let mut faults = Faults::new(Arc::new(MemoryBackend::new()), 1);
    for (kind, delay) in kinds.into_iter().zip(1..) {
        faults = faults.with_delay(kind, Delay::Fixed(ms(delay)));
    }
    let first = version(create(&faults, "a", "1").await);
    let meta = faults.head("a").await.unwrap().unwrap();
    let matches = WritePrecondition::MatchesVersion(first);
    faults.put("a", "2".into(), matches).await.unwrap();
    let always = WritePrecondition::None;
    faults.put("a", "3".into(), always).await.unwrap();
    faults.get("a").await.unwrap();
    faults.get_range("a", 0..1).await.unwrap();
    faults.get_range_with_ownership("a", 0..1).await.unwrap();
    faults.get_bounded_with_meta("a", 9).await.unwrap();
    let _ = faults.get_bounded_for_conditional_range("a", 9).await;
    let _ = faults.get_range_if_match("a", 0..1, &meta).await;
    faults.list("").await.unwrap();
    faults.list_page("", None, 9).await.unwrap();
    faults.signed_url("a", ms(1)).await.unwrap();
    faults.delete("a").await.unwrap();

    let took: Vec<_> = kinds.map(|kind| times(&faults, kind)).into();
    let expected = [1, 5, 1, 1, 1, 5].into_iter().zip(1..);
    let expected: Vec<_> = expected
        .map(|(count, delay)| vec![ms(delay); count])
        .collect();
    assert_eq!(took, expected);
}

#[tokio::test(start_paused = true)]
async fn overlapped_requests_wait_together() {
    let faults = Faults::new(Arc::new(MemoryBackend::new()), 1)
        .with_delay(Kind::CreatePut, Delay::Fixed(ms(40)));
    let start = Instant::now();
    let (left, right) = tokio::join!(create(&faults, "a", "1"), create(&faults, "b", "1"));
    version(left);
    version(right);
    assert_eq!(start.elapsed(), ms(40));
    assert_eq!((faults.max_in_flight(), faults.longest_chain()), (2, 1));

    // One name: the store below still lets only one of them win.
    let (left, right) = tokio::join!(create(&faults, "c", "1"), create(&faults, "c", "2"));
    assert_ne!(refused(&left), refused(&right));
    assert_eq!(start.elapsed(), ms(80));
    assert_eq!((faults.max_in_flight(), faults.longest_chain()), (2, 2));
}

#[tokio::test(start_paused = true)]
async fn the_longest_chain_skips_a_request_that_overlaps_it() {
    let faults = Faults::new(Arc::new(MemoryBackend::new()), 1)
        .with_delay(Kind::Head, Delay::Fixed(ms(10)))
        .with_delay(Kind::Other, Delay::Fixed(ms(35)));
    let (listed, ()) = tokio::join!(faults.list(""), async {
        for _ in 0..3 {
            faults.head("a").await.unwrap();
        }
    });
    listed.unwrap();
    assert_eq!((faults.max_in_flight(), faults.longest_chain()), (2, 3));
    faults.head("a").await.unwrap();
    assert_eq!(faults.longest_chain(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_write_paused_before_the_store_can_lose_its_name() {
    let (inner, faults) = wrapped();
    let mut pause = faults.pause_before_write("a", 1);
    let (reply, ()) = tokio::join!(create(&faults, "a", "held"), async {
        held(&faults, &mut pause).await;
        assert!(inner.head("a").await.unwrap().is_none());
        version(create(&*inner, "a", "other").await);
        pause.release();
    });
    assert!(refused(&reply), "{reply:?}");
    assert_eq!(inner.get("a").await.unwrap(), "other");
    let request = faults.log().remove(0);
    assert_eq!(request.outcome, Some(Outcome::Refused));
    assert_eq!(request.store, [Outcome::Refused]);
}

#[tokio::test(start_paused = true)]
async fn a_write_paused_after_landing_is_visible_before_its_reply() {
    let (inner, faults) = wrapped();
    let mut pause = faults.pause_after_write("a", 1);
    let (reply, ()) = tokio::join!(create(&faults, "a", "1"), async {
        held(&faults, &mut pause).await;
        assert_eq!(inner.get("a").await.unwrap(), "1");
        let request = faults.log().remove(0);
        assert_eq!((request.end, request.outcome), (None, None));
        assert_eq!(request.store, [Outcome::Ok]);
        pause.release();
    });
    let landed = inner.head("a").await.unwrap().unwrap();
    assert_eq!(version(reply), landed.version);
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_is_an_error_for_a_write_that_landed() {
    let (inner, faults) = wrapped();
    faults.lose_reply("a", 1);
    let reply = create(&faults, "a", "1").await;
    assert!(matches!(reply, Err(Error::Storage { .. })), "{reply:?}");
    assert_eq!(inner.get("a").await.unwrap(), "1");
    let request = faults.log().remove(0);
    assert!(matches!(request.outcome, Some(Outcome::Error(_))));
    assert_eq!(request.store, [Outcome::Ok]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_write_never_reaches_the_store() {
    let (inner, faults) = wrapped();
    faults.fail_write("a", 1);
    let reply = create(&faults, "a", "1").await;
    assert!(matches!(reply, Err(Error::Storage { .. })), "{reply:?}");
    assert!(inner.head("a").await.unwrap().is_none());
    assert!(faults.log().remove(0).store.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_late_create_on_an_empty_name_lands() {
    let (inner, faults) = wrapped();
    let mut late = faults.fail_write_and_land_later("a", 1);
    assert!(create(&faults, "a", "late").await.is_err());
    assert!(inner.head("a").await.unwrap().is_none());
    let landed = version(land(&faults, &mut late).await);
    let (body, meta) = inner.get_bounded_with_meta("a", 9).await.unwrap();
    assert_eq!((&body[..], meta.version), (&b"late"[..], landed));
    let request = faults.log().remove(0);
    assert!(matches!(request.outcome, Some(Outcome::Error(_))));
    assert_eq!(request.store, [Outcome::Ok]);
}

#[tokio::test(start_paused = true)]
async fn a_late_create_on_a_taken_name_is_refused() {
    let (inner, faults) = wrapped();
    let mut late = faults.fail_write_and_land_later("a", 1);
    assert!(create(&faults, "a", "late").await.is_err());
    version(create(&faults, "a", "other").await);
    let landing = land(&faults, &mut late).await;
    assert!(refused(&landing), "{landing:?}");
    assert_eq!(inner.get("a").await.unwrap(), "other");
    assert_eq!(faults.log()[0].store, [Outcome::Refused]);
}

#[tokio::test(start_paused = true)]
async fn a_late_conditional_write_on_a_changed_version_is_refused() {
    let (inner, faults) = wrapped();
    let base = version(create(&faults, "a", "1").await);
    let mut late = faults.fail_write_and_land_later("a", 1);
    let matches = WritePrecondition::MatchesVersion(base);
    let reply = faults.put("a", "late".into(), matches.clone()).await;
    assert!(reply.is_err());
    version(faults.put("a", "other".into(), matches).await);
    let landing = land(&faults, &mut late).await;
    assert!(refused(&landing), "{landing:?}");
    assert_eq!(inner.get("a").await.unwrap(), "other");
}

#[tokio::test(start_paused = true)]
async fn a_create_delivered_twice_is_refused_by_itself() {
    let (inner, faults) = wrapped();
    faults.deliver_twice("a", 1);
    let reply = create(&faults, "a", "1").await;
    assert!(refused(&reply), "{reply:?}");
    assert_eq!(inner.get("a").await.unwrap(), "1");
    let request = faults.log().remove(0);
    assert_eq!(request.store, [Outcome::Ok, Outcome::Refused]);
}

#[tokio::test(start_paused = true)]
async fn a_fault_meets_only_the_chosen_write() {
    let (_, faults) = wrapped();
    faults.fail_write("pack/", 2);
    version(create(&faults, "pack/1", "1").await);
    version(create(&faults, "head", "1").await);
    faults.get("pack/1").await.unwrap();
    assert_eq!(faults.unfired(), ["fail_write(pack/, 2)"]);
    assert!(create(&faults, "pack/2", "1").await.is_err());
    assert!(faults.unfired().is_empty());
    version(create(&faults, "pack/2", "1").await);
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_request_is_logged_and_no_longer_in_flight() {
    let (inner, faults) = wrapped();
    let _pause = faults.pause_before_write("a", 1);
    let reply = timeout(ms(5), create(&faults, "a", "1")).await;
    assert!(reply.is_err());
    let request = faults.log().remove(0);
    assert_eq!(request.end.unwrap() - request.start, ms(5));
    assert_eq!(request.outcome, Some(Outcome::Abandoned));
    assert!(inner.head("a").await.unwrap().is_none());
    version(create(&faults, "a", "2").await);
    assert_eq!((faults.max_in_flight(), faults.longest_chain()), (1, 2));
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "two faults chose the same write")]
async fn two_faults_cannot_choose_the_same_write() {
    let (_, faults) = wrapped();
    faults.lose_reply("a", 1);
    faults.fail_write("a", 1);
    let _ = create(&faults, "a", "1").await;
}

/// A store whose writes wait inside the call until two of them are there.
struct Meeting {
    inner: MemoryBackend,
    both: tokio::sync::Barrier,
}

#[async_trait]
impl StorageBackend for Meeting {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.inner.get(path).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, range).await
    }
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.both.wait().await;
        self.inner.put(path, data, precondition).await
    }
    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }
    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test(start_paused = true)]
async fn overlapped_requests_are_inside_the_store_together() {
    let store = Meeting {
        inner: MemoryBackend::new(),
        both: tokio::sync::Barrier::new(2),
    };
    let faults = Faults::new(Arc::new(store), 1).with_delay(Kind::CreatePut, Delay::Fixed(ms(40)));
    let writes = async { tokio::join!(create(&faults, "a", "1"), create(&faults, "b", "1")) };
    let (left, right) = timeout(ms(60_000), writes)
        .await
        .expect("the store calls did not overlap");
    version(left);
    version(right);
}

/// Threads can only make a wrong order likely, but the right order never fails.
#[test]
fn the_first_logged_write_takes_the_first_fault() {
    for _ in 0..500 {
        let (_, faults) = wrapped();
        faults.fail_write("pack/", 1);
        let together = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    together.wait();
                    let _ = runtime.block_on(create(&faults, "pack/a", "1"));
                });
            }
        });
        let reached: Vec<_> = faults.log().iter().map(|r| !r.store.is_empty()).collect();
        assert_eq!(reached, [false, true, true, true]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_late_write_lands_only_after_its_failure_was_recorded() {
    let faults = Faults::new(Arc::new(MemoryBackend::new()), 1)
        .with_delay(Kind::CreatePut, Delay::Fixed(ms(100)));
    let mut late = faults.fail_write_and_land_later("a", 1);
    let start = Instant::now();
    let (reply, landing) = tokio::join!(create(&faults, "a", "late"), async {
        let landing = land(&faults, &mut late).await;
        assert_eq!(start.elapsed(), ms(100));
        assert_eq!(faults.log()[0].end, Some(ms(100)));
        landing
    });
    assert!(reply.is_err());
    version(landing);
}

#[tokio::test(start_paused = true)]
async fn a_late_write_that_its_caller_abandoned_can_still_land() {
    let inner = Arc::new(MemoryBackend::new());
    let faults = Faults::new(inner.clone(), 1).with_delay(Kind::CreatePut, Delay::Fixed(ms(100)));
    let mut late = faults.fail_write_and_land_later("a", 1);
    let reply = timeout(ms(25), create(&faults, "a", "late")).await;
    assert!(reply.is_err());
    assert!(inner.head("a").await.unwrap().is_none());
    version(land(&faults, &mut late).await);
    assert_eq!(inner.get("a").await.unwrap(), "late");
    let request = faults.log().remove(0);
    assert_eq!(request.outcome, Some(Outcome::Abandoned));
    assert_eq!(request.store, [Outcome::Ok]);
    assert!(faults.unfired().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_landing_cancelled_before_the_write_can_be_repeated() {
    let (inner, faults) = wrapped();
    let mut late = faults.fail_write_and_land_later("a", 1);
    assert!(timeout(ms(1), late.land()).await.is_err());
    assert!(create(&faults, "a", "late").await.is_err());
    version(land(&faults, &mut late).await);
    assert_eq!(inner.get("a").await.unwrap(), "late");
    // It is delivered once, and a third call says so.
    assert!(land(&faults, &mut late).await.is_err());
    assert_eq!(faults.log()[0].store, [Outcome::Ok]);
}

#[tokio::test(start_paused = true)]
async fn a_landing_cancelled_inside_the_store_goes_on() {
    let store = Arc::new(Faults::new(Arc::new(MemoryBackend::new()), 1));
    let mut pause = store.pause_before_write("a", 1);
    let faults = Faults::new(store.clone(), 1);
    let mut late = faults.fail_write_and_land_later("a", 1);
    assert!(create(&faults, "a", "late").await.is_err());
    assert!(timeout(ms(1), late.land()).await.is_err());
    held(&store, &mut pause).await;
    // It was sent, and nobody knows its outcome yet.
    assert!(faults.unfired().is_empty());
    assert!(faults.log()[0].store.is_empty());
    pause.release();
    version(land(&faults, &mut late).await);
    assert_eq!(store.log().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_late_write_that_never_started_is_an_error() {
    let (_, faults) = wrapped();
    let mut late = faults.fail_write_and_land_later("a", 1);
    drop(faults);
    let landing = timeout(ms(60_000), late.land()).await;
    assert!(landing.expect("land() waits for nothing").is_err());
}

#[tokio::test(start_paused = true)]
async fn waiting_for_a_pause_can_be_cancelled_and_repeated() {
    let (_, faults) = wrapped();
    let mut pause = faults.pause_before_write("a", 1);
    for _ in 0..2 {
        let early = timeout(ms(1), pause.reached()).await;
        assert!(early.is_err(), "no write was held yet");
    }
    let (reply, ()) = tokio::join!(create(&faults, "a", "1"), async {
        held(&faults, &mut pause).await;
        held(&faults, &mut pause).await;
        pause.release();
    });
    version(reply);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_not_lost_and_its_rule_stays_unfired() {
    let (inner, faults) = wrapped();
    version(create(&*inner, "a", "other").await);
    faults.lose_reply("a", 1);
    let reply = create(&faults, "a", "1").await;
    assert!(refused(&reply), "{reply:?}");
    assert_eq!(faults.unfired(), ["lose_reply(a, 1)"]);
    // The rule was for that write only.
    version(faults.put("a", "2".into(), WritePrecondition::None).await);
    assert_eq!(faults.unfired(), ["lose_reply(a, 1)"]);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_not_held_and_its_pause_says_so() {
    let (inner, faults) = wrapped();
    version(create(&*inner, "a", "other").await);
    let mut pause = faults.pause_after_write("a", 1);
    let reply = timeout(ms(1), create(&faults, "a", "1")).await;
    assert!(refused(&reply.expect("a refusal was held")));
    assert!(pause.reached().await.is_err());
    assert_eq!(faults.unfired(), ["pause_after_write(a, 1)"]);
}

#[tokio::test(start_paused = true)]
async fn a_write_abandoned_before_its_fault_leaves_the_rule_unfired() {
    let inner = Arc::new(MemoryBackend::new());
    let faults = Faults::new(inner.clone(), 1).with_delay(Kind::CreatePut, Delay::Fixed(ms(100)));
    let mut pause = faults.pause_before_write("a", 1);
    let reply = timeout(ms(25), create(&faults, "a", "1")).await;
    assert!(reply.is_err());
    assert!(pause.reached().await.is_err());
    assert_eq!(faults.unfired(), ["pause_before_write(a, 1)"]);
    assert!(inner.head("a").await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_pause_given_up_before_its_write_stays_unfired() {
    let (_, faults) = wrapped();
    drop(faults.pause_before_write("a", 1));
    drop(faults.pause_after_write("b", 1));
    faults.pause_before_write("c", 1).release();
    for path in ["a", "b", "c"] {
        version(create(&faults, path, "1").await);
    }
    let rules = [
        "pause_before_write(a, 1)",
        "pause_after_write(b, 1)",
        "pause_before_write(c, 1)",
    ];
    assert_eq!(faults.unfired(), rules);
}

#[tokio::test(start_paused = true)]
async fn a_late_write_given_up_before_its_landing_stays_unfired() {
    let (inner, faults) = wrapped();
    drop(faults.fail_write_and_land_later("a", 1));
    let after_the_failure = faults.fail_write_and_land_later("b", 1);
    assert!(create(&faults, "a", "1").await.is_err());
    assert!(create(&faults, "b", "1").await.is_err());
    drop(after_the_failure);
    let rules = [
        "fail_write_and_land_later(a, 1)",
        "fail_write_and_land_later(b, 1)",
    ];
    assert_eq!(faults.unfired(), rules);
    assert!(inner.list("").await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_late_conditional_write_on_its_original_version_lands() {
    let (inner, faults) = wrapped();
    let base = version(create(&faults, "a", "1").await);
    let mut late = faults.fail_write_and_land_later("a", 1);
    let matches = WritePrecondition::MatchesVersion(base);
    assert!(faults.put("a", "late".into(), matches).await.is_err());
    version(land(&faults, &mut late).await);
    assert_eq!(inner.get("a").await.unwrap(), "late");

    // This store answers with exactly what it was given.
    let faults = Faults::new(Arc::new(Distinct), 1);
    let mut late = faults.fail_write_and_land_later("a", 1);
    let matches = WritePrecondition::MatchesVersion("opaque-7".into());
    assert!(faults.put("a", "late".into(), matches).await.is_err());
    let Ok(WriteResult::PreconditionFailed { current_version }) = land(&faults, &mut late).await
    else {
        panic!("the store always refuses");
    };
    assert_eq!(current_version, "a b\"late\" MatchesVersion(\"opaque-7\")");
}

/// Answers every method, also those with a default, in its own way.
struct Distinct;

fn distinct_meta(path: &str) -> ObjectMeta {
    ObjectMeta {
        path: path.into(),
        size: 3,
        version: "opaque".into(),
        last_modified: None,
        etag: Some("\"tag\"".into()),
    }
}

#[async_trait]
impl StorageBackend for Distinct {
    fn has_non_reusable_version_cas(&self) -> bool {
        true
    }
    fn verifies_put_body(&self) -> bool {
        true
    }
    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        (endpoint, bucket) == ("endpoint", "name")
    }
    async fn get(&self, path: &str) -> Result<Bytes> {
        Err(Error::NotFound(path.into()))
    }
    async fn get_bounded_with_meta(&self, path: &str, max: usize) -> Result<(Bytes, ObjectMeta)> {
        Ok((format!("bounded {max}").into(), distinct_meta(path)))
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        Err(Error::InvalidInput(format!("{path} {range:?}")))
    }
    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        Ok((format!("conditional {max}").into(), distinct_meta(path)))
    }
    async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> Result<Bytes> {
        Ok(format!("{path} {range:?} {}", expected.version).into())
    }
    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<ClassifiedBytes> {
        Ok(ClassifiedBytes {
            bytes: format!("{path} {range:?}").into(),
            ownership: BytesBackingOwnership::NewRequestOwned { actual_capacity: 9 },
        })
    }
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        Ok(WriteResult::PreconditionFailed {
            current_version: format!("{path} {data:?} {precondition:?}"),
        })
    }
    async fn delete(&self, path: &str) -> Result<()> {
        Err(Error::storage(format!("delete {path}")))
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        Ok(vec![distinct_meta(prefix)])
    }
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        Ok(ListPage {
            objects: vec![distinct_meta(prefix)],
            next_start_after: Some(format!("{after:?} {limit}")),
        })
    }
    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        Ok(Some(distinct_meta(path)))
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        Ok(format!("{path} {expiry:?}"))
    }
}

/// The answers to every method, as text.
async fn answers(store: &dyn StorageBackend) -> Vec<String> {
    let meta = distinct_meta("a");
    let mut answers = vec![
        format!(
            "{} {} {} {}",
            store.has_non_reusable_version_cas(),
            store.verifies_put_body(),
            store.matches_r2_authority("endpoint", "name"),
            store.matches_r2_authority("endpoint", "other"),
        ),
        format!("{:?}", store.get("a").await),
        format!("{:?}", store.get("missing").await),
        format!("{:?}", store.get_bounded_with_meta("a", 7).await),
        format!("{:?}", store.get_bounded_with_meta("a", 0).await),
        format!("{:?}", store.get_range("a", 1..2).await),
        format!("{:?}", store.get_range("a", 90..91).await),
        format!(
            "{:?}",
            store.get_bounded_for_conditional_range("a", 7).await
        ),
        format!("{:?}", store.get_range_if_match("a", 1..2, &meta).await),
        format!("{:?}", store.get_range_with_ownership("a", 1..2).await),
        format!("{:?}", store.head("a").await),
        format!("{:?}", store.head("missing").await),
        format!("{:?}", store.list("").await),
        format!("{:?}", store.list_page("", Some("a"), 1).await),
        format!("{:?}", store.list_page("b", Some("a"), 1).await),
        format!("{:?}", store.signed_url("a", ms(9000)).await),
        format!("{:?}", store.delete("missing").await),
    ];
    // Each is refused, so the store stays as it was.
    for precondition in [
        WritePrecondition::DoesNotExist,
        WritePrecondition::MatchesVersion("999".into()),
    ] {
        let reply = store.put("a", "new".into(), precondition).await;
        answers.push(format!("{reply:?}"));
    }
    answers
}

#[tokio::test(start_paused = true)]
async fn every_method_passes_through_exactly() {
    let memory = Arc::new(MemoryBackend::new());
    for path in ["a", "b", "c"] {
        version(create(&*memory, path, "body").await);
    }
    // The memory store also leaves two methods at their default.
    let stores: [Arc<dyn StorageBackend>; 2] = [memory, Arc::new(Distinct)];
    for store in stores {
        let faults = Faults::new(store.clone(), 1);
        assert_eq!(answers(&faults).await, answers(&*store).await);
    }
    let faults = Faults::new(Arc::new(Distinct), 1);
    let reply = faults.put("a", "x".into(), WritePrecondition::None).await;
    assert!(format!("{reply:?}").contains("a b\\\"x\\\" None"));
}

fn authority(storage: &ScopedStorage) -> Authority {
    Authority::new(storage.clone())
}

async fn engine() -> (Arc<Faults>, ScopedStorage, Authority) {
    let faults = Arc::new(Faults::new(Arc::new(MemoryBackend::new()), 1));
    let storage = ScopedStorage::new(faults.clone(), "tenant", "workspace").unwrap();
    let authority = authority(&storage);
    authority
        .initialize_empty("018f0000-0000-7000-8000-0000000000aa")
        .await
        .unwrap();
    (faults, storage, authority)
}

async fn commit(authority: &Authority, key: &str) -> Token {
    let mut txn = authority.begin_points().await.unwrap();
    txn.put(key, b"1".to_vec()).await.unwrap();
    txn.publish().await.unwrap().0
}

#[tokio::test(start_paused = true)]
async fn the_engine_reports_a_head_write_that_lands_after_a_successor() {
    let (faults, _, authority) = engine().await;
    let mut late = faults.fail_write_and_land_later(HEAD, 1);
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("kv/late", b"1".to_vec()).await.unwrap();
    let attempt = txn.attempt();
    assert!(matches!(txn.publish().await, Err(EngineError::Ambiguous)));
    // It may still land, and nothing has made that impossible yet.
    let (resolution, _) = authority.resolve(&attempt).await.unwrap();
    assert_eq!(resolution, Resolution::Unclear);

    let successor = commit(&authority, "kv/next").await;
    let landing = land(&faults, &mut late).await;
    assert!(refused(&landing), "{landing:?}");
    let (resolution, _) = authority.resolve(&attempt).await.unwrap();
    assert_eq!(resolution, Resolution::NotPublished);
    let (late, _) = authority.get_at(&successor, "kv/late").await.unwrap();
    let (next, _) = authority.get_at(&successor, "kv/next").await.unwrap();
    assert_eq!((late, next), (None, Some(b"1".to_vec())));
}

#[tokio::test(start_paused = true)]
async fn the_engine_reports_a_conflict_for_a_head_write_held_past_a_successor() {
    let (faults, storage, first) = engine().await;
    let mut pause = faults.pause_before_write(HEAD, 1);
    let mut txn = first.begin_points().await.unwrap();
    txn.put("kv/held", b"1".to_vec()).await.unwrap();
    let (reply, ()) = tokio::join!(txn.publish(), async {
        held(&faults, &mut pause).await;
        commit(&authority(&storage), "kv/next").await;
        pause.release();
    });
    assert!(matches!(reply, Err(EngineError::Conflict)));
}
