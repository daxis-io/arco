//! A storage wrapper with delays, exact write faults and a request log.
//!
//! It wraps any [`StorageBackend`]. The wrapped store alone decides every
//! precondition, and no lock is held while a request waits.
//!
//! Another test crate, or an experiment with its own workspace, includes this file:
//!
//! ```ignore
//! #[path = "../../arco-indexed-state/tests/support/faults.rs"]
//! mod faults;
//! ```
//!
//! It needs `arco-core`, `async-trait`, `bytes` and `tokio`. With the `test-util`
//! feature of `tokio` and `#[tokio::test(start_paused = true)]` the delays take no
//! real time. For a separate log or new faults, wrap the same store again.
// The crates that include this file have different lint settings.
#![allow(
    dead_code,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::pedantic,
    clippy::nursery
)]

use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arco_core::storage::{
    ClassifiedBytes, ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, Result};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep_until};

/// The kinds of request that have their own delays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A plain read of a whole object.
    Get,
    /// A bounded read or a range read, with or without a condition.
    RangeGet,
    /// A metadata read.
    Head,
    /// A write with `DoesNotExist`.
    CreatePut,
    /// A write with `MatchesVersion`.
    ConditionalPut,
    /// An unconditional write, a delete, a listing or a signed URL.
    Other,
}

/// How long the requests of one kind take, from start to reply. The store acts
/// after half of it.
pub enum Delay {
    Fixed(Duration),
    /// Each request draws one of these. Its seed, its kind and its place among the
    /// requests of that kind select the sample, and nothing else does.
    Samples(Vec<Duration>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    /// The precondition did not hold.
    Refused,
    Error(String),
    /// The caller dropped the request before its reply.
    Abandoned,
}

/// One request. Times count from the creation of the wrapper.
#[derive(Clone, Debug)]
pub struct Request {
    pub kind: Kind,
    /// The path, or the prefix of a listing.
    pub path: String,
    pub start: Duration,
    /// `None` while the request is in flight.
    pub end: Option<Duration>,
    /// What the caller was told.
    pub outcome: Option<Outcome>,
    /// What the store answered: nothing if the request never arrived, two answers
    /// if it was delivered twice. A late landing adds its answer when it happens.
    pub store: Vec<Outcome>,
    /// Places of the start and the end in the order of all starts and ends.
    order: (u64, u64),
}

/// Holds one write. Dropping it also lets the write go on.
#[must_use]
pub struct Pause {
    reached: Option<oneshot::Receiver<()>>,
    release: oneshot::Sender<()>,
}

impl Pause {
    /// Waits until the chosen write is held.
    pub async fn reached(&mut self) -> Result<()> {
        if let Some(reached) = self.reached.take() {
            reached.await.expect("the chosen write was not held");
        }
        Ok(())
    }

    pub fn release(self) {
        let _ = self.release.send(());
    }
}

/// A write that its caller believes has failed. It lands only through [`Self::land`].
#[must_use]
pub struct LateWrite(Option<oneshot::Receiver<Write>>);

impl LateWrite {
    /// Delivers the write with its original precondition, which the store checks
    /// now, and returns the answer that nobody else sees. If the write was not sent
    /// yet, this waits for it.
    pub async fn land(&mut self) -> Result<WriteResult> {
        let sent = self.0.take().expect("the late write is gone");
        let write = sent.await.expect("the chosen write was never sent");
        write.deliver().await
    }
}

struct Gate {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl Gate {
    async fn hold(self) {
        let _ = self.reached.send(());
        let _ = self.release.await;
    }
}

enum Fault {
    PauseBefore(Gate),
    PauseAfter(Gate),
    LoseReply,
    Fail,
    LandLater(oneshot::Sender<Write>),
    DeliverTwice,
}

struct Rule {
    name: String,
    path: String,
    /// Matching writes up to and including the chosen one.
    left: usize,
    fault: Fault,
}

#[derive(Default)]
struct State {
    log: Vec<Request>,
    rules: Vec<Rule>,
    /// Requests so far, by kind.
    counts: [u64; 6],
    order: u64,
    in_flight: usize,
    max_in_flight: usize,
}

impl State {
    fn next(&mut self) -> u64 {
        self.order += 1;
        self.order
    }
}

type Shared = Arc<Mutex<State>>;

/// A failed assertion elsewhere must not hide itself behind a poisoned lock.
fn lock(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One write on its way to the store.
struct Write {
    inner: Arc<dyn StorageBackend>,
    state: Shared,
    request: usize,
    path: String,
    data: Bytes,
    precondition: WritePrecondition,
}

impl Write {
    async fn deliver(&self) -> Result<WriteResult> {
        let (data, precondition) = (self.data.clone(), self.precondition.clone());
        let reply = self.inner.put(&self.path, data, precondition).await;
        lock(&self.state).log[self.request]
            .store
            .push(write_outcome(&reply));
        reply
    }
}

/// One request in flight. Its end is logged when it is dropped, so also when its
/// caller gives up.
struct Call {
    state: Shared,
    request: usize,
    epoch: Instant,
    begun: Instant,
    delay: Duration,
    outcome: Outcome,
}

impl Call {
    /// Waits for a part of the delay, counted from the start of the request.
    async fn until(&self, part: Duration) {
        if !part.is_zero() {
            sleep_until(self.begun + part).await;
        }
    }

    async fn reply(mut self, outcome: Outcome) {
        self.until(self.delay).await;
        self.outcome = outcome;
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        state.in_flight -= 1;
        let order = state.next();
        let request = &mut state.log[self.request];
        request.order.1 = order;
        request.end = Some(self.epoch.elapsed());
        request.outcome = Some(self.outcome.clone());
    }
}

pub struct Faults {
    inner: Arc<dyn StorageBackend>,
    seed: u64,
    epoch: Instant,
    delays: [Delay; 6],
    state: Shared,
}

/// Each fault below applies once, to the `nth` write from now, counted from 1, whose
/// path contains `path`. Writes count in the order in which they start.
impl Faults {
    pub fn new(inner: Arc<dyn StorageBackend>, seed: u64) -> Self {
        Self {
            inner,
            seed,
            epoch: Instant::now(),
            delays: [const { Delay::Fixed(Duration::ZERO) }; 6],
            state: Shared::default(),
        }
    }

    pub fn with_delay(mut self, kind: Kind, delay: Delay) -> Self {
        if let Delay::Samples(samples) = &delay {
            assert!(!samples.is_empty(), "no samples for {kind:?}");
        }
        self.delays[kind as usize] = delay;
        self
    }

    /// Holds the write before the store sees it.
    pub fn pause_before_write(&self, path: &str, nth: usize) -> Pause {
        self.pause("pause_before_write", path, nth, Fault::PauseBefore)
    }

    /// Holds the reply after the store has answered.
    pub fn pause_after_write(&self, path: &str, nth: usize) -> Pause {
        self.pause("pause_after_write", path, nth, Fault::PauseAfter)
    }

    /// The store handles the write, and the caller gets an error.
    pub fn lose_reply(&self, path: &str, nth: usize) {
        self.add("lose_reply", path, nth, Fault::LoseReply);
    }

    /// The caller gets an error, and the store never sees the write.
    pub fn fail_write(&self, path: &str, nth: usize) {
        self.add("fail_write", path, nth, Fault::Fail);
    }

    /// The caller gets an error now. The write lands when the test says so.
    pub fn fail_write_and_land_later(&self, path: &str, nth: usize) -> LateWrite {
        let (send, sent) = oneshot::channel();
        self.add(
            "fail_write_and_land_later",
            path,
            nth,
            Fault::LandLater(send),
        );
        LateWrite(Some(sent))
    }

    /// The store gets the write twice in a row, and the caller gets the second
    /// answer, as after a hidden retry. A create is then refused by itself.
    pub fn deliver_twice(&self, path: &str, nth: usize) {
        self.add("deliver_twice", path, nth, Fault::DeliverTwice);
    }

    /// The faults that have not met their write yet.
    pub fn unfired(&self) -> Vec<String> {
        let state = lock(&self.state);
        state.rules.iter().map(|rule| rule.name.clone()).collect()
    }

    /// Every request so far, in the order in which they started.
    pub fn log(&self) -> Vec<Request> {
        lock(&self.state).log.clone()
    }

    pub fn max_in_flight(&self) -> usize {
        lock(&self.state).max_in_flight
    }

    /// The most requests of which each started after the one before it had ended.
    ///
    /// This is exact for the recorded order of starts and ends, also when their
    /// times are equal. It does not say that one request needed the other, so it is
    /// an upper limit for the round trips that depended on each other. A late
    /// landing is not a request of its own.
    pub fn longest_chain(&self) -> usize {
        let state = lock(&self.state);
        let mut spans: Vec<_> = state.log.iter().map(|request| request.order).collect();
        // Taking the earliest end each time leaves the most room for the rest.
        spans.sort_by_key(|(_, end)| *end);
        let (mut chain, mut last) = (0, 0);
        for (start, end) in spans {
            if start > last {
                chain += 1;
                last = end;
            }
        }
        chain
    }

    fn pause(&self, name: &str, path: &str, nth: usize, fault: fn(Gate) -> Fault) -> Pause {
        let (send_reached, reached) = oneshot::channel();
        let (release, wait_release) = oneshot::channel();
        let gate = Gate {
            reached: send_reached,
            release: wait_release,
        };
        self.add(name, path, nth, fault(gate));
        Pause {
            reached: Some(reached),
            release,
        }
    }

    fn add(&self, name: &str, path: &str, nth: usize, fault: Fault) {
        assert!(nth > 0, "writes count from 1");
        lock(&self.state).rules.push(Rule {
            name: format!("{name}({path}, {nth})"),
            path: path.into(),
            left: nth,
            fault,
        });
    }

    fn take_fault(&self, path: &str) -> Option<Fault> {
        let rules = &mut lock(&self.state).rules;
        for rule in rules.iter_mut().filter(|rule| path.contains(&rule.path)) {
            rule.left -= 1;
        }
        let due = rules.iter().position(|rule| rule.left == 0)?;
        let fault = rules.remove(due).fault;
        let single = rules.iter().all(|rule| rule.left > 0);
        assert!(single, "two faults chose the same write to {path}");
        Some(fault)
    }

    fn start(&self, kind: Kind, path: &str) -> Call {
        let begun = Instant::now();
        let mut state = lock(&self.state);
        let count = &mut state.counts[kind as usize];
        let nth = *count;
        *count += 1;
        let delay = match &self.delays[kind as usize] {
            Delay::Fixed(delay) => *delay,
            Delay::Samples(samples) => {
                let draw = mix(mix(mix(self.seed) ^ kind as u64) ^ nth);
                samples[(draw % samples.len() as u64) as usize]
            }
        };
        state.in_flight += 1;
        state.max_in_flight = state.max_in_flight.max(state.in_flight);
        let order = (state.next(), u64::MAX);
        state.log.push(Request {
            kind,
            path: path.into(),
            start: begun - self.epoch,
            end: None,
            outcome: None,
            store: Vec::new(),
            order,
        });
        Call {
            state: self.state.clone(),
            request: state.log.len() - 1,
            epoch: self.epoch,
            begun,
            delay,
            outcome: Outcome::Abandoned,
        }
    }

    /// Runs any request that is not a write.
    async fn run<T>(
        &self,
        kind: Kind,
        path: &str,
        request: impl Future<Output = Result<T>> + Send,
    ) -> Result<T> {
        let call = self.start(kind, path);
        call.until(call.delay / 2).await;
        let reply = request.await;
        let outcome = match &reply {
            Ok(_) => Outcome::Ok,
            Err(error) => Outcome::Error(error.to_string()),
        };
        lock(&self.state).log[call.request]
            .store
            .push(outcome.clone());
        call.reply(outcome).await;
        reply
    }
}

fn write_outcome(reply: &Result<WriteResult>) -> Outcome {
    match reply {
        Ok(WriteResult::Success { .. }) => Outcome::Ok,
        Ok(WriteResult::PreconditionFailed { .. }) => Outcome::Refused,
        Err(error) => Outcome::Error(error.to_string()),
    }
}

/// One step of the SplitMix64 generator.
fn mix(value: u64) -> u64 {
    let value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// Every method is passed on, also those with a default. A new trait method with a
/// default must be added here, or the wrapper would hide the answer of the store.
#[async_trait]
impl StorageBackend for Faults {
    fn has_non_reusable_version_cas(&self) -> bool {
        self.inner.has_non_reusable_version_cas()
    }

    fn verifies_put_body(&self) -> bool {
        self.inner.verifies_put_body()
    }

    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        self.inner.matches_r2_authority(endpoint, bucket)
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        self.run(Kind::Get, path, self.inner.get(path)).await
    }

    async fn get_bounded_with_meta(&self, path: &str, max: usize) -> Result<(Bytes, ObjectMeta)> {
        let request = self.inner.get_bounded_with_meta(path, max);
        self.run(Kind::RangeGet, path, request).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        let request = self.inner.get_range(path, range);
        self.run(Kind::RangeGet, path, request).await
    }

    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        let request = self.inner.get_bounded_for_conditional_range(path, max);
        self.run(Kind::RangeGet, path, request).await
    }

    async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> Result<Bytes> {
        let request = self.inner.get_range_if_match(path, range, expected);
        self.run(Kind::RangeGet, path, request).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<ClassifiedBytes> {
        let request = self.inner.get_range_with_ownership(path, range);
        self.run(Kind::RangeGet, path, request).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        let kind = match precondition {
            WritePrecondition::DoesNotExist => Kind::CreatePut,
            WritePrecondition::MatchesVersion(_) => Kind::ConditionalPut,
            WritePrecondition::None => Kind::Other,
        };
        let call = self.start(kind, path);
        let fault = self.take_fault(path);
        let write = Write {
            inner: self.inner.clone(),
            state: self.state.clone(),
            request: call.request,
            path: path.into(),
            data,
            precondition,
        };
        call.until(call.delay / 2).await;
        let reply = match fault {
            None => write.deliver().await,
            Some(Fault::PauseBefore(gate)) => {
                gate.hold().await;
                write.deliver().await
            }
            Some(Fault::PauseAfter(gate)) => {
                let reply = write.deliver().await;
                gate.hold().await;
                reply
            }
            Some(Fault::LoseReply) => {
                let _ = write.deliver().await;
                Err(Error::storage("the reply was lost"))
            }
            Some(Fault::Fail) => Err(Error::storage("the request failed")),
            Some(Fault::LandLater(late)) => {
                let _ = late.send(write);
                Err(Error::storage("the request timed out"))
            }
            Some(Fault::DeliverTwice) => {
                let _ = write.deliver().await;
                write.deliver().await
            }
        };
        call.reply(write_outcome(&reply)).await;
        reply
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.run(Kind::Other, path, self.inner.delete(path)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.run(Kind::Other, prefix, self.inner.list(prefix)).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        let request = self.inner.list_page(prefix, after, limit);
        self.run(Kind::Other, prefix, request).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.run(Kind::Head, path, self.inner.head(path)).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        let request = self.inner.signed_url(path, expiry);
        self.run(Kind::Other, path, request).await
    }
}
