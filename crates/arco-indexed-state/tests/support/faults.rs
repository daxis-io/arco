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
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arco_core::storage::{
    ClassifiedBytes, ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, Result};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{oneshot, watch};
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
    rule: String,
    held: watch::Receiver<bool>,
    release: Option<oneshot::Sender<()>>,
}

impl Pause {
    /// Waits until the chosen write is held, or has been. The wait can be cancelled
    /// and repeated. It fails if the chosen write ended without being held.
    pub async fn reached(&mut self) -> Result<()> {
        let held = self.held.wait_for(|held| *held).await;
        held.map(drop)
            .map_err(|_| Error::storage(format!("{} held no write", self.rule)))
    }

    pub fn release(self) {}
}

impl Drop for Pause {
    fn drop(&mut self) {
        // This lock puts the release before or after the decision in `Gate::hold`.
        let _decided = self.held.borrow();
        self.release = None;
    }
}

type Landing = Pin<Box<dyn Future<Output = Result<WriteResult>> + Send>>;

/// A write that its caller believes has failed. It lands only through [`Self::land`].
///
/// Dropping this prevents the landing only before `land` has sent the write to the
/// store. After that the write may have landed. If its rule is no longer in
/// [`Faults::unfired`] and its [`Request::store`] is empty, it was sent and its
/// outcome is unknown.
#[must_use]
pub struct LateWrite(Option<Landing>);

impl LateWrite {
    /// Delivers the write once, with its original precondition, which the store
    /// checks now, and returns the answer that nobody else sees.
    ///
    /// The landing comes after the end of the failed or abandoned request is in the
    /// log. On another thread that can be just before the caller sees the error. A
    /// test that needs the caller to have seen it must call this after `put` returns.
    ///
    /// If this call is cancelled, the next one goes on from the same place,
    /// also inside the store. It is an error if the write can no longer start or has
    /// already been delivered.
    pub async fn land(&mut self) -> Result<WriteResult> {
        let Some(landing) = &mut self.0 else {
            return Err(Error::storage("the late write was already delivered"));
        };
        let answer = landing.await;
        self.0 = None;
        answer
    }
}

struct Gate {
    held: watch::Sender<bool>,
    release: oneshot::Receiver<()>,
}

impl Gate {
    /// Holds the write and calls `fired`, unless the pause was released before. That
    /// is one decision under the lock of `held`, which a release takes too.
    async fn hold(mut self, fired: impl FnOnce()) {
        let is_held = self.held.send_if_modified(|held| {
            *held = matches!(self.release.try_recv(), Err(TryRecvError::Empty));
            if *held {
                fired();
            }
            *held
        });
        if is_held {
            let _ = self.release.await;
        }
    }
}

enum Fault {
    PauseBefore(Gate),
    PauseAfter(Gate),
    LoseReply,
    Fail,
    LandLater(oneshot::Sender<Late>),
    DeliverTwice,
}

struct Rule {
    name: String,
    path: String,
    /// Matching writes up to and including the chosen one.
    left: usize,
    /// Taken when the chosen write starts.
    fault: Option<Fault>,
    /// Whether the fault had its effect.
    fired: bool,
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

    /// Counts one write to `path`, and takes the fault that is for it.
    fn choose(&mut self, path: &str) -> Option<(usize, Fault)> {
        let mut chosen = None;
        for (index, rule) in self.rules.iter_mut().enumerate() {
            if rule.fault.is_none() || !path.contains(&rule.path) {
                continue;
            }
            rule.left -= 1;
            if rule.left == 0 {
                assert!(
                    chosen.is_none(),
                    "two faults chose the same write to {path}"
                );
                chosen = rule.fault.take().map(|fault| (index, fault));
            }
        }
        chosen
    }
}

type Shared = Arc<Mutex<State>>;

/// A failed assertion elsewhere must not hide itself behind a poisoned lock.
fn lock(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One write on its way to the store.
#[derive(Clone)]
struct Write {
    inner: Arc<dyn StorageBackend>,
    state: Shared,
    request: usize,
    path: String,
    data: Bytes,
    precondition: WritePrecondition,
}

/// A write that is to land later, with the rule that chose it.
type Late = (usize, Write);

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
    /// Handed over when the request has ended.
    late: Option<(oneshot::Sender<Late>, Late)>,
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
        drop(state);
        if let Some((sender, late)) = self.late.take() {
            let _ = sender.send(late);
        }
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
/// path contains `path`. Writes count in the order in which the log has them. The
/// choice is final: a rule never moves on to another write.
///
/// If the caller drops a request before the store has it, the store never sees it.
/// After that the write stays. Only a write that lands later can still be delivered
/// after it was dropped.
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

    /// Holds the reply of a write that landed. Any other answer passes through.
    pub fn pause_after_write(&self, path: &str, nth: usize) -> Pause {
        self.pause("pause_after_write", path, nth, Fault::PauseAfter)
    }

    /// The caller gets an error for a write that landed. Any other answer passes
    /// through.
    pub fn lose_reply(&self, path: &str, nth: usize) {
        self.add("lose_reply", path, nth, Fault::LoseReply);
    }

    /// The caller gets an error, and the store never sees the write.
    pub fn fail_write(&self, path: &str, nth: usize) {
        self.add("fail_write", path, nth, Fault::Fail);
    }

    /// The caller gets an error now. The write lands when the test says so.
    pub fn fail_write_and_land_later(&self, path: &str, nth: usize) -> LateWrite {
        let (send, sent) = oneshot::channel::<Late>();
        let name = self.add(
            "fail_write_and_land_later",
            path,
            nth,
            Fault::LandLater(send),
        );
        LateWrite(Some(Box::pin(async move {
            match sent.await {
                Ok((rule, write)) => {
                    lock(&write.state).rules[rule].fired = true;
                    write.deliver().await
                }
                Err(_) => Err(Error::storage(format!("{name} met no write"))),
            }
        })))
    }

    /// The store gets the write twice in a row, and the caller gets the second
    /// answer, as after a hidden retry. A create is then refused by itself.
    pub fn deliver_twice(&self, path: &str, nth: usize) {
        self.add("deliver_twice", path, nth, Fault::DeliverTwice);
    }

    /// The faults that had no effect, or not yet: the write did not come, was
    /// abandoned too early or did not land where the fault needs that, the pause was
    /// released or dropped before it held the write, or the late write was not sent.
    pub fn unfired(&self) -> Vec<String> {
        let state = lock(&self.state);
        let unfired = state.rules.iter().filter(|rule| !rule.fired);
        unfired.map(|rule| rule.name.clone()).collect()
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
        let (send_held, held) = watch::channel(false);
        let (release, wait_release) = oneshot::channel();
        let gate = Gate {
            held: send_held,
            release: wait_release,
        };
        Pause {
            rule: self.add(name, path, nth, fault(gate)),
            held,
            release: Some(release),
        }
    }

    /// Returns the name of the new rule.
    fn add(&self, name: &str, path: &str, nth: usize, fault: Fault) -> String {
        assert!(nth > 0, "writes count from 1");
        let name = format!("{name}({path}, {nth})");
        lock(&self.state).rules.push(Rule {
            name: name.clone(),
            path: path.into(),
            left: nth,
            fault: Some(fault),
            fired: false,
        });
        name
    }

    fn fired(&self, rule: usize) {
        lock(&self.state).rules[rule].fired = true;
    }

    fn start(&self, kind: Kind, path: &str) -> Call {
        self.enter(&mut lock(&self.state), kind, path)
    }

    /// Logs the start of a write and chooses its fault as one step, so that the
    /// order of the log is the order in which the rules count.
    fn start_write(&self, kind: Kind, path: &str) -> (Call, Option<(usize, Fault)>) {
        let state = &mut *lock(&self.state);
        let fault = state.choose(path);
        (self.enter(state, kind, path), fault)
    }

    fn enter(&self, state: &mut State, kind: Kind, path: &str) -> Call {
        let begun = Instant::now();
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
            late: None,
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
        let (mut call, mut fault) = self.start_write(kind, path);
        let write = Write {
            inner: self.inner.clone(),
            state: self.state.clone(),
            request: call.request,
            path: path.into(),
            data,
            precondition,
        };
        if let Some((rule, Fault::LandLater(sender))) = fault {
            // From here on it can land, whatever its caller does.
            call.late = Some((sender, (rule, write.clone())));
            fault = Some((rule, Fault::Fail));
        }
        call.until(call.delay / 2).await;
        let reply = match fault {
            Some((rule, Fault::Fail | Fault::LandLater(_))) => {
                // A late write has its effect when it is sent.
                if call.late.is_none() {
                    self.fired(rule);
                }
                Err(Error::storage("the request failed"))
            }
            Some((rule, Fault::PauseBefore(gate))) => {
                gate.hold(|| self.fired(rule)).await;
                write.deliver().await
            }
            Some((rule, Fault::DeliverTwice)) => {
                let _ = write.deliver().await;
                self.fired(rule);
                write.deliver().await
            }
            Some((rule, Fault::PauseAfter(gate))) => {
                let reply = write.deliver().await;
                if write_outcome(&reply) == Outcome::Ok {
                    gate.hold(|| self.fired(rule)).await;
                }
                reply
            }
            Some((rule, Fault::LoseReply)) => match write.deliver().await {
                Ok(WriteResult::Success { .. }) => {
                    self.fired(rule);
                    Err(Error::storage("the reply was lost"))
                }
                other => other,
            },
            None => write.deliver().await,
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
