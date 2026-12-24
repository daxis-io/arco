//! Storage requests of one catalog request, by stage and in order.
//!
//! Time is virtual. The clock is paused and every storage request takes one
//! fixed delay on the in-memory backend, so elapsed time counts the rounds of
//! requests that had to wait for each other. It says nothing about the latency
//! of a real store. CPU work (decoding, encoding, tokens) takes no virtual time
//! and cannot be told apart here.

#![allow(clippy::indexing_slicing, clippy::print_stdout)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_api::server::Server;
use arco_catalog::authz::formats::FORMAT_MARKER_PATH;
use arco_catalog::metastore::ledger::bootstrap as receipts;
use arco_catalog::metastore::ledger::protocol::LEDGER_PROTOCOL_ACTIVATION_PATH;
use arco_catalog::storage_allocation::{ALLOCATION_RECORD, IDENTITY_CLAIM};
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{CatalogPaths, Result, ScopedStorage};
use arco_indexed_state::Authority;
use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use bytes::Bytes;
use tokio::time::{Instant, sleep};

use self::Phase::{AfterWrite, FirstLoad, LastLoad, Maintenance, Pin, Publish, Response};
use super::{ADMIN, Metastore, TENANT, WORKSPACE, create, get, scope};

/// Virtual time of every storage request.
const DELAY: Duration = Duration::from_millis(10);
/// HEAD of the legacy control store, which an indexed root must not have.
const CONTROL_POINTER: &str = "control/v1/domains/catalog/head/current.json";
const PACK: &str = "pack (maintenance, not part of any answer)";

/// What a request belongs to, in the order of a create.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    /// The permission load before the pin. A create has it, a get does not.
    FirstLoad,
    /// Checks before each read of the indexed root's own format marker.
    RootMarker,
    /// The check that returns the pinned HEAD.
    Pin,
    /// The permission load after the last read of the indexed root.
    LastLoad,
    /// The check before the conditional write of HEAD, and the write.
    Publish,
    /// Anything after that write. The source verifies nothing there now.
    AfterWrite,
    /// From the last storage reply to the HTTP answer.
    Response,
    /// A pack, which no caller waits for.
    Maintenance,
}

type Stage = (Phase, &'static str);

/// A stage with its calls and the rounds in which it had one open.
type Cost = (Phase, &'static str, usize, u32);

// Expected costs. A change that removes requests updates these and the totals
// in `each_stage_has_a_fixed_cost`.
const FIRST_LOAD: &[Cost] = &[
    (FirstLoad, "format marker", 2, 2),
    (FirstLoad, "ledger", 5, 5),
];
const PIN: &[Cost] = &[
    (Pin, "allocation record", 1, 1),
    (Pin, "identity claim", 1, 1),
    (Pin, "legacy layout", 3, 1),
    (Pin, "head read", 1, 1),
];
const LAST_LOAD: &[Cost] = &[
    (LastLoad, "format marker", 2, 2),
    (LastLoad, "ledger", 5, 5),
];
const PUBLISH: &[Cost] = &[
    (Publish, "allocation record", 1, 1),
    (Publish, "identity claim", 1, 1),
    (Publish, "legacy layout", 3, 1),
    (Publish, "head write", 1, 1),
];
/// After a pack the root pages are not in HEAD. Both checks then read them from
/// the pack, and the second one also has to read HEAD again.
const PACKED_ROOT: &[Cost] = &[
    (Pin, "pack read", 1, 1),
    (Publish, "head read", 1, 1),
    (Publish, "pack read", 1, 1),
];
/// The fixture's backend does not prove what it stored, so the pack is read back.
const PACK_COSTS: &[Cost] = &[
    (Maintenance, "head read", 1, 1),
    (Maintenance, "pack upload", 1, 1),
    (Maintenance, "pack read back", 1, 1),
    (Maintenance, "head write", 1, 1),
];

/// One storage request. Times are in rounds of [`DELAY`].
#[derive(Clone, Debug)]
struct Call {
    store: &'static str,
    operation: &'static str,
    path: String,
    /// Body bytes only. Object metadata, as in the reply to a HEAD, is not counted.
    sent: usize,
    received: usize,
    outcome: &'static str,
    start: u32,
    end: u32,
}

/// Requests of both stores, in the order in which they started.
struct Log {
    epoch: Instant,
    calls: Mutex<Vec<Call>>,
}

impl Log {
    fn now(&self) -> u32 {
        let elapsed = self.epoch.elapsed();
        let rounds = u32::try_from(elapsed.as_millis() / DELAY.as_millis()).unwrap();
        assert_eq!(DELAY * rounds, elapsed, "something else took virtual time");
        rounds
    }
}

/// Passes every request on unchanged after one delay. It forwards what the
/// wrapped backend overrides and the engine asks. Every other method keeps its
/// default, as in the wrapped backend.
struct Recorder {
    store: &'static str,
    inner: Arc<dyn StorageBackend>,
    log: Arc<Log>,
}

impl Recorder {
    async fn record<T>(
        &self,
        (operation, path, sent): (&'static str, &str, usize),
        request: impl Future<Output = Result<T>> + Send,
        describe: fn(&T) -> (usize, &'static str),
    ) -> Result<T> {
        let start = self.log.now();
        let call = Call {
            store: self.store,
            operation,
            path: path.into(),
            sent,
            received: 0,
            outcome: "unfinished",
            start,
            end: start,
        };
        let at = {
            let mut calls = self.log.calls.lock().unwrap();
            calls.push(call);
            calls.len() - 1
        };
        sleep(DELAY).await;
        let reply = request.await;
        let (received, outcome) = reply.as_ref().map_or((0, "error"), describe);
        let end = self.log.now();
        let mut calls = self.log.calls.lock().unwrap();
        let call = &mut calls[at];
        (call.received, call.outcome, call.end) = (received, outcome, end);
        drop(calls);
        reply
    }
}

#[async_trait]
impl StorageBackend for Recorder {
    fn has_non_reusable_version_cas(&self) -> bool {
        self.inner.has_non_reusable_version_cas()
    }

    fn verifies_put_body(&self) -> bool {
        self.inner.verifies_put_body()
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        let request = self.inner.get(path);
        self.record(("GET", path, 0), request, |body| (body.len(), "ok"))
            .await
    }

    async fn get_bounded_with_meta(&self, path: &str, max: usize) -> Result<(Bytes, ObjectMeta)> {
        let request = self.inner.get_bounded_with_meta(path, max);
        self.record(("GET", path, 0), request, |(body, _)| (body.len(), "ok"))
            .await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        let request = self.inner.get_range(path, range);
        self.record(("GET", path, 0), request, |body| (body.len(), "ok"))
            .await
    }

    async fn put(&self, path: &str, data: Bytes, when: WritePrecondition) -> Result<WriteResult> {
        let call = ("PUT", path, data.len());
        let describe = |result: &WriteResult| match result {
            WriteResult::Success { .. } => (0, "written"),
            WriteResult::PreconditionFailed { .. } => (0, "refused"),
        };
        self.record(call, self.inner.put(path, data, when), describe)
            .await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let request = self.inner.delete(path);
        self.record(("DELETE", path, 0), request, |()| (0, "ok"))
            .await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let request = self.inner.list(prefix);
        self.record(("LIST", prefix, 0), request, |_| (0, "ok"))
            .await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        let found =
            |meta: &Option<ObjectMeta>| (0, if meta.is_some() { "found" } else { "absent" });
        self.record(("HEAD", path, 0), self.inner.head(path), found)
            .await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// The step of a request and the name of its object, or nothing if it is unknown.
fn classify(call: &Call) -> Option<(&'static str, &'static str)> {
    let path = call.path.strip_prefix(&format!("tenant={TENANT}/"))?;
    let one_of = |path: &str, directory: &str, suffix: &str| {
        path.strip_prefix(directory)
            .and_then(|name| name.strip_suffix(suffix))
            .is_some_and(|name| !name.is_empty() && !name.contains('/'))
    };
    if let Some(path) = path.strip_prefix(&format!("workspace={WORKSPACE}/")) {
        if call.store != "data" || !matches!(call.operation, "GET" | "HEAD") {
            return None;
        }
        let object = match path {
            FORMAT_MARKER_PATH => return Some(("format marker", "ledger format marker")),
            "ledger/metastore-latest/pending.json" => "pending watermark",
            "ledger/metastore-latest/watermark.json" => "latest watermark",
            LEDGER_PROTOCOL_ACTIVATION_PATH => "protocol activation",
            receipts::BOOTSTRAP_RECEIPT_PATH => "bootstrap receipt",
            receipts::ORPHAN_RECOVERY_RECEIPT_PATH => "orphan recovery receipt",
            _ if one_of(path, "ledger/metastore/", ".json") => "event",
            _ if one_of(path, "ledger/metastore-sequences/", ".event_id") => "reservation",
            _ if one_of(path, "ledger/metastore-intents/", ".json") => "intent",
            _ => return None,
        };
        return Some(("ledger", object));
    }
    let path = path.strip_prefix(&format!("metastore={WORKSPACE}/"))?;
    let pack = one_of(path, "indexed/packs/", "");
    Some(match (call.store, call.operation, path) {
        ("registry", "GET", ALLOCATION_RECORD) => ("allocation record", "allocation record"),
        ("data", "GET", IDENTITY_CLAIM) => ("identity claim", "identity claim"),
        ("data", "HEAD", CatalogPaths::ROOT_MANIFEST) => ("legacy layout", "root manifest"),
        ("data", "HEAD", CatalogPaths::BOOTSTRAP) => ("legacy layout", "bootstrap record"),
        ("data", "HEAD", CONTROL_POINTER) => ("legacy layout", "control pointer"),
        ("data", "GET" | "HEAD", FORMAT_MARKER_PATH) => ("format marker", "root format marker"),
        ("data", "GET", arco_indexed_state::HEAD) => ("head read", "indexed head"),
        ("data", "PUT", arco_indexed_state::HEAD) => ("head write", "indexed head"),
        ("data", "GET", _) if pack => ("pack read", "pack"),
        ("data", "PUT", _) if pack => ("pack upload", "pack"),
        _ => return None,
    })
}

/// Gives each request its stage and object name. An unknown request fails.
fn stages(calls: &[Call], maintenance: bool) -> Vec<(Stage, &'static str)> {
    let known: Vec<_> = calls
        .iter()
        .map(|call| classify(call).unwrap_or_else(|| panic!("unknown request: {call:?}")))
        .collect();
    // Every allocation check starts with the registry record. It is named after
    // what it admits.
    let mut checks = Vec::new();
    for (step, object) in &known {
        if *step == "allocation record" {
            checks.push(Pin);
        } else if let Some(check) = checks.last_mut() {
            if *object == "root format marker" {
                *check = Phase::RootMarker;
            } else if *step == "head write" {
                *check = Publish;
            }
        }
    }
    let mut checks = checks.into_iter();
    let (mut check, mut pinned, mut written) = (None, false, None);
    let mut uploaded = BTreeSet::new();
    let mut stages = Vec::with_capacity(calls.len());
    for (call, (mut step, object)) in calls.iter().zip(known) {
        match step {
            "allocation record" => {
                check = checks.next();
                pinned |= check == Some(Pin);
            }
            "pack upload" => {
                uploaded.insert(&call.path);
            }
            "pack read" if uploaded.contains(&call.path) => step = "pack read back",
            _ => {}
        }
        let of_ledger = step == "ledger" || object == "ledger format marker";
        let stage = if maintenance {
            (Maintenance, step)
        } else if written.is_some_and(|end| call.start >= end) {
            (AfterWrite, "any")
        } else if of_ledger {
            (if pinned { LastLoad } else { FirstLoad }, step)
        } else {
            (check.expect("a request outside an allocation check"), step)
        };
        if step == "head write" {
            written = Some(call.end);
        }
        stages.push((stage, object));
    }
    stages
}

/// The rounds in which each stage had a request open, and those in which no
/// other stage had one. Last, the rounds that several stages shared.
fn occupancy<S: Copy + Ord>(intervals: &[(S, u32, u32)]) -> (BTreeMap<S, (u32, u32)>, u32) {
    let mut stages: BTreeMap<S, (u32, u32)> = BTreeMap::new();
    let mut edges = BTreeSet::new();
    for &(stage, start, end) in intervals {
        stages.entry(stage).or_default();
        edges.extend([start, end]);
    }
    let edges: Vec<_> = edges.into_iter().collect();
    let mut shared = 0;
    for edge in edges.windows(2) {
        let length = edge[1] - edge[0];
        let open: BTreeSet<S> = intervals
            .iter()
            .filter(|&&(_, start, end)| start <= edge[0] && edge[1] <= end)
            .map(|&(stage, ..)| stage)
            .collect();
        for stage in &open {
            let (busy, exclusive) = stages.entry(*stage).or_default();
            *busy += length;
            *exclusive += if open.len() == 1 { length } else { 0 };
        }
        shared += if open.len() > 1 { length } else { 0 };
    }
    (stages, shared)
}

/// The log of one operation. Times count from its start.
struct Report {
    name: &'static str,
    elapsed: u32,
    calls: Vec<(Stage, &'static str, Call)>,
    occupancy: BTreeMap<Stage, (u32, u32)>,
    shared: u32,
}

impl Report {
    fn new(name: &'static str, calls: Vec<Call>, elapsed: u32) -> Self {
        let stages = stages(&calls, name == PACK);
        let calls: Vec<_> = stages
            .into_iter()
            .zip(calls)
            .map(|((stage, object), call)| (stage, object, call))
            .collect();
        let mut intervals: Vec<_> = calls
            .iter()
            .map(|(stage, _, call)| (*stage, call.start, call.end))
            .collect();
        let replied = calls.iter().map(|(.., call)| call.end).max().unwrap_or(0);
        intervals.push(((Response, "after the last reply"), replied, elapsed));
        // These get a line even when they make no request.
        if name != PACK {
            let packs = [(Pin, "pack read"), (Publish, "pack read")];
            let writes = [(Publish, "pack upload"), (AfterWrite, "any")];
            intervals.extend(packs.into_iter().chain(writes).map(|stage| (stage, 0, 0)));
        }
        let (occupancy, shared) = occupancy(&intervals);
        Self {
            name,
            elapsed,
            calls,
            occupancy,
            shared,
        }
    }

    fn of(&self, stage: Stage) -> Vec<&Call> {
        let own = self.calls.iter().filter(|(own, ..)| *own == stage);
        own.map(|(.., call)| call).collect()
    }

    fn print(&self) {
        let (name, count, rounds) = (self.name, self.calls.len(), self.elapsed);
        let time = DELAY * rounds;
        println!("\n== {name}: {count} calls, {rounds} rounds");
        println!("   {time:?} of VIRTUAL time on the in-memory backend, not a latency");
        println!("   stage: calls, sent B, received B, first start, last end, busy, exclusive");
        for (stage, (busy, exclusive)) in &self.occupancy {
            let calls = self.of(*stage);
            let sent: usize = calls.iter().map(|call| call.sent).sum();
            let received: usize = calls.iter().map(|call| call.received).sum();
            let start = calls.iter().map(|call| call.start).min().unwrap_or(0);
            let end = calls.iter().map(|call| call.end).max().unwrap_or(0);
            let (label, count) = (format!("{:?}: {}", stage.0, stage.1), calls.len());
            println!(
                "{label:<32}{count:>3}{sent:>7}{received:>7}{start:>4}{end:>4}{busy:>4}{exclusive:>4}"
            );
        }
        println!("rounds shared by several stages: {}", self.shared);
        for round in 0..rounds {
            let mut requests: BTreeMap<_, u32> = BTreeMap::new();
            for (stage, object, call) in &self.calls {
                if call.start == round {
                    let request = (stage.0, call.operation, *object, call.outcome);
                    *requests.entry(request).or_default() += 1;
                }
            }
            let requests: Vec<_> = requests
                .into_iter()
                .map(|((phase, operation, object, outcome), count)| {
                    format!("{count}x {phase:?} {operation} {object} ({outcome})")
                })
                .collect();
            println!("round {:>2}: {}", round + 1, requests.join(" | "));
        }
    }

    fn check(&self, calls: usize, rounds: u32, costs: Option<&[Cost]>) {
        let name = self.name;
        assert_eq!((self.calls.len(), self.elapsed), (calls, rounds), "{name}");
        let measured = self
            .occupancy
            .iter()
            .map(|(stage, (busy, _))| (stage.0, stage.1, self.of(*stage).len(), *busy))
            .filter(|(_, _, calls, _)| *calls > 0)
            .collect::<BTreeSet<Cost>>();
        let by_stage: usize = measured.iter().map(|(_, _, calls, _)| calls).sum();
        assert_eq!(by_stage, calls, "{name}: a request without a stage");
        let exclusive: u32 = self.occupancy.values().map(|(_, own)| own).sum();
        assert_eq!(exclusive + self.shared, rounds, "{name}: unexplained time");
        for (stage, _, call) in &self.calls {
            assert_eq!(call.end, call.start + 1, "{name}: {call:?}");
            assert_eq!(call.sent > 0, call.operation == "PUT", "{name}: {call:?}");
            let absent = stage.1 == "legacy layout";
            assert!(!absent || call.outcome == "absent", "{name}: {call:?}");
        }
        if let Some(costs) = costs {
            let expected: BTreeSet<Cost> = costs.iter().copied().collect();
            assert_eq!(measured, expected, "{name}");
        }
    }
}

struct Bench {
    metastore: Metastore,
    data: Arc<Recorder>,
    registry: Arc<Recorder>,
    log: Arc<Log>,
}

impl Bench {
    /// A running server that already created and read one catalog.
    async fn warm() -> (Self, Router) {
        let metastore = Metastore::ready().await;
        let log = Arc::new(Log {
            epoch: Instant::now(),
            calls: Mutex::default(),
        });
        let recorder = |store, inner: Arc<dyn StorageBackend>| {
            let log = Arc::clone(&log);
            Arc::new(Recorder { store, inner, log })
        };
        let bench = Self {
            data: recorder("data", metastore.data.clone()),
            registry: recorder("registry", metastore.registry.clone()),
            metastore,
            log,
        };
        let server = bench.server().await;
        create(&server, ADMIN, "k1", "first").await;
        get(&server, ADMIN, "first").await;
        (bench, server)
    }

    async fn server(&self) -> Router {
        Server::with_storage_backend(self.metastore.config(), self.data.clone())
            .open_indexed_catalog(self.registry.clone())
            .await
            .unwrap()
            .test_router()
    }

    /// Records one operation alone. Work before it, such as opening its server,
    /// is not part of the report. The report is printed before anything about it
    /// is asserted, so a failed run still shows it.
    async fn measure<T>(
        &self,
        name: &'static str,
        operation: impl Future<Output = T>,
    ) -> (T, Report) {
        let provider = || {
            [&self.metastore.data, &self.metastore.registry]
                .map(|backend| backend.take_counts())
                .iter()
                .map(|n| n.get + n.get_with_meta + n.get_range + n.head + n.put + n.list)
                .sum::<u32>()
        };
        self.log.calls.lock().unwrap().clear();
        provider();
        let sent = self.log.now();
        let result = operation.await;
        let elapsed = self.log.now() - sent;
        let mut calls = std::mem::take(&mut *self.log.calls.lock().unwrap());
        for call in &mut calls {
            call.start -= sent;
            call.end -= sent;
        }
        let report = Report::new(name, calls, elapsed);
        report.print();
        let provided = provider() as usize;
        assert_eq!(provided, report.calls.len(), "a request was missed");
        (result, report)
    }
}

#[tokio::test(start_paused = true)]
async fn each_stage_has_a_fixed_cost() {
    let load_and_pin = [FIRST_LOAD, PIN, LAST_LOAD].concat();
    let publish = [load_and_pin.as_slice(), PUBLISH].concat();
    let after_pack = [publish.as_slice(), PACKED_ROOT].concat();
    let mut reports = Vec::new();

    let (bench, warm) = Bench::warm().await;
    for (names, label, totals, costs) in [
        (
            ["warm create", "warm get", "warm replay"],
            "warm",
            [(26, 16), (13, 8), (20, 13)],
            [
                Some(publish),
                Some([PIN, LAST_LOAD].concat()),
                Some(load_and_pin),
            ],
        ),
        (
            ["cold create", "cold get", "cold replay"],
            "cold",
            [(78, 53), (65, 45), (72, 50)],
            [None, None, None],
        ),
    ] {
        // A cold request goes to a new server. Opening it is not measured.
        let mut servers = vec![warm.clone(); 3];
        if label == "cold" {
            for server in &mut servers {
                *server = bench.server().await;
            }
        }
        let creates = create(&servers[0], ADMIN, label, label);
        let (made, first) = bench.measure(names[0], creates).await;
        let reads = get(&servers[1], ADMIN, label);
        let (seen, second) = bench.measure(names[1], reads).await;
        let repeats = create(&servers[2], ADMIN, label, label);
        let (again, third) = bench.measure(names[2], repeats).await;
        assert_eq!(made.status, StatusCode::CREATED, "{}", made.body);
        assert_eq!([&seen.body, &again.body], [&made.body; 2]);
        reports.extend([first, second, third].into_iter().zip(totals).zip(costs));
    }

    // The pack runs beside the server, as an operator's process would.
    let (bench, server) = Bench::warm().await;
    let storage = ScopedStorage::new_metastore_scoped(bench.data.clone(), &scope()).unwrap();
    let engine = Authority::new(storage, bench.metastore.allocation());
    let (work, report) = bench.measure(PACK, engine.pack()).await;
    work.unwrap();
    reports.push(((report, (4, 4)), Some(PACK_COSTS.to_vec())));
    let creates = create(&server, ADMIN, "packed", "packed");
    let (made, report) = bench.measure("first create after a pack", creates).await;
    assert_eq!(made.status, StatusCode::CREATED, "{}", made.body);
    reports.push(((report, (29, 19)), Some(after_pack)));

    for ((report, (calls, rounds)), costs) in &reports {
        report.check(*calls, *rounds, costs.as_deref());
    }
}

#[test]
fn overlapping_time_is_counted_once() {
    // Overlapping, nested and adjacent intervals of two stages, then a gap.
    let (stages, shared) = occupancy(&[
        ('a', 0, 4),
        ('a', 2, 6),
        ('b', 5, 9),
        ('b', 6, 7),
        ('b', 9, 10),
        ('a', 12, 13),
    ]);
    assert_eq!((stages[&'a'], stages[&'b'], shared), ((7, 6), (5, 4), 1));
    // 13 rounds passed: 10 exclusive, 1 shared and a gap of 2.
    let exclusive: u32 = stages.values().map(|(_, own)| own).sum();
    assert_eq!(exclusive + shared, 13 - 2);

    // One stage inside another has no time of its own, nor has an empty one.
    let (stages, shared) = occupancy(&[('a', 0, 5), ('b', 1, 3), ('c', 5, 5)]);
    assert_eq!((stages[&'a'], stages[&'b'], shared), ((5, 3), (2, 0), 2));
    assert_eq!(stages[&'c'], (0, 0));
}
