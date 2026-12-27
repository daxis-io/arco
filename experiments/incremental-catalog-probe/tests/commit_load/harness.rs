//! Open-loop arrivals, one committing server with a queue, and the report.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::time::Duration;

use arco_incremental_catalog_probe::{Error, Work};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, sleep_until};

use crate::faults::{Kind, Outcome as Reply, Request};

/// One command. It arrives at `at`, whatever the server is doing.
#[derive(Clone, Debug, PartialEq)]
pub struct Command {
    pub number: usize,
    pub at: Duration,
}

pub struct Load {
    pub seed: u64,
    pub per_second: f64,
    pub window: Duration,
    /// Whether the checkpoint runs beside the writer. Otherwise the writer waits.
    pub beside: bool,
    /// Packs in HEAD from which a checkpoint is due.
    pub checkpoint_at: usize,
    /// Fixed time before each group for the work that is not modelled here.
    pub outside: Duration,
}

/// Seeded Poisson arrivals inside the window, in whole milliseconds, which is the
/// resolution of the timers.
pub fn arrivals(load: &Load) -> Vec<Command> {
    let mut commands = Vec::new();
    let (mut state, mut at) = (1_u64, 0.0);
    loop {
        // One step of the SplitMix64 generator.
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut draw = state;
        draw = (draw ^ (draw >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        draw = (draw ^ (draw >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        draw ^= draw >> 31;
        let uniform = (draw >> 11) as f64 / (1_u64 << 53) as f64;
        at -= (1.0 - uniform).ln() / load.per_second * 1_000.0;
        let at = Duration::from_millis(at as u64);
        if at >= load.window {
            return commands;
        }
        let number = commands.len();
        commands.push(Command { number, at });
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Saved,
    /// Nothing was saved, because another HEAD write came first. Not a failure.
    Conflict,
    /// Must not be reported as saved.
    Failed(&'static str),
}

/// What became of the first `taken` of the waiting commands.
pub struct Group {
    pub taken: usize,
    pub outcome: Outcome,
    /// Work as the engine counts it.
    pub work: Work,
}

/// How groups reach storage. The server decides when, the publisher how.
pub trait Publisher {
    /// Commits as many of `waiting` as fit in one group, in their order.
    async fn commit(&self, waiting: &[Command]) -> Group;
    async fn checkpoint(&self) -> Result<Work, Error>;
    /// Packs that HEAD lists. This must not cost a counted request.
    async fn packs(&self) -> usize;
}

/// Times count from the start of the run.
#[derive(Clone, Debug, PartialEq)]
pub enum Fate {
    Unfinished,
    Saved(Duration),
    Failed(Duration, &'static str),
}

#[derive(Default)]
pub struct Checkpoints {
    pub done: usize,
    pub conflicts: usize,
    pub failed: usize,
    /// Of those that were done. The engine does not return the work of the others.
    pub work: Work,
}

pub struct Run {
    pub commands: Vec<Command>,
    pub fates: Vec<Fate>,
    pub groups: Vec<Group>,
    /// Waiting commands at the start of each group.
    pub queues: Vec<usize>,
    pub checkpoints: Checkpoints,
}

/// Returns whether to look again at once.
async fn checkpoint_if_due(
    publisher: &impl Publisher,
    at: usize,
    counts: &RefCell<Checkpoints>,
) -> bool {
    if publisher.packs().await < at {
        return false;
    }
    let result = publisher.checkpoint().await;
    let mut counts = counts.borrow_mut();
    match result {
        Ok(work) => {
            counts.done += 1;
            counts.work.add(&work);
        }
        Err(Error::Conflict) => counts.done += 1,
        Err(_) => {
            counts.failed += 1;
            return false;
        }
    }
    true
}

/// Serves all commands that arrive in the window. No group starts after it, but
/// the last one runs to its end, so that its outcome is known.
pub async fn serve(publisher: &impl Publisher, commands: Vec<Command>, load: &Load) -> Run {
    let start = Instant::now();
    let checkpoints = RefCell::new(Checkpoints::default());
    let (tried, stopped) = (Notify::new(), Cell::new(false));
    let mut fates = vec![Fate::Unfinished; commands.len()];
    let (mut groups, mut queues) = (Vec::new(), Vec::new());
    let writer = async {
        let mut next = 0;
        while let Some(first) = commands.get(next) {
            if first.at > start.elapsed() {
                sleep_until(start + first.at).await;
            }
            if start.elapsed() >= load.window {
                break;
            }
            let begun = start.elapsed();
            let arrived = commands.partition_point(|command| command.at <= start.elapsed());
            queues.push(arrived - next);
            if !load.outside.is_zero() {
                sleep(load.outside).await;
            }
            let group = publisher.commit(&commands[next..arrived]).await;
            let now = start.elapsed();
            let fate = match group.outcome {
                Outcome::Saved => Some(Fate::Saved(now)),
                Outcome::Failed(reason) => Some(Fate::Failed(now, reason)),
                Outcome::Conflict => None,
            };
            if let Some(fate) = fate {
                fates[next..next + group.taken].fill(fate.clone());
                if let Fate::Saved(_) = fate {
                    for command in &commands[next..next + group.taken] {
                        fates[command.number] = Fate::Saved(command.at + now - begun);
                    }
                }
                next += group.taken;
            }
            groups.push(group);
            tried.notify_one();
            if !load.beside {
                checkpoint_if_due(publisher, load.checkpoint_at, &checkpoints).await;
            }
        }
        stopped.set(true);
        tried.notify_one();
    };
    let beside = async {
        while load.beside && !stopped.get() {
            if !checkpoint_if_due(publisher, load.checkpoint_at, &checkpoints).await {
                tried.notified().await;
            }
        }
    };
    tokio::join!(writer, beside);
    Run {
        commands,
        fates,
        groups,
        queues,
        checkpoints: checkpoints.into_inner(),
    }
}

/// Nearest-rank percentiles.
fn percentiles(mut times: Vec<u64>) -> Value {
    times.sort_unstable();
    let rank = |percent: usize| times.get((times.len() * percent).div_ceil(100).max(1) - 1);
    json!({"count": times.len(), "median": rank(50), "p95": rank(95), "p99": rank(99),
        "max": times.last()})
}

fn each(total: usize, parts: usize) -> Value {
    if parts == 0 {
        return Value::Null;
    }
    json!((total as f64 / parts as f64 * 100.0).round() / 100.0)
}

pub fn report(run: &Run, load: &Load, log: &[Request]) -> Value {
    let (mut finished, mut unfinished) = (Vec::new(), Vec::new());
    let (mut refused, mut failed) = (Vec::new(), BTreeMap::<_, usize>::new());
    for (command, fate) in run.commands.iter().zip(&run.fates) {
        let until = |end: Duration| (end - command.at).as_millis() as u64;
        match fate {
            Fate::Saved(at) if *at <= load.window => finished.push(until(*at)),
            Fate::Failed(at, reason) if *at <= load.window => {
                refused.push(until(*at));
                *failed.entry(*reason).or_default() += 1;
            }
            _ => unfinished.push(until(load.window)),
        }
    }
    let saved = || {
        let groups = run.groups.iter();
        groups.filter(|group| group.outcome == Outcome::Saved)
    };
    let commits = saved().count();
    let changes: usize = saved().map(|group| group.taken).sum();
    let mut sizes = BTreeMap::<usize, usize>::new();
    for group in saved() {
        *sizes.entry(group.taken).or_default() += 1;
    }
    let decided = |group: &&Group| group.outcome != Outcome::Conflict;
    let taken: usize = run.groups.iter().filter(decided).map(|g| g.taken).sum();
    let left = run.commands.len() - taken;
    let mut requests = BTreeMap::new();
    for kind in [
        Kind::Get,
        Kind::RangeGet,
        Kind::Head,
        Kind::CreatePut,
        Kind::ConditionalPut,
        Kind::Other,
    ] {
        let total = log
            .iter()
            .filter(|request| {
                request.kind == kind && !(kind == Kind::RangeGet && request.path.ends_with("/head"))
            })
            .count();
        let counts = json!({"total": total, "per_commit": each(total, commits),
            "per_change": each(total, changes)});
        requests.insert(format!("{kind:?}"), counts);
    }
    let packs = log.iter().filter(|request| {
        request.path.contains("/packs/")
            && request.kind == Kind::CreatePut
            && request.outcome == Some(Reply::Ok)
    });
    let all = finished.clone();
    json!({
        "load": {"seed": load.seed, "arrivals_per_second": load.per_second,
            "window_ms": load.window.as_millis() as u64,
            "checkpoint": if load.beside { "beside the writer" } else { "the writer waits" },
            "checkpoint_at_packs": load.checkpoint_at,
            "fixed_delay_for_parts_not_modelled_ms": load.outside.as_millis() as u64},
        "arrived": run.commands.len(),
        "finished_inside_window": finished.len(),
        "unfinished_at_end": unfinished.len(),
        "failed": failed,
        "latency_from_arrival_ms": {
            "note": "failed commands are only in the third row",
            "finished": percentiles(finished),
            "finished_and_unfinished_at_their_age": percentiles(all),
            "failed_until_the_error": percentiles(refused)},
        "groups": {"saved": commits, "changes": changes, "changes_per_group": each(changes, commits),
            "count_by_size": sizes, "conflicts": run.groups.len() - run.groups.iter().filter(decided).count()},
        "longest_queue": run.queues.iter().copied().max().unwrap_or(0).max(left),
        "packs_uploaded": packs.count(),
        "checkpoints": {"done": run.checkpoints.done, "conflicts": run.checkpoints.conflicts,
            "failed": run.checkpoints.failed},
        "requests_with_upkeep_and_retries": requests,
    })
}
