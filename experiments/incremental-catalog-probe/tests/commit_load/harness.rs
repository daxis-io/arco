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
    let (mut state, mut at) = (load.seed, 0.0);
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
    /// Known to be not saved.
    Failed(&'static str),
    /// The reply to the HEAD write was lost, so it may have been applied.
    Unknown,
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
    Unknown(Duration),
}

/// One try to commit a group.
pub struct Turn {
    pub start: Duration,
    pub end: Duration,
    /// Commands that had arrived and were not settled at the start.
    pub waiting: usize,
    pub group: Group,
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
    pub turns: Vec<Turn>,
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
        Err(Error::Conflict) => counts.conflicts += 1,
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
    let mut turns = Vec::new();
    let writer = async {
        let mut next = 0;
        while let Some(first) = commands.get(next) {
            if first.at > start.elapsed() {
                sleep_until(start + first.at).await;
            }
            if start.elapsed() >= load.window {
                break;
            }
            let arrived = commands.partition_point(|command| command.at <= start.elapsed());
            let (begun, waiting) = (start.elapsed(), arrived - next);
            if !load.outside.is_zero() {
                sleep(load.outside).await;
            }
            let group = publisher.commit(&commands[next..arrived]).await;
            let now = start.elapsed();
            let fate = match group.outcome {
                Outcome::Saved => Some(Fate::Saved(now)),
                Outcome::Failed(reason) => Some(Fate::Failed(now, reason)),
                Outcome::Unknown => Some(Fate::Unknown(now)),
                Outcome::Conflict => None,
            };
            if let Some(fate) = fate {
                fates[next..next + group.taken].fill(fate);
                next += group.taken;
            }
            turns.push(Turn {
                start: begun,
                end: now,
                waiting,
                group,
            });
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
        turns,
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

/// Sums the engine's own counts over some groups and divides by their changes only.
fn commit_work<'a>(turns: impl Iterator<Item = &'a Turn>) -> Value {
    let (mut groups, mut changes, mut work) = (0, 0, Work::default());
    for turn in turns {
        groups += 1;
        changes += turn.group.taken;
        work.add(&turn.group.work);
    }
    json!({"groups": groups, "changes": changes, "head_reads": work.head_reads,
        "immutable_reads": work.range_reads, "puts": work.put_attempts,
        "immutable_reads_per_change": each(work.range_reads as usize, changes)})
}

/// The most commands that had arrived and were not settled, at any time in the window.
fn most_outstanding(run: &Run) -> usize {
    let (mut most, mut settled) = (0, 0);
    for turn in &run.turns {
        // The number only falls when a group settles, so it is highest just before.
        let arrived = run
            .commands
            .partition_point(|command| command.at <= turn.end);
        most = most.max(turn.waiting.min(arrived));
        if turn.group.outcome != Outcome::Conflict {
            settled += turn.group.taken;
        }
    }
    most.max(run.commands.len() - settled)
}

pub fn report(run: &Run, load: &Load, log: &[Request]) -> Value {
    let (mut finished, mut unfinished) = (Vec::new(), Vec::new());
    let (mut refused, mut unknown) = (Vec::new(), Vec::new());
    let mut failed = BTreeMap::<_, usize>::new();
    let (mut late_saved, late_unknown, mut never) = (0, 0, 0);
    let mut late_failed = BTreeMap::<_, usize>::new();
    for (command, fate) in run.commands.iter().zip(&run.fates) {
        let until = |end: Duration| (end - command.at).as_millis() as u64;
        match fate {
            Fate::Saved(at) if *at <= load.window => finished.push(until(*at)),
            Fate::Unknown(at) if *at <= load.window => {
                unknown.clear();
                refused.push(until(*at));
                *failed.entry("outcome unknown").or_default() += 1;
            }
            Fate::Failed(at, reason) if *at <= load.window => {
                refused.push(until(*at));
                *failed.entry(*reason).or_default() += 1;
            }
            late => {
                unfinished.push(until(load.window));
                match late {
                    Fate::Saved(_) => late_saved += 1,
                    Fate::Unknown(_) => *late_failed.entry("outcome unknown").or_default() += 1,
                    Fate::Failed(..) | Fate::Unfinished => never += 1,
                }
            }
        }
    }
    let with = |outcome: Outcome| {
        let turns = run.turns.iter();
        turns.filter(move |turn| turn.group.outcome == outcome)
    };
    let commits = with(Outcome::Saved).count();
    let changes: usize = with(Outcome::Saved).map(|turn| turn.group.taken).sum();
    let mut sizes = BTreeMap::<usize, usize>::new();
    for turn in with(Outcome::Saved) {
        *sizes.entry(turn.group.taken).or_default() += 1;
    }
    let mut requests = BTreeMap::new();
    let mut other = log.len();
    for (name, kind, path) in [
        ("head_get", Kind::RangeGet, "/indexed/head"),
        ("pack_get", Kind::RangeGet, "/indexed/"),
        ("checkpoint_get", Kind::RangeGet, "/indexed/checkpoints/"),
        ("head_put", Kind::ConditionalPut, "/indexed/head"),
        ("pack_put", Kind::CreatePut, "/indexed/packs/"),
        ("checkpoint_put", Kind::CreatePut, "/indexed/checkpoints/"),
    ] {
        let matching = || {
            let log = log.iter();
            log.filter(move |request| request.kind == kind && request.path.contains(path))
        };
        let total = matching().count();
        let inside = matching().filter(|request| request.start < load.window);
        other = other.saturating_sub(total);
        let counts = json!({"total": total, "started_inside_window": inside.count(),
            "per_saved_commit": each(total, commits), "per_saved_change": each(total, finished.len())});
        requests.insert(name, counts);
    }
    let packs = log.iter().filter(|request| {
        request.path.contains("/packs/")
            && request.kind == Kind::CreatePut
            && request.outcome == Some(Reply::Ok)
    });
    let ms = |time: Duration| time.as_millis() as u64;
    let groups: Vec<_> = run
        .turns
        .iter()
        .map(|turn| {
            let (start, group) = (turn.start, &turn.group);
            let outcome = match group.outcome {
                Outcome::Saved => "saved",
                Outcome::Conflict => "conflict",
                Outcome::Unknown => "unknown",
                Outcome::Failed(reason) => reason,
            };
            json!([
                group.taken,
                ms(start),
                ms(turn.end - start),
                group.work.range_reads,
                outcome
            ])
        })
        .collect();
    let upkeep = &run.checkpoints;
    let whole_run = json!({
        "note": "with the group that was in progress at the end of the window",
        "saved_commits": commits, "saved_changes": changes,
        "changes_per_group": each(changes, commits), "count_by_size": sizes,
        "commit_conflicts": with(Outcome::Conflict).count(), "packs_uploaded": packs.count(),
        "checkpoints": {"done": upkeep.done, "conflicts": upkeep.conflicts,
            "failed": upkeep.failed},
        "work_of_checkpoints_done": {"head_reads": upkeep.work.head_reads,
            "immutable_reads": upkeep.work.range_reads, "puts": upkeep.work.put_attempts},
        "requests_with_upkeep_and_retries": requests, "other_requests": other});
    let all = finished.iter().chain(&unfinished).copied().collect();
    json!({
        "load": {"seed": load.seed, "arrivals_per_second": load.per_second,
            "window_ms": ms(load.window),
            "checkpoint": if load.beside { "beside the writer" } else { "the writer waits" },
            "checkpoint_at_packs": load.checkpoint_at,
            "fixed_delay_for_parts_not_modelled_ms": ms(load.outside)},
        "arrived": run.commands.len(),
        "at_the_end_of_the_window": {
            "finished": finished.len(), "failed_and_not_saved": failed,
            "outcome_unknown": unknown.len(), "unfinished": unfinished.len()},
        "unfinished_ones_later": {
            "note": "only a group that was in progress goes on after the window",
            "saved": late_saved, "failed_and_not_saved": late_failed,
            "outcome_unknown": late_unknown, "never_settled": never},
        "most_commands_waiting_or_in_progress": most_outstanding(run),
        "latency_from_arrival_ms": {
            "note": "as seen at the end of the window; each command is in one of finished, unfinished, failed and unknown",
            "finished": percentiles(finished),
            "finished_and_unfinished_at_their_age": percentiles(all),
            "failed_until_the_error": percentiles(refused),
            "unknown_until_the_error": percentiles(unknown)},
        "commit_work": {
            "note": "counted by the engine; each row divides by its own changes",
            "saved_inside_window": commit_work(with(Outcome::Saved).filter(|turn| turn.end <= load.window)),
            "saved_in_whole_run": commit_work(with(Outcome::Saved)),
            "conflicts_in_whole_run": commit_work(with(Outcome::Conflict))},
        "whole_run": whole_run,
        "groups_as_size_start_ms_duration_ms_immutable_reads_outcome": groups,
    })
}
