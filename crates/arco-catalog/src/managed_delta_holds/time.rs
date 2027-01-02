//! Time decisions with a bounded clock error. Nothing here reads a clock.

use super::{CLOCK_UNCERTAINTY_MS, portable};

/// One reading of a monitored clock. A caller without a current report has none.
#[derive(Clone, Copy)]
pub struct ClockReading {
    pub(crate) now_ms: u64,
    pub(crate) reported_error_ms: u64,
}

/// The monitored clock of this process. No source exists yet, so collectors keep the files of
/// every stored hold. The system clock is no substitute, because nothing bounds its error.
pub const fn current_reading() -> Option<ClockReading> {
    None
}

/// The true time lies between these bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockBounds {
    pub(crate) earliest_ms: u64,
    pub(crate) latest_ms: u64,
}

/// Whether the epoch has an armed hold publication without a proven result.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Attempt {
    Settled,
    Unresolved,
}

impl ClockBounds {
    /// Returns `None` when the clock is unusable: missing, too uncertain or behind the floor.
    pub(crate) fn new(reading: Option<ClockReading>, time_floor_ms: u64) -> Option<Self> {
        let reading =
            reading.filter(|reading| reading.reported_error_ms <= CLOCK_UNCERTAINTY_MS)?;
        let latest_ms = portable(reading.now_ms.checked_add(CLOCK_UNCERTAINTY_MS)).ok()?;
        (latest_ms >= time_floor_ms).then(|| Self {
            earliest_ms: reading
                .now_ms
                .saturating_sub(CLOCK_UNCERTAINTY_MS)
                .max(time_floor_ms),
            latest_ms,
        })
    }
}

/// Collectors keep the files until the deadline has definitely passed.
pub fn is_protected(deadline_ms: u64, attempt: Attempt, clock: Option<ClockBounds>) -> bool {
    attempt == Attempt::Unresolved || clock.is_none_or(|clock| clock.earliest_ms < deadline_ms)
}

/// No reader uses a hold of the set before PR 4.
///
/// Readers use the files only while the hold is definitely live.
#[cfg(test)]
pub fn is_readable(deadline_ms: u64, attempt: Attempt, clock: Option<ClockBounds>) -> bool {
    attempt == Attempt::Settled && clock.is_some_and(|clock| clock.latest_ms < deadline_ms)
}
