use super::super::MAX_INTEGER;
use super::super::time::{Attempt, ClockBounds, ClockReading, is_protected, is_readable};
use super::*;

fn clock(now_ms: u64) -> Option<ClockBounds> {
    bounds(now_ms, 2000, START)
}

fn bounds(now_ms: u64, reported_error_ms: u64, floor: u64) -> Option<ClockBounds> {
    ClockBounds::new(
        Some(ClockReading {
            now_ms,
            reported_error_ms,
        }),
        floor,
    )
}

#[test]
fn bounds_follow_the_reading_and_the_floor() {
    let expect = |earliest_ms, latest_ms| {
        Some(ClockBounds {
            earliest_ms,
            latest_ms,
        })
    };
    assert_eq!(clock(START + 9000), expect(START + 7000, START + 11_000));
    assert_eq!(clock(START + 500), expect(START, START + 2500));
    assert_eq!(clock(START - 2000), expect(START, START));
}

#[test]
fn clock_is_unusable_without_a_bounded_monotone_reading() {
    assert_eq!(ClockBounds::new(None, START), None);
    assert_eq!(bounds(START, 2001, START), None);
    assert_eq!(clock(START - 2001), None);
    assert_eq!(bounds(u64::MAX, 0, START), None);
    // The upper bound is stored as `observed_ms`.
    assert!(bounds(MAX_INTEGER - 2000, 0, START).is_some());
    assert_eq!(bounds(MAX_INTEGER - 1999, 0, START), None);
}

/// Vector 05: the bytes of 04, read at each side of both clock bounds.
#[test]
fn protection_and_reading_follow_the_stored_deadline() {
    let set = stored("04-released.json");
    let deadline = set.holds[0].deadline_ms;
    for (now, protected, readable) in [
        (deadline - 2001, true, true),
        (deadline - 2000, true, false),
        (deadline + 1999, true, false),
        (deadline + 2000, false, false),
    ] {
        let clock = clock(now);
        assert_eq!(is_protected(deadline, Attempt::Settled, clock), protected);
        assert_eq!(is_readable(deadline, Attempt::Settled, clock), readable);
        // An unresolved publication protects everything and discloses nothing.
        assert!(is_protected(deadline, Attempt::Unresolved, clock));
        assert!(!is_readable(deadline, Attempt::Unresolved, clock));
    }
    for attempt in [Attempt::Settled, Attempt::Unresolved] {
        assert!(is_protected(deadline, attempt, None));
        assert!(!is_readable(deadline, attempt, None));
    }
}
