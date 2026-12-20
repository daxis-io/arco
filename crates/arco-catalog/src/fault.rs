//! Qualification-only crash points.
//!
//! Compiled only with the `fault-injection` feature, which no release build
//! selects. A point fires only when both environment variables name it and the
//! request's idempotency key, so one chosen request can be crashed on a live
//! server without affecting any other traffic.

/// Environment variable naming the armed crash point.
pub const POINT_ENV: &str = "ARCO_FAULT_POINT";
/// Environment variable naming the idempotency key allowed to trigger it.
pub const KEY_ENV: &str = "ARCO_FAULT_IDEMPOTENCY_KEY";

/// Returns whether a crash point is armed for this key.
#[must_use]
pub fn armed(point: &str, key: &str, armed_point: Option<&str>, armed_key: Option<&str>) -> bool {
    armed_point == Some(point) && armed_key == Some(key)
}

/// Aborts the process when the named point is armed for this idempotency key.
pub fn abort_if_armed(point: &str, key: &str) {
    let armed_point = std::env::var(POINT_ENV).ok();
    let armed_key = std::env::var(KEY_ENV).ok();
    if armed(point, key, armed_point.as_deref(), armed_key.as_deref()) {
        tracing::error!(point, "fault injection abort");
        std::process::abort();
    }
}

#[cfg(test)]
mod tests {
    use super::armed;

    #[test]
    fn fires_only_for_the_named_point_and_key() {
        assert!(armed("p", "k", Some("p"), Some("k")));
        assert!(!armed("p", "k", None, None));
        assert!(!armed("p", "k", Some("p"), None));
        assert!(!armed("p", "k", Some("other"), Some("k")));
        assert!(!armed("p", "k", Some("p"), Some("other")));
    }
}
