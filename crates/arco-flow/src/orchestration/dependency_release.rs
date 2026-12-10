//! Verified-output dependency release, bound per run through a fold capability.
//!
//! Runs accepted before this rule existed release a downstream task's
//! dependency as soon as the upstream computation succeeds. A run whose frozen
//! `RunTriggered` event carries the server-authored fold capability
//! [`DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1`] releases a dependency on an
//! upstream that requires a visible output only once that output is
//! owner-verified. A definitive verification failure fails the upstream task.
//! No client-settable value, such as a run label, selects the rule, so
//! existing runs and histories fold unchanged (ADR-020 addendum).

use super::compactor::RunRow;
pub use super::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

/// Reason recorded on downstream tasks skipped because an upstream's required
/// output failed owner verification.
pub const UPSTREAM_OUTPUT_UNVERIFIED: &str = "upstream_output_unverified";

/// Returns whether `run` was accepted under the verified-output release rule.
#[must_use]
pub fn releases_on_verified_output(run: &RunRow) -> bool {
    run.fold_capabilities
        .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
}
