//! Versioned dependency-release rule bound to accepted run plans.
//!
//! Runs accepted before this rule existed release a downstream task's
//! dependency as soon as the upstream computation succeeds. A run whose
//! accepted plan binds [`VERIFIED_OUTPUT_RELEASE`] releases a dependency on an
//! upstream that requires a visible output only once that output is
//! owner-verified, and treats a failed verification as an upstream failure.
//! The binding is a server-owned run label frozen in the accepted plan, so the
//! fold of existing runs and histories is unchanged (ADR-020 addendum).

use std::collections::HashMap;
use std::hash::BuildHasher;

/// Server-owned run label naming the run's dependency-release rule.
pub const DEPENDENCY_RELEASE_LABEL: &str = "arco.dependency_release";

/// Dependents of an upstream that requires a visible output are released only
/// once that output is owner-verified (`Visible`).
pub const VERIFIED_OUTPUT_RELEASE: &str = "verified-output-v1";

/// Reason recorded on downstream tasks skipped because an upstream's required
/// output failed owner verification.
pub const UPSTREAM_OUTPUT_UNVERIFIED: &str = "upstream_output_unverified";

/// Returns whether run labels bind the verified-output release rule.
#[must_use]
pub fn releases_on_verified_output<S: BuildHasher>(labels: &HashMap<String, String, S>) -> bool {
    labels.get(DEPENDENCY_RELEASE_LABEL).map(String::as_str) == Some(VERIFIED_OUTPUT_RELEASE)
}
