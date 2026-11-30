//! Named fold capabilities and the orchestration compactor rollout barrier.
//!
//! A fold capability names fold semantics that a deployed, older compactor
//! would apply incorrectly. The mechanism has three parts (ADR-020 addendum):
//!
//! 1. **Advertise.** Every manifest a compactor publishes lists the
//!    capabilities its build implements in
//!    [`OrchestrationManifest::fold_capabilities`]. An older compactor drops
//!    the field when it republishes, so the advertisement disappears with it.
//! 2. **Check before enabling.** A writer selects new semantics for new work
//!    only when [`manifest_supports`] holds for the visible manifest. A
//!    missing manifest or a read error keeps the legacy behaviour.
//! 3. **Fail closed after enabling.** Work that depends on a capability is
//!    bound by a server-authored event field
//!    ([`OrchestrationEvent::fold_capabilities`]). The compaction that first
//!    folds such work records the capability in
//!    [`OrchestrationManifest::required_fold_capabilities`] and raises the
//!    manifest to [`MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`]. Every
//!    compactor released before this mechanism refuses that schema version,
//!    and a capability-aware compactor refuses any required capability it
//!    lacks, so a rollback halts compaction instead of mis-folding.
//!    Remote compaction requests for such work also carry
//!    `required_fold_capabilities`, which compactors released before this
//!    mechanism reject as an unknown request field.
//!
//! A future fold change adds one constant here, lists it in
//! [`SUPPORTED_FOLD_CAPABILITIES`], binds new work through the event field,
//! and gates its writer on [`manifest_supports`].
//!
//! [`OrchestrationEvent::fold_capabilities`]: crate::orchestration::events::OrchestrationEvent::fold_capabilities
//! [`MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`]: crate::orchestration::compactor::MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES

use std::collections::BTreeSet;

use arco_core::ScopedStorage;

use super::compactor::{MicroCompactor, OrchestrationManifest};

/// Downstream tasks wait for owner-verified upstream output.
pub const DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1: &str = "dependency_release.verified_output.v1";

/// Every fold capability this build implements, sorted.
pub const SUPPORTED_FOLD_CAPABILITIES: &[&str] = &[DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1];

/// Returns whether this build implements `capability`.
#[must_use]
pub fn is_supported(capability: &str) -> bool {
    SUPPORTED_FOLD_CAPABILITIES.contains(&capability)
}

/// Returns the capabilities this build advertises in the manifests it publishes.
#[must_use]
pub fn supported_fold_capabilities() -> BTreeSet<String> {
    SUPPORTED_FOLD_CAPABILITIES
        .iter()
        .map(|capability| (*capability).to_string())
        .collect()
}

/// Returns the first capability in `capabilities` this build does not implement.
#[must_use]
pub fn first_unsupported<'a, I>(capabilities: I) -> Option<&'a str>
where
    I: IntoIterator<Item = &'a String>,
{
    capabilities
        .into_iter()
        .map(String::as_str)
        .find(|capability| !is_supported(capability))
}

/// Returns whether the compactor that published `manifest` advertised `capability`.
#[must_use]
pub fn manifest_supports(manifest: &OrchestrationManifest, capability: &str) -> bool {
    manifest.fold_capabilities.contains(capability)
}

/// Returns whether accepted work recorded in `manifest` depends on `capability`.
#[must_use]
pub fn manifest_requires(manifest: &OrchestrationManifest, capability: &str) -> bool {
    manifest.required_fold_capabilities.contains(capability)
}

/// Returns whether the visible orchestration manifest advertises `capability`.
///
/// Fails closed: a workspace with no visible manifest, or a manifest that
/// cannot be read, does not support any capability, so the writer keeps the
/// legacy behaviour.
pub async fn visible_manifest_supports(storage: &ScopedStorage, capability: &str) -> bool {
    match MicroCompactor::new(storage.clone())
        .visible_manifest()
        .await
    {
        Ok(Some(manifest)) => manifest_supports(&manifest, capability),
        Ok(None) => false,
        Err(error) => {
            tracing::warn!(
                %error,
                capability,
                "visible orchestration manifest is unreadable; keeping legacy fold semantics"
            );
            false
        }
    }
}

/// Collects the capabilities that `events` depend on.
#[must_use]
pub fn required_by<'a, I>(events: I) -> BTreeSet<String>
where
    I: IntoIterator<Item = &'a super::events::OrchestrationEvent>,
{
    events
        .into_iter()
        .flat_map(|event| event.fold_capabilities.iter().cloned())
        .collect()
}
