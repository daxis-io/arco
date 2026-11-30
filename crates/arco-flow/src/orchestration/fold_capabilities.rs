//! Named fold capabilities and the orchestration compactor rollout barrier.
//!
//! A fold capability names fold semantics that a deployed, older compactor
//! would apply incorrectly. The mechanism has four parts (ADR-020 addendum):
//!
//! 1. **Advertise.** Every manifest a compactor publishes lists the
//!    capabilities its build implements in
//!    [`OrchestrationManifest::fold_capabilities`]. An older compactor drops
//!    the field when it republishes, so the advertisement disappears with it.
//! 2. **Check before enabling.** A writer selects new semantics for new work
//!    only when [`manifest_supports`] holds for the visible manifest. A
//!    missing manifest or a read error keeps the legacy behaviour.
//! 3. **Barrier before the first bound work.** Before it writes any work that
//!    depends on a capability, the writer publishes, through the fenced
//!    compaction path, a manifest that records the capability in
//!    [`OrchestrationManifest::required_fold_capabilities`] at
//!    [`MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`], and checks that it is
//!    visible ([`manifest_requires`]). Every compactor released before this
//!    mechanism refuses that schema version on its compaction and rebuild
//!    paths, and a capability-aware compactor refuses any required capability
//!    it lacks, so a rollback halts compaction instead of mis-folding. If the
//!    barrier cannot be established, the writer keeps the legacy behaviour.
//! 4. **Server-authored binding.** Bound work carries the capability in the
//!    server-authored event field ([`OrchestrationEvent::fold_capabilities`]).
//!    The compaction that folds it records the capability as required too,
//!    and remote compaction requests for it carry
//!    `required_fold_capabilities`, which compactors released before this
//!    mechanism reject as an unknown request field.
//!
//! A future fold change adds one constant here, lists it in
//! [`SUPPORTED_FOLD_CAPABILITIES`], binds new work through the event field,
//! and gates its writer on [`manifest_supports`] plus an established barrier.
//!
//! [`OrchestrationEvent::fold_capabilities`]: crate::orchestration::events::OrchestrationEvent::fold_capabilities
//! [`OrchestrationManifest::required_fold_capabilities`]: crate::orchestration::compactor::OrchestrationManifest::required_fold_capabilities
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

/// Returns the visible orchestration manifest for writer checks.
///
/// Fails closed: a workspace with no visible manifest, or a manifest that
/// cannot be read, yields `None`, so the writer keeps the legacy behaviour.
pub async fn visible_manifest(storage: &ScopedStorage) -> Option<OrchestrationManifest> {
    match MicroCompactor::new(storage.clone())
        .visible_manifest()
        .await
    {
        Ok(manifest) => manifest,
        Err(error) => {
            tracing::warn!(
                %error,
                "visible orchestration manifest is unreadable; keeping legacy fold semantics"
            );
            None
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
