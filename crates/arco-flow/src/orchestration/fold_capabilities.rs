//! Named fold capabilities: the one registry behind the orchestration
//! compactor rollout barrier (ADR-046, "Fold capability barrier").
//!
//! A fold capability names fold semantics that a deployed, older compactor
//! would apply incorrectly. Every capability uses the same mechanism:
//!
//! 1. **One barrier.** Enabling a capability on the selected manifest
//!    ([`OrchestrationManifest::enable_fold_capability`]) adds it to
//!    [`OrchestrationManifest::fold_capabilities`] and raises the manifest to
//!    [`MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`], keeping the prior
//!    delete-channel and worker-pull level in
//!    [`OrchestrationManifest::fold_capability_base_schema_version`].
//!    Compactors released before the barrier refuse that schema version on
//!    every compaction and rebuild path. A capability-aware compactor refuses
//!    any enabled capability it does not implement ([`first_unsupported`]), so
//!    a rollback halts compaction instead of mis-folding.
//! 2. **One check.** A writer selects new semantics for new work only when
//!    [`manifest_supports`] holds for the selected manifest. An unreadable or
//!    unsupported manifest keeps the legacy behaviour.
//! 3. **Enabled before dependent work.** The barrier is published before any
//!    fact that depends on it is written. For [`LEASE_EXPIRY_V1`], compactors
//!    configured as ready publish it and writers refresh it through the
//!    compactor (`flow_service::refresh_lease_expiry_support`). For
//!    [`DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1`], the writer that binds a run
//!    first requests a capability-only fenced compaction (remote requests
//!    carry `required_fold_capabilities`) and checks the result is visible;
//!    the worker-pull pilot publishes the requirement atomically with the
//!    plan. If the barrier cannot be established, the work keeps the legacy
//!    rule. [`PARTITION_MATERIALIZATION_ORDER_V1`] changes only the fold, so
//!    no writer depends on it: compactors configured as ready publish it on a
//!    manifest that carries, or is enabling,
//!    [`DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1`], and every fact a publication
//!    folds after that follows it.
//! 4. **Server-authored binding.** Bound work names the capability in a
//!    server-authored field of its event envelope, never in client input. For
//!    dependency release that is [`OrchestrationEvent::fold_capabilities`] on
//!    the frozen run event; a compaction that folds such an event also enables
//!    the capability and refuses ones this build does not implement.
//!
//! A future fold change adds one constant here, lists it in
//! [`SUPPORTED_FOLD_CAPABILITIES`], binds new work through a server-authored
//! field, and gates its writer on [`manifest_supports`] plus an established
//! barrier. Existing names are never repurposed.
//!
//! [`OrchestrationEvent::fold_capabilities`]: crate::orchestration::events::OrchestrationEvent::fold_capabilities
//! [`OrchestrationManifest::enable_fold_capability`]: crate::orchestration::compactor::OrchestrationManifest
//! [`OrchestrationManifest::fold_capabilities`]: crate::orchestration::compactor::OrchestrationManifest::fold_capabilities
//! [`OrchestrationManifest::fold_capability_base_schema_version`]: crate::orchestration::compactor::OrchestrationManifest::fold_capability_base_schema_version
//! [`MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`]: crate::orchestration::compactor::MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES

use std::collections::BTreeSet;

use arco_core::ScopedStorage;

pub use super::compactor::{LEASE_EXPIRY_V1, manifest_supports};
use super::compactor::{MicroCompactor, OrchestrationManifest};

/// Downstream tasks wait for owner-verified upstream output.
pub const DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1: &str = "dependency_release.verified_output.v1";

/// Partition status orders attempts and materializations independently for
/// every fact a publication folds, whether or not its run is bound, and
/// records each materialization's version.
///
/// Under [`DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1`] alone only bound facts and already-versioned
/// rows use independent ordering, so an unbound attempt that folds before a bound run's verified
/// materialization can move the row past an earlier materialization without
/// recording its version. Publications folded without this capability keep
/// that rule, so their replay is unchanged.
pub const PARTITION_MATERIALIZATION_ORDER_V1: &str = "partition_status.materialization_order.v1";

/// Draft immediate-wake binding for a worker-pull keyed acceptance.
///
/// Enabling it is a compactor barrier change: a compactor released before this
/// capability refuses the schema version and every compaction of the manifest.
/// It changes no fold semantics; it records that the accepted run carries a
/// pending immediate wake obligation in the selected revision. Opt-in and draft.
pub const WORKER_PULL_IMMEDIATE_WAKE_V1: &str = "worker_pull.immediate_wake.v1";

/// Durable acknowledgement of an immediate wake on its accepted-run entry.
///
/// A build with only [`WORKER_PULL_IMMEDIATE_WAKE_V1`] cannot decode an acknowledged entry.
/// This marker makes such a build refuse the manifest before the first acknowledgement
/// exists. A worker-pull host publishes it alone, when an operator activates delivery on a
/// host configured as ready, and no host acknowledges a wake without it.
pub const WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1: &str = "worker_pull.wake_acknowledgement.v1";

/// Runs are counted from their task rows once an event is folded completely.
///
/// It is not in [`SUPPORTED_FOLD_CAPABILITIES`]: this build refuses it in every request, event and
/// manifest, so no workspace can record it yet. Only unit tests admit it.
pub const COMPLETION_RECORD_V1: &str = "completion_record.v1";

/// Every fold capability this build implements, sorted.
pub const SUPPORTED_FOLD_CAPABILITIES: &[&str] = &[
    DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1,
    LEASE_EXPIRY_V1,
    PARTITION_MATERIALIZATION_ORDER_V1,
    WORKER_PULL_IMMEDIATE_WAKE_V1,
    WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1,
];

/// Returns whether this build implements `capability`.
#[must_use]
pub fn is_supported(capability: &str) -> bool {
    #[cfg(test)]
    if capability == COMPLETION_RECORD_V1 && test_admission::is_admitted() {
        return true;
    }
    SUPPORTED_FOLD_CAPABILITIES.contains(&capability)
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

/// Returns the selected orchestration manifest for writer checks.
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

/// Admits [`COMPLETION_RECORD_V1`] on the current thread of a unit test. The
/// module is not part of any other build, whatever its features are.
#[cfg(test)]
pub(crate) mod test_admission {
    use std::cell::Cell;

    thread_local! {
        static ADMITTED: Cell<bool> = const { Cell::new(false) };
    }

    /// Withdraws the admission when it is dropped.
    #[must_use]
    pub struct Admission(());

    impl Drop for Admission {
        fn drop(&mut self) {
            ADMITTED.set(false);
        }
    }

    pub fn admit_completion_record() -> Admission {
        ADMITTED.set(true);
        Admission(())
    }

    pub fn is_admitted() -> bool {
        ADMITTED.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_records_are_refused_unless_a_test_admits_them() {
        let requested = BTreeSet::from([COMPLETION_RECORD_V1.to_owned()]);
        assert!(!SUPPORTED_FOLD_CAPABILITIES.contains(&COMPLETION_RECORD_V1));
        assert_eq!(first_unsupported(&requested), Some(COMPLETION_RECORD_V1));
        {
            let _admission = test_admission::admit_completion_record();
            assert_eq!(first_unsupported(&requested), None);
        }
        assert_eq!(first_unsupported(&requested), Some(COMPLETION_RECORD_V1));
    }

    #[test]
    fn registry_lists_every_capability_once_in_sorted_order() {
        let mut sorted = SUPPORTED_FOLD_CAPABILITIES.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, SUPPORTED_FOLD_CAPABILITIES);
        assert!(is_supported(LEASE_EXPIRY_V1));
        assert!(is_supported(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1));
        assert!(is_supported(PARTITION_MATERIALIZATION_ORDER_V1));
        assert!(!is_supported("future_area.feature.v9"));
    }
}
