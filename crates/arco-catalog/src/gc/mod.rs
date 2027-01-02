//! Legacy catalog reachability and reconciler retention settings.

pub(crate) mod collector;
mod policy;
pub(crate) mod reachability;

#[cfg(not(feature = "test-utils"))]
pub(crate) use collector::load_protection_set;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use collector::load_protection_set;
pub use policy::RetentionPolicy;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use reachability::ProtectionSet;
