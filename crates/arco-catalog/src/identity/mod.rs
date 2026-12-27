//! Identity domain.

pub mod groups;
pub mod memberships;
pub mod principals;

#[cfg(feature = "experimental-indexed-capture")]
pub mod commands;
#[cfg(feature = "experimental-indexed-capture")]
pub mod reader;
#[cfg(feature = "experimental-indexed-capture")]
pub mod records;
#[cfg(feature = "experimental-indexed-capture")]
pub mod setup;
