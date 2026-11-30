//! Authorization domain.
//!
//! The ADR-045 model library: typed securables ([`securable`]), the V2
//! privilege model ([`privileges`]), the typed index ([`compiler`]), principal
//! admission and the chain rule ([`decision`]), visibility and classification
//! ([`visibility`]), operation requirements ([`access`]) and the authorizer
//! ([`enforce`]). The legacy compiler and decision stay for the release 1
//! legacy arm.

pub mod access;
pub mod compiler;
pub mod decision;
pub mod enforce;
pub mod explain;
pub mod grants;
pub mod privileges;
pub mod securable;
#[cfg(feature = "test-utils")]
pub mod tenant_probe;
pub mod visibility;
