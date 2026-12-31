//! Authorization domain.
//!
//! The ADR-045 model library: typed securables ([`securable`]), the V2
//! privilege model ([`privileges`]), the typed index ([`compiler`]), principal
//! admission and the chain rule ([`decision`]), visibility and classification
//! ([`visibility`]), operation requirements ([`access`]), the authorizer
//! ([`enforce`]), the format-capability marker with its activation check
//! ([`formats`]) and what a write records about its caller ([`ownership`]).
//! The legacy compiler and decision stay for the release 1 legacy arm, which
//! every catalog route enforces through [`object_access`].

pub mod access;
pub mod compiler;
pub mod decision;
pub mod enforce;
pub mod explain;
pub mod formats;
pub mod grants;
pub mod migration;
pub mod object_access;
pub mod ownership;
pub mod privileges;
pub mod securable;
#[cfg(feature = "test-utils")]
pub mod tenant_probe;
pub mod visibility;
