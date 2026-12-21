//! Request-local control reader input, not authorization or retention admission.
use serde::Deserialize;

use super::{ControlMvpStateStore, StateToken, decode_json, validation_failed};
use crate::error::{CatalogError, Result};

/// A borrowed token/witness pair bound to the exact reader configuration.
/// No evidence is cached or promoted to a production indexed capability.
pub(super) struct ControlReadInput<'a> {
    origin: &'a ControlMvpStateStore,
    token: &'a StateToken,
    manifest_sha256: &'a str,
}

impl<'a> ControlReadInput<'a> {
    pub(super) fn bind(origin: &'a ControlMvpStateStore, token: &'a StateToken) -> Result<Self> {
        if token.scope() != &origin.scope {
            return Err(validation_failed("retained token scope mismatch"));
        }
        Ok(Self {
            origin,
            token,
            manifest_sha256: token.manifest_witness()?,
        })
    }

    pub(super) fn for_store(
        &self,
        store: &ControlMvpStateStore,
    ) -> Result<(&'a StateToken, &'a str)> {
        if !self.origin.retention.same_root(&store.retention)
            || self.origin.scope != store.scope
            || self.origin.authority_format != store.authority_format
        {
            return Err(validation_failed(
                "retained token input belongs to another reader",
            ));
        }
        Ok((self.token, self.manifest_sha256))
    }
}

/// Only admitted control layouts can reach the legacy reader dispatcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ControlReadLayout {
    BoundedV8,
    MaterializedV9,
}

impl ControlReadLayout {
    // Called only after the bytes match the token's control-manifest witness.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Header {
            format_version: Option<u32>,
            format: Option<String>,
        }
        let header: Header = decode_json(bytes, "retained manifest format")?;
        match (header.format.as_deref(), header.format_version) {
            (None, Some(8)) => Ok(Self::BoundedV8),
            (None, Some(9)) => Ok(Self::MaterializedV9),
            _ => Err(CatalogError::UnsupportedAuthorityFormat {
                message: "unsupported retained authority format".into(),
            }),
        }
    }
}
