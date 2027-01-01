//! The persisted reader-hold deletion intent carries no dispatch capability.

use arco_core::AuthorityScope;
use serde::{Deserialize, Serialize};

use super::{Result, validate_identity, validation};
use crate::workspace_snapshot::retention_pin_latest_path;
#[cfg(test)]
use crate::workspace_snapshot::retention_pin_revision_path;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactPinVersion {
    pub(crate) version: String,
    pub(crate) sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmedReaderHoldDeletion {
    pub(crate) authority: String,
    pub(crate) tenant: String,
    pub(crate) workspace: String,
    pub(crate) pin: String,
    pub(crate) descriptor_sha256: String,
    // In order: selector, release revision, original revision. None is an absent slot.
    pub(crate) targets: [Option<ExactPinVersion>; 3],
}

impl ArmedReaderHoldDeletion {
    pub(super) fn validate(&self, operation_id: &str) -> Result<()> {
        AuthorityScope::workspace(&self.tenant, &self.workspace)?;
        validate_identity(&self.authority, "deletion authority")?;
        retention_pin_latest_path(&self.pin)?;
        // HoldRecords puts the pin before the descriptor and three local slot versions.
        let mut fields = operation_id.split('.');
        if fields.next() != Some(self.pin.as_str())
            || fields.clone().count() != 4
            || fields.any(str::is_empty)
        {
            return Err(validation(
                "reader hold deletion operation identity does not match the pin",
            ));
        }
        if !valid_digest(&self.descriptor_sha256) || !matches!(self.targets, [Some(_), _, Some(_)])
        {
            return Err(validation(
                "reader hold deletion requires a descriptor, selector and original revision",
            ));
        }
        for target in self.targets.iter().flatten() {
            if target.version.is_empty()
                || target.version == "null"
                || target.version.len() > 4096
                || target.version.chars().any(char::is_control)
                || !valid_digest(&target.sha256)
            {
                return Err(validation(
                    "reader hold deletion requires a verified exact version",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn matches_scope(&self, scope: &AuthorityScope) -> bool {
        scope.tenant_id() == self.tenant && scope.workspace_id() == Some(self.workspace.as_str())
    }

    #[cfg(test)]
    pub(crate) fn paths(&self) -> Result<[String; 3]> {
        Ok([
            retention_pin_latest_path(&self.pin)?,
            retention_pin_revision_path(&self.pin, 2)?,
            retention_pin_revision_path(&self.pin, 1)?,
        ])
    }
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
