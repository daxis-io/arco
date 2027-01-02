//! Flow pointer decoding. Hashes and retained cuts identify the logical bytes.
//! A storage version identifies the physical object, including any claim.
//! Every reader decodes here, so a protected pointer is refused here unless the
//! reader passes the protected mode.

use std::num::NonZeroU64;

use arco_core::{Error as CoreError, ScopedStorage};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::manifest::OrchestrationManifestPointer;
use super::protection::{self, ProtectedIds, WorkspaceMode};
use crate::error::{CLAIMED_MANIFEST_POINTER, Error, INVALID_POINTER_ENVELOPE_PREFIX, Result};
use crate::paths::orchestration_manifest_pointer_path;

pub(in crate::orchestration) mod claim;

pub(super) const PENDING: &[u8] = br#"{"bootstrap":"pending-v1"}"#;

#[derive(Debug)]
pub(in crate::orchestration) enum LogicalPointer {
    Pending,
    Selected(OrchestrationManifestPointer),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PointerClaim {
    lease_sequence: NonZeroU64,
    acquisition_id: String,
}

// V1 carries the exact raw selected or pending representation inside the envelope.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PointerEnvelope {
    envelope_version: u32,
    logical_pointer_base64: String,
    claim: PointerClaim,
}

#[derive(Debug)]
pub(in crate::orchestration) struct DecodedPointer {
    pub logical_bytes: Bytes,
    pub logical: LogicalPointer,
    /// The IDs of a protected pointer. An ordinary one has none.
    pub(in crate::orchestration) protected: Option<ProtectedIds>,
    claim: Option<PointerClaim>,
}

impl DecodedPointer {
    pub(in crate::orchestration) fn selected(&self) -> Result<&OrchestrationManifestPointer> {
        match &self.logical {
            LogicalPointer::Selected(pointer) => Ok(pointer),
            LogicalPointer::Pending => Err(Error::serialization(
                "orchestration manifest selection is pending",
            )),
        }
    }

    pub(in crate::orchestration) fn claim(&self) -> Option<(NonZeroU64, &str)> {
        self.claim
            .as_ref()
            .map(|claim| (claim.lease_sequence, claim.acquisition_id.as_str()))
    }

    /// Refuses an ordinary pointer to a component in protected mode, before
    /// anything that the pointer selects is read.
    pub(in crate::orchestration) async fn require_kind(
        &self,
        storage: &ScopedStorage,
        workspace: WorkspaceMode,
    ) -> Result<()> {
        if workspace.is_protected() && self.protected.is_none() {
            return Err(super::bootstrap::refuse_ordinary_pointer(storage).await);
        }
        Ok(())
    }

    /// Returns whether both pointers select the same publication in the same way.
    ///
    /// Ordinary pointers must have the same bytes. Protected ones may differ only in
    /// the history ID, which a restore of a lost pointer changes.
    pub(super) fn same_selection(&self, other: &Self) -> bool {
        match (self.protected, other.protected) {
            (None, None) => self.logical_bytes == other.logical_bytes,
            (Some(ids), Some(others)) => {
                ids.origin_id == others.origin_id
                    && matches!(
                        (&self.logical, &other.logical),
                        (LogicalPointer::Selected(pointer), LogicalPointer::Selected(others))
                            if pointer == others
                    )
            }
            _ => false,
        }
    }

    pub(super) fn require_unclaimed(&self) -> Result<()> {
        if self.claim().is_some() {
            return Err(CoreError::PreconditionFailed {
                message: CLAIMED_MANIFEST_POINTER.into(),
            }
            .into());
        }
        Ok(())
    }
}

pub(in crate::orchestration) struct PointerObservation {
    pub decoded: DecodedPointer,
    pub physical_version: Option<String>,
}

#[derive(Clone, Copy)]
pub(in crate::orchestration) enum ReadPointer {
    Logical,
    Manifest { legacy_effects: bool },
    Versioned,
    Claim,
    DurableClaim,
    LegacyWrite,
    LegacyEffects,
}

impl ReadPointer {
    /// Returns whether the reader causes effects, and so must be admitted.
    const fn has_legacy_effects(self) -> bool {
        matches!(
            self,
            Self::LegacyWrite
                | Self::LegacyEffects
                | Self::Manifest {
                    legacy_effects: true
                }
        )
    }
}

fn invalid(error: impl std::fmt::Display) -> Error {
    Error::serialization(format!("invalid orchestration manifest pointer: {error}"))
}

fn has_envelope_fields(value: &serde_json::Value) -> bool {
    ["envelope_version", "logical_pointer_base64", "claim"]
        .iter()
        .any(|key| value.get(key).is_some())
}

fn invalid_envelope(error: impl std::fmt::Display) -> Error {
    Error::serialization(format!("{INVALID_POINTER_ENVELOPE_PREFIX}{error}"))
}

fn decode_logical(
    workspace: WorkspaceMode,
    value: &serde_json::Value,
    bytes: &[u8],
    damaged: impl FnOnce(serde_json::Error) -> Error,
) -> Result<(LogicalPointer, Option<ProtectedIds>)> {
    if let Some((logical, ids)) = protection::decode_pointer(workspace, value, bytes)? {
        return Ok((logical, Some(ids)));
    }
    if bytes == PENDING {
        return Ok((LogicalPointer::Pending, None));
    }
    serde_json::from_slice(bytes)
        .map(|pointer| (LogicalPointer::Selected(pointer), None))
        .map_err(damaged)
}

/// Decodes a pointer for a reader that does not serve protected workspaces.
pub(in crate::orchestration) fn decode(bytes: Bytes) -> Result<DecodedPointer> {
    decode_as(WorkspaceMode::UNPROTECTED, bytes)
}

/// Decodes a pointer for a component that serves `workspace`.
///
/// # Errors
///
/// In protected mode, bytes that are no pointer at all are damage of the
/// workspace. No refusal copies them.
pub(super) fn decode_as(workspace: WorkspaceMode, bytes: Bytes) -> Result<DecodedPointer> {
    decode_bytes(workspace, bytes).map_err(|error| match error {
        Error::Serialization { .. } if workspace.is_protected() => {
            protection::damaged_state("its pointer cannot be read")
        }
        error => error,
    })
}

fn decode_bytes(workspace: WorkspaceMode, bytes: Bytes) -> Result<DecodedPointer> {
    let value = serde_json::from_slice(&bytes).map_err(invalid)?;
    if !has_envelope_fields(&value) {
        let (logical, protected) = decode_logical(workspace, &value, &bytes, invalid)?;
        return Ok(DecodedPointer {
            logical_bytes: bytes,
            logical,
            protected,
            claim: None,
        });
    }
    // The derived decoder would also take the fields of a claim by position.
    if value.get("claim").is_some_and(serde_json::Value::is_array) {
        return Err(invalid_envelope("its claim is not an object"));
    }
    let envelope: PointerEnvelope = serde_json::from_slice(&bytes).map_err(invalid_envelope)?;
    if envelope.envelope_version != 1 || envelope.claim.acquisition_id.trim().is_empty() {
        return Err(invalid_envelope(
            "unsupported envelope version or missing acquisition identity",
        ));
    }
    let inner = Bytes::from(
        STANDARD
            .decode(envelope.logical_pointer_base64)
            .map_err(invalid_envelope)?,
    );
    let value = serde_json::from_slice(&inner).map_err(invalid_envelope)?;
    if has_envelope_fields(&value) {
        return Err(invalid_envelope("nested pointer envelope"));
    }
    let (logical, protected) = decode_logical(workspace, &value, &inner, invalid_envelope)?;
    Ok(DecodedPointer {
        logical_bytes: inner,
        logical,
        protected,
        claim: Some(envelope.claim),
    })
}

/// Reads the pointer for a reader that does not serve protected workspaces.
pub(in crate::orchestration) async fn read(
    storage: &ScopedStorage,
    mode: ReadPointer,
) -> Result<PointerObservation> {
    read_as(storage, WorkspaceMode::UNPROTECTED, mode).await
}

pub(in crate::orchestration) async fn read_as(
    storage: &ScopedStorage,
    workspace: WorkspaceMode,
    mode: ReadPointer,
) -> Result<PointerObservation> {
    match read_if_present_as(storage, workspace, mode).await? {
        Some(pointer) => Ok(pointer),
        None => Err(super::bootstrap::missing_pointer(storage).await),
    }
}

pub(super) async fn read_if_present(
    storage: &ScopedStorage,
    mode: ReadPointer,
) -> Result<Option<PointerObservation>> {
    read_if_present_as(storage, WorkspaceMode::UNPROTECTED, mode).await
}

pub(super) async fn read_if_present_as(
    storage: &ScopedStorage,
    workspace: WorkspaceMode,
    mode: ReadPointer,
) -> Result<Option<PointerObservation>> {
    let path = orchestration_manifest_pointer_path();
    let legacy_effects = mode.has_legacy_effects();
    if legacy_effects {
        super::service::refuse_durable_push_journal(storage).await?;
    }
    let claims = matches!(mode, ReadPointer::Claim | ReadPointer::DurableClaim);
    let byte_limit = if matches!(mode, ReadPointer::DurableClaim) {
        64 * 1024
    } else {
        usize::MAX
    };
    // Preserve the legacy byte budget, including noncanonical JSON. Before enabling
    // envelope writes, inventory retained pointer sizes and derive the transport cap
    // from the writer's maximum payload and claim sizes. A typed size refusal
    // must preserve a raw-only route for oversized historical pointers without
    // normalizing their bytes or downgrading claimed reads.
    match storage.get_bounded_with_meta(path, byte_limit).await {
        Ok((bytes, meta)) => {
            let body_size = bytes.len() as u64;
            let decoded = decode_as(workspace, bytes)?;
            if legacy_effects {
                decoded.require_unclaimed()?;
            }
            if legacy_effects || claims {
                decoded.require_kind(storage, workspace).await?;
            }
            if meta.version.is_empty()
                || meta.size != body_size
                || (claims && matches!(meta.version.trim(), "" | "*"))
            {
                return Err(invalid("inconsistent metadata for pointer body"));
            }
            return Ok(Some(PointerObservation {
                decoded,
                physical_version: Some(meta.version),
            }));
        }
        Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => return Ok(None),
        Err(CoreError::UnsupportedOperation {
            operation: "get_bounded_with_meta",
        }) if !claims => {}
        Err(error) => return Err(error.into()),
    }

    // GCS, Azure, and other adapters without a body-bound read remain raw-only.
    // The version bracket can detect drift on a raw-only store. Reused content
    // ETags can hide intervening changes, so this cannot bind a claimed read.
    let needs_version = matches!(mode, ReadPointer::Versioned | ReadPointer::LegacyWrite);
    let mut before = if needs_version || matches!(mode, ReadPointer::Manifest { .. }) {
        let Some(meta) = storage.head_raw(path).await? else {
            return Ok(None);
        };
        Some(meta)
    } else {
        None
    };
    for _ in 0..3 {
        let bytes = match storage.get_raw(path).await {
            Ok(bytes) => bytes,
            Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => {
                if before.is_some() {
                    return Err(super::bootstrap::missing_pointer(storage).await);
                }
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let size = bytes.len() as u64;
        let decoded = decode_as(workspace, bytes)?;
        if decoded.claim().is_some() {
            return Err(CoreError::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            }
            .into());
        }
        if legacy_effects {
            decoded.require_kind(storage, workspace).await?;
        }
        let physical_version = if let Some(prior) = &before
            && needs_version
        {
            let Some(after) = storage.head_raw(path).await? else {
                return Err(super::bootstrap::missing_pointer(storage).await);
            };
            if prior.version != after.version {
                before = Some(after);
                continue;
            }
            if prior.size != size || after.size != size || after.version.is_empty() {
                return Err(invalid("inconsistent metadata during legacy pointer read"));
            }
            Some(after.version)
        } else {
            None
        };
        return Ok(Some(PointerObservation {
            decoded,
            physical_version,
        }));
    }
    Err(CoreError::PreconditionFailed {
        message: "orchestration pointer changed during legacy read".into(),
    }
    .into())
}
