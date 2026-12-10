//! Provisioning reserves the scope once. Ordinary publishers can replace the
//! pending pointer by version match, but can never recreate a missing pointer.
use super::MicroCompactor;
use crate::error::{Error, Result};
use crate::orchestration::compactor::parse_manifest_id;
use crate::paths::orchestration_manifest_pointer_path;
use arco_core::ScopedStorage;
use arco_core::{WritePrecondition, WriteResult};
use bytes::Bytes;

const RESERVATION: &str = "state/orchestration/bootstrap-reservation.v1";
pub(super) const PENDING: &[u8] = br#"{"bootstrap":"pending-v1"}"#;
const MANIFESTS: &str = "state/orchestration/manifests/";

impl MicroCompactor {
    /// Authorizes first publication in an independently allocated, unused scope. The caller
    /// must exclude all writers and restore jobs until provisioning finishes.
    /// Never use this to repair a missing pointer. Retain the reservation.
    ///
    /// # Errors
    /// Refuses an occupied reservation, legacy manifest, or other observed orchestration state.
    /// An uncertain write outcome requires operator inspection.
    pub async fn provision_workspace(storage: &ScopedStorage) -> Result<()> {
        if storage.scope().workspace_id().is_none() {
            return Err(Error::configuration(
                "Flow provisioning requires a workspace root",
            ));
        }
        let pointer = orchestration_manifest_pointer_path();
        if storage.head_raw(pointer).await?.is_some() {
            return Err(Error::configuration(
                "workspace already has an orchestration pointer",
            ));
        }
        let snapshots = canonical_snapshots(storage).await?;
        if !snapshots.is_empty()
            || storage
                .head_raw(arco_core::FlowPaths::orchestration_manifest_path())
                .await?
                .is_some()
            || !storage.list("state/orchestration/").await?.is_empty()
            || !reserve(storage).await?
        {
            return Err(Error::MissingManifestPointer {
                snapshots,
                listing_error: None,
            });
        }
        if let WriteResult::PreconditionFailed { .. } = storage
            .put_raw(
                pointer,
                Bytes::from_static(PENDING),
                WritePrecondition::DoesNotExist,
            )
            .await?
        {
            return Err(Error::configuration(
                "workspace pointer changed during provisioning",
            ));
        }
        Ok(())
    }
}

pub(super) async fn reserve(storage: &ScopedStorage) -> Result<bool> {
    Ok(matches!(
        storage
            .put_raw(
                RESERVATION,
                Bytes::from_static(b"v1"),
                WritePrecondition::DoesNotExist
            )
            .await?,
        WriteResult::Success { .. }
    ))
}

pub(super) async fn missing_pointer(storage: &ScopedStorage) -> Error {
    match canonical_snapshots(storage).await {
        Ok(snapshots) => Error::MissingManifestPointer {
            snapshots,
            listing_error: None,
        },
        Err(error) => Error::MissingManifestPointer {
            snapshots: Vec::new(),
            listing_error: Some(error),
        },
    }
}

async fn canonical_snapshots(storage: &ScopedStorage) -> arco_core::Result<Vec<String>> {
    let mut snapshots: Vec<_> = storage
        .list(MANIFESTS)
        .await?
        .into_iter()
        .filter(|path| {
            path.as_str()
                .strip_prefix(MANIFESTS)
                .and_then(|name| name.strip_suffix(".json"))
                .is_some_and(|id| parse_manifest_id(id).is_ok())
        })
        .map(|path| path.to_string())
        .collect();
    snapshots.sort();
    Ok(snapshots)
}
