//! Provisioning reserves the scope once. Ordinary publishers can replace the
//! pending pointer by version match, but can never recreate a missing pointer.
use super::MicroCompactor;
use super::pointer::{DecodedPointer, LogicalPointer, PENDING};
use super::protection::{
    ORDINARY_RESERVATION, ProtectedIds, damaged_state, encode_pending, encode_reservation,
    require_ordinary_reservation, requires_recreation, reserved_origin,
};
use crate::error::{Error, MissingPointerReason, Result};
use crate::orchestration::compactor::parse_manifest_id;
use crate::paths::orchestration_manifest_pointer_path;
use arco_core::ScopedStorage;
use arco_core::{WritePrecondition, WriteResult};
use bytes::Bytes;
use ulid::Ulid;

const RESERVATION: &str = "state/orchestration/bootstrap-reservation.v1";
const MANIFESTS: &str = "state/orchestration/manifests/";
/// Operators put retained cuts here before a restore, also in an empty scope.
const RETAINED_CUTS: &str = "state/orchestration/recovery-cuts/";
/// An activation puts the results of its checks here before it reserves the scope.
const ACTIVATION_CHECKS: &str = "claims/orchestration/checks/";
/// Objects in one page of the search for something that is not one of these.
const SCOPE_PAGE: usize = 1_000;
/// Most bytes of a stored path that a refusal names.
const MAX_NAMED_PATH: usize = 256;

impl MicroCompactor {
    /// Authorizes first publication in an independently allocated, unused scope. The caller
    /// must exclude all writers and restore jobs until provisioning finishes.
    /// Never use this to repair a missing pointer. Retain the reservation.
    ///
    /// # Errors
    /// Refuses an occupied reservation, legacy manifest, or other observed orchestration state.
    /// An uncertain write outcome requires operator inspection.
    pub async fn provision_workspace(storage: &ScopedStorage) -> Result<()> {
        require_workspace_root(storage, "Flow provisioning")?;
        let pointer = orchestration_manifest_pointer_path();
        if storage.head_raw(pointer).await?.is_some() {
            return Err(Error::configuration(
                "workspace already has an orchestration pointer",
            ));
        }
        let retained = storage.list("state/orchestration/").await?;
        let snapshots = canonical_snapshot_keys(&retained);
        if !snapshots.is_empty() {
            return Err(Error::MissingManifestPointer {
                reason: MissingPointerReason::CanonicalSnapshots(snapshots),
            });
        }
        let legacy = arco_core::FlowPaths::orchestration_manifest_path();
        let mut keys: Vec<_> = retained.into_iter().map(|path| path.to_string()).collect();
        if !keys.iter().any(|key| key == legacy) && storage.head_raw(legacy).await?.is_some() {
            keys.push(legacy.into());
        }
        if !keys.is_empty() {
            return Err(retained_keys(keys));
        }
        if !reserve(storage, Bytes::from_static(ORDINARY_RESERVATION)).await? {
            return Err(retained_keys(vec![RESERVATION.into()]));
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

fn retained_keys(mut keys: Vec<String>) -> Error {
    let total = keys.len();
    let legacy = arco_core::FlowPaths::orchestration_manifest_path();
    keys.sort_unstable_by(|a, b| (a != legacy, a).cmp(&(b != legacy, b)));
    keys.truncate(8);
    for key in &mut keys {
        if key.len() > 256 {
            key.truncate(key.floor_char_boundary(256));
            key.push_str("...");
        }
    }
    Error::MissingManifestPointer {
        reason: MissingPointerReason::RetainedKeys { keys, total },
    }
}

/// Reserves a scope whose pointer is missing, before a restore writes to it.
///
/// A reservation that survived decides the scope, and so does one that another
/// writer creates at the same moment.
///
/// # Errors
///
/// Refuses a scope whose reservation is not the ordinary one.
pub(super) async fn reserve_for_restore(storage: &ScopedStorage) -> Result<()> {
    if reserve(storage, Bytes::from_static(ORDINARY_RESERVATION)).await? {
        return Ok(());
    }
    require_ordinary_reservation(storage, &storage.get_raw(RESERVATION).await?)
}

/// What a restore of a protected cut makes of its destination.
pub(super) struct ProtectedTarget {
    /// The IDs of the pointer that the restore installs.
    pub(super) ids: ProtectedIds,
    /// Whether the scope already has its protected reservation.
    reserved: bool,
}

/// Decides whether a protected cut may be restored here, before anything is written.
///
/// The reservation decides. It is rebuilt only in an empty scope, because nothing
/// else can show that the scope was never ordinary.
///
/// A scope that has a pointer keeps its history ID. Without one, the history is
/// new, so no record of the lost one can be found under it.
///
/// # Errors
///
/// Refuses storage without a workspace root, a scope that was ever ordinary, one whose stored forms do not agree,
/// and one that is reserved for another origin than the cut has.
pub(super) async fn judge_protected_restore(
    storage: &ScopedStorage,
    cut_origin: Ulid,
    destination: Option<&DecodedPointer>,
) -> Result<ProtectedTarget> {
    require_workspace_root(storage, "a restore of a protected cut")?;
    let reserved = match storage.get_raw(RESERVATION).await {
        Ok(bytes) => Some(reserved_origin(storage, &bytes)?),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    let selected =
        destination.is_some_and(|pointer| matches!(pointer.logical, LogicalPointer::Selected(_)));
    let legacy = arco_core::FlowPaths::orchestration_manifest_path();
    if !selected && storage.head_raw(legacy).await?.is_some() {
        return Err(requires_recreation("it has a legacy manifest"));
    }
    let ids = match destination.map(|pointer| pointer.protected) {
        Some(Some(ids)) => {
            let origin_id = reserved.ok_or_else(|| damaged_state("its reservation is missing"))?;
            if ids.origin_id != origin_id {
                return Err(damaged_state(
                    "its pointer does not have the origin of its reservation",
                ));
            }
            ids
        }
        Some(None) => return Err(refuse_ordinary_pointer(storage).await),
        None => {
            if reserved.is_none() {
                require_empty_scope(storage).await?;
            }
            ProtectedIds {
                origin_id: cut_origin,
                history_id: Ulid::new(),
            }
        }
    };
    if let Some(origin_id) = reserved {
        require_cut_origin(origin_id, cut_origin)?;
    }
    Ok(ProtectedTarget {
        ids,
        reserved: reserved.is_some(),
    })
}

impl ProtectedTarget {
    /// Reserves the scope, if it is not reserved yet. Nothing else may be written
    /// before this succeeds.
    ///
    /// # Errors
    ///
    /// Judges the reservation of another writer who was faster, like one that was
    /// there from the start.
    pub(super) async fn reserve(&self, storage: &ScopedStorage) -> Result<()> {
        let content = encode_reservation(storage, self.ids.origin_id)?;
        if self.reserved || reserve(storage, content.into()).await? {
            return Ok(());
        }
        let winner = read_protected_origin(storage).await?;
        require_cut_origin(winner, self.ids.origin_id)
    }

    /// Prepares the private stage in which the cut is replayed. `from_genesis` says
    /// that the replay starts with the first publication.
    pub(super) async fn stage(&self, stage: &ScopedStorage, from_genesis: bool) -> Result<()> {
        let content = encode_reservation(stage, self.ids.origin_id)?;
        reserve(stage, content.into()).await?;
        if from_genesis {
            let pending = encode_pending(self.ids)?;
            let pointer = orchestration_manifest_pointer_path();
            stage
                .put_raw(pointer, pending.into(), WritePrecondition::DoesNotExist)
                .await?;
        }
        Ok(())
    }
}

fn require_cut_origin(reserved: Ulid, cut: Ulid) -> Result<()> {
    if reserved == cut {
        return Ok(());
    }
    // Nothing is wrong with the workspace. The cut belongs to another one.
    Err(Error::from(arco_core::Error::InvalidInput(
        "the destination is reserved for another origin than the retained cut has".into(),
    )))
}

/// Requires that the workspace root holds only what is put there before a restore.
///
/// Everything else counts, whatever wrote it: many records outside
/// `state/orchestration/` answer a later request from a history that would not be
/// there. The search stops at the first such object.
///
/// It proves nothing about a write that is still on its way. The operator stops all
/// writers before it and until the restore ends.
async fn require_empty_scope(storage: &ScopedStorage) -> Result<()> {
    let mut after = None;
    loop {
        let page = storage
            .list_page_meta("", after.as_deref(), SCOPE_PAGE)
            .await?;
        let unexpected = page
            .objects
            .iter()
            .map(|object| object.path.as_str())
            .find(|path| !path.starts_with(RETAINED_CUTS) && !path.starts_with(ACTIVATION_CHECKS));
        if let Some(path) = unexpected {
            let named = &path[..path.floor_char_boundary(MAX_NAMED_PATH)];
            return Err(damaged_state(format!(
                "its reservation is missing, but the scope is not empty: it has {named:?}"
            )));
        }
        after = page.next_start_after;
        if after.is_none() {
            return Ok(());
        }
    }
}

fn require_workspace_root(storage: &ScopedStorage, operation: &str) -> Result<()> {
    // The workspace ID of the storage itself also names the context of a request
    // that works on another root.
    if storage.scope().workspace_id().is_none() {
        return Err(Error::configuration(format!(
            "{operation} requires a workspace root"
        )));
    }
    Ok(())
}

/// Explains an ordinary pointer to a component in protected mode.
///
/// An ordinary workspace must be created again. But if the scope was reserved for
/// protection, the pointer is the part that is wrong, and an operator must check
/// whether recovery is possible.
pub(super) async fn refuse_ordinary_pointer(storage: &ScopedStorage) -> Error {
    match storage.get_raw(RESERVATION).await {
        Ok(bytes) if bytes.as_ref() != ORDINARY_RESERVATION => {
            damaged_state("its pointer is an ordinary one, but its reservation is not")
        }
        Ok(_) | Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            requires_recreation("its pointer is an ordinary one")
        }
        Err(error) => error.into(),
    }
}

/// Reads the origin of a workspace with a protected pointer from its reservation.
///
/// # Errors
///
/// Refuses a scope without a protected reservation.
pub(super) async fn read_protected_origin(storage: &ScopedStorage) -> Result<Ulid> {
    match storage.get_raw(RESERVATION).await {
        Ok(bytes) => reserved_origin(storage, &bytes),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            Err(damaged_state("its reservation is missing"))
        }
        Err(error) => Err(error.into()),
    }
}

async fn reserve(storage: &ScopedStorage, content: Bytes) -> Result<bool> {
    Ok(matches!(
        storage
            .put_raw(RESERVATION, content, WritePrecondition::DoesNotExist)
            .await?,
        WriteResult::Success { .. }
    ))
}

pub(in crate::orchestration) async fn missing_pointer(storage: &ScopedStorage) -> Error {
    let reason = match storage.list(MANIFESTS).await {
        Ok(paths) => MissingPointerReason::CanonicalSnapshots(canonical_snapshot_keys(&paths)),
        Err(error) => MissingPointerReason::SnapshotListingFailed(error),
    };
    Error::MissingManifestPointer { reason }
}

fn canonical_snapshot_keys(paths: &[arco_core::scoped_storage::ScopedPath]) -> Vec<String> {
    let mut snapshots: Vec<_> = paths
        .iter()
        .filter(|path| {
            path.as_str()
                .strip_prefix(MANIFESTS)
                .and_then(|name| name.strip_suffix(".json"))
                .is_some_and(|id| parse_manifest_id(id).is_ok())
        })
        .map(ToString::to_string)
        .collect();
    snapshots.sort();
    snapshots
}
