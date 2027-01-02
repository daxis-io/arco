//! Builds protected workspaces for unit tests. Nothing else can build one.

#![allow(clippy::expect_used)]

use arco_core::storage::WritePrecondition;
use arco_core::{ScopedStorage, WriteResult};
use bytes::Bytes;

use super::*;
use crate::orchestration::LedgerWriter;
use crate::orchestration::compactor::pointer::{ReadPointer, read_as};
use crate::orchestration::compactor::{MicroCompactor, bootstrap};
use crate::paths::orchestration_manifest_pointer_path;

pub const RESERVATION_PATH: &str = "state/orchestration/bootstrap-reservation.v1";

/// Replaces or creates one object.
pub async fn overwrite(storage: &ScopedStorage, path: &str, bytes: impl Into<Bytes>) {
    let written = storage
        .put_raw(path, bytes.into(), WritePrecondition::None)
        .await
        .expect("write object");
    assert!(matches!(written, WriteResult::Success { .. }));
}

/// The reservation of a protected workspace in the scope of `storage`.
pub fn reservation(storage: &ScopedStorage, origin_id: Ulid) -> Vec<u8> {
    to_canonical_bytes(&ProtectedReservation {
        format_version: RESERVATION_VERSION,
        mode: PROTECTED_MODE.into(),
        origin_id,
        tenant_id: storage.tenant_id().into(),
        workspace_id: storage.workspace_id().into(),
    })
    .expect("reservation")
}

/// Activates an empty scope: the reservation, then the pending pointer.
pub async fn activate(storage: &ScopedStorage) -> ProtectedIds {
    let ids = ProtectedIds {
        origin_id: Ulid::new(),
        history_id: Ulid::new(),
    };
    overwrite(
        storage,
        RESERVATION_PATH,
        reservation(storage, ids.origin_id),
    )
    .await;
    let origin = bootstrap::read_protected_origin(storage).await;
    assert_eq!(origin.expect("reserved origin"), ids.origin_id);
    let pending = to_canonical_bytes(&ProtectedPending {
        bootstrap: PENDING_V2.into(),
        origin_id: ids.origin_id,
        history_id: ids.history_id,
    })
    .expect("pending pointer");
    overwrite(storage, orchestration_manifest_pointer_path(), pending).await;
    ids
}

/// The compactor and the ledger writer of a component in protected mode.
pub fn protected_component(storage: &ScopedStorage) -> (MicroCompactor, LedgerWriter) {
    (
        MicroCompactor::new(storage.clone()).with_workspace_mode(WorkspaceMode::PROTECTED),
        LedgerWriter::new(storage.clone()).with_workspace_mode(WorkspaceMode::PROTECTED),
    )
}

/// The IDs in the stored pointer, or `None` for an ordinary one.
pub async fn stored_ids(storage: &ScopedStorage) -> Option<ProtectedIds> {
    read_as(storage, WorkspaceMode::PROTECTED, ReadPointer::Logical)
        .await
        .expect("read pointer")
        .decoded
        .protected
}
