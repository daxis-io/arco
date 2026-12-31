//! Seeds finalized Delta versions for preview route tests.

use arco_core::{DeltaPaths, ScopedStorage};
use arco_delta::{CommitDeltaRequest, DeltaCommitCoordinator};
use bytes::Bytes;
use uuid::Uuid;

/// Commits `version` through the coordinator, as the native Delta route does.
/// The preview route lists such versions but does not publish them.
pub async fn commit_version(
    storage: &ScopedStorage,
    table_id: Uuid,
    table_uri: &str,
    version: i64,
) -> Result<(), String> {
    let paths = DeltaPaths::from_table_location(
        table_id,
        Some(table_uri),
        storage.tenant_id(),
        storage.workspace_id(),
    )
    .map_err(|err| format!("resolve table root: {err}"))?;
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths);
    let staged = coordinator
        .stage_commit_payload(Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":1}}\n"))
        .await
        .map_err(|err| format!("stage version {version}: {err}"))?;
    let committed = coordinator
        .commit(
            CommitDeltaRequest {
                read_version: version - 1,
                staged_path: staged.staged_path,
                staged_version: staged.staged_version,
                idempotency_key: Uuid::now_v7().to_string(),
            },
            chrono::Utc::now(),
        )
        .await
        .map_err(|err| format!("commit version {version}: {err}"))?;
    assert_eq!(committed.version, version);
    Ok(())
}
