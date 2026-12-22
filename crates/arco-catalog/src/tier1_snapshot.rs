//! Tier-1 snapshot writers for catalog and lineage domains.

use bytes::Bytes;
use sha2::{Digest, Sha256};

use arco_core::storage::WriteResult;
use arco_core::storage_keys::StateKey;
use arco_core::storage_traits::{ReadStore, StatePutStore};
use arco_core::{CatalogDomain, ScopedStorage};

use crate::authz::formats::NewFormatPermit;
use crate::error::{CatalogError, Result};
use crate::manifest::{SnapshotFile, SnapshotInfo};
use crate::metastore::projections::ProjectionSet;
use crate::parquet_util;
use crate::state::{CatalogState, LineageState, SearchState};

/// Writes a catalog snapshot (namespaces/tables/columns) to storage.
///
/// A snapshot with owned rows is new-format state (ADR-045 section 14.3):
/// it is written only with a [`NewFormatPermit`] issued for `storage`'s
/// scope.
///
/// # Errors
///
/// Returns an unsupported-format error for owned rows without a permit, and
/// an error if Parquet serialization or storage writes fail.
pub async fn write_catalog_snapshot(
    storage: &ScopedStorage,
    version: u64,
    state: &CatalogState,
    permit: Option<&NewFormatPermit>,
) -> Result<SnapshotInfo> {
    let snapshot_dir = StateKey::snapshot_dir(CatalogDomain::Catalog, version);
    write_catalog_snapshot_in_dir(storage, version, snapshot_dir.as_ref(), state, permit).await
}

/// Writes a catalog snapshot to a caller-selected snapshot directory.
///
/// A snapshot with owned rows is new-format state (ADR-045 section 14.3):
/// it is written only with a [`NewFormatPermit`] issued for `storage`'s
/// scope.
///
/// # Errors
///
/// Returns an unsupported-format error for owned rows without a permit, and
/// an error if Parquet serialization or storage writes fail.
pub async fn write_catalog_snapshot_in_dir(
    storage: &ScopedStorage,
    version: u64,
    snapshot_dir: &str,
    state: &CatalogState,
    permit: Option<&NewFormatPermit>,
) -> Result<SnapshotInfo> {
    if state.has_owned_rows() && !permit.is_some_and(|permit| permit.covers(storage.scope())) {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: "a catalog snapshot with owned rows needs a new-format permit for its scope"
                .into(),
        });
    }
    let catalogs_bytes = parquet_util::write_catalogs(&state.catalogs)?;
    let namespaces_bytes = parquet_util::write_namespaces(&state.namespaces)?;
    let tables_bytes = parquet_util::write_tables(&state.tables)?;
    let columns_bytes = parquet_util::write_columns(&state.columns)?;
    let commits_bytes = parquet_util::write_commits(&state.commits)?;

    let catalogs_key = StateKey::snapshot_file_in_dir(snapshot_dir, "catalogs.parquet");
    let ns_key = StateKey::snapshot_file_in_dir(snapshot_dir, "namespaces.parquet");
    let tables_key = StateKey::snapshot_file_in_dir(snapshot_dir, "tables.parquet");
    let cols_key = StateKey::snapshot_file_in_dir(snapshot_dir, "columns.parquet");
    let commits_key = StateKey::snapshot_file_in_dir(snapshot_dir, "commits.parquet");

    // Let every upload settle before propagating errors in snapshot file order.
    let (catalogs, namespaces, tables, columns, commits) = tokio::join!(
        put_state_if_absent(storage, &catalogs_key, catalogs_bytes.clone()),
        put_state_if_absent(storage, &ns_key, namespaces_bytes.clone()),
        put_state_if_absent(storage, &tables_key, tables_bytes.clone()),
        put_state_if_absent(storage, &cols_key, columns_bytes.clone()),
        put_state_if_absent(storage, &commits_key, commits_bytes.clone()),
    );
    catalogs?;
    namespaces?;
    tables?;
    columns?;
    commits?;

    let mut info = SnapshotInfo::new(version, ensure_dir(snapshot_dir));
    info.add_file(SnapshotFile {
        path: "catalogs.parquet".to_string(),
        checksum_sha256: sha256_hex(&catalogs_bytes),
        byte_size: catalogs_bytes.len() as u64,
        row_count: state.catalogs.len() as u64,
        position_range: None,
    });
    info.add_file(SnapshotFile {
        path: "namespaces.parquet".to_string(),
        checksum_sha256: sha256_hex(&namespaces_bytes),
        byte_size: namespaces_bytes.len() as u64,
        row_count: state.namespaces.len() as u64,
        position_range: None,
    });
    info.add_file(SnapshotFile {
        path: "tables.parquet".to_string(),
        checksum_sha256: sha256_hex(&tables_bytes),
        byte_size: tables_bytes.len() as u64,
        row_count: state.tables.len() as u64,
        position_range: None,
    });
    info.add_file(SnapshotFile {
        path: "columns.parquet".to_string(),
        checksum_sha256: sha256_hex(&columns_bytes),
        byte_size: columns_bytes.len() as u64,
        row_count: state.columns.len() as u64,
        position_range: None,
    });
    info.add_file(SnapshotFile {
        path: "commits.parquet".to_string(),
        checksum_sha256: sha256_hex(&commits_bytes),
        byte_size: commits_bytes.len() as u64,
        row_count: state.commits.len() as u64,
        position_range: None,
    });

    Ok(info)
}

/// Writes a lineage snapshot (edges) to storage.
///
/// # Errors
///
/// Returns an error if Parquet serialization or storage writes fail.
pub async fn write_lineage_snapshot<S: ReadStore + StatePutStore + ?Sized>(
    storage: &S,
    version: u64,
    state: &LineageState,
) -> Result<SnapshotInfo> {
    let snapshot_dir = StateKey::snapshot_dir(CatalogDomain::Lineage, version);
    write_lineage_snapshot_in_dir(storage, version, snapshot_dir.as_ref(), state).await
}

/// Writes a lineage snapshot to a caller-selected snapshot directory.
///
/// # Errors
///
/// Returns an error if Parquet serialization or storage writes fail.
pub async fn write_lineage_snapshot_in_dir<S: ReadStore + StatePutStore + ?Sized>(
    storage: &S,
    version: u64,
    snapshot_dir: &str,
    state: &LineageState,
) -> Result<SnapshotInfo> {
    let bytes = parquet_util::write_lineage_edges(&state.edges)?;
    let key = StateKey::snapshot_file_in_dir(snapshot_dir, "lineage_edges.parquet");

    put_state_if_absent(storage, &key, bytes.clone()).await?;

    let mut info = SnapshotInfo::new(version, ensure_dir(snapshot_dir));
    info.add_file(SnapshotFile {
        path: "lineage_edges.parquet".to_string(),
        checksum_sha256: sha256_hex(&bytes),
        byte_size: bytes.len() as u64,
        row_count: state.edges.len() as u64,
        position_range: None,
    });

    Ok(info)
}

/// Writes a search snapshot (token postings) to storage.
///
/// # Errors
/// Returns an error if serialization or storage write fails.
pub async fn write_search_snapshot<S: ReadStore + StatePutStore + ?Sized>(
    storage: &S,
    version: u64,
    state: &SearchState,
) -> Result<SnapshotInfo> {
    let snapshot_dir = StateKey::snapshot_dir(CatalogDomain::Search, version);
    write_search_snapshot_in_dir(storage, version, snapshot_dir.as_ref(), state).await
}

/// Writes a search snapshot to a caller-selected snapshot directory.
///
/// # Errors
/// Returns an error if serialization or storage write fails.
pub async fn write_search_snapshot_in_dir<S: ReadStore + StatePutStore + ?Sized>(
    storage: &S,
    version: u64,
    snapshot_dir: &str,
    state: &SearchState,
) -> Result<SnapshotInfo> {
    let bytes = parquet_util::write_search_postings(&state.postings)?;
    let key = StateKey::snapshot_file_in_dir(snapshot_dir, "token_postings.parquet");

    put_state_if_absent(storage, &key, bytes.clone()).await?;

    let mut info = SnapshotInfo::new(version, ensure_dir(snapshot_dir));
    info.add_file(SnapshotFile {
        path: "token_postings.parquet".to_string(),
        checksum_sha256: sha256_hex(&bytes),
        byte_size: bytes.len() as u64,
        row_count: state.postings.len() as u64,
        position_range: None,
    });

    Ok(info)
}

fn ensure_dir(snapshot_dir: &str) -> String {
    format!("{}/", snapshot_dir.trim_end_matches('/'))
}

/// Builds snapshot metadata for an already-written metastore projection set.
#[must_use]
pub fn metastore_projection_snapshot_info(
    version: u64,
    snapshot_dir: impl Into<String>,
    projection_set: &ProjectionSet,
) -> SnapshotInfo {
    let mut info = SnapshotInfo::new(version, snapshot_dir.into());

    for file in &projection_set.files {
        let bytes = serde_json::to_vec(&file.rows).unwrap_or_default();
        info.add_file(SnapshotFile {
            path: file.file_name.to_string(),
            checksum_sha256: sha256_hex(&Bytes::from(bytes.clone())),
            byte_size: bytes.len() as u64,
            row_count: file.rows.len() as u64,
            position_range: None,
        });
    }

    info
}

async fn put_state_if_absent<S: ReadStore + StatePutStore + ?Sized>(
    storage: &S,
    key: &StateKey,
    data: Bytes,
) -> Result<()> {
    match storage
        .put_state(key, data.clone())
        .await
        .map_err(CatalogError::from)?
    {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { current_version } => {
            let existing = match storage.get(key.as_ref()).await {
                Ok(existing) => existing,
                Err(error) => {
                    return Err(CatalogError::PreconditionFailed {
                        message: format!(
                            "snapshot file already exists at {} with version {current_version}, but existing content could not be verified: {error}",
                            key.as_ref()
                        ),
                    });
                }
            };

            if existing == data {
                return Ok(());
            }

            Err(CatalogError::PreconditionFailed {
                message: format!(
                    "snapshot file already exists with different content at {} with version {current_version}",
                    key.as_ref()
                ),
            })
        }
    }
}

fn sha256_hex(bytes: &Bytes) -> String {
    let hash = Sha256::digest(bytes);
    hex::encode(hash)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arco_core::storage::MemoryBackend;
    use arco_core::{CatalogDomain, ScopedStorage};

    use super::*;

    fn scoped_storage() -> ScopedStorage {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")
            .expect("scoped storage")
    }

    #[tokio::test]
    async fn put_state_if_absent_accepts_existing_identical_snapshot_file() {
        let storage = scoped_storage();
        let key = StateKey::snapshot_file(CatalogDomain::Catalog, 7, "catalogs.parquet");
        let bytes = Bytes::from_static(b"same immutable snapshot bytes");

        put_state_if_absent(&storage, &key, bytes.clone())
            .await
            .expect("initial write");

        put_state_if_absent(&storage, &key, bytes)
            .await
            .expect("identical retry write should be accepted");
    }

    #[tokio::test]
    async fn put_state_if_absent_rejects_existing_different_snapshot_file() {
        let storage = scoped_storage();
        let key = StateKey::snapshot_file(CatalogDomain::Catalog, 7, "catalogs.parquet");

        put_state_if_absent(
            &storage,
            &key,
            Bytes::from_static(b"original snapshot bytes"),
        )
        .await
        .expect("initial write");

        let error = put_state_if_absent(
            &storage,
            &key,
            Bytes::from_static(b"different snapshot bytes"),
        )
        .await
        .expect_err("different retry bytes must fail closed");

        assert!(
            matches!(
                error,
                CatalogError::PreconditionFailed { ref message }
                    if message.contains("snapshot file already exists")
                        && message.contains("different content")
            ),
            "unexpected error: {error}"
        );
    }
}
