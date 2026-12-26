//! Helpers for loading Tier-1 snapshot state.

use arco_core::ScopedStorage;
use bytes::Bytes;
use futures::stream::{FuturesOrdered, StreamExt};

use crate::error::{CatalogError, Result};
use crate::parquet_util;
use crate::state::{CatalogState, LineageState};

/// Native metastore state loaded by future pointer-published projections.
pub type MetastoreState = crate::metastore::replay::MetastoreState;

/// Loads catalog state from the current snapshot path.
///
/// # Errors
///
/// Returns an error if a read or Parquet decoding fails.
pub async fn load_catalog_state(
    storage: &ScopedStorage,
    snapshot_path: &str,
) -> Result<CatalogState> {
    if is_empty_snapshot(snapshot_path) {
        return Ok(CatalogState::empty());
    }

    let paths = [
        "catalogs.parquet",
        "namespaces.parquet",
        "tables.parquet",
        "columns.parquet",
        "commits.parquet",
    ]
    .map(|file| snapshot_file_path(snapshot_path, file));

    // Overlap the reads, but take and decode them in the order above. The first
    // failure in that order returns at once and drops the reads still in flight,
    // so a stalled later file cannot hold the caller's catalog lock.
    let mut reads: FuturesOrdered<_> = paths.iter().map(|path| storage.get_raw(path)).collect();
    Ok(CatalogState {
        catalogs: decode_snapshot_file(reads.next().await, parquet_util::read_catalogs)?,
        namespaces: decode_snapshot_file(reads.next().await, parquet_util::read_namespaces)?,
        tables: decode_snapshot_file(reads.next().await, parquet_util::read_tables)?,
        columns: decode_snapshot_file(reads.next().await, parquet_util::read_columns)?,
        commits: decode_snapshot_file(reads.next().await, parquet_util::read_commits)?,
    })
}

/// Decodes one snapshot file, dropping its raw bytes on return. A missing file is
/// an empty table.
fn decode_snapshot_file<T>(
    read: Option<arco_core::Result<Bytes>>,
    decode: impl FnOnce(&Bytes) -> Result<Vec<T>>,
) -> Result<Vec<T>> {
    match read {
        Some(Ok(bytes)) => decode(&bytes),
        Some(Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. })) => {
            Ok(Vec::new())
        }
        Some(Err(e)) => Err(e.into()),
        None => Err(CatalogError::InvariantViolation {
            message: "a catalog snapshot file was not requested".to_string(),
        }),
    }
}

/// Loads lineage state from the current snapshot path.
///
/// # Errors
///
/// Returns an error if Parquet decoding fails.
pub async fn load_lineage_state(storage: &ScopedStorage, edges_path: &str) -> Result<LineageState> {
    if is_empty_snapshot(edges_path) {
        return Ok(LineageState::empty());
    }

    let path = snapshot_file_path(edges_path, "lineage_edges.parquet");
    let edges = match storage.get_raw(&path).await {
        Ok(bytes) => parquet_util::read_lineage_edges(&bytes)?,
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            Vec::new()
        }
        Err(e) => return Err(e.into()),
    };

    Ok(LineageState { edges })
}

fn is_empty_snapshot(snapshot_path: &str) -> bool {
    snapshot_path.is_empty() || snapshot_path.split('/').any(|segment| segment == "v0")
}

fn snapshot_file_path(snapshot_path: &str, filename: &str) -> String {
    format!("{}/{filename}", snapshot_path.trim_end_matches('/'))
}
