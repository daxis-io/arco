//! A small synthetic writer contract for the lifecycle comparison.
//!
//! This is not an Arco product adapter. It gives the SlateDB side the minimum
//! contract needed to compare a warm writer with a writer opened on demand:
//! durable monotonically increasing revisions, request-id idempotency, and a
//! reopenable head. Arco's real `StateToken` remains the authority for the
//! Arco side of the benchmark.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use slatedb::config::Settings;
use slatedb::object_store::ObjectStore;
use tokio::sync::Mutex;

use crate::ProbeError;
use crate::backend::{KvBackend, KvOp, KvSnapshot, SlateBackend};

const HEAD_KEY: &[u8] = b"__arco_probe/head";
const REQUEST_PREFIX: &[u8] = b"__arco_probe/request/";
const TABLE_PREFIX: &[u8] = b"__arco_probe/table/";

/// Result of one synthetic catalog mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitReceipt {
    /// Synthetic logical revision. This is not an Arco `StateToken`.
    pub revision: u64,
    /// Whether the request had already committed.
    pub duplicate: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RequestRecord {
    revision: u64,
    table_name: String,
}

/// One serialized SlateDB writer for one synthetic metastore root.
#[derive(Clone)]
pub struct SlateWriter {
    backend: Arc<Mutex<SlateBackend>>,
}

impl SlateWriter {
    /// Opens a fenced SlateDB writer for `path`.
    ///
    /// # Errors
    ///
    /// Returns SlateDB open or fencing errors.
    pub async fn open(path: &str, object_store: Arc<dyn ObjectStore>) -> Result<Self, ProbeError> {
        Self::open_with_settings(path, object_store, Settings::default()).await
    }

    /// Opens a fenced SlateDB writer with explicit settings.
    ///
    /// # Errors
    ///
    /// Returns SlateDB open or fencing errors.
    pub async fn open_with_settings(
        path: &str,
        object_store: Arc<dyn ObjectStore>,
        settings: Settings,
    ) -> Result<Self, ProbeError> {
        let backend = SlateBackend::open_with_settings(path, object_store, settings).await?;
        Ok(Self {
            backend: Arc::new(Mutex::new(backend)),
        })
    }

    /// Creates the synthetic revision-zero head if the root is new.
    ///
    /// # Errors
    ///
    /// Returns SlateDB read or durability errors.
    pub async fn ensure_genesis(&self) -> Result<(), ProbeError> {
        let backend = self.backend.lock().await;
        let snapshot = backend.snapshot().await?;
        if snapshot.get(HEAD_KEY).await?.is_none() {
            backend
                .write_durable(vec![KvOp::Put(HEAD_KEY.to_vec(), encode_revision(0))])
                .await?;
        }
        Ok(())
    }

    /// Returns the durable synthetic head.
    ///
    /// # Errors
    ///
    /// Returns SlateDB read or encoding errors.
    pub async fn head(&self) -> Result<u64, ProbeError> {
        let backend = self.backend.lock().await;
        let snapshot = backend.snapshot().await?;
        decode_revision(snapshot.get(HEAD_KEY).await?.as_deref())
    }

    /// Returns the request-id bytes stored for a table, if the table exists.
    ///
    /// # Errors
    ///
    /// Returns SlateDB read errors.
    pub async fn table_value(&self, table_name: &str) -> Result<Option<bytes::Bytes>, ProbeError> {
        let backend = self.backend.lock().await;
        let snapshot = backend.snapshot().await?;
        snapshot.get(&table_key(table_name)).await
    }

    /// Applies one idempotent durable mutation while holding this process's
    /// writer lock.
    ///
    /// # Errors
    ///
    /// Returns SlateDB errors or a request-reuse invariant failure.
    pub async fn mutate(
        &self,
        request_id: &str,
        table_name: &str,
    ) -> Result<CommitReceipt, ProbeError> {
        let backend = self.backend.lock().await;
        let (receipt, handle) = submit_mutation(&backend, request_id, table_name).await?;
        if let Some(handle) = handle {
            handle.await_durable().await?;
        }
        Ok(receipt)
    }

    /// Applies one mutation to SlateDB's in-memory WAL and memtable without
    /// waiting for object-store durability. The handle is `None` when the
    /// request is an idempotent replay and no new write was submitted.
    ///
    /// The caller must await the returned handle before treating the receipt as
    /// durable.
    ///
    /// # Errors
    ///
    /// Returns SlateDB errors or a request-reuse invariant failure.
    pub async fn mutate_submitted(
        &self,
        request_id: &str,
        table_name: &str,
    ) -> Result<(CommitReceipt, Option<slatedb::WriteHandle>), ProbeError> {
        let backend = self.backend.lock().await;
        submit_mutation(&backend, request_id, table_name).await
    }
}

async fn submit_mutation(
    backend: &SlateBackend,
    request_id: &str,
    table_name: &str,
) -> Result<(CommitReceipt, Option<slatedb::WriteHandle>), ProbeError> {
    let snapshot = backend.snapshot().await?;
    let request_key = request_key(request_id);
    if let Some(record) = snapshot.get(&request_key).await? {
        let record: RequestRecord = serde_json::from_slice(&record)
            .map_err(|error| ProbeError::Invariant(format!("invalid request record: {error}")))?;
        if record.table_name != table_name {
            return Err(ProbeError::Invariant(format!(
                "request {request_id} was reused for {} and {table_name}",
                record.table_name
            )));
        }
        return Ok((
            CommitReceipt {
                revision: record.revision,
                duplicate: true,
            },
            None,
        ));
    }

    if snapshot.get(&table_key(table_name)).await?.is_some() {
        return Err(ProbeError::Invariant(format!(
            "table {table_name} already exists"
        )));
    }

    let revision = decode_revision(snapshot.get(HEAD_KEY).await?.as_deref())?;
    let revision = revision
        .checked_add(1)
        .ok_or_else(|| ProbeError::Invariant("synthetic revision overflow".to_string()))?;
    let record = serde_json::to_vec(&RequestRecord {
        revision,
        table_name: table_name.to_string(),
    })
    .map_err(|error| ProbeError::Invariant(format!("encode request record: {error}")))?;
    let handle = backend
        .write_submitted(vec![
            KvOp::Put(request_key, record.into()),
            KvOp::Put(table_key(table_name), request_id.as_bytes().to_vec().into()),
            KvOp::Put(HEAD_KEY.to_vec(), encode_revision(revision)),
        ])
        .await?;
    Ok((
        CommitReceipt {
            revision,
            duplicate: false,
        },
        Some(handle),
    ))
}

impl SlateWriter {
    /// Closes the writer after its durable writes have completed.
    ///
    /// # Errors
    ///
    /// Returns SlateDB close errors.
    pub async fn close(&self) -> Result<(), ProbeError> {
        let backend = self.backend.lock().await;
        backend.close().await
    }

    /// Opens a writer, performs one durable mutation, and closes it.
    ///
    /// This is the on-demand wake-up profile. Each call pays the open/fence and
    /// close lifecycle cost for one request.
    ///
    /// # Errors
    ///
    /// Returns open, mutation, or close errors.
    pub async fn mutate_cold(
        path: &str,
        object_store: Arc<dyn ObjectStore>,
        request_id: &str,
        table_name: &str,
    ) -> Result<CommitReceipt, ProbeError> {
        Self::mutate_cold_with_settings(
            path,
            object_store,
            request_id,
            table_name,
            Settings::default(),
        )
        .await
    }

    /// Opens a writer with explicit settings, performs one durable mutation,
    /// and closes it.
    ///
    /// # Errors
    ///
    /// Returns open, mutation, or close errors.
    pub async fn mutate_cold_with_settings(
        path: &str,
        object_store: Arc<dyn ObjectStore>,
        request_id: &str,
        table_name: &str,
        settings: Settings,
    ) -> Result<CommitReceipt, ProbeError> {
        let writer = Self::open_with_settings(path, object_store, settings).await?;
        let result = writer.mutate(request_id, table_name).await;
        let close_result = writer.close().await;
        match (result, close_result) {
            (Ok(receipt), Ok(())) => Ok(receipt),
            (Err(error), Ok(())) => Err(error),
            (Err(error), Err(close_error)) => Err(ProbeError::Invariant(format!(
                "mutation failed: {error}; close also failed: {close_error}"
            ))),
            (Ok(_), Err(error)) => Err(error),
        }
    }
}

fn request_key(request_id: &str) -> Vec<u8> {
    let mut key = REQUEST_PREFIX.to_vec();
    key.extend_from_slice(request_id.as_bytes());
    key
}

fn table_key(table_name: &str) -> Vec<u8> {
    let mut key = TABLE_PREFIX.to_vec();
    key.extend_from_slice(table_name.as_bytes());
    key
}

fn encode_revision(revision: u64) -> bytes::Bytes {
    bytes::Bytes::copy_from_slice(&revision.to_be_bytes())
}

fn decode_revision(value: Option<&[u8]>) -> Result<u64, ProbeError> {
    let Some(value) = value else {
        return Ok(0);
    };
    let value: [u8; 8] = value.try_into().map_err(|_| {
        ProbeError::Invariant(format!(
            "synthetic head has {} bytes, expected 8",
            value.len()
        ))
    })?;
    Ok(u64::from_be_bytes(value))
}
