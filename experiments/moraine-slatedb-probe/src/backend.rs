//! Two key-value backends behind one small interface, so the BTreeMap and
//! SlateDB projections run byte-identical apply, rebuild and read logic.
//!
//! Both backends provide (a) a consistent read snapshot that every read of one
//! lookup goes through, and (b) an atomic multi-key write.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use slatedb::config::Settings;
use slatedb::object_store::ObjectStore;
use slatedb::{Db, DbSnapshot, WriteBatch};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

use crate::ProbeError;

/// One write of an atomic batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvOp {
    /// Insert or replace a key.
    Put(Vec<u8>, Bytes),
    /// Delete a key.
    Delete(Vec<u8>),
}

/// A consistent point-in-time view of a backend.
#[async_trait]
pub trait KvSnapshot: Send + Sync {
    /// Reads one key.
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, ProbeError>;
    /// Reads every key with `prefix`, in key order.
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Bytes, Bytes)>, ProbeError>;
}

/// A key-value store holding one projection.
#[async_trait]
pub trait KvBackend: Send + Sync + 'static {
    /// Snapshot type.
    type Snapshot: KvSnapshot;
    /// Short backend label used in reports.
    fn label(&self) -> &'static str;
    /// Opens a consistent read snapshot.
    async fn snapshot(&self) -> Result<Self::Snapshot, ProbeError>;
    /// Applies every op atomically: a reader sees all of them or none.
    async fn write(&self, ops: Vec<KvOp>) -> Result<(), ProbeError>;
}

/// In-process `BTreeMap` behind an async read/write lock.
///
/// A snapshot holds the read guard, so no batch can land between the reads of
/// one lookup; a batch is applied entirely under the write guard.
#[derive(Clone, Default)]
pub struct MapBackend {
    inner: Arc<RwLock<BTreeMap<Vec<u8>, Bytes>>>,
}

impl MapBackend {
    /// Creates an empty map.
    pub fn new() -> Self {
        Self::default()
    }
}

/// Read guard over the map.
pub struct MapSnapshot(OwnedRwLockReadGuard<BTreeMap<Vec<u8>, Bytes>>);

#[async_trait]
impl KvSnapshot for MapSnapshot {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, ProbeError> {
        Ok(self.0.get(key).cloned())
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Bytes, Bytes)>, ProbeError> {
        Ok(self
            .0
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (Bytes::copy_from_slice(key), value.clone()))
            .collect())
    }
}

#[async_trait]
impl KvBackend for MapBackend {
    type Snapshot = MapSnapshot;

    fn label(&self) -> &'static str {
        "btreemap"
    }

    async fn snapshot(&self) -> Result<Self::Snapshot, ProbeError> {
        Ok(MapSnapshot(Arc::clone(&self.inner).read_owned().await))
    }

    async fn write(&self, ops: Vec<KvOp>) -> Result<(), ProbeError> {
        let mut map = self.inner.write().await;
        for op in ops {
            match op {
                KvOp::Put(key, value) => {
                    map.insert(key, value);
                }
                KvOp::Delete(key) => {
                    map.remove(&key);
                }
            }
        }
        Ok(())
    }
}

/// SlateDB 0.16.0 database on an injected object store.
///
/// Reads use SlateDB's default `ReadOptions` (`DurabilityLevel::Memory`), so a
/// read can observe a batch that is in the WAL buffer or memtable but not yet
/// durable in object storage. Watermark and data always share one batch, so
/// that never splits a watermark from its rows; it does mean a projection
/// read is not a durability claim.
#[derive(Clone)]
pub struct SlateBackend {
    db: Arc<Db>,
}

impl SlateBackend {
    /// Opens (or creates) the database at `path` with default [`Settings`].
    ///
    /// # Errors
    ///
    /// Returns SlateDB open errors.
    pub async fn open(path: &str, object_store: Arc<dyn ObjectStore>) -> Result<Self, ProbeError> {
        Self::open_with_settings(path, object_store, Settings::default()).await
    }

    /// Opens (or creates) the database with explicit SlateDB settings.
    ///
    /// # Errors
    ///
    /// Returns SlateDB open errors.
    pub async fn open_with_settings(
        path: &str,
        object_store: Arc<dyn ObjectStore>,
        settings: Settings,
    ) -> Result<Self, ProbeError> {
        let db = Db::builder(path, object_store)
            .with_settings(settings)
            .build()
            .await?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Flushes buffered writes to object storage (WAL flush; WAL is enabled
    /// by default).
    ///
    /// # Errors
    ///
    /// Returns SlateDB flush errors.
    pub async fn flush(&self) -> Result<(), ProbeError> {
        self.db.flush().await?;
        Ok(())
    }

    /// Closes the database with SlateDB's default close options (a final
    /// memtable flush).
    ///
    /// # Errors
    ///
    /// Returns SlateDB close errors.
    pub async fn close(&self) -> Result<(), ProbeError> {
        self.db.close().await?;
        Ok(())
    }

    /// Applies a batch and waits until SlateDB reports it durable in the
    /// object store.
    ///
    /// # Errors
    ///
    /// Returns SlateDB write or durability errors.
    pub async fn write_durable(&self, ops: Vec<KvOp>) -> Result<(), ProbeError> {
        let handle = self.write_submitted(ops).await?;
        handle.await_durable().await?;
        Ok(())
    }

    /// Applies a batch to SlateDB's in-memory WAL and memtable without waiting
    /// for object-store durability.
    ///
    /// The caller must await the returned handle before treating the write as
    /// durable.
    ///
    /// # Errors
    ///
    /// Returns SlateDB write errors.
    pub async fn write_submitted(
        &self,
        ops: Vec<KvOp>,
    ) -> Result<slatedb::WriteHandle, ProbeError> {
        let mut batch = WriteBatch::new();
        for op in ops {
            match op {
                KvOp::Put(key, value) => batch.put(key, value),
                KvOp::Delete(key) => batch.delete(key),
            }
        }
        Ok(self.db.write(batch).await?)
    }
}

/// SlateDB snapshot.
pub struct SlateSnapshot(Arc<DbSnapshot>);

#[async_trait]
impl KvSnapshot for SlateSnapshot {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, ProbeError> {
        Ok(self.0.get(key).await?)
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Bytes, Bytes)>, ProbeError> {
        let mut iter = self.0.scan_prefix(prefix, ..).await?;
        let mut rows = Vec::new();
        while let Some(row) = iter.next().await? {
            rows.push((row.key, row.value));
        }
        Ok(rows)
    }
}

#[async_trait]
impl KvBackend for SlateBackend {
    type Snapshot = SlateSnapshot;

    fn label(&self) -> &'static str {
        "slatedb"
    }

    async fn snapshot(&self) -> Result<Self::Snapshot, ProbeError> {
        Ok(SlateSnapshot(self.db.snapshot().await?))
    }

    async fn write(&self, ops: Vec<KvOp>) -> Result<(), ProbeError> {
        let mut batch = WriteBatch::new();
        for op in ops {
            match op {
                KvOp::Put(key, value) => batch.put(key, value),
                KvOp::Delete(key) => batch.delete(key),
            }
        }
        self.db.write(batch).await?;
        Ok(())
    }
}
