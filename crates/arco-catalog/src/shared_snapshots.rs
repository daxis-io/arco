//! Decoded legacy catalog snapshots shared by the read requests of one process.
//!
//! A request builds its own [`CatalogReader`](crate::CatalogReader), so without
//! sharing every request downloads and decodes the four snapshot files again.
//!
//! Only decoded immutable snapshot files are shared. The caller reads the
//! current pointer and manifest from storage first and derives the key from that
//! manifest, so a read cannot return a snapshot older than the pointer it
//! observed, and a storage backend that refuses access still refuses the
//! request. No pointer, manifest, authorization, format or allocation result is
//! kept here.
//!
//! One consequence: while a snapshot is retained, a read does not notice that
//! its files were deleted or damaged after they were loaded.

// Each lock scope covers one complete change to the directory.
#![allow(clippy::significant_drop_tightening)]
#![allow(clippy::option_if_let_else)]

use std::future::Future;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError};

use arco_core::scoped_storage::ScopedRootIdentity;
use arco_core::{ControlPlaneScope, ScopedStorage};
use sha2::{Digest, Sha256};

use crate::error::Result;
use crate::manifest::CatalogDomainManifest;
use crate::metrics;
use crate::read_model::{CatalogReadModel, CatalogSnapshotIdentity};

#[cfg(test)]
mod tests;

/// Process-wide bound on the estimated bytes of retained decoded snapshots.
///
/// 128 MiB is the decoded capacity `control/v1` already uses by default. The
/// estimate counts every copy the model makes of a row, about 8 KiB for a table
/// with ten columns, so the bound holds roughly 16,000 such tables over all
/// tenants. A snapshot that is larger on its own is served but not retained.
///
/// This bounds what the process keeps between requests, not its peak memory: a
/// snapshot being loaded, and an evicted one that a request still holds, are
/// outside it. Both already existed for every request before sharing.
const MAX_RETAINED_BYTES: usize = 128 * 1024 * 1024;

/// Process-wide bound on the number of retained snapshots.
///
/// At most one snapshot is retained for each catalog root, so this is also the
/// number of catalogs. It bounds bookkeeping and the linear key search.
const MAX_RETAINED_SNAPSHOTS: usize = 256;

static PROCESS: LazyLock<Arc<SharedCatalogSnapshots>> = LazyLock::new(|| {
    Arc::new(SharedCatalogSnapshots::new(
        MAX_RETAINED_BYTES,
        MAX_RETAINED_SNAPSHOTS,
    ))
});

/// The catalog root a snapshot was read from.
#[derive(Clone, PartialEq, Eq)]
struct SnapshotRoot {
    /// Backend instance, tenant, authority root and deployment key prefix. An
    /// enrolled root is served by a checked backend instance that is bound to
    /// one allocation, so another allocation or restore has another identity.
    storage: ScopedRootIdentity,
    /// Tenant, request workspace and metastore.
    scope: ControlPlaneScope,
}

/// Everything that must match before one request may use another's snapshot.
#[derive(Clone, PartialEq, Eq)]
pub struct SnapshotKey {
    root: SnapshotRoot,
    identity: CatalogSnapshotIdentity,
    /// Digest of the whole decoded manifest: snapshot path, file checksums,
    /// epoch and parent hash as well as the identity above. A version number or
    /// manifest ID that is reused for other content gets another key.
    manifest_sha256: [u8; 32],
}

impl SnapshotKey {
    /// Builds the key for the manifest a request has just read from `storage`.
    ///
    /// Returns `None` if the manifest cannot be digested. The caller must then
    /// load the snapshot without sharing it.
    pub(crate) fn new(
        storage: &ScopedStorage,
        scope: &ControlPlaneScope,
        manifest: &CatalogDomainManifest,
    ) -> Option<Self> {
        let encoded = serde_json::to_vec(manifest).ok()?;
        Some(Self {
            root: SnapshotRoot {
                storage: storage.root_identity(),
                scope: scope.clone(),
            },
            identity: CatalogSnapshotIdentity::from(manifest),
            manifest_sha256: Sha256::digest(&encoded).into(),
        })
    }
}

/// A bounded, least-recently-used set of decoded snapshots.
pub struct SharedCatalogSnapshots {
    max_bytes: usize,
    max_snapshots: usize,
    /// Held only for bookkeeping, never while a snapshot loads.
    directory: Mutex<Directory>,
}

#[derive(Default)]
struct Directory {
    /// Least recently used first.
    retained: Vec<Retained>,
    retained_bytes: usize,
    flights: Vec<FlightSlot>,
}

struct Retained {
    key: SnapshotKey,
    model: Arc<CatalogReadModel>,
    bytes: usize,
}

struct FlightSlot {
    key: SnapshotKey,
    flight: Arc<Flight>,
    participants: usize,
}

/// One load that concurrent requests for the same key wait for.
#[derive(Default)]
struct Flight {
    /// The holder loads. Dropping a cancelled holder passes the turn on.
    turn: tokio::sync::Mutex<()>,
    outcome: OnceLock<Outcome>,
}

enum Outcome {
    Loaded(Arc<CatalogReadModel>),
    Failed,
}

enum Lookup<'a> {
    Retained(Arc<CatalogReadModel>),
    Join(Participant<'a>),
}

/// Keeps a flight discoverable while at least one request takes part in it.
struct Participant<'a> {
    snapshots: &'a SharedCatalogSnapshots,
    flight: Arc<Flight>,
}

impl Drop for Participant<'_> {
    fn drop(&mut self) {
        let mut directory = self.snapshots.directory();
        let slot = directory
            .flights
            .iter()
            .position(|slot| Arc::ptr_eq(&slot.flight, &self.flight));
        if let Some(index) = slot
            && let Some(slot) = directory.flights.get_mut(index)
        {
            slot.participants -= 1;
            if slot.participants == 0 {
                directory.flights.swap_remove(index);
            }
        }
    }
}

impl SharedCatalogSnapshots {
    fn new(max_bytes: usize, max_snapshots: usize) -> Self {
        Self {
            max_bytes,
            max_snapshots,
            directory: Mutex::default(),
        }
    }

    /// The single instance used by this process, so its bounds are process-wide.
    pub(crate) fn process() -> Arc<Self> {
        Arc::clone(&PROCESS)
    }

    /// Returns the snapshot for `key`, running `load` if no request has it.
    ///
    /// Concurrent requests for one key wait for a single load. If the loading
    /// request is cancelled, a waiting one takes over. If the load fails, the
    /// error goes to the request that ran it, and each request that was waiting
    /// runs its own load without waiting again, as every request did before
    /// sharing. A failure is never retained. Requests for different keys do not
    /// wait for each other.
    pub(crate) async fn get_or_load<F>(
        &self,
        key: SnapshotKey,
        load: F,
    ) -> Result<Arc<CatalogReadModel>>
    where
        F: Future<Output = Result<CatalogReadModel>> + Send,
    {
        let participant = match self.lookup(&key) {
            Lookup::Retained(model) => {
                metrics::inc_catalog_read_model_cache_hit();
                return Ok(model);
            }
            Lookup::Join(participant) => participant,
        };
        let flight = &participant.flight;
        let turn = flight.turn.lock().await;
        match flight.outcome.get() {
            Some(Outcome::Loaded(model)) => {
                metrics::inc_catalog_read_model_cache_hit();
                return Ok(Arc::clone(model));
            }
            Some(Outcome::Failed) => {
                drop(turn);
                let model = Arc::new(load.await?);
                self.retain(key, &model);
                return Ok(model);
            }
            None => {}
        }
        match load.await {
            Ok(model) => {
                let model = Arc::new(model);
                self.retain(key, &model);
                // Waiting requests use this even if the snapshot is too large to retain.
                let _ = flight.outcome.set(Outcome::Loaded(Arc::clone(&model)));
                Ok(model)
            }
            Err(error) => {
                // Later requests must start a new load, not join this one.
                self.detach(flight);
                let _ = flight.outcome.set(Outcome::Failed);
                Err(error)
            }
        }
    }

    fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn lookup(&self, key: &SnapshotKey) -> Lookup<'_> {
        let mut directory = self.directory();
        if let Some(index) = directory
            .retained
            .iter()
            .position(|entry| entry.key == *key)
        {
            let entry = directory.retained.remove(index);
            let model = Arc::clone(&entry.model);
            directory.retained.push(entry);
            return Lookup::Retained(model);
        }
        let flight = if let Some(slot) = directory.flights.iter_mut().find(|slot| slot.key == *key)
        {
            slot.participants += 1;
            Arc::clone(&slot.flight)
        } else {
            let flight = Arc::new(Flight::default());
            directory.flights.push(FlightSlot {
                key: key.clone(),
                flight: Arc::clone(&flight),
                participants: 1,
            });
            flight
        };
        Lookup::Join(Participant {
            snapshots: self,
            flight,
        })
    }

    fn detach(&self, flight: &Arc<Flight>) {
        self.directory()
            .flights
            .retain(|slot| !Arc::ptr_eq(&slot.flight, flight));
    }

    /// Retains `model` as the only snapshot of its root, if it fits.
    ///
    /// Requests can still hold a snapshot that is dropped from here. Its memory
    /// is released when the last of them finishes.
    fn retain(&self, key: SnapshotKey, model: &Arc<CatalogReadModel>) {
        let bytes = model.estimated_bytes();
        let mut dropped = Vec::new();
        {
            let mut directory = self.directory();
            for entry in std::mem::take(&mut directory.retained) {
                if entry.key.root == key.root || !entry.key.root.storage.is_live() {
                    directory.retained_bytes -= entry.bytes;
                    dropped.push(entry);
                } else {
                    directory.retained.push(entry);
                }
            }
            if bytes <= self.max_bytes && self.max_snapshots > 0 {
                while directory.retained.len() >= self.max_snapshots
                    || directory.retained_bytes + bytes > self.max_bytes
                {
                    let evicted = directory.retained.remove(0);
                    directory.retained_bytes -= evicted.bytes;
                    dropped.push(evicted);
                }
                directory.retained_bytes += bytes;
                directory.retained.push(Retained {
                    key,
                    model: Arc::clone(model),
                    bytes,
                });
            }
        }
        // Freeing a large snapshot takes time, so it happens outside the lock.
        drop(dropped);
    }
}
