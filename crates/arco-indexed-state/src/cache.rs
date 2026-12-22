//! One bounded cache of authenticated immutable data, keyed by digest.
//!
//! Digests differ between types because each type has its own hash domain.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;

use crate::format::{CheckpointPage, Node, PackIndex, PackRef, Pointer, Ref};

const CAPACITY: usize = 2 * 1024 * 1024;
/// Charged for each entry besides its encoded bytes.
const OVERHEAD: usize = 512;

/// Cached data with the reference under which it was authenticated.
#[derive(Clone)]
pub(crate) enum Item {
    Page(Ref, Arc<Node>),
    Index(PackRef, Arc<PackIndex>),
    Checkpoint(Pointer, Arc<CheckpointPage>),
}

struct Entry {
    item: Item,
    charge: usize,
    used: u64,
}

/// Charged cache occupancy and capacity eviction events; not resident memory.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct CacheStats {
    /// Encoded bytes and reference overhead currently charged.
    pub charged_bytes: usize,
    /// Highest observed charge; never exceeds the configured cache budget.
    pub peak_charged_bytes: usize,
    /// Admissions that required reclaiming cache capacity.
    pub eviction_events: u64,
    /// Entries removed during capacity reclamation.
    pub evicted_entries: u64,
    /// Whole-cache resets performed by the eviction policy.
    pub clear_all_events: u64,
}

#[derive(Default)]
pub(crate) struct Cache {
    stats: CacheStats,
    clock: u64,
    entries: BTreeMap<String, Entry>,
}

impl Cache {
    pub(crate) fn stats(&self) -> CacheStats {
        self.stats
    }

    pub(crate) fn get(&mut self, digest: &str) -> Option<Item> {
        self.clock += 1;
        let entry = self.entries.get_mut(digest)?;
        entry.used = self.clock;
        Some(entry.item.clone())
    }

    pub(crate) fn insert(&mut self, digest: &str, bytes: usize, item: Item) {
        let charge = bytes + OVERHEAD;
        if charge > CAPACITY || self.entries.contains_key(digest) {
            return;
        }
        if self.stats.charged_bytes + charge > CAPACITY {
            self.stats.eviction_events += 1;
        }
        while self.stats.charged_bytes + charge > CAPACITY {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(digest, _)| digest.clone());
            let Some(entry) = oldest.and_then(|digest| self.entries.remove(&digest)) else {
                return;
            };
            self.stats.charged_bytes -= entry.charge;
            self.stats.evicted_entries += 1;
        }
        self.clock += 1;
        self.stats.charged_bytes += charge;
        self.stats.peak_charged_bytes = self.stats.peak_charged_bytes.max(self.stats.charged_bytes);
        self.entries.insert(
            digest.to_owned(),
            Entry {
                item,
                charge,
                used: self.clock,
            },
        );
    }
}
