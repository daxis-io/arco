//! Per-workspace append evidence inside a shared lock record.
//!
//! An entry exists only if a holder that knows this format wrote it, and every writer
//! that does not know it drops the whole map. So a missing entry means "unknown", never
//! "nothing happened", and callers then compare the lock sequence alone.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

/// Most workspaces one record keeps. A full map is about 32 KiB, half the record limit.
pub(super) const MAX_WORKSPACES: usize = 256;

/// The last acquisition under which a workspace may have appended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceAppend {
    /// Fencing sequence of that acquisition.
    pub sequence: u64,
    /// Whether its holder confirmed that everything it appended was published.
    pub published: bool,
}

/// Whether no append of a workspace is open past its published `epoch`.
///
/// `last_sequence` is the newest acquisition of the lock by any workspace.
///
/// - Published at `epoch`: settled, whoever acquired the lock since.
/// - Open at any other sequence: not settled.
/// - Anything else proves nothing, so the last acquisition must be the published one.
#[must_use]
pub fn is_settled(append: Option<WorkspaceAppend>, last_sequence: u64, epoch: u64) -> bool {
    match append {
        Some(append) if append.published && append.sequence == epoch => true,
        Some(append) if !append.published && append.sequence != epoch => false,
        _ => last_sequence == epoch,
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct WorkspaceAppends(BTreeMap<String, WorkspaceAppend>);

impl WorkspaceAppends {
    pub(super) fn get(&self, key: &str) -> Option<WorkspaceAppend> {
        self.0.get(key).copied()
    }

    pub(super) fn is_consistent(&self, sequence: u64) -> bool {
        self.0.len() <= MAX_WORKSPACES
            && self
                .0
                .iter()
                .all(|(key, append)| is_key(key) && (1..=sequence).contains(&append.sequence))
    }

    /// Sets or removes an entry, then evicts the lowest sequences over the limit.
    pub(super) fn set(&mut self, key: &str, append: Option<WorkspaceAppend>) {
        match append {
            Some(append) => self.0.insert(key.to_owned(), append),
            None => self.0.remove(key),
        };
        while self.0.len() > MAX_WORKSPACES {
            let oldest = self
                .0
                .iter()
                .min_by_key(|(key, append)| (append.sequence, *key))
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.0.remove(&oldest);
            }
        }
    }
}

/// A malformed map is dropped. It must not make the lock itself unreadable.
pub(super) fn lenient<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<WorkspaceAppends>>, D::Error> {
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

/// Whether this is a SHA-256 in the only spelling that [`key`] writes.
fn is_key(key: &str) -> bool {
    key.len() == 64
        && key
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Hashes a workspace identity. The length prefix keeps tenant and workspace apart.
pub(super) fn key(tenant: &str, workspace: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"arco.lock.workspace.v1\0");
    hash.update((tenant.len() as u64).to_be_bytes());
    hash.update(tenant);
    hash.update(workspace);
    hex::encode(hash.finalize())
}
