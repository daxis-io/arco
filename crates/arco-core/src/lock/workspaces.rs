//! Per-workspace append evidence inside a shared lock record.
//!
//! An entry exists only if a holder that knows this format wrote it, and every writer
//! that does not know it drops the whole map. So a missing entry means "unknown", never
//! "nothing happened".
//!
//! The evidence is recorded and not used. ADR-046 says what must hold before it can be.

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;

use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

/// Most workspaces one record keeps. A full map is about 32 KiB, half the record limit.
pub(super) const MAX_WORKSPACES: usize = 256;

/// The JSON size of the longest entry, with its key and a comma.
pub(super) const MAX_ENTRY_BYTES: usize = 119;

/// The last acquisition under which a workspace may have appended, or which published an
/// explicit empty fence for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceAppend {
    /// Fencing sequence of that acquisition.
    pub sequence: u64,
    /// Whether its holder confirmed that everything it appended was published at exactly
    /// this epoch. Says nothing about earlier acquisitions.
    pub published: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(try_from = "StrictMap<StrictMap<Field>>")]
pub(super) struct WorkspaceAppends(BTreeMap<String, WorkspaceAppend>);

impl WorkspaceAppends {
    pub(super) fn get(&self, key: &str) -> Option<WorkspaceAppend> {
        self.0.get(key).copied()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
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
        self.evict(self.0.len().saturating_sub(MAX_WORKSPACES), Some(key));
    }

    /// Removes `count` entries, the lowest sequences first and the one of `own` last.
    pub(super) fn evict(&mut self, count: usize, own: Option<&str>) {
        for _ in 0..count {
            let oldest = self
                .0
                .iter()
                .min_by_key(|(key, append)| (own == Some(key.as_str()), append.sequence, *key))
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.0.remove(&oldest);
            }
        }
    }
}

/// A JSON object without duplicate names. Derived readers also accept arrays for structs,
/// and maps keep the last duplicate, but malformed evidence must not count.
struct StrictMap<V>(BTreeMap<String, V>);

impl<'de, V: Deserialize<'de>> Deserialize<'de> for StrictMap<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Entries<V>(PhantomData<V>);

        impl<'de, V: Deserialize<'de>> Visitor<'de> for Entries<V> {
            type Value = StrictMap<V>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object without duplicate names")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = BTreeMap::new();
                while let Some((name, value)) = map.next_entry()? {
                    if entries.insert(name, value).is_some() {
                        return Err(A::Error::custom("duplicate name"));
                    }
                }
                Ok(StrictMap(entries))
            }
        }

        deserializer.deserialize_map(Entries(PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Field {
    Sequence(u64),
    Published(bool),
}

impl TryFrom<StrictMap<StrictMap<Field>>> for WorkspaceAppends {
    type Error = &'static str;

    fn try_from(map: StrictMap<StrictMap<Field>>) -> Result<Self, Self::Error> {
        let entries = map.0.into_iter().map(|(key, StrictMap(fields))| {
            match (
                fields.len(),
                fields.get("sequence"),
                fields.get("published"),
            ) {
                (2, Some(&Field::Sequence(sequence)), Some(&Field::Published(published))) => {
                    let append = WorkspaceAppend {
                        sequence,
                        published,
                    };
                    Ok((key, append))
                }
                _ => Err("not an entry"),
            }
        });
        entries.collect::<Result<_, _>>().map(Self)
    }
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
