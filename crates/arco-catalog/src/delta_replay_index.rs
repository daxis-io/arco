//! The placement-independent Delta replay index (ADR-045 sections 7.2 and 8.2).
//!
//! A native Delta commit is replayed from today's commit receipt, whose
//! replay depends on the table's resolved root: it compares the recorded log
//! path with the live placement. Once the managed placement is gone, the
//! receipt can no longer answer.
//!
//! The replay index answers a keyed Delta commit replay from the catalog
//! scope alone: it is keyed by scope, table ID and idempotency key, and holds
//! the committed version and the caller binding, never a path. A replay that
//! matches the binding learns the committed status, without paths. Any
//! mismatch is an idempotency conflict and discloses nothing.
//!
//! Entries are written only after the scope's format-capability marker
//! (ADR-045 section 14.3). This module decodes them.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use arco_core::{AuthorityScope, ReplayBinding, ReplayBindingMismatch, ScopedStorage};

use crate::error::{CatalogError, Result};

/// Scope-relative prefix of the Delta replay index.
pub const DELTA_REPLAY_INDEX_PREFIX: &str = "delta/replay-index/v1/";

/// The persisted version of [`DeltaReplayIndexEntryV1`].
pub const DELTA_REPLAY_INDEX_VERSION: u32 = 1;

/// The operation family a Delta commit binding records.
pub const DELTA_COMMIT_OPERATION_FAMILY: &str = "delta_commit";

/// Upper bound on one index entry.
const MAX_ENTRY_BYTES: u64 = 8 * 1024;

fn key_hash(idempotency_key: &str) -> String {
    hex::encode(Sha256::digest(idempotency_key.as_bytes()))
}

/// The scope-relative path of the entry for `(table_id, idempotency_key)`.
#[must_use]
pub fn delta_replay_index_path(table_id: &str, idempotency_key: &str) -> String {
    let hash = key_hash(idempotency_key);
    let prefix = hash.get(0..2).unwrap_or("00");
    format!("{DELTA_REPLAY_INDEX_PREFIX}{table_id}/{prefix}/{hash}.json")
}

/// One Delta replay index entry (version 1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeltaReplayIndexEntryV1 {
    /// Always [`DELTA_REPLAY_INDEX_VERSION`].
    pub version: u32,
    /// The caller binding of the committed request.
    pub binding: ReplayBinding,
    /// The catalog table ID.
    pub table_id: String,
    /// Lowercase hex SHA-256 of the idempotency key.
    pub idempotency_key_hash: String,
    /// The committed Delta version.
    pub committed_version: i64,
    /// When the commit was recorded (milliseconds since the epoch).
    pub committed_at_ms: i64,
}

/// What a matching replay learns: the committed status, without paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaReplayStatus {
    /// The committed Delta version.
    pub committed_version: i64,
}

impl DeltaReplayIndexEntryV1 {
    /// Creates an entry for a committed request.
    ///
    /// # Errors
    ///
    /// Returns a validation error for an invalid binding, a binding of another
    /// operation family, or a negative version.
    pub fn new(
        binding: ReplayBinding,
        table_id: impl Into<String>,
        idempotency_key: &str,
        committed_version: i64,
        committed_at_ms: i64,
    ) -> Result<Self> {
        let entry = Self {
            version: DELTA_REPLAY_INDEX_VERSION,
            binding,
            table_id: table_id.into(),
            idempotency_key_hash: key_hash(idempotency_key),
            committed_version,
            committed_at_ms,
        };
        let scope = entry.binding.scope.authority_scope()?;
        entry.validate(&scope, &entry.table_id.clone(), idempotency_key)?;
        Ok(entry)
    }

    /// Decodes the entry read for `(scope, table_id, idempotency_key)`.
    ///
    /// # Errors
    ///
    /// Returns a validation error when the bytes are not a valid entry for
    /// exactly that scope, table and key.
    pub fn decode(
        bytes: &[u8],
        scope: &AuthorityScope,
        table_id: &str,
        idempotency_key: &str,
    ) -> Result<Self> {
        let entry: Self =
            serde_json::from_slice(bytes).map_err(|error| CatalogError::Validation {
                message: format!("invalid Delta replay index entry: {error}"),
            })?;
        entry.validate(scope, table_id, idempotency_key)?;
        Ok(entry)
    }

    /// Replay admission (ADR-045 section 7.1). `request` is the binding the
    /// replaying request would write, or `None` when it has no principal.
    ///
    /// # Errors
    ///
    /// Returns the binding mismatch, which callers report as
    /// `idempotency_conflict` without disclosing status.
    pub fn admit_replay(
        &self,
        request: Option<&ReplayBinding>,
    ) -> std::result::Result<DeltaReplayStatus, ReplayBindingMismatch> {
        self.binding.admits(request)?;
        Ok(DeltaReplayStatus {
            committed_version: self.committed_version,
        })
    }

    fn validate(
        &self,
        scope: &AuthorityScope,
        table_id: &str,
        idempotency_key: &str,
    ) -> Result<()> {
        let invalid = |message: &str| {
            Err(CatalogError::Validation {
                message: format!("invalid Delta replay index entry: {message}"),
            })
        };
        if self.version != DELTA_REPLAY_INDEX_VERSION {
            return invalid("unsupported version");
        }
        self.binding.validate()?;
        if !self.binding.scope.is(scope) {
            return invalid("scope mismatch");
        }
        if self.binding.operation_family != DELTA_COMMIT_OPERATION_FAMILY {
            return invalid("operation family mismatch");
        }
        if self.table_id.is_empty() || self.table_id != table_id {
            return invalid("table mismatch");
        }
        if self.idempotency_key_hash != key_hash(idempotency_key) {
            return invalid("idempotency key mismatch");
        }
        if self.committed_version < 0 {
            return invalid("negative version");
        }
        Ok(())
    }
}

/// Reads the entry for `(table_id, idempotency_key)` in the storage's scope.
///
/// The lookup reads only catalog scope storage: it never resolves the table,
/// its location or its managed placement.
///
/// # Errors
///
/// Returns a storage error, or a validation error for an invalid entry.
pub async fn load_delta_replay_index(
    storage: &ScopedStorage,
    table_id: &str,
    idempotency_key: &str,
) -> Result<Option<DeltaReplayIndexEntryV1>> {
    let path = delta_replay_index_path(table_id, idempotency_key);
    let Some(meta) = storage.head_raw(&path).await? else {
        return Ok(None);
    };
    if meta.size == 0 || meta.size > MAX_ENTRY_BYTES {
        return Err(CatalogError::Validation {
            message: format!(
                "Delta replay index entry size {} is outside 1..={MAX_ENTRY_BYTES}",
                meta.size
            ),
        });
    }
    let bytes = storage.get_raw(&path).await?;
    DeltaReplayIndexEntryV1::decode(&bytes, storage.scope(), table_id, idempotency_key).map(Some)
}

/// Records a committed request's entry with `DoesNotExist`.
///
/// Only a write whose scope has an active format-capability marker and whose
/// request has a principal records an entry. Recording the identical entry
/// again is idempotent; an existing entry with another binding is never
/// replaced.
///
/// # Errors
///
/// Returns a validation error when the entry belongs to another scope or a
/// different entry exists, and a storage error when the write fails.
pub async fn record_delta_replay_index(
    storage: &ScopedStorage,
    entry: &DeltaReplayIndexEntryV1,
    idempotency_key: &str,
) -> Result<()> {
    entry.validate(storage.scope(), &entry.table_id, idempotency_key)?;
    let path = delta_replay_index_path(&entry.table_id, idempotency_key);
    let bytes = serde_json::to_vec(entry).map_err(|error| CatalogError::Serialization {
        message: format!("failed to encode Delta replay index entry: {error}"),
    })?;
    match storage
        .put_raw(
            &path,
            bytes.into(),
            arco_core::storage::WritePrecondition::DoesNotExist,
        )
        .await?
    {
        arco_core::storage::WriteResult::Success { .. } => Ok(()),
        arco_core::storage::WriteResult::PreconditionFailed { .. } => {
            let existing =
                load_delta_replay_index(storage, &entry.table_id, idempotency_key).await?;
            match existing {
                Some(existing)
                    if existing.binding == entry.binding
                        && existing.committed_version == entry.committed_version =>
                {
                    Ok(())
                }
                _ => Err(CatalogError::PreconditionFailed {
                    message: "a different Delta replay index entry already exists".into(),
                }),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arco_core::storage::{MemoryBackend, WritePrecondition};

    use super::*;

    const TABLE: &str = "0190d2a0-0000-7000-8000-000000000001";
    const KEY: &str = "0190d2a0-0000-7000-8000-0000000000aa";

    fn scope() -> AuthorityScope {
        AuthorityScope::workspace("acme", "analytics").expect("scope")
    }

    fn binding(principal: &str) -> ReplayBinding {
        ReplayBinding::new(&scope(), principal, DELTA_COMMIT_OPERATION_FAMILY, "digest")
            .expect("binding")
    }

    #[test]
    fn the_path_is_keyed_by_table_and_key_only() {
        let path = delta_replay_index_path(TABLE, KEY);
        assert!(path.starts_with(&format!("{DELTA_REPLAY_INDEX_PREFIX}{TABLE}/")));
        assert!(path.ends_with(&format!("{}.json", key_hash(KEY))));
        assert!(!path.contains("location"));
    }

    #[test]
    fn a_matching_replay_learns_status_and_every_mismatch_is_a_conflict() {
        let entry =
            DeltaReplayIndexEntryV1::new(binding("alice"), TABLE, KEY, 4, 1).expect("entry");
        assert_eq!(
            entry.admit_replay(Some(&binding("alice"))),
            Ok(DeltaReplayStatus {
                committed_version: 4
            })
        );
        assert_eq!(
            entry.admit_replay(Some(&binding("bob"))),
            Err(ReplayBindingMismatch::Principal)
        );
        assert_eq!(
            entry.admit_replay(None),
            Err(ReplayBindingMismatch::Principal)
        );
    }

    #[test]
    fn entries_bind_scope_table_key_and_family() {
        let entry =
            DeltaReplayIndexEntryV1::new(binding("alice"), TABLE, KEY, 4, 1).expect("entry");
        let bytes = serde_json::to_vec(&entry).expect("encode");
        assert_eq!(
            DeltaReplayIndexEntryV1::decode(&bytes, &scope(), TABLE, KEY).expect("decode"),
            entry
        );
        let other_scope = AuthorityScope::workspace("acme", "other").expect("scope");
        assert!(DeltaReplayIndexEntryV1::decode(&bytes, &other_scope, TABLE, KEY).is_err());
        assert!(DeltaReplayIndexEntryV1::decode(&bytes, &scope(), "other", KEY).is_err());
        assert!(DeltaReplayIndexEntryV1::decode(&bytes, &scope(), TABLE, "other").is_err());

        let wrong_family =
            ReplayBinding::new(&scope(), "alice", "create_table", "digest").expect("binding");
        assert!(DeltaReplayIndexEntryV1::new(wrong_family, TABLE, KEY, 4, 1).is_err());
        assert!(DeltaReplayIndexEntryV1::new(binding("alice"), TABLE, KEY, -1, 1).is_err());

        let mut value = serde_json::to_value(&entry).expect("encode");
        value["location"] = "s3://bucket/table".into();
        assert!(
            DeltaReplayIndexEntryV1::decode(
                &serde_json::to_vec(&value).expect("bytes"),
                &scope(),
                TABLE,
                KEY
            )
            .is_err(),
            "an entry never carries a path"
        );
    }

    #[tokio::test]
    async fn entries_record_once_and_never_change_their_binding() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "analytics").expect("storage");
        let entry =
            DeltaReplayIndexEntryV1::new(binding("alice"), TABLE, KEY, 2, 1).expect("entry");
        record_delta_replay_index(&storage, &entry, KEY)
            .await
            .expect("record");
        record_delta_replay_index(&storage, &entry, KEY)
            .await
            .expect("identical record is idempotent");
        let other = DeltaReplayIndexEntryV1::new(binding("bob"), TABLE, KEY, 2, 1).expect("entry");
        assert!(
            record_delta_replay_index(&storage, &other, KEY)
                .await
                .is_err()
        );
        assert_eq!(
            load_delta_replay_index(&storage, TABLE, KEY)
                .await
                .expect("load"),
            Some(entry)
        );
        let foreign =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "other").expect("storage");
        let foreign_entry =
            DeltaReplayIndexEntryV1::new(binding("alice"), TABLE, KEY, 2, 1).expect("entry");
        assert!(
            record_delta_replay_index(&foreign, &foreign_entry, KEY)
                .await
                .is_err(),
            "an entry is recorded only in its own scope"
        );
    }

    #[tokio::test]
    async fn lookups_read_only_catalog_scope_storage() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "analytics").expect("storage");
        assert_eq!(
            load_delta_replay_index(&storage, TABLE, KEY)
                .await
                .expect("absent"),
            None
        );
        let entry =
            DeltaReplayIndexEntryV1::new(binding("alice"), TABLE, KEY, 9, 1).expect("entry");
        storage
            .put_raw(
                &delta_replay_index_path(TABLE, KEY),
                serde_json::to_vec(&entry).expect("encode").into(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put");
        assert_eq!(
            load_delta_replay_index(&storage, TABLE, KEY)
                .await
                .expect("present"),
            Some(entry)
        );
    }
}
