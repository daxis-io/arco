//! The placement-independent Delta replay index (ADR-045 sections 7.2 and 8.2).
//!
//! A native Delta commit is replayed from today's commit receipt, whose
//! replay depends on the table's resolved root: it compares the recorded log
//! path with the live placement. Once the managed placement is gone, the
//! receipt can no longer answer.
//!
//! The replay index answers a keyed Delta commit replay from the catalog
//! scope alone: it is keyed by scope, table ID and idempotency key, and holds
//! the caller binding and the committed version, never a path. A replay that
//! matches the binding learns the committed status, without paths. Any
//! mismatch is an idempotency conflict and discloses nothing.
//!
//! **The binding is durable before the commit.** A writer first *reserves* the
//! key: it writes a pending entry, bound to its caller, with `DoesNotExist`.
//! Only then does it commit, and afterwards it settles the entry under the
//! object version it reserved. So a crash, a failed completion or a
//! concurrent request never leaves a committed result that another principal
//! can replay: the pending entry already binds the key.
//!
//! # Entry lifecycle
//!
//! An entry is in exactly one of three states ([`DeltaReplayEntryState`]):
//!
//! - **Pending:** the key is bound, and the outcome is not recorded. A pending
//!   entry never reports a completion. It is **never reclaimed because of its
//!   age**: it can stand for a commit whose response was lost, or for an
//!   attempt that is still writing or recovering the Delta log. A refusal
//!   observed by one attempt is no proof either, since another attempt with
//!   the same key can still be publishing, so a refused request also leaves
//!   the entry pending. An identical retry by the same principal re-drives
//!   the commit, which is idempotent by key, and completes the entry once it
//!   commits; a request that must change (for example a stale
//!   `read_version`) is sent again under a new idempotency key. Fenced
//!   cleanup of pending entries is follow-up work for ADR-045 P3 maintenance.
//! - **Completed:** the commit is durable, with its committed version. This is
//!   terminal: no later write replaces it, and a completion always wins over
//!   a pending or aborted state, because a commit is proof.
//! - **Aborted:** reserved for a *fenced* terminal failure, with a stable
//!   `abortCode`: a durable per-key state, written under the Delta
//!   coordinator's own lock or version match, that proves no attempt holding
//!   the key can still publish. The coordinator has no such state yet, so no
//!   writer in this release aborts an entry; readers decode the state so a
//!   later writer can add it. An aborted entry keeps its binding: an
//!   identical retry by the same principal re-reserves it (back to pending),
//!   while any other request, including a different payload under the same
//!   key, is still an idempotency conflict.
//!
//! The binding of an entry never changes.
//!
//! Entries are written only after the scope's format-capability marker
//! (ADR-045 section 14.3).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{AuthorityScope, ReplayBinding, ReplayBindingMismatch, ScopedStorage};

use crate::authz::formats::NewFormatPermit;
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
    /// The caller binding of the request that reserved the key.
    pub binding: ReplayBinding,
    /// The catalog table ID.
    pub table_id: String,
    /// Lowercase hex SHA-256 of the idempotency key.
    pub idempotency_key_hash: String,
    /// When the key was reserved, before the commit ran (milliseconds since
    /// the epoch).
    pub reserved_at_ms: i64,
    /// The committed Delta version; absent while the commit is pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_version: Option<i64>,
    /// When the commit was recorded; present exactly with the version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at_ms: Option<i64>,
    /// When the reservation was aborted under a fenced terminal failure (see
    /// the module's entry lifecycle); present exactly with
    /// [`Self::abort_code`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aborted_at_ms: Option<i64>,
    /// The stable code of the fenced terminal failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_code: Option<String>,
}

/// The state of an entry (see the module's entry lifecycle).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaReplayEntryState {
    /// The key is bound and the outcome is not recorded.
    Pending,
    /// The commit is durable.
    Completed {
        /// The committed Delta version.
        committed_version: i64,
    },
    /// A fenced terminal failure proved that nothing with this key commits.
    /// No writer in this release produces it (see the module docs).
    Aborted {
        /// The stable code of the failure.
        code: String,
    },
}

/// What a matching replay learns: the committed status, without paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaReplayStatus {
    /// The committed Delta version.
    pub committed_version: i64,
}

impl DeltaReplayIndexEntryV1 {
    /// A pending entry: the key is bound to `binding` before the commit runs.
    ///
    /// # Errors
    ///
    /// Returns a validation error for an invalid binding or a binding of
    /// another operation family.
    pub fn reserve(
        binding: ReplayBinding,
        table_id: impl Into<String>,
        idempotency_key: &str,
        reserved_at_ms: i64,
    ) -> Result<Self> {
        let entry = Self {
            version: DELTA_REPLAY_INDEX_VERSION,
            binding,
            table_id: table_id.into(),
            idempotency_key_hash: key_hash(idempotency_key),
            reserved_at_ms,
            committed_version: None,
            committed_at_ms: None,
            aborted_at_ms: None,
            abort_code: None,
        };
        let scope = entry.binding.scope.authority_scope()?;
        entry.validate(&scope, &entry.table_id.clone(), idempotency_key)?;
        Ok(entry)
    }

    /// This entry, completed with the committed version.
    ///
    /// # Errors
    ///
    /// Returns a validation error for a negative version, or when the entry
    /// is already completed with another version.
    pub fn completed(&self, committed_version: i64, committed_at_ms: i64) -> Result<Self> {
        if committed_version < 0 {
            return Err(CatalogError::Validation {
                message: "invalid Delta replay index entry: negative version".into(),
            });
        }
        if self
            .committed_version
            .is_some_and(|version| version != committed_version)
        {
            return Err(CatalogError::InvariantViolation {
                message: "Delta replay index entry is completed with another version".into(),
            });
        }
        // A commit is proof: a completion supersedes an abort.
        let mut entry = self.clone();
        entry.committed_version = Some(committed_version);
        entry.committed_at_ms = Some(self.committed_at_ms.unwrap_or(committed_at_ms));
        entry.aborted_at_ms = None;
        entry.abort_code = None;
        Ok(entry)
    }

    /// This entry, aborted under a fenced terminal failure with the stable
    /// `code`. Only a writer holding such a fence may persist the result (see
    /// the module's entry lifecycle).
    ///
    /// # Errors
    ///
    /// Returns an invariant violation for a completed entry, which is never
    /// aborted, and a validation error for an empty code.
    pub fn aborted(&self, code: &str, aborted_at_ms: i64) -> Result<Self> {
        if self.is_completed() {
            return Err(CatalogError::InvariantViolation {
                message: "a completed Delta replay index entry is never aborted".into(),
            });
        }
        if code.is_empty() {
            return Err(CatalogError::Validation {
                message: "invalid Delta replay index entry: empty abort code".into(),
            });
        }
        let mut entry = self.clone();
        entry.aborted_at_ms = Some(self.aborted_at_ms.unwrap_or(aborted_at_ms));
        entry.abort_code = Some(code.to_string());
        Ok(entry)
    }

    /// Whether the commit was recorded as completed.
    #[must_use]
    pub const fn is_completed(&self) -> bool {
        self.committed_version.is_some()
    }

    /// The entry's state.
    #[must_use]
    pub fn state(&self) -> DeltaReplayEntryState {
        match (self.committed_version, &self.abort_code) {
            (Some(committed_version), _) => DeltaReplayEntryState::Completed { committed_version },
            (None, Some(code)) => DeltaReplayEntryState::Aborted { code: code.clone() },
            (None, None) => DeltaReplayEntryState::Pending,
        }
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
    /// A matching request learns the committed status of a completed entry,
    /// and nothing of a pending or aborted one: only a completed entry
    /// reports a completion. Callers read [`Self::state`] to tell pending
    /// from aborted.
    ///
    /// # Errors
    ///
    /// Returns the binding mismatch, which callers report as
    /// `idempotency_conflict` without disclosing status.
    pub fn admit_replay(
        &self,
        request: Option<&ReplayBinding>,
    ) -> std::result::Result<Option<DeltaReplayStatus>, ReplayBindingMismatch> {
        self.binding.admits(request)?;
        Ok(self
            .committed_version
            .map(|committed_version| DeltaReplayStatus { committed_version }))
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
        match (self.committed_version, self.committed_at_ms) {
            (None, None) | (Some(0..), Some(_)) => {}
            _ => return invalid("committed version and time must be present together"),
        }
        match (self.aborted_at_ms, self.abort_code.as_deref()) {
            (None, None) => {}
            (Some(_), Some(code)) if !code.is_empty() => {}
            _ => return invalid("abort time and code must be present together"),
        }
        if self.committed_version.is_some() && self.abort_code.is_some() {
            return invalid("an entry is never both completed and aborted");
        }
        Ok(())
    }
}

/// An entry read together with its object version, for a conditional
/// completion.
///
/// Only this module builds one, from an entry it read or wrote at that
/// version, so [`complete_delta_replay_index`] rewrites the stored entry
/// and never a caller-built one (ADR-045 section 14.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedDeltaReplayEntry {
    entry: DeltaReplayIndexEntryV1,
    object_version: String,
}

impl VersionedDeltaReplayEntry {
    /// The entry.
    #[must_use]
    pub const fn entry(&self) -> &DeltaReplayIndexEntryV1 {
        &self.entry
    }

    /// The object version the entry was read or written at.
    #[must_use]
    pub fn object_version(&self) -> &str {
        &self.object_version
    }
}

/// The outcome of [`reserve_delta_replay_index`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaReplayReservation {
    /// This call bound the key: it wrote the pending entry.
    Reserved(Box<VersionedDeltaReplayEntry>),
    /// The same binding already held the key (an identical retry, or a
    /// concurrent attempt): the entry as it is, pending or completed, or an
    /// aborted entry re-reserved back to pending.
    Joined(Box<VersionedDeltaReplayEntry>),
    /// The key is bound to another request.
    Mismatch(ReplayBindingMismatch),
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
    Ok(load_versioned(storage, table_id, idempotency_key)
        .await?
        .map(|versioned| versioned.entry))
}

async fn load_versioned(
    storage: &ScopedStorage,
    table_id: &str,
    idempotency_key: &str,
) -> Result<Option<VersionedDeltaReplayEntry>> {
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
    let entry =
        DeltaReplayIndexEntryV1::decode(&bytes, storage.scope(), table_id, idempotency_key)?;
    Ok(Some(VersionedDeltaReplayEntry {
        entry,
        object_version: meta.version,
    }))
}

fn encode(entry: &DeltaReplayIndexEntryV1) -> Result<bytes::Bytes> {
    serde_json::to_vec(entry)
        .map(bytes::Bytes::from)
        .map_err(|error| CatalogError::Serialization {
            message: format!("failed to encode Delta replay index entry: {error}"),
        })
}

/// How many times a conditional index write re-reads a changed entry before
/// giving up.
const SETTLE_ATTEMPTS: usize = 4;

fn changed_too_often() -> CatalogError {
    CatalogError::PreconditionFailed {
        message: "Delta replay index entry kept changing while it was being settled".into(),
    }
}

async fn put_entry(
    storage: &ScopedStorage,
    entry: &DeltaReplayIndexEntryV1,
    idempotency_key: &str,
    precondition: WritePrecondition,
) -> Result<WriteResult> {
    Ok(storage
        .put_raw(
            &delta_replay_index_path(&entry.table_id, idempotency_key),
            encode(entry)?,
            precondition,
        )
        .await?)
}

async fn reload(
    storage: &ScopedStorage,
    table_id: &str,
    idempotency_key: &str,
) -> Result<VersionedDeltaReplayEntry> {
    load_versioned(storage, table_id, idempotency_key)
        .await?
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: "Delta replay index entry disappeared; entries are never deleted".into(),
        })
}

/// Binds the key to `pending`'s caller before the commit runs.
///
/// Writes the pending entry with `DoesNotExist`; of two concurrent requests
/// with one key, exactly one reserves it. When an entry already exists, its
/// binding decides. Any other binding (another principal, or another payload
/// under the same key) is a mismatch. The same binding is
/// [`DeltaReplayReservation::Joined`]:
///
/// - a pending or completed entry as it is, for the caller to re-drive or
///   replay;
/// - an aborted entry (written only under a fenced terminal failure; see the
///   module's entry lifecycle) re-reserved, back to pending under a
///   version-conditional write, so the identical retry re-drives the commit.
///
/// # Errors
///
/// Returns an unsupported-format error for a permit of another scope, a
/// validation error when `pending` is not pending, belongs to another scope
/// or is invalid, and a storage error when a write fails: the caller must
/// then fail the request before committing.
pub async fn reserve_delta_replay_index(
    storage: &ScopedStorage,
    pending: &DeltaReplayIndexEntryV1,
    idempotency_key: &str,
    permit: &NewFormatPermit,
) -> Result<DeltaReplayReservation> {
    // Index entries are new-format state (ADR-045 section 14.3).
    permit.require_covers(storage.scope())?;
    if pending.state() != DeltaReplayEntryState::Pending {
        return Err(CatalogError::InvariantViolation {
            message: "a Delta replay index reservation must be pending".into(),
        });
    }
    pending.validate(storage.scope(), &pending.table_id, idempotency_key)?;
    if let WriteResult::Success { version } = put_entry(
        storage,
        pending,
        idempotency_key,
        WritePrecondition::DoesNotExist,
    )
    .await?
    {
        return Ok(DeltaReplayReservation::Reserved(Box::new(
            VersionedDeltaReplayEntry {
                entry: pending.clone(),
                object_version: version,
            },
        )));
    }
    for _ in 0..SETTLE_ATTEMPTS {
        let existing = reload(storage, &pending.table_id, idempotency_key).await?;
        if let Err(mismatch) = existing.entry.binding.admits(Some(&pending.binding)) {
            return Ok(DeltaReplayReservation::Mismatch(mismatch));
        }
        if !matches!(
            existing.entry.state(),
            DeltaReplayEntryState::Aborted { .. }
        ) {
            return Ok(DeltaReplayReservation::Joined(Box::new(existing)));
        }
        let mut again = existing.entry.clone();
        again.aborted_at_ms = None;
        again.abort_code = None;
        again.reserved_at_ms = pending.reserved_at_ms;
        if let WriteResult::Success { version } = put_entry(
            storage,
            &again,
            idempotency_key,
            WritePrecondition::MatchesVersion(existing.object_version),
        )
        .await?
        {
            return Ok(DeltaReplayReservation::Joined(Box::new(
                VersionedDeltaReplayEntry {
                    entry: again,
                    object_version: version,
                },
            )));
        }
    }
    Err(changed_too_often())
}

/// Completes a reserved entry with the committed version.
///
/// The write is conditional on the object version the caller holds. When
/// the entry changed meanwhile (an identical retry re-reserved it), the
/// completion re-reads it and wins: a commit is proof, so it also supersedes
/// an aborted state. Completing an entry already completed with the same
/// version is idempotent.
///
/// # Errors
///
/// Returns an invariant violation when the entry's binding changed or it is
/// completed with another version, and a storage error when a write fails.
/// The commit is durable either way, and the pending entry keeps the key
/// bound, so the caller fails the request and a retry by the same principal
/// completes it.
pub async fn complete_delta_replay_index(
    storage: &ScopedStorage,
    reserved: &VersionedDeltaReplayEntry,
    idempotency_key: &str,
    committed_version: i64,
    committed_at_ms: i64,
    permit: &NewFormatPermit,
) -> Result<()> {
    // Index entries are new-format state (ADR-045 section 14.3).
    permit.require_covers(storage.scope())?;
    // The held entry completes only its own key, in its own scope: a
    // reservation of one key never completes another.
    if !reserved.entry.binding.scope.is(storage.scope())
        || reserved.entry.idempotency_key_hash != key_hash(idempotency_key)
    {
        return Err(CatalogError::InvariantViolation {
            message: "a Delta replay index reservation completes only its own key in its own scope"
                .into(),
        });
    }
    let mut current = reserved.clone();
    for _ in 0..SETTLE_ATTEMPTS {
        if current.entry.binding != reserved.entry.binding {
            return Err(CatalogError::InvariantViolation {
                message: "Delta replay index entry binding changed".into(),
            });
        }
        let completed = current
            .entry
            .completed(committed_version, committed_at_ms)?;
        if completed == current.entry {
            return Ok(());
        }
        if let WriteResult::Success { .. } = put_entry(
            storage,
            &completed,
            idempotency_key,
            WritePrecondition::MatchesVersion(current.object_version.clone()),
        )
        .await?
        {
            return Ok(());
        }
        current = reload(storage, &reserved.entry.table_id, idempotency_key).await?;
    }
    Err(changed_too_often())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arco_core::storage::MemoryBackend;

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

    fn pending(principal: &str) -> DeltaReplayIndexEntryV1 {
        DeltaReplayIndexEntryV1::reserve(binding(principal), TABLE, KEY, 1).expect("entry")
    }

    fn permit() -> NewFormatPermit {
        crate::authz::formats::test_permit(&scope())
    }

    fn storage() -> ScopedStorage {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics").expect("storage")
    }

    #[test]
    fn the_path_is_keyed_by_table_and_key_only() {
        let path = delta_replay_index_path(TABLE, KEY);
        assert!(path.starts_with(&format!("{DELTA_REPLAY_INDEX_PREFIX}{TABLE}/")));
        assert!(path.ends_with(&format!("{}.json", key_hash(KEY))));
        assert!(!path.contains("location"));
    }

    #[test]
    fn a_pending_entry_never_reports_a_completion() {
        let entry = pending("alice");
        assert!(!entry.is_completed());
        assert_eq!(entry.admit_replay(Some(&binding("alice"))), Ok(None));
        let completed = entry.completed(4, 2).expect("complete");
        assert_eq!(
            completed.admit_replay(Some(&binding("alice"))),
            Ok(Some(DeltaReplayStatus {
                committed_version: 4
            }))
        );
        assert!(
            completed.completed(5, 3).is_err(),
            "a version never changes"
        );
        assert_eq!(completed.completed(4, 9).expect("same"), completed);
    }

    #[test]
    fn every_mismatch_is_a_conflict_pending_or_completed() {
        for entry in [
            pending("alice"),
            pending("alice").completed(4, 2).expect("complete"),
        ] {
            assert_eq!(
                entry.admit_replay(Some(&binding("bob"))),
                Err(ReplayBindingMismatch::Principal)
            );
            assert_eq!(
                entry.admit_replay(None),
                Err(ReplayBindingMismatch::Principal)
            );
        }
    }

    #[test]
    fn entries_bind_scope_table_key_and_family() {
        let entry = pending("alice").completed(4, 2).expect("complete");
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
        assert!(DeltaReplayIndexEntryV1::reserve(wrong_family, TABLE, KEY, 1).is_err());
        assert!(pending("alice").completed(-1, 1).is_err());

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
        let mut half = serde_json::to_value(&entry).expect("encode");
        half.as_object_mut()
            .expect("object")
            .remove("committedAtMs");
        assert!(
            DeltaReplayIndexEntryV1::decode(
                &serde_json::to_vec(&half).expect("bytes"),
                &scope(),
                TABLE,
                KEY
            )
            .is_err()
        );
    }

    /// The same binding re-reserves a key, another binding gets a mismatch,
    /// and a completion is conditional and never changes the version.
    #[tokio::test]
    async fn reservations_bind_the_key_before_the_commit() {
        let storage = storage();
        let DeltaReplayReservation::Reserved(reserved) =
            reserve_delta_replay_index(&storage, &pending("alice"), KEY, &permit())
                .await
                .expect("reserve")
        else {
            panic!("first reservation must win");
        };
        assert_eq!(
            reserve_delta_replay_index(&storage, &pending("bob"), KEY, &permit())
                .await
                .expect("reserve"),
            DeltaReplayReservation::Mismatch(ReplayBindingMismatch::Principal)
        );
        let DeltaReplayReservation::Joined(again) =
            reserve_delta_replay_index(&storage, &pending("alice"), KEY, &permit())
                .await
                .expect("reserve")
        else {
            panic!("the same binding joins its own reservation");
        };
        assert_eq!(again.entry, reserved.entry);

        complete_delta_replay_index(&storage, &again, KEY, 3, 10, &permit())
            .await
            .expect("complete");
        assert!(
            complete_delta_replay_index(&storage, &again, KEY, 4, 12, &permit())
                .await
                .is_err(),
            "a completed version never changes"
        );
        let DeltaReplayReservation::Joined(completed) =
            reserve_delta_replay_index(&storage, &pending("alice"), KEY, &permit())
                .await
                .expect("reserve")
        else {
            panic!("the same binding joins a completed entry");
        };
        assert_eq!(completed.entry.committed_version, Some(3));
        complete_delta_replay_index(&storage, &completed, KEY, 3, 11, &permit())
            .await
            .expect("completion is idempotent");
        assert_eq!(
            reserve_delta_replay_index(&storage, &pending("bob"), KEY, &permit())
                .await
                .expect("reserve"),
            DeltaReplayReservation::Mismatch(ReplayBindingMismatch::Principal)
        );
    }

    async fn reserved(storage: &ScopedStorage, principal: &str) -> VersionedDeltaReplayEntry {
        match reserve_delta_replay_index(storage, &pending(principal), KEY, &permit())
            .await
            .expect("reserve")
        {
            DeltaReplayReservation::Reserved(reserved)
            | DeltaReplayReservation::Joined(reserved) => *reserved,
            DeltaReplayReservation::Mismatch(mismatch) => panic!("mismatch: {mismatch:?}"),
        }
    }

    async fn state(storage: &ScopedStorage) -> DeltaReplayEntryState {
        load_delta_replay_index(storage, TABLE, KEY)
            .await
            .expect("load")
            .expect("entry")
            .state()
    }

    /// Persists `entry` over the reservation `held`, as a fenced terminal
    /// failure would; no writer in this release aborts an entry.
    async fn write_fenced_abort(storage: &ScopedStorage, held: &VersionedDeltaReplayEntry) {
        let aborted = held.entry.aborted("delta_commit_fenced", 2).expect("abort");
        assert!(matches!(
            put_entry(
                storage,
                &aborted,
                KEY,
                WritePrecondition::MatchesVersion(held.object_version.clone()),
            )
            .await
            .expect("write"),
            WriteResult::Success { .. }
        ));
    }

    /// An aborted entry (fenced-only) re-opens only for its own binding:
    /// another principal, or another payload under the same key, is still a
    /// conflict, and the identical retry joins it back to pending.
    #[tokio::test]
    async fn an_aborted_key_reopens_only_for_its_own_binding() {
        let storage = storage();
        let first = reserved(&storage, "alice").await;
        write_fenced_abort(&storage, &first).await;
        assert_eq!(
            state(&storage).await,
            DeltaReplayEntryState::Aborted {
                code: "delta_commit_fenced".into()
            }
        );
        let other_payload = DeltaReplayIndexEntryV1::reserve(
            ReplayBinding::new(&scope(), "alice", DELTA_COMMIT_OPERATION_FAMILY, "other")
                .expect("binding"),
            TABLE,
            KEY,
            3,
        )
        .expect("pending");
        for request in [pending("bob"), other_payload] {
            assert!(matches!(
                reserve_delta_replay_index(&storage, &request, KEY, &permit())
                    .await
                    .expect("reserve"),
                DeltaReplayReservation::Mismatch(_)
            ));
        }
        let DeltaReplayReservation::Joined(again) =
            reserve_delta_replay_index(&storage, &pending("alice"), KEY, &permit())
                .await
                .expect("reserve")
        else {
            panic!("the identical retry joins the aborted entry");
        };
        assert_eq!(again.entry.state(), DeltaReplayEntryState::Pending);
        assert_eq!(state(&storage).await, DeltaReplayEntryState::Pending);
    }

    /// A commit is proof: a completion wins over an entry that changed since
    /// its reservation (another attempt joined it, or it was aborted), and a
    /// completed version never changes.
    #[tokio::test]
    async fn completions_win_over_a_changed_entry() {
        let storage = storage();
        let first = reserved(&storage, "alice").await;
        let joined = reserved(&storage, "alice").await;
        write_fenced_abort(&storage, &joined).await;
        complete_delta_replay_index(&storage, &first, KEY, 5, 3, &permit())
            .await
            .expect("completion wins");
        assert_eq!(
            state(&storage).await,
            DeltaReplayEntryState::Completed {
                committed_version: 5
            }
        );
        assert!(
            complete_delta_replay_index(&storage, &joined, KEY, 6, 4, &permit())
                .await
                .is_err(),
            "a completed version never changes"
        );
    }

    /// ADR-045 P2b review round 6 (non-blocking): a reservation completes
    /// only its own key, in its own scope. The same principal's reservation
    /// of key A never completes its pending reservation of key B, and a
    /// reservation held here never completes the same key in another scope;
    /// both stay pending. The reservation then completes its own key.
    #[tokio::test]
    async fn a_reservation_completes_only_its_own_key_in_its_own_scope() {
        const OTHER_KEY: &str = "0190d2a0-0000-7000-8000-0000000000bb";
        let storage = storage();
        let held = reserved(&storage, "alice").await;
        let other =
            DeltaReplayIndexEntryV1::reserve(binding("alice"), TABLE, OTHER_KEY, 1).expect("entry");
        reserve_delta_replay_index(&storage, &other, OTHER_KEY, &permit())
            .await
            .expect("reserve the other key");
        let other_state = || async {
            load_delta_replay_index(&storage, TABLE, OTHER_KEY)
                .await
                .expect("load")
                .expect("entry")
                .state()
        };
        assert!(
            complete_delta_replay_index(&storage, &held, OTHER_KEY, 5, 3, &permit())
                .await
                .is_err()
        );
        assert_eq!(other_state().await, DeltaReplayEntryState::Pending);

        let other_scope = AuthorityScope::workspace("acme", "other").expect("scope");
        let foreign =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "other").expect("storage");
        let foreign_permit = crate::authz::formats::test_permit(&other_scope);
        let foreign_pending = DeltaReplayIndexEntryV1::reserve(
            ReplayBinding::new(
                &other_scope,
                "alice",
                DELTA_COMMIT_OPERATION_FAMILY,
                "digest",
            )
            .expect("binding"),
            TABLE,
            KEY,
            1,
        )
        .expect("entry");
        reserve_delta_replay_index(&foreign, &foreign_pending, KEY, &foreign_permit)
            .await
            .expect("reserve in the other scope");
        assert!(
            complete_delta_replay_index(&foreign, &held, KEY, 5, 3, &foreign_permit)
                .await
                .is_err()
        );
        assert_eq!(
            load_delta_replay_index(&foreign, TABLE, KEY)
                .await
                .expect("load")
                .expect("entry")
                .state(),
            DeltaReplayEntryState::Pending
        );

        complete_delta_replay_index(&storage, &held, KEY, 5, 3, &permit())
            .await
            .expect("its own key");
        assert_eq!(
            state(&storage).await,
            DeltaReplayEntryState::Completed {
                committed_version: 5
            }
        );
        assert_eq!(other_state().await, DeltaReplayEntryState::Pending);
    }

    #[tokio::test]
    async fn concurrent_reservations_admit_exactly_one_binding() {
        let storage = storage();
        let alice = pending("alice");
        let bob = pending("bob");
        let permit = permit();
        let (first, second) = tokio::join!(
            reserve_delta_replay_index(&storage, &alice, KEY, &permit),
            reserve_delta_replay_index(&storage, &bob, KEY, &permit),
        );
        let outcomes = [first.expect("alice"), second.expect("bob")];
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, DeltaReplayReservation::Reserved(_)))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn reservations_stay_in_their_scope_and_are_pending() {
        let foreign =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "other").expect("storage");
        assert!(
            reserve_delta_replay_index(&foreign, &pending("alice"), KEY, &permit())
                .await
                .is_err()
        );
        let completed = pending("alice").completed(1, 1).expect("complete");
        assert!(
            reserve_delta_replay_index(&storage(), &completed, KEY, &permit())
                .await
                .is_err()
        );
    }

    #[test]
    fn aborted_entries_report_no_completion_and_never_follow_a_completion() {
        let pending = pending("alice");
        assert_eq!(pending.state(), DeltaReplayEntryState::Pending);
        let aborted = pending.aborted("delta_commit_conflict", 3).expect("abort");
        assert_eq!(
            aborted.state(),
            DeltaReplayEntryState::Aborted {
                code: "delta_commit_conflict".into()
            }
        );
        assert_eq!(aborted.admit_replay(Some(&binding("alice"))), Ok(None));
        assert_eq!(
            aborted.admit_replay(Some(&binding("bob"))),
            Err(ReplayBindingMismatch::Principal)
        );
        // A commit is proof: completing an aborted entry clears the abort.
        let completed = aborted.completed(4, 5).expect("complete");
        assert_eq!(
            completed.state(),
            DeltaReplayEntryState::Completed {
                committed_version: 4
            }
        );
        assert!(completed.abort_code.is_none() && completed.aborted_at_ms.is_none());
        assert!(completed.aborted("x", 6).is_err(), "never aborted");
        assert!(pending.aborted("", 1).is_err());
    }

    #[test]
    fn decode_refuses_incoherent_abort_fields() {
        let aborted = pending("alice").aborted("code", 3).expect("abort");
        let bytes = serde_json::to_vec(&aborted).expect("encode");
        assert_eq!(
            DeltaReplayIndexEntryV1::decode(&bytes, &scope(), TABLE, KEY).expect("decode"),
            aborted
        );
        let value = serde_json::to_value(&aborted).expect("encode");
        let mutations: [fn(&mut serde_json::Value); 3] = [
            |v| {
                v.as_object_mut().expect("object").remove("abortCode");
            },
            |v| v["abortCode"] = "".into(),
            |v| {
                v["committedVersion"] = 1.into();
                v["committedAtMs"] = 1.into();
            },
        ];
        for mutate in mutations {
            let mut bad = value.clone();
            mutate(&mut bad);
            assert!(
                DeltaReplayIndexEntryV1::decode(
                    &serde_json::to_vec(&bad).expect("bytes"),
                    &scope(),
                    TABLE,
                    KEY
                )
                .is_err(),
                "{bad}"
            );
        }
    }

    /// The reader decodes every state the writer commit writes: a pending
    /// reservation, a completed entry and an aborted one. Lookups read only
    /// catalog scope storage.
    #[tokio::test]
    async fn lookups_decode_pending_and_completed_entries() {
        let storage = storage();
        assert_eq!(
            load_delta_replay_index(&storage, TABLE, KEY)
                .await
                .expect("absent"),
            None
        );
        let pending = pending("alice");
        let completed = pending.completed(9, 2).expect("complete");
        let aborted = pending.aborted("delta_commit_conflict", 2).expect("abort");
        for entry in [pending, completed, aborted] {
            storage
                .put_raw(
                    &delta_replay_index_path(TABLE, KEY),
                    serde_json::to_vec(&entry).expect("encode").into(),
                    WritePrecondition::None,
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
}
