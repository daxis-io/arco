//! Delta commit coordination (Mode B / Arco-coordinated).
//!
//! The coordinator stores per-table state in object storage and uses CAS writes
//! to safely reserve and commit Delta log versions without a stateful server.

use std::time::Duration;

use arco_catalog::authz::formats::NewFormatPermit;
use arco_core::storage::{StorageBackend as _, WritePrecondition, WriteResult};
use arco_core::{DeltaPaths, ScopedStorage};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use ulid::Ulid;
use uuid::Uuid;

use crate::error::{DeltaError, Result};
use crate::types::{
    CommitDeltaRequest, CommitDeltaResponse, DeltaCoordinatorState, InflightCommit, StagedCommit,
};

mod owner_append;
pub use owner_append::MAX_OWNER_APPEND_EVENTS;
use owner_append::OwnerAppendBatch;

/// Last version supported by bounded reads that replay from version zero.
pub const MAX_PINNED_DELTA_VERSION: i64 = 15;
const MAX_PINNED_COORDINATOR_BYTES: u64 = 16 * 1024;
const MAX_OWNER_REPLACEMENT_LOG_BYTES: u64 = 64 * 1024;
// shortcut: inspect up to 64 legacy log entries, use an explicit migration for longer histories.
const MAX_UNBOUND_ROOT_LOGS: i64 = 64;
const ROOT_MISMATCH: &str = "delta_coordinator_root_mismatch";
const ROOT_MIGRATION_REQUIRED: &str = "delta_coordinator_root_migration_required";

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
struct StoredCoordinatorState {
    #[serde(flatten)]
    core: DeltaCoordinatorState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    table_root: Option<String>,
    // The reservation CAS binds the staged bytes to the incarnation's canonical
    // root. Only entries covered by latest_version have finalized.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    canonical_log_sha256: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_append_batch: Option<OwnerAppendBatch>,
    /// The exact request fingerprint of the current in-flight commit, when
    /// its request came from a client that holds its staged object (the
    /// native route) and the coordinator held the scope's new-format permit.
    /// Recovery copies it into the receipt only when it equals the
    /// fingerprint of the in-flight's own fields, so a stale value never
    /// applies to another commit. Older binaries ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inflight_request_fingerprint: Option<String>,
}

/// Coordinator configuration.
#[derive(Debug, Clone)]
pub struct DeltaCommitCoordinatorConfig {
    /// Maximum time an inflight reservation is considered valid.
    pub inflight_ttl: Duration,
    /// Maximum number of CAS retries for coordinator state updates.
    pub max_cas_retries: usize,
}

impl Default for DeltaCommitCoordinatorConfig {
    fn default() -> Self {
        Self {
            inflight_ttl: Duration::from_secs(300),
            max_cas_retries: 16,
        }
    }
}

/// Delta commit coordinator for a single managed table.
#[derive(Clone)]
pub struct DeltaCommitCoordinator {
    storage: ScopedStorage,
    log_storage: ScopedStorage,
    paths: DeltaPaths,
    config: DeltaCommitCoordinatorConfig,
    new_format_permit: Option<NewFormatPermit>,
    server_managed_staging: bool,
}

impl std::fmt::Debug for DeltaCommitCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaCommitCoordinator")
            .field("table_id", &self.paths.table_id())
            .field("table_root", &self.paths.table_root())
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl DeltaCommitCoordinator {
    /// Creates a coordinator for `table_id`.
    #[must_use]
    pub fn new(storage: ScopedStorage, table_id: Uuid) -> Self {
        let paths = DeltaPaths::legacy(table_id);
        Self::with_paths(storage, paths)
    }

    /// Creates a coordinator from pre-resolved typed Delta paths.
    #[must_use]
    pub fn with_paths(storage: ScopedStorage, paths: DeltaPaths) -> Self {
        Self {
            log_storage: storage.clone(),
            storage,
            paths,
            config: DeltaCommitCoordinatorConfig::default(),
            new_format_permit: None,
            server_managed_staging: false,
        }
    }

    /// Uses a separately resolved analytical store for the canonical Delta log.
    /// Coordinator state, stages, and commit receipts stay in catalog storage.
    #[must_use]
    pub fn with_log_storage(mut self, log_storage: ScopedStorage) -> Self {
        self.log_storage = log_storage;
        self
    }

    /// Sets coordinator configuration.
    #[must_use]
    pub fn with_config(mut self, config: DeltaCommitCoordinatorConfig) -> Self {
        self.config = config;
        self
    }

    /// Marks this coordinator's fresh commits as server-staged: the server,
    /// not the client, writes the staged object, and an identical retry
    /// re-stages the same bytes at a new object version. Such commits record
    /// no exact request fingerprint (it includes the staged object version),
    /// so a retry replays through the payload hash. A native in-flight commit
    /// this coordinator recovers still records its own fingerprint.
    #[must_use]
    pub const fn with_server_managed_staging(mut self) -> Self {
        self.server_managed_staging = true;
        self
    }

    /// Whether this coordinator's fresh commits record the exact request
    /// fingerprint: with the scope's permit, for client-staged requests.
    const fn records_exact_fingerprints(&self) -> bool {
        self.new_format_permit.is_some() && !self.server_managed_staging
    }

    /// Enables exact request fingerprints on commit receipts in this catalog scope.
    ///
    /// # Errors
    ///
    /// Refuses a permit issued for a different scope.
    pub fn with_new_format_permit(mut self, permit: &NewFormatPermit) -> Result<Self> {
        permit
            .require_covers(self.storage.scope())
            .map_err(|error| DeltaError::bad_request(error.to_string()))?;
        self.new_format_permit = Some(permit.clone());
        Ok(self)
    }

    /// Returns the committed log digests from zero through exactly `version`.
    ///
    /// # Errors
    ///
    /// Fails for noncanonical roots, older state without digests, versions
    /// outside the bounded profile, and versions the coordinator has yet to finalize.
    pub async fn pinned_log_digests(&self, version: i64) -> Result<Vec<String>> {
        if !(0..=MAX_PINNED_DELTA_VERSION).contains(&version) || !self.is_canonical_root() {
            return Err(DeltaError::bad_request(
                "pinned_delta_version_or_root_unsupported",
            ));
        }
        let path = self.paths.coordinator_state();
        let Some(meta) = self.storage.head_raw(&path).await? else {
            return Err(DeltaError::not_found("delta_read_version_not_committed"));
        };
        if meta.size == 0 || meta.size > MAX_PINNED_COORDINATOR_BYTES {
            return Err(DeltaError::serialization(
                "pinned Delta coordinator state size invalid",
            ));
        }
        let bytes = self.storage.get_range(&path, 0..meta.size).await?;
        let state = decode_state(&bytes)?;
        if state.table_root.is_some() {
            self.require_bound_root(&state)?;
        }
        if version > state.core.latest_version {
            return Err(DeltaError::not_found("delta_read_version_not_committed"));
        }
        let count = usize::try_from(version + 1)
            .map_err(|_| DeltaError::bad_request("pinned_delta_version_or_root_unsupported"))?;
        state
            .canonical_log_sha256
            .get(..count)
            .map(<[String]>::to_vec)
            .ok_or_else(|| DeltaError::conflict("delta_read_commit_identity_unavailable"))
    }

    fn is_canonical_root(&self) -> bool {
        self.paths == DeltaPaths::legacy(self.paths.table_id())
    }

    /// Returns the last finalized version, or `-1` before the first commit.
    ///
    /// # Errors
    /// Returns an error when coordinator state cannot be loaded.
    pub async fn finalized_version(&self) -> Result<i64> {
        Ok(self
            .state_for_root()
            .await?
            .map_or(-1, |state| state.latest_version))
    }

    /// Appends an owner-prepared Delta payload whose identity is stable across retries.
    /// The caller must durably prepare any data files referenced by the payload first.
    ///
    /// # Errors
    /// Returns an error on changed payload, storage failure, or a concurrent commit.
    pub async fn commit_owner_append(
        &self,
        key: &str,
        payload: Bytes,
        now: DateTime<Utc>,
    ) -> Result<CommitDeltaResponse> {
        let staged = self.stage_idempotent_payload(key, payload.clone()).await?;
        let latest = self.finalized_version().await?;
        let read_version = if let Some(record) = self.read_idempotency_record(key).await? {
            let path = self.paths.delta_log_json(record.version)?;
            self.require_materialized_log(&path, &payload).await?;
            record.version.saturating_sub(1)
        } else {
            latest
        };
        self.commit(
            CommitDeltaRequest {
                read_version,
                staged_path: staged.staged_path,
                staged_version: staged.staged_version,
                idempotency_key: key.to_string(),
            },
            now,
        )
        .await
    }

    /// Commits an owner-prepared replacement against the exact head used to select its removals.
    /// The logical key stays stable while staging is specific to the observed head.
    ///
    /// # Errors
    /// Rejects an invalid key, stale head, changed proposal, or failed storage operation.
    pub async fn commit_owner_replacement(
        &self,
        key: &str,
        read_version: i64,
        payload: Bytes,
        now: DateTime<Utc>,
    ) -> Result<CommitDeltaResponse> {
        validate_uuidv7(key)?;
        if read_version < -1 || payload.len() as u64 > MAX_OWNER_REPLACEMENT_LOG_BYTES {
            return Err(DeltaError::bad_request(
                "invalid owner replacement proposal",
            ));
        }
        let staged = self
            .stage_payload_at(self.replacement_staging_path(key, read_version), payload)
            .await?;
        self.commit(
            CommitDeltaRequest {
                read_version,
                staged_path: staged.staged_path,
                staged_version: staged.staged_version,
                idempotency_key: key.to_string(),
            },
            now,
        )
        .await
    }

    /// Recovers the original replacement log and its finalized version from its retained receipt.
    ///
    /// # Errors
    /// Rejects a changed or missing log, unrelated receipt, or failed finalization.
    pub async fn recover_owner_replacement(&self, key: &str) -> Result<Option<(i64, Bytes)>> {
        self.owner_replacement(key, true).await
    }

    /// Reads an original replacement receipt after its Delta version is finalized.
    ///
    /// # Errors
    /// Rejects an inconsistent receipt or log.
    pub async fn read_owner_replacement(&self, key: &str) -> Result<Option<(i64, Bytes)>> {
        self.owner_replacement(key, false).await
    }

    async fn owner_replacement(&self, key: &str, recover: bool) -> Result<Option<(i64, Bytes)>> {
        validate_uuidv7(key)?;
        let Some(record) = self.read_idempotency_record(key).await? else {
            return Ok(None);
        };
        Self::require_record_root(&self.paths, &record)?;
        let path = &record.delta_log_path;
        let meta = self
            .log_storage
            .head_raw(path)
            .await?
            .filter(|meta| meta.size > 0 && meta.size <= MAX_OWNER_REPLACEMENT_LOG_BYTES)
            .ok_or_else(|| DeltaError::conflict("owner replacement log is unavailable"))?;
        let payload = self.log_storage.get_range(path, 0..meta.size).await?;
        self.verify_replacement_record(key, record.version, &payload, &record)?;
        if recover {
            self.ensure_root_authority().await?;
            self.finalize_replayed_commit(key, record.version).await?;
        }
        if self.finalized_version().await? < record.version {
            return Ok(None);
        }
        Ok(Some((record.version, payload)))
    }

    /// Verifies the exact replacement log for a selected finalized version.
    ///
    /// # Errors
    /// Rejects an absent receipt or changed log identity.
    pub async fn verify_owner_replacement(
        &self,
        key: &str,
        version: i64,
        payload: &[u8],
    ) -> Result<()> {
        validate_uuidv7(key)?;
        let record = self
            .read_idempotency_record(key)
            .await?
            .ok_or_else(|| DeltaError::conflict("owner replacement receipt is absent"))?;
        Self::require_record_root(&self.paths, &record)?;
        self.verify_replacement_record(key, version, payload, &record)
    }

    fn verify_replacement_record(
        &self,
        key: &str,
        version: i64,
        payload: &[u8],
        record: &DeltaCommitIdempotencyRecord,
    ) -> Result<()> {
        let read_version = version.saturating_sub(1);
        let path = self.replacement_staging_path(key, read_version);
        if record.version != version
            || record.request_hash != request_hash(key, read_version, &path, payload)?
        {
            return Err(DeltaError::conflict(
                "owner replacement log identity changed",
            ));
        }
        Ok(())
    }

    fn replacement_staging_path(&self, key: &str, read_version: i64) -> String {
        self.paths
            .staging_payload(&format!("{key}-at-{read_version}"))
    }

    /// Verifies an owner append's log against its stored receipt for the exact version.
    ///
    /// # Errors
    /// Returns an error if the receipt is absent, has a different identity, or cannot be read.
    pub async fn verify_owner_commit(&self, key: &str, version: i64, payload: &[u8]) -> Result<()> {
        let record = self
            .read_idempotency_record(key)
            .await?
            .ok_or_else(|| DeltaError::conflict("owner append receipt is absent"))?;
        let expected = request_hash(
            key,
            version.saturating_sub(1),
            &self.paths.staging_payload(key),
            payload,
        )?;
        if record.version != version
            || record.delta_log_path != self.paths.delta_log_json(version)?
            || record.request_hash != expected
        {
            return Err(DeltaError::conflict("owner append log identity changed"));
        }
        Ok(())
    }

    async fn stage_idempotent_payload(&self, key: &str, payload: Bytes) -> Result<StagedCommit> {
        validate_uuidv7(key)?;
        self.stage_payload_at(self.paths.staging_payload(key), payload)
            .await
    }

    async fn stage_payload_at(&self, staged_path: String, payload: Bytes) -> Result<StagedCommit> {
        self.ensure_root_authority().await?;
        let staged_version = match self
            .storage
            .put_raw(
                &staged_path,
                payload.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { version } => version,
            WriteResult::PreconditionFailed { .. } => {
                let meta = self.storage.head_raw(&staged_path).await?.ok_or_else(|| {
                    DeltaError::conflict("staged payload disappeared after concurrent write")
                })?;
                if self
                    .read_staged_payload(&staged_path, &meta.version)
                    .await?
                    != payload
                {
                    return Err(DeltaError::conflict(
                        "Idempotency-Key already used with different request body",
                    ));
                }
                meta.version
            }
        };
        Ok(StagedCommit {
            staged_path,
            staged_version,
        })
    }

    /// Validates `req` without any I/O: the idempotency key format and the
    /// staged path prefix of this table.
    ///
    /// Callers that record durable state before committing (such as a replay
    /// index reservation) validate first, so a malformed request never leaves
    /// that state behind.
    ///
    /// # Errors
    ///
    /// Returns a bad request error for an invalid key or staged path.
    pub fn validate_commit_request(&self, req: &CommitDeltaRequest) -> Result<()> {
        validate_uuidv7(&req.idempotency_key)?;
        self.validate_staged_path(&req.staged_path)
    }

    /// Returns a committed response for `req` when an idempotency marker already exists.
    ///
    /// # Errors
    ///
    /// Returns an error when the idempotency key is invalid, staged path is invalid,
    /// or the idempotency key is reused with a different request payload.
    pub async fn replay_committed(
        &self,
        req: &CommitDeltaRequest,
    ) -> Result<Option<CommitDeltaResponse>> {
        validate_uuidv7(&req.idempotency_key)?;
        self.validate_staged_path(&req.staged_path)?;

        let Some(record) = self.read_idempotency_record(&req.idempotency_key).await? else {
            return Ok(None);
        };
        Self::require_record_root(&self.paths, &record)?;
        self.ensure_root_authority().await?;
        self.verify_replay_request(req, &record).await?;
        self.finalize_replayed_commit(&req.idempotency_key, record.version)
            .await?;
        Ok(Some(response_from_idempotency_record(record)))
    }

    /// Replays an already-finalized receipt when the table has been dropped.
    /// The persisted root supplies the receipt's identity without recovery or writes.
    /// # Errors
    /// Returns an error for an invalid request or an unverifiable receipt or root.
    pub async fn replay_finalized_commit(
        &self,
        req: &CommitDeltaRequest,
    ) -> Result<Option<CommitDeltaResponse>> {
        validate_uuidv7(&req.idempotency_key)?;
        self.validate_staged_path(&req.staged_path)?;
        let Some(record) = self.read_idempotency_record(&req.idempotency_key).await? else {
            return Ok(None);
        };
        let (state, _) = self.load_state().await?;
        if state.core.latest_version < record.version {
            return Ok(None);
        }
        let paths = if let Some(root) = state.table_root.as_deref() {
            DeltaPaths::new(self.paths.table_id(), root)?
        } else {
            self.validate_state_root(&state).await?;
            self.paths.clone()
        };
        Self::require_record_root(&paths, &record)?;
        self.verify_replay_request(req, &record).await?;
        Ok(Some(response_from_idempotency_record(record)))
    }

    async fn verify_replay_request(
        &self,
        req: &CommitDeltaRequest,
        record: &DeltaCommitIdempotencyRecord,
    ) -> Result<()> {
        let fingerprint = request_fingerprint(req)?;
        // A present fingerprint is authoritative. Only a legacy payload hash needs the stage.
        let payload_hash =
            if record.request_fingerprint.is_none() && record.request_hash != fingerprint {
                let payload = self
                    .read_staged_payload(&req.staged_path, &req.staged_version)
                    .await?;
                Some(request_hash(
                    &req.idempotency_key,
                    req.read_version,
                    &req.staged_path,
                    &payload,
                )?)
            } else {
                None
            };
        record.require_matching_request(&fingerprint, payload_hash.as_deref())
    }

    fn require_record_root(
        paths: &DeltaPaths,
        record: &DeltaCommitIdempotencyRecord,
    ) -> Result<()> {
        if record.delta_log_path != paths.delta_log_json(record.version)? {
            return Err(DeltaError::conflict(ROOT_MISMATCH));
        }
        Ok(())
    }

    async fn read_validated_staged_payload(&self, req: &CommitDeltaRequest) -> Result<Bytes> {
        validate_uuidv7(&req.idempotency_key)?;
        self.validate_staged_path(&req.staged_path)?;
        self.ensure_root_authority().await?;
        let payload = self
            .read_staged_payload(&req.staged_path, &req.staged_version)
            .await?;
        Ok(payload)
    }

    /// Stages a Delta commit payload (server-side upload).
    ///
    /// The returned `(path, version)` must be provided to [`Self::commit`].
    ///
    /// # Errors
    ///
    /// Returns an error if the staged payload cannot be written due to a storage
    /// failure or a precondition conflict.
    pub async fn stage_commit_payload(&self, payload: Bytes) -> Result<StagedCommit> {
        self.ensure_root_authority().await?;
        let ulid = Ulid::new().to_string();
        let staged_path = self.paths.staging_payload(&ulid);

        let result = self
            .storage
            .put_raw(&staged_path, payload, WritePrecondition::DoesNotExist)
            .await?;

        let WriteResult::Success { version } = result else {
            return Err(DeltaError::conflict(
                "staging path already exists; retry".to_string(),
            ));
        };

        Ok(StagedCommit {
            staged_path,
            staged_version: version,
        })
    }

    /// Commits a staged Delta payload (Mode B).
    ///
    /// This function:
    /// 1) Recovers and finalizes any expired or already-materialized inflight commit.
    /// 2) Applies idempotency replay if a committed marker exists.
    /// 3) Reserves the next version via CAS.
    /// 4) Writes `_delta_log/{version}.json` with `DoesNotExist` precondition.
    /// 5) Writes an idempotency marker for safe retries.
    /// 6) Finalizes coordinator state (`latest_version` + clear inflight) via CAS.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The request is invalid (bad idempotency key, staged path mismatch)
    /// - The commit conflicts with concurrent writers (stale read version, CAS races)
    /// - Storage operations fail while staging, reserving, or writing delta logs
    pub async fn commit(
        &self,
        req: CommitDeltaRequest,
        now: DateTime<Utc>,
    ) -> Result<CommitDeltaResponse> {
        let payload = self.read_validated_staged_payload(&req).await?;
        let request_hash = request_hash(
            &req.idempotency_key,
            req.read_version,
            &req.staged_path,
            &payload,
        )?;
        let fingerprint = request_fingerprint(&req)?;

        if let Some(record) = self.read_idempotency_record(&req.idempotency_key).await? {
            Self::require_record_root(&self.paths, &record)?;
            record.require_matching_request(&fingerprint, Some(&request_hash))?;
            self.finalize_replayed_commit(&req.idempotency_key, record.version)
                .await?;
            return Ok(response_from_idempotency_record(record));
        }

        if let Some(recovered) = self.recover_inflight(now).await?
            && recovered.commit_id == req.idempotency_key
        {
            let matches = recovered.request_fingerprint.as_ref().map_or_else(
                || recovered.request_hash == request_hash,
                |stored| stored == &fingerprint,
            );
            if !matches {
                return Err(DeltaError::conflict(
                    "Idempotency-Key already used with different request body",
                ));
            }
            return Ok(recovered.response);
        }
        let reserved = self
            .reserve_or_resume_inflight(&req, &payload, now, None)
            .await?;

        let delta_log_path = self.paths.delta_log_json(reserved.version)?;
        self.materialize_log(&delta_log_path, &payload).await?;

        let response = CommitDeltaResponse {
            version: reserved.version,
            delta_log_path: delta_log_path.clone(),
        };

        self.write_idempotency_record(
            &req.idempotency_key,
            &request_hash,
            self.records_exact_fingerprints()
                .then_some(fingerprint.as_str()),
            &response,
            now,
        )
        .await?;

        self.finalize_inflight(&req.idempotency_key, reserved.version)
            .await?;

        Ok(response)
    }

    async fn materialize_log(&self, path: &str, payload: &Bytes) -> Result<()> {
        match self
            .log_storage
            .put_raw(path, payload.clone(), WritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                self.require_materialized_log(path, payload).await
            }
        }
    }

    async fn require_materialized_log(&self, path: &str, payload: &[u8]) -> Result<()> {
        let expected_size = u64::try_from(payload.len())
            .map_err(|_| DeltaError::conflict("invalid Delta log size"))?;
        if self
            .log_storage
            .head_raw(path)
            .await?
            .is_none_or(|meta| meta.size != expected_size)
            || (!payload.is_empty()
                && self
                    .log_storage
                    .get_range(path, 0..expected_size)
                    .await?
                    .as_ref()
                    != payload)
        {
            return Err(DeltaError::conflict(
                "delta log version already exists with different contents",
            ));
        }
        Ok(())
    }

    async fn read_staged_payload(&self, staged_path: &str, staged_version: &str) -> Result<Bytes> {
        let meta = self.storage.head_raw(staged_path).await?;
        let Some(meta) = meta else {
            return Err(DeltaError::not_found(format!(
                "staged payload not found: {staged_path}"
            )));
        };

        if meta.version != staged_version {
            return Err(DeltaError::conflict(format!(
                "staged payload version mismatch for {staged_path}"
            )));
        }

        Ok(self.storage.get_raw(staged_path).await?)
    }

    async fn load_state(&self) -> Result<(StoredCoordinatorState, Option<String>)> {
        let path = self.paths.coordinator_state();
        let meta = self.storage.head_raw(&path).await?;
        let Some(meta) = meta else {
            return Ok((StoredCoordinatorState::default(), None));
        };

        let bytes = self.storage.get_raw(&path).await?;
        Ok((decode_state(&bytes)?, Some(meta.version)))
    }

    /// The coordinator state's current version, or `None` when it does not exist.
    async fn state_version(&self) -> Result<Option<String>> {
        let path = self.paths.coordinator_state();
        Ok(self.storage.head_raw(&path).await?.map(|meta| meta.version))
    }

    async fn store_state(
        &self,
        state: &StoredCoordinatorState,
        expected_version: Option<&str>,
    ) -> Result<WriteResult> {
        let path = self.paths.coordinator_state();
        let json = serde_json::to_vec(state).map_err(|e| {
            DeltaError::serialization(format!("failed to serialize coordinator state: {e}"))
        })?;
        let precondition = expected_version.map_or(WritePrecondition::DoesNotExist, |v| {
            WritePrecondition::MatchesVersion(v.to_string())
        });
        Ok(self
            .storage
            .put_raw(&path, Bytes::from(json), precondition)
            .await?)
    }

    /// Reads coordinator state once the catalog-selected root is verified.
    /// # Errors
    /// Returns an error if the state belongs to a different or ambiguous root.
    pub async fn state_for_root(&self) -> Result<Option<DeltaCoordinatorState>> {
        let (state, version) = self.load_state().await?;
        self.validate_state_root(&state).await?;
        // Staging binds the root before there is commit state for preview readers.
        if state.table_root.is_some() && state.core == DeltaCoordinatorState::default() {
            return Ok(None);
        }
        Ok(version.map(|_| state.core))
    }

    /// Binds the catalog-selected root before staging, recovering or mutating commits.
    /// # Errors
    /// Returns an error if the root cannot be verified and persisted.
    pub async fn ensure_root_authority(&self) -> Result<()> {
        for _ in 0..self.config.max_cas_retries {
            let (mut state, version) = self.load_state().await?;
            self.validate_state_root(&state).await?;
            if state.table_root.is_some() {
                return Ok(());
            }
            if self
                .next_log_slot_occupied(state.core.latest_version)
                .await?
            {
                // A concurrent first write binds the root before it commits this
                // version, so the log is foreign only while the state read above
                // is unchanged. Otherwise the next pass reads the new state.
                if self.state_version().await? != version {
                    continue;
                }
                return Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED));
            }
            state.table_root = Some(self.paths.table_root().to_string());
            if matches!(
                self.store_state(&state, version.as_deref()).await?,
                WriteResult::Success { .. }
            ) {
                return Ok(());
            }
        }
        Err(DeltaError::conflict(
            "failed to bind Delta coordinator root after retries",
        ))
    }

    fn require_bound_root(&self, state: &StoredCoordinatorState) -> Result<()> {
        match state.table_root.as_deref() {
            Some(root) if root == self.paths.table_root() => Ok(()),
            Some(_) => Err(DeltaError::conflict(ROOT_MISMATCH)),
            None => Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED)),
        }
    }

    async fn validate_state_root(&self, state: &StoredCoordinatorState) -> Result<()> {
        if state.table_root.is_some() {
            return self.require_bound_root(state);
        }
        let latest = state.core.latest_version;
        if state.core.inflight.is_some() || !(-1..MAX_UNBOUND_ROOT_LOGS).contains(&latest) {
            return Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED));
        }
        if !self.is_canonical_root() {
            if !state.canonical_log_sha256.is_empty() {
                return Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED));
            }
            let legacy = DeltaPaths::legacy(self.paths.table_id());
            let page = self
                .log_storage
                .list_page_meta(&legacy.delta_log_prefix(), None, 1)
                .await?;
            if !page.objects.is_empty() || page.next_start_after.is_some() {
                return Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED));
            }
        }
        // The latest log alone cannot show that earlier commits used this root.
        for version in 0..=latest {
            let path = self.paths.delta_log_json(version)?;
            if self.log_storage.head_raw(&path).await?.is_none() {
                return Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED));
            }
        }
        Ok(())
    }

    async fn recover_inflight(&self, now: DateTime<Utc>) -> Result<Option<RecoveredInflight>> {
        let now_ms = now.timestamp_millis();

        for _ in 0..self.config.max_cas_retries {
            let (state, version) = self.load_state().await?;
            self.require_bound_root(&state)?;
            let Some(current_version) = version.as_deref() else {
                return Ok(None);
            };

            let Some(inflight) = state.core.inflight.clone() else {
                return Ok(None);
            };

            if state.owner_append_batch.is_some() {
                self.validate_owner_batch_staging(&inflight)?;
            } else {
                self.validate_staged_path(&inflight.staged_path)?;
            }

            let delta_log_path = self.paths.delta_log_json(inflight.version)?;

            let commit_exists = self.log_storage.head_raw(&delta_log_path).await?.is_some();

            if commit_exists
                || state.owner_append_batch.is_some()
                || now_ms >= inflight.expires_at_ms
            {
                let payload = self
                    .read_staged_payload(&inflight.staged_path, &inflight.staged_version)
                    .await?;
                self.verify_reserved_log(&state, inflight.version, &payload)?;
                if commit_exists {
                    self.require_materialized_log(&delta_log_path, &payload)
                        .await?;
                } else {
                    self.materialize_log(&delta_log_path, &payload).await?;
                }

                let read_version = inflight
                    .read_version
                    .unwrap_or_else(|| inflight.version.saturating_sub(1));
                let recovered_request_hash = request_hash(
                    &inflight.commit_id,
                    read_version,
                    &inflight.staged_path,
                    &payload,
                )?;

                let response = CommitDeltaResponse {
                    version: inflight.version,
                    delta_log_path: delta_log_path.clone(),
                };

                let recovered_fingerprint = if let Some(batch) = &state.owner_append_batch {
                    self.write_owner_receipts(batch, &payload, &response, now)
                        .await?;
                    None
                } else {
                    // The in-flight's own exact fingerprint, when its reservation
                    // recorded one for this very commit (a client-staged
                    // request). A server-staged or older reservation recorded
                    // none, and its receipt replays through the payload hash.
                    let fingerprint = request_fingerprint(&CommitDeltaRequest {
                        read_version,
                        staged_path: inflight.staged_path.clone(),
                        staged_version: inflight.staged_version.clone(),
                        idempotency_key: inflight.commit_id.clone(),
                    })?;
                    let recorded = (state.inflight_request_fingerprint.as_deref()
                        == Some(fingerprint.as_str()))
                    .then_some(fingerprint);
                    self.write_idempotency_record(
                        &inflight.commit_id,
                        &recovered_request_hash,
                        recorded.as_deref(),
                        &response,
                        now,
                    )
                    .await?;
                    recorded
                };

                let mut updated = state.clone();
                updated.core.latest_version = inflight.version.max(state.core.latest_version);
                updated.core.inflight = None;
                updated.inflight_request_fingerprint = None;
                updated.owner_append_batch = None;

                let put = self.store_state(&updated, Some(current_version)).await?;
                match put {
                    WriteResult::Success { .. } => {
                        return Ok(Some(RecoveredInflight {
                            commit_id: inflight.commit_id,
                            request_hash: recovered_request_hash,
                            request_fingerprint: recovered_fingerprint,
                            response,
                        }));
                    }
                    WriteResult::PreconditionFailed { .. } => continue,
                }
            }

            return Ok(None);
        }

        Err(DeltaError::conflict(
            "failed to recover inflight delta commit after retries".to_string(),
        ))
    }

    async fn reserve_or_resume_inflight(
        &self,
        req: &CommitDeltaRequest,
        payload: &[u8],
        now: DateTime<Utc>,
        owner_append_batch: Option<&OwnerAppendBatch>,
    ) -> Result<ReservedCommit> {
        let now_ms = now.timestamp_millis();
        let expires_at_ms = now_ms.saturating_add(
            i64::try_from(self.config.inflight_ttl.as_millis()).unwrap_or(i64::MAX),
        );

        for _ in 0..self.config.max_cas_retries {
            let (state, version) = self.load_state().await?;
            self.require_bound_root(&state)?;

            if let Some(inflight) = &state.core.inflight {
                if now_ms < inflight.expires_at_ms {
                    if inflight.commit_id == req.idempotency_key {
                        if inflight.staged_path != req.staged_path
                            || inflight.staged_version != req.staged_version
                            || state.owner_append_batch.as_ref() != owner_append_batch
                        {
                            return Err(DeltaError::conflict(
                                "Idempotency-Key already used with different request body"
                                    .to_string(),
                            ));
                        }

                        if let Some(inflight_read_version) = inflight.read_version {
                            if inflight_read_version != req.read_version {
                                return Err(DeltaError::conflict(
                                    "Idempotency-Key already used with different request body"
                                        .to_string(),
                                ));
                            }
                        }

                        if state.core.latest_version != req.read_version {
                            return Err(DeltaError::conflict(format!(
                                "stale read_version: expected {}, got {}",
                                state.core.latest_version, req.read_version
                            )));
                        }

                        self.verify_reserved_log(&state, inflight.version, payload)?;
                        return Ok(ReservedCommit {
                            version: inflight.version,
                        });
                    }

                    return Err(DeltaError::conflict(
                        "delta commit already reserved; retry later".to_string(),
                    ));
                }

                // Expired inflight: recover first, then retry reservation from latest state.
                let _ = self.recover_inflight(now).await?;
                continue;
            }

            if state.core.latest_version != req.read_version {
                return Err(DeltaError::conflict(format!(
                    "stale read_version: expected {}, got {}",
                    state.core.latest_version, req.read_version
                )));
            }

            let new_version = state
                .core
                .latest_version
                .checked_add(1)
                .ok_or_else(|| DeltaError::conflict("delta version overflow".to_string()))?;

            let inflight = InflightCommit {
                commit_id: req.idempotency_key.clone(),
                read_version: Some(req.read_version),
                version: new_version,
                staged_path: req.staged_path.clone(),
                staged_version: req.staged_version.clone(),
                started_at_ms: now_ms,
                expires_at_ms,
            };

            let mut updated = state;
            updated.core.inflight = Some(inflight);
            updated.owner_append_batch = owner_append_batch.cloned();
            // A client-staged request's exact fingerprint rides with its
            // reservation, so whichever coordinator recovers the commit can
            // write it into the receipt (ADR-045 section 7.2).
            updated.inflight_request_fingerprint =
                if owner_append_batch.is_none() && self.records_exact_fingerprints() {
                    Some(request_fingerprint(req)?)
                } else {
                    None
                };
            if new_version <= MAX_PINNED_DELTA_VERSION
                && usize::try_from(new_version).ok() == Some(updated.canonical_log_sha256.len())
                && self.is_canonical_root()
            {
                updated.canonical_log_sha256.push(sha256_hex(payload));
            }

            let put = self.store_state(&updated, version.as_deref()).await?;
            match put {
                WriteResult::Success { .. } => {
                    return Ok(ReservedCommit {
                        version: new_version,
                    });
                }
                WriteResult::PreconditionFailed { .. } => {}
            }
        }

        Err(DeltaError::conflict(
            "failed to reserve delta commit after retries".to_string(),
        ))
    }

    fn verify_reserved_log(
        &self,
        state: &StoredCoordinatorState,
        version: i64,
        payload: &[u8],
    ) -> Result<()> {
        if let Some(batch) = &state.owner_append_batch {
            batch.verify_log(payload)?;
        }
        let expected = usize::try_from(version)
            .ok()
            .and_then(|index| state.canonical_log_sha256.get(index));
        let Some(expected) = expected else {
            return Ok(());
        };
        if !self.is_canonical_root() || *expected != sha256_hex(payload) {
            return Err(DeltaError::conflict("reserved Delta log identity changed"));
        }
        Ok(())
    }

    async fn finalize_inflight(&self, commit_id: &str, committed_version: i64) -> Result<()> {
        for _ in 0..self.config.max_cas_retries {
            let (state, version) = self.load_state().await?;
            self.require_bound_root(&state)?;
            let Some(version) = version else {
                return Err(DeltaError::conflict(
                    "coordinator state missing during finalize".to_string(),
                ));
            };

            if state.core.latest_version >= committed_version {
                return Ok(());
            }

            if let Some(inflight) = &state.core.inflight {
                if inflight.commit_id != commit_id {
                    return Err(DeltaError::conflict(
                        "coordinator inflight changed during finalize; retry".to_string(),
                    ));
                }
            }

            let mut updated = state.clone();
            updated.core.latest_version = committed_version.max(state.core.latest_version);
            updated.core.inflight = None;
            updated.inflight_request_fingerprint = None;
            updated.owner_append_batch = None;

            let put = self.store_state(&updated, Some(&version)).await?;
            match put {
                WriteResult::Success { .. } => return Ok(()),
                WriteResult::PreconditionFailed { .. } => {}
            }
        }

        Err(DeltaError::conflict(
            "failed to finalize delta commit after retries".to_string(),
        ))
    }

    async fn finalize_replayed_commit(
        &self,
        commit_id: &str,
        committed_version: i64,
    ) -> Result<()> {
        for _ in 0..self.config.max_cas_retries {
            let (state, version) = self.load_state().await?;
            self.require_bound_root(&state)?;
            let Some(version) = version else {
                return Ok(());
            };

            let Some(inflight) = &state.core.inflight else {
                if state.core.latest_version >= committed_version {
                    return Ok(());
                }

                let mut updated = state.clone();
                updated.core.latest_version = committed_version;

                let put = self.store_state(&updated, Some(&version)).await?;
                match put {
                    WriteResult::Success { .. } => return Ok(()),
                    WriteResult::PreconditionFailed { .. } => continue,
                }
            };

            if inflight.commit_id != commit_id {
                return Ok(());
            }

            if state.owner_append_batch.is_some() {
                return Err(DeltaError::conflict(
                    "owner append batch needs its member receipts",
                ));
            }

            let mut updated = state.clone();
            updated.core.latest_version = committed_version.max(inflight.version);
            updated.core.inflight = None;
            updated.inflight_request_fingerprint = None;

            let put = self.store_state(&updated, Some(&version)).await?;
            match put {
                WriteResult::Success { .. } => return Ok(()),
                WriteResult::PreconditionFailed { .. } => {}
            }
        }

        Err(DeltaError::conflict(
            "failed to finalize replayed delta commit after retries".to_string(),
        ))
    }

    async fn read_idempotency_record(
        &self,
        key: &str,
    ) -> Result<Option<DeltaCommitIdempotencyRecord>> {
        let path = self.paths.idempotency_marker(key);
        let meta = self.storage.head_raw(&path).await?;
        let Some(_) = meta else {
            return Ok(None);
        };

        let bytes = self.storage.get_raw(&path).await?;
        let record: DeltaCommitIdempotencyRecord = serde_json::from_slice(&bytes).map_err(|e| {
            DeltaError::serialization(format!("failed to deserialize idempotency record: {e}"))
        })?;
        Ok(Some(record))
    }

    async fn write_idempotency_record(
        &self,
        key: &str,
        request_hash: &str,
        request_fingerprint: Option<&str>,
        response: &CommitDeltaResponse,
        now: DateTime<Utc>,
    ) -> Result<()> {
        // The fingerprint is new-format state: recorded only with the scope's
        // permit (ADR-045 section 14.3).
        let record = DeltaCommitIdempotencyRecord::new(
            key,
            request_hash,
            request_fingerprint
                .filter(|_| self.new_format_permit.is_some())
                .map(str::to_string),
            response,
            now,
        );
        self.put_idempotency_record(&record).await?;
        Ok(())
    }

    async fn put_idempotency_record(
        &self,
        record: &DeltaCommitIdempotencyRecord,
    ) -> Result<WriteResult> {
        let path = self.paths.idempotency_marker(&record.idempotency_key);
        let json = serde_json::to_vec(record).map_err(|e| {
            DeltaError::serialization(format!("failed to serialize idempotency record: {e}"))
        })?;
        Ok(self
            .storage
            .put_raw(&path, Bytes::from(json), WritePrecondition::DoesNotExist)
            .await?)
    }

    fn validate_staged_path(&self, staged_path: &str) -> Result<()> {
        let expected_prefix = format!("delta/staging/{}/", self.paths.table_id());
        if !staged_path.starts_with(&expected_prefix) {
            return Err(DeltaError::bad_request(format!(
                "staged_path must start with {expected_prefix}",
            )));
        }
        Ok(())
    }
}

fn decode_state(bytes: &[u8]) -> Result<StoredCoordinatorState> {
    serde_json::from_slice(bytes).map_err(|e| {
        DeltaError::serialization(format!("failed to deserialize coordinator state: {e}"))
    })
}

#[derive(Debug)]
struct ReservedCommit {
    version: i64,
}

#[derive(Debug)]
struct RecoveredInflight {
    commit_id: String,
    request_hash: String,
    request_fingerprint: Option<String>,
    response: CommitDeltaResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DeltaCommitIdempotencyRecord {
    idempotency_key: String,
    idempotency_key_hash: String,
    request_hash: String,
    version: i64,
    delta_log_path: String,
    committed_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_log_sha256: Option<String>,
    /// Durable evidence of the request this receipt answers, verifiable
    /// without the staged payload: the canonical hash of its idempotency
    /// key, read version, staged path and staged object version
    /// ([`request_fingerprint`]). A retry whose staged object was deleted or
    /// recreated still proves it is the committed request. Legacy receipts
    /// can instead match the exact hash in `request_hash` or, if they recorded
    /// a payload hash, require the staged payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_fingerprint: Option<String>,
}

impl DeltaCommitIdempotencyRecord {
    fn require_matching_request(
        &self,
        fingerprint: &str,
        payload_hash: Option<&str>,
    ) -> Result<()> {
        let matches = self.request_fingerprint.as_deref().map_or_else(
            || self.request_hash == fingerprint || payload_hash == Some(self.request_hash.as_str()),
            |stored| stored == fingerprint,
        );
        if matches {
            Ok(())
        } else {
            Err(DeltaError::conflict(
                "Idempotency-Key already used with different request body",
            ))
        }
    }

    fn new(
        key: &str,
        request_hash: &str,
        request_fingerprint: Option<String>,
        response: &CommitDeltaResponse,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            idempotency_key: key.to_string(),
            idempotency_key_hash: sha256_hex(key.as_bytes()),
            request_hash: request_hash.to_string(),
            version: response.version,
            delta_log_path: response.delta_log_path.clone(),
            committed_at_ms: now.timestamp_millis(),
            owner_log_sha256: None,
            request_fingerprint,
        }
    }
}

fn request_hash(
    key: &str,
    read_version: i64,
    staged_path: &str,
    staged_payload: &[u8],
) -> Result<String> {
    let staged_payload_sha256 = sha256_hex(staged_payload);
    let value = serde_json::json!({
        "idempotency_key": key,
        "read_version": read_version,
        "staged_path": staged_path,
        "staged_payload_sha256": staged_payload_sha256,
    });
    let value = serde_json::to_value(value).map_err(|e| {
        DeltaError::serialization(format!("failed to serialize commit request: {e}"))
    })?;
    canonical_hash_value(&value)
}

/// The request fingerprint a receipt records: the canonical hash of the
/// request's idempotency key, read version, staged path and staged object
/// version. Receipts that used this hash before the fingerprint field was
/// introduced can also be verified without the staged payload.
fn request_fingerprint(req: &CommitDeltaRequest) -> Result<String> {
    let value = serde_json::to_value(req).map_err(|e| {
        DeltaError::serialization(format!("failed to serialize commit request: {e}"))
    })?;
    canonical_hash_value(&value)
}

fn canonical_hash_value(value: &serde_json::Value) -> Result<String> {
    let canonical = serde_jcs::to_string(&value).map_err(|e| {
        DeltaError::serialization(format!("failed to canonicalize commit request: {e}"))
    })?;
    Ok(sha256_hex(canonical.as_bytes()))
}

fn response_from_idempotency_record(record: DeltaCommitIdempotencyRecord) -> CommitDeltaResponse {
    CommitDeltaResponse {
        version: record.version,
        delta_log_path: record.delta_log_path,
    }
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn validate_uuidv7(key: &str) -> Result<()> {
    let uuid = Uuid::parse_str(key)
        .map_err(|_| DeltaError::bad_request("Idempotency-Key must be a valid UUID"))?;
    if uuid.get_version_num() != 7 {
        return Err(DeltaError::bad_request(
            "Idempotency-Key must be UUIDv7 (RFC 9562)",
        ));
    }
    if uuid.to_string() != key {
        return Err(DeltaError::bad_request(
            "Idempotency-Key must be a canonical lowercase UUID string",
        ));
    }
    Ok(())
}

mod root_migration;

pub use root_migration::{
    DigestResolution, InflightMigration, InflightResolution, MAX_ROOT_MIGRATION_VERSIONS,
    RootMigrationError, RootMigrationOptions, RootMigrationOutcome, RootMigrationReport,
};
