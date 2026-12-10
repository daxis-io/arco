//! Owner append groups share one reservation, log and finalization.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    CommitDeltaRequest, CommitDeltaResponse, DeltaCommitCoordinator, DeltaCommitIdempotencyRecord,
    DeltaError, InflightCommit, Result, request_hash, response_from_idempotency_record, sha256_hex,
    validate_uuidv7,
};
use arco_core::storage::{StorageBackend as _, WritePrecondition, WriteResult};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Maximum number of distinct events and callers in one owner append group.
pub const MAX_OWNER_APPEND_EVENTS: usize = 8;
const MAX_OWNER_APPEND_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct OwnerAppendBatch {
    event_ids: Vec<Uuid>,
    log_sha256: String,
}

impl OwnerAppendBatch {
    fn from_log(event_ids: Vec<Uuid>, log: &[u8]) -> Result<Self> {
        owner_actions(&event_ids, log)?;
        Ok(Self {
            event_ids,
            log_sha256: sha256_hex(log),
        })
    }

    pub(super) fn verify_log(&self, log: &[u8]) -> Result<()> {
        owner_actions(&self.event_ids, log)?;
        if self.log_sha256 != sha256_hex(log) {
            return Err(DeltaError::conflict(
                "reserved owner append batch log changed",
            ));
        }
        Ok(())
    }
}

impl DeltaCommitCoordinator {
    /// Publishes owner-prepared, single-line Delta actions in one finalized log.
    /// Returns each event's original receipt on replay, even in a different group.
    ///
    /// # Errors
    ///
    /// Rejects invalid actions, different bodies for an event ID, and storage or
    /// publication failures. The caller must durably prepare referenced data first.
    pub async fn commit_owner_appends(
        &self,
        appends: &[(Uuid, Bytes)],
        now: DateTime<Utc>,
    ) -> Result<BTreeMap<Uuid, CommitDeltaResponse>> {
        let events = admit_appends(appends)?;
        'retry: for _ in 0..self.config.max_cas_retries {
            let (mut state, _) = self.load_state().await?;
            if state.table_root.is_none() {
                self.ensure_root_authority().await?;
                (state, _) = self.load_state().await?;
            }
            self.require_bound_root(&state)?;
            // A reservation accepts this exact read version. Competing commits
            // that finalize during receipt lookup force another lookup.
            let read_version = state.core.latest_version;
            let mut completed = BTreeMap::new();
            let mut event_ids = Vec::new();
            let mut log = Vec::new();
            for (&id, payload) in &events {
                let key = id.to_string();
                if let Some(record) = self.read_idempotency_record(&key).await? {
                    if record.version > read_version {
                        self.recover_inflight(now).await?;
                        continue 'retry;
                    }
                    self.verify_owner_replay(&record, &key, payload).await?;
                    completed.insert(id, response_from_idempotency_record(record));
                } else {
                    event_ids.push(id);
                    log.extend_from_slice(payload);
                }
            }
            if event_ids.is_empty() {
                return Ok(completed);
            }
            if let Some(inflight) = &state.core.inflight {
                if self.recover_inflight(now).await?.is_some() || state.owner_append_batch.is_some()
                {
                    continue;
                }
                // A request can still be resuming a singleton reserved by an older binary.
                if let Some(payload) = Uuid::parse_str(&inflight.commit_id)
                    .ok()
                    .and_then(|id| events.get(&id))
                {
                    self.commit_owner_append(&inflight.commit_id, (*payload).clone(), now)
                        .await?;
                    continue;
                }
                return Err(DeltaError::conflict(
                    "delta commit already reserved; retry later",
                ));
            }

            let batch = OwnerAppendBatch::from_log(event_ids, &log)?;
            let payload = Bytes::from(log);
            let idempotency_key = Uuid::now_v7().to_string();
            let staged_path = self.owner_batch_staged_path(&idempotency_key);
            let WriteResult::Success {
                version: staged_version,
            } = self
                .storage
                .put_raw(
                    &staged_path,
                    payload.clone(),
                    WritePrecondition::DoesNotExist,
                )
                .await?
            else {
                return Err(DeltaError::conflict(
                    "owner batch staging path already exists",
                ));
            };
            let request = CommitDeltaRequest {
                read_version,
                staged_path,
                staged_version,
                idempotency_key,
            };
            let reserved = match self
                .reserve_or_resume_inflight(&request, &payload, now, Some(&batch))
                .await
            {
                Ok(reserved) => reserved,
                Err(DeltaError::Conflict { .. }) => continue,
                Err(err) => return Err(err),
            };
            let response = CommitDeltaResponse {
                version: reserved.version,
                delta_log_path: self.paths.delta_log_json(reserved.version)?,
            };
            self.materialize_log(&response.delta_log_path, &payload)
                .await?;
            self.write_owner_receipts(&batch, &payload, &response, now)
                .await?;
            self.finalize_inflight(&request.idempotency_key, response.version)
                .await?;
            completed.extend(batch.event_ids.into_iter().map(|id| (id, response.clone())));
            return Ok(completed);
        }
        Err(DeltaError::conflict(
            "failed to reserve owner append batch after retries",
        ))
    }

    fn owner_batch_staged_path(&self, key: &str) -> String {
        // Coordinators that only understand singleton receipts reject this staging path.
        format!(
            "delta/staging/owner-batches/{}/{key}.json",
            self.paths.table_id()
        )
    }

    pub(super) fn validate_owner_batch_staging(&self, inflight: &InflightCommit) -> Result<()> {
        validate_uuidv7(&inflight.commit_id)?;
        if inflight.staged_path != self.owner_batch_staged_path(&inflight.commit_id) {
            return Err(DeltaError::conflict(
                "owner append batch staging path changed",
            ));
        }
        Ok(())
    }

    /// Verifies the complete log and each event's receipt in log order.
    ///
    /// # Errors
    ///
    /// Fails if a receipt is missing or the log's membership or bytes changed.
    pub async fn verify_owner_appends(
        &self,
        event_ids: &[Uuid],
        version: i64,
        log: &[u8],
    ) -> Result<()> {
        let digest = sha256_hex(log);
        for (id, payload) in event_ids.iter().zip(owner_actions(event_ids, log)?) {
            let key = id.to_string();
            let record = self
                .read_idempotency_record(&key)
                .await?
                .ok_or_else(|| DeltaError::conflict("owner append receipt is absent"))?;
            self.verify_owner_receipt(&record, &key, version, payload)?;
            match record.owner_log_sha256.as_deref() {
                Some(value) if value == digest => {}
                None if event_ids.len() == 1 => {}
                _ => return Err(DeltaError::conflict("owner append log membership changed")),
            }
        }
        Ok(())
    }

    async fn verify_owner_replay(
        &self,
        receipt: &DeltaCommitIdempotencyRecord,
        key: &str,
        payload: &[u8],
    ) -> Result<()> {
        self.verify_owner_receipt(receipt, key, receipt.version, payload)?;
        let Some(digest) = &receipt.owner_log_sha256 else {
            return self
                .require_materialized_log(&receipt.delta_log_path, payload)
                .await;
        };
        let probe_end = MAX_OWNER_APPEND_BYTES as u64 + 1;
        let log = self
            .log_storage
            .get_range(&receipt.delta_log_path, 0..probe_end)
            .await?;
        if log.len() > MAX_OWNER_APPEND_BYTES
            || &sha256_hex(&log) != digest
            || !log
                .split_inclusive(|byte| *byte == b'\n')
                .any(|action| action == payload)
        {
            return Err(DeltaError::conflict("owner append log identity changed"));
        }
        Ok(())
    }

    fn verify_owner_receipt(
        &self,
        receipt: &DeltaCommitIdempotencyRecord,
        key: &str,
        version: i64,
        payload: &[u8],
    ) -> Result<()> {
        let expected = request_hash(
            key,
            version.saturating_sub(1),
            &self.paths.staging_payload(key),
            payload,
        )?;
        if receipt.idempotency_key != key
            || receipt.idempotency_key_hash != sha256_hex(key.as_bytes())
            || receipt.version != version
            || receipt.delta_log_path != self.paths.delta_log_json(version)?
            || receipt.request_hash != expected
        {
            return Err(DeltaError::conflict("owner append log identity changed"));
        }
        Ok(())
    }

    pub(super) async fn write_owner_receipts(
        &self,
        batch: &OwnerAppendBatch,
        log: &[u8],
        response: &CommitDeltaResponse,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let actions = owner_actions(&batch.event_ids, log)?;
        for (id, action) in batch.event_ids.iter().zip(actions) {
            let key = id.to_string();
            let hash = request_hash(
                &key,
                response.version.saturating_sub(1),
                &self.paths.staging_payload(&key),
                action,
            )?;
            let mut receipt = DeltaCommitIdempotencyRecord::new(&key, &hash, None, response, now);
            receipt.owner_log_sha256 = Some(batch.log_sha256.clone());
            if matches!(
                self.put_idempotency_record(&receipt).await?,
                WriteResult::PreconditionFailed { .. }
            ) {
                let existing = self
                    .read_idempotency_record(&key)
                    .await?
                    .ok_or_else(|| DeltaError::conflict("owner append receipt disappeared"))?;
                self.verify_owner_receipt(&existing, &key, response.version, action)?;
                if existing.owner_log_sha256 != receipt.owner_log_sha256 {
                    return Err(DeltaError::conflict(
                        "owner append receipt membership changed",
                    ));
                }
            }
        }
        Ok(())
    }
}

fn admit_appends(appends: &[(Uuid, Bytes)]) -> Result<BTreeMap<Uuid, &Bytes>> {
    if !(1..=MAX_OWNER_APPEND_EVENTS).contains(&appends.len()) {
        return Err(DeltaError::bad_request("owner append batch size invalid"));
    }
    let mut events = BTreeMap::new();
    for (id, payload) in appends {
        if id.get_version_num() != 7
            || payload.len() > MAX_OWNER_APPEND_BYTES
            || payload
                .strip_suffix(b"\n")
                .is_none_or(|line| line.is_empty() || line.contains(&b'\n'))
        {
            return Err(DeltaError::bad_request(
                "owner append must be a single log action",
            ));
        }
        if events
            .insert(*id, payload)
            .is_some_and(|previous| previous != payload)
        {
            return Err(DeltaError::conflict("owner append event ID reused"));
        }
    }
    Ok(events)
}

fn owner_actions<'a>(ids: &[Uuid], log: &'a [u8]) -> Result<Vec<&'a [u8]>> {
    if !(1..=MAX_OWNER_APPEND_EVENTS).contains(&ids.len())
        || log.len() > MAX_OWNER_APPEND_BYTES
        || !log.ends_with(b"\n")
        || ids.iter().any(|id| id.get_version_num() != 7)
        || ids.iter().collect::<BTreeSet<_>>().len() != ids.len()
    {
        return Err(DeltaError::conflict("invalid owner append membership"));
    }
    let actions: Vec<_> = log
        .split_inclusive(|byte| *byte == b'\n')
        .take(MAX_OWNER_APPEND_EVENTS + 1)
        .collect();
    if actions.len() != ids.len() || actions.iter().any(|line| line.len() <= 1) {
        return Err(DeltaError::conflict("invalid owner append log"));
    }
    Ok(actions)
}
