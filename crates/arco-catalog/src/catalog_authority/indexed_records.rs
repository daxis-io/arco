//! The rows that only the indexed adapter writes: names, guards, receipts and
//! audit rows.
//!
//! `docs/spec/indexed-catalog-format-v1.md`, sections 5 and 11, fixes their keys
//! and encodings. The object rows keep the codec that `control/v1` uses.
//!
//! A [`Request`] is frozen once and then staged by every attempt. All other
//! input of a record comes from the open command of the transaction, so a
//! record never depends on what a later command does.
use std::sync::OnceLock;

use arco_indexed_state::{Authority, Error, PointTxn, RecordDigest, Token};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::{RawValue, to_raw_value};

use super::{
    Bytes, CATALOG_RECEIPT_RETENTION_MS, Catalog, CatalogError, DateTime, FormatCapabilityMarkerV1,
    NAME_INDEX_KEY_TAG, RECORD_VERSION, Result, Schema, ScopedStorage, Ulid, Utc, Uuid,
    WriteIdentity, decode_json, encode_json, idempotency_conflict, serialization_error,
    validate_uuidv7,
};
use crate::authz::enforce::{
    AccessRequest, CatalogAuthorizer, CatalogCaller, DecisionMode, Verdict,
};
use crate::authz::formats::{FormatAccess, FormatGate, load_required_format_gate};

/// `identity` of an audit row on an unbound legacy pilot. A server that
/// still writes it must not become the default.
const UNCHECKED_IDENTITY: &str = "unchecked";

const MAX_PRINCIPAL: usize = 256;
const MAX_SECURABLE: usize = 138;
const MAX_EVENT_ID: usize = 128;
const MAX_LABEL: usize = 64;
const MAX_CODE: usize = 32;

/// How long after its timestamp a key can start new work. This is one hour less
/// than receipts are kept, to allow for clock differences.
const KEY_WINDOW_MS: i64 = CATALOG_RECEIPT_RETENTION_MS - 60 * 60 * 1000;
/// How far ahead of the server clock a key's timestamp may be.
const KEY_FUTURE_MS: i64 = 5 * 60 * 1000;

#[cfg(test)]
tokio::task_local! {
    pub(super) static KEY_WINDOW_NOW_MS: i64;
}

pub fn engine_error(error: Error) -> CatalogError {
    match error {
        Error::Storage(source) => source.into(),
        Error::Conflict => CatalogError::CasFailed {
            message: "indexed HEAD changed".into(),
        },
        Error::Limit(_) => CatalogError::Validation {
            message: "catalog record exceeds the indexed value limit".into(),
        },
        Error::Backpressure(message) => CatalogError::MaintenanceBackpressure {
            message: message.into(),
        },
        Error::Invalid("point absence precondition") => CatalogError::PreconditionFailed {
            message: "indexed point must be absent".into(),
        },
        other => CatalogError::storage(other),
    }
}

pub(super) fn unsupported_marker() -> CatalogError {
    CatalogError::UnsupportedAuthorityFormat {
        message: "indexed catalog commands require an active format marker".into(),
    }
}

/// Checks that the caller belongs to this metastore and that its format marker
/// is active.
pub(super) async fn check_caller(
    storage: &ScopedStorage,
    active_marker: &OnceLock<Box<FormatCapabilityMarkerV1>>,
    caller: &CatalogCaller,
) -> Result<()> {
    let gate = if let Some(marker) = active_marker.get() {
        FormatGate::Active(marker.clone())
    } else {
        let gate = load_required_format_gate(storage, FormatAccess::Write).await?;
        if let FormatGate::Active(marker) = &gate {
            let _ = active_marker.set(marker.clone());
        }
        gate
    };
    let identity = WriteIdentity::resolve_with(storage.scope(), Some(caller), || {
        std::future::ready(Ok(gate))
    })
    .await?;
    if identity.writes_new_formats() {
        Ok(())
    } else {
        Err(unsupported_marker())
    }
}

/// Decodes one row of version 1 that has exactly the bytes this server writes.
fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8], label: &str) -> Result<T> {
    #[derive(Deserialize)]
    struct Version {
        version: u32,
    }
    let Version { version } = decode_json(bytes, label)?;
    if version != RECORD_VERSION {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!("unsupported {label} version {version}"),
        });
    }
    let row: T = decode_json(bytes, label)?;
    if encode_json(&row, label)? != bytes {
        return Err(CatalogError::InvariantViolation {
            message: format!("{label} is not in its canonical form"),
        });
    }
    Ok(row)
}

/// Refuses strings above their limit, which applies to the JSON encoding
/// without quotes. Every other string of a record has a fixed short form.
fn check_lengths(fields: &[(&str, &str, usize)]) -> Result<()> {
    for (label, value, limit) in fields {
        let encoded = serde_json::to_string(value).map_err(|error| serialization_error(&error))?;
        if encoded.len() - 2 > *limit {
            return Err(CatalogError::Validation {
                message: format!("{label} is longer than {limit} bytes"),
            });
        }
    }
    Ok(())
}

// ============================================================================
// Names
// ============================================================================

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NameRow {
    version: u32,
    id: String,
}

/// The stored value of a catalog-tree row whose shared encoding is `value`. Only
/// a name row differs: `control/v1` stores the bare ID there.
pub(super) fn to_stored(key: &[u8], value: Bytes) -> Result<Bytes> {
    if key.first() != Some(&NAME_INDEX_KEY_TAG) {
        return Ok(value);
    }
    let id = String::from_utf8(value.to_vec()).map_err(|_| CatalogError::InvariantViolation {
        message: "a name must point to a UTF-8 ID".into(),
    })?;
    encode_json(
        &NameRow {
            version: RECORD_VERSION,
            id,
        },
        "name row",
    )
}

/// The inverse of [`to_stored`].
pub(super) fn from_stored(key: &[u8], value: Vec<u8>) -> Result<Bytes> {
    if key.first() != Some(&NAME_INDEX_KEY_TAG) {
        return Ok(value.into());
    }
    Ok(decode::<NameRow>(&value, "name row")?.id.into())
}

// ============================================================================
// Guards
// ============================================================================

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GuardState {
    Active,
    Dropped,
    Released,
}

/// The current owner and state of a catalog or a schema. It outlives the row.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Guard {
    version: u32,
    owner: String,
    state: GuardState,
}

/// `None` for an ID that no records key can hold.
fn guard_key(kind: u8, id: &str) -> Option<String> {
    let valid = (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    valid.then(|| format!("guard/{kind}/{id}"))
}

/// The key and value of the guard that a create writes.
pub(super) fn new_guard(kind: u8, id: &str, owner: &str) -> Result<(String, Bytes)> {
    let key = guard_key(kind, id).ok_or_else(|| CatalogError::Validation {
        message: "an object ID has 1 to 128 characters from A-Za-z0-9._-".into(),
    })?;
    let guard = Guard {
        version: RECORD_VERSION,
        owner: owner.into(),
        state: GuardState::Active,
    };
    Ok((key, encode_json(&guard, "object guard")?))
}

pub(super) async fn stage_guard(txn: &mut PointTxn, kind: u8, id: &str, owner: &str) -> Result<()> {
    let (key, value) = new_guard(kind, id, owner)?;
    put_new(txn, &key, value, None).await
}

/// The owner of an object that is in use now, from the records tree of the
/// pinned HEAD. `None` means that nobody may use the object.
pub(super) async fn current_owner(
    txn: &mut PointTxn,
    kind: u8,
    id: &str,
) -> Result<Option<String>> {
    let stored = match guard_key(kind, id) {
        Some(key) => txn.get(&key).await.map_err(engine_error)?,
        None => None,
    };
    let Some((bytes, _)) = stored else {
        tracing::warn!(kind, id, "a catalog object has no guard");
        return Ok(None);
    };
    let guard: Guard = decode(&bytes, "object guard")?;
    Ok((guard.state == GuardState::Active).then_some(guard.owner))
}

// ============================================================================
// Requests and their receipts
// ============================================================================

/// One request, frozen before its first attempt.
pub(super) struct Request {
    pub(super) identity_revision: Option<u64>,
    pub(super) family: &'static str,
    /// Covers the family and every input. It has neither the caller nor the key.
    pub(super) digest: String,
    pub(super) operation_id: Uuid,
    pub(super) key: Option<Uuid>,
    pub(super) principal: String,
    pub(super) principal_digest: String,
    /// The server-issued ID of the request that wrote the audit row.
    pub(super) record_id: String,
    pub(super) occurred_at_ms: i64,
}

impl Request {
    /// `input` holds what the caller asked for, with its fields in ascending
    /// order and without those that are absent.
    pub(super) fn freeze(
        authority: &Authority,
        family: &'static str,
        input: &impl Serialize,
        caller: &CatalogCaller,
        key: Option<&str>,
    ) -> Result<Self> {
        #[derive(Serialize)]
        struct Digested<'a, T> {
            family: &'a str,
            input: &'a T,
        }
        let principal = caller.principal_id();
        check_lengths(&[("the principal ID", principal, MAX_PRINCIPAL)])?;
        let key =
            key.map(validate_uuidv7)
                .transpose()
                .map_err(|error| CatalogError::Validation {
                    message: error.to_string(),
                })?;
        let operation_id = match key {
            Some(key) => operation_id(authority, key, principal)?,
            None => Uuid::new_v4(),
        };
        let digested = encode_json(&Digested { family, input }, "request")?;
        Ok(Self {
            identity_revision: None,
            family,
            digest: authority.record_digest(RecordDigest::Request, &digested),
            operation_id,
            key,
            principal: principal.into(),
            principal_digest: authority
                .record_digest(RecordDigest::Principal, principal.as_bytes()),
            record_id: caller.request_record_id().into(),
            occurred_at_ms: Utc::now().timestamp_millis(),
        })
    }

    fn is_answered_by(&self, receipt: &Receipt) -> bool {
        let asked = (self.family, self.digest.as_str());
        asked == (receipt.family.as_str(), receipt.request_digest.as_str())
    }

    /// The row that only this caller's requests with this key use.
    fn receipt_key(&self) -> Option<String> {
        self.key
            .map(|key| format!("receipt/{}/{}", key.simple(), self.principal_digest))
    }

    /// Finds the receipt of this caller's key in the pinned revision. The caller
    /// must be authorized before it learns anything about it, also an error.
    pub(super) async fn original(&self, txn: &mut PointTxn) -> Result<Option<Original>> {
        let Some(key) = self.receipt_key() else {
            return Ok(None);
        };
        let Some((bytes, generation)) = txn.get(&key).await.map_err(engine_error)? else {
            return Ok(None);
        };
        let receipt: Receipt = decode(&bytes, "receipt")?;
        if Some(receipt.key) != self.key || receipt.principal != self.principal {
            return Err(CatalogError::InvariantViolation {
                message: "a receipt does not belong to its key".into(),
            });
        }
        if generation.is_none()
            && (receipt.commit_id != txn.logical_id()
                || receipt.revision != txn.revision()
                || receipt.command >= txn.command()
                || receipt.restore_generation != txn.restore_generation())
        {
            return Err(CatalogError::InvariantViolation {
                message: "staged receipt has no preceding command".into(),
            });
        }
        Ok(Some(Original {
            answers: self.is_answered_by(&receipt),
            receipt,
            staged: generation.is_none(),
        }))
    }

    /// Refuses a key without a receipt whose result may be gone.
    pub(super) fn check_key_window(&self) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        #[cfg(test)]
        let now = KEY_WINDOW_NOW_MS.try_with(|time| *time).unwrap_or(now);
        if self.key.is_none_or(|key| key_starts_new_work(key, now)) {
            return Ok(());
        }
        Err(CatalogError::OutcomeUnavailable {
            message: "this Idempotency-Key has no stored result and its time is outside the \
                      retry window; use a new key for a new request"
                .into(),
        })
    }

    /// Stages the receipt, if there is a key, and the audit row of the open
    /// command. `target` is the immutable object that the decision was made on.
    pub(super) async fn stage_records(
        &self,
        txn: &mut PointTxn,
        target: &str,
        answer: &Answer,
        allow: &Allow,
    ) -> Result<()> {
        let source = Source::open(txn);
        if let Some((key, value, expiry)) = self.receipt_row(&source, target, answer)? {
            put_new(txn, &key, value, Some(expiry)).await?;
        }
        let (key, value) = self.audit_row(&source, allow)?;
        put_new(txn, &key, value, None).await
    }

    pub(super) fn receipt_row(
        &self,
        source: &Source,
        target: &str,
        answer: &Answer,
    ) -> Result<Option<(String, Bytes, i64)>> {
        let (Some(key), Some(row_key)) = (self.key, self.receipt_key()) else {
            return Ok(None);
        };
        check_lengths(&[
            ("the target", target, MAX_SECURABLE),
            ("the operation family", self.family, MAX_LABEL),
            ("the result type", answer.kind, MAX_LABEL),
        ])?;
        let replayable_until_ms = self
            .occurred_at_ms
            .saturating_add(CATALOG_RECEIPT_RETENTION_MS);
        let receipt = Receipt {
            version: RECORD_VERSION,
            key,
            principal: self.principal.clone(),
            family: self.family.into(),
            request_digest: self.digest.clone(),
            commit_id: source.commit_id.clone(),
            revision: source.revision,
            command: source.command,
            restore_generation: source.restore_generation,
            target: target.into(),
            replayable_until_ms,
            result: StoredResult {
                kind: answer.kind.into(),
                body: Some(answer.body.clone()),
            },
        };
        let value = encode_json(&receipt, "receipt")?;
        Ok(Some((row_key, value, replayable_until_ms)))
    }

    pub(super) fn audit_row(&self, source: &Source, allow: &Allow) -> Result<(String, Bytes)> {
        let decision = &allow.decision;
        check_lengths(&[
            ("the operation family", self.family, MAX_LABEL),
            ("the request ID", &self.record_id, MAX_LABEL),
            (
                "the permission event ID",
                &allow.permissions.event_id,
                MAX_EVENT_ID,
            ),
            ("the securable", &decision.securable, MAX_SECURABLE),
            ("the privilege", &decision.privilege, MAX_CODE),
            ("the allow path", &decision.allow_via, MAX_CODE),
            ("the decision reason", &decision.reason, MAX_LABEL),
        ])?;
        let identity = self.identity_revision.map(|revision| revision.to_string());
        let row = AuditRow {
            version: RECORD_VERSION,
            commit_id: &source.commit_id,
            revision: source.revision,
            command: source.command,
            restore_generation: source.restore_generation,
            receipt: self.key,
            operation_id: self.operation_id,
            principal: &self.principal,
            family: self.family,
            request_id: &self.record_id,
            request_digest: &self.digest,
            occurred_at_ms: self.occurred_at_ms,
            identity: identity.as_deref().unwrap_or(UNCHECKED_IDENTITY),
            permissions: &allow.permissions,
            decisions: [decision],
        };
        let key = format!("audit/{:020}/{:02}", source.revision, source.command);
        Ok((key, encode_json(&row, "audit row")?))
    }
}

/// All attempts of one caller with one key have the same operation ID. Another
/// caller with that key has another one.
pub fn operation_id(authority: &Authority, key: Uuid, principal: &str) -> Result<Uuid> {
    let identity = encode_json(&(key, principal), "operation identity")?;
    let digest = authority.record_digest(RecordDigest::Operation, &identity);
    let mut bytes = [0; 16];
    hex::decode_to_slice(digest.get(..32).unwrap_or_default(), &mut bytes).map_err(|error| {
        CatalogError::InvariantViolation {
            message: format!("operation digest: {error}"),
        }
    })?;
    Ok(uuid::Builder::from_custom_bytes(bytes).into_uuid())
}

/// Whether a `UUIDv7` key without a receipt may still start new work.
pub fn key_starts_new_work(key: Uuid, now_ms: i64) -> bool {
    let created_ms = key
        .get_timestamp()
        .map(|time| time.to_unix())
        .and_then(|(seconds, nanos)| {
            i64::try_from(seconds)
                .ok()?
                .checked_mul(1000)?
                .checked_add(i64::from(nanos / 1_000_000))
        });
    created_ms.is_some_and(|created| {
        created >= now_ms - KEY_WINDOW_MS && created <= now_ms + KEY_FUTURE_MS
    })
}

/// The place of a command in the history. It is known before publication.
pub(super) struct Source {
    pub(super) commit_id: String,
    pub(super) revision: u64,
    pub(super) command: u8,
    pub(super) restore_generation: u64,
}

impl Source {
    /// The open command of `txn`.
    pub(super) fn open(txn: &PointTxn) -> Self {
        Self {
            commit_id: txn.logical_id().into(),
            revision: txn.revision(),
            command: txn.command(),
            restore_generation: txn.restore_generation(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u32,
    key: Uuid,
    principal: String,
    family: String,
    request_digest: String,
    commit_id: String,
    revision: u64,
    command: u8,
    restore_generation: u64,
    target: String,
    replayable_until_ms: i64,
    result: StoredResult,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredResult {
    #[serde(rename = "type")]
    kind: String,
    body: Option<Box<RawValue>>,
}

/// A receipt found for the key of a request.
pub(super) struct Original {
    /// Whether it is the receipt of the same request.
    answers: bool,
    receipt: Receipt,
    /// An earlier command in this group has no selected token yet.
    staged: bool,
}

impl Original {
    /// The object on which a replay is authorized. There is none if the key was
    /// used for another request: that one is authorized like a new request.
    pub(super) fn replay_target(&self) -> Option<&str> {
        self.answers.then_some(self.receipt.target.as_str())
    }

    /// The stored bytes of the first answer. The caller must be authorized.
    pub(super) async fn answer(
        self,
        txn: &mut PointTxn,
        kind: &str,
    ) -> Result<(Option<Token>, Box<RawValue>)> {
        if !self.answers {
            return Err(idempotency_conflict());
        }
        // Proving retained history is private work for an authorized replay.
        let revision = if self.staged {
            None
        } else {
            Some(
                txn.source_token(&self.receipt.commit_id, self.receipt.revision)
                    .await
                    .map_err(engine_error)?,
            )
        };
        let body = self
            .receipt
            .result
            .body
            .filter(|body| self.receipt.result.kind == kind && body.get().starts_with('{'))
            .ok_or_else(|| CatalogError::UnsupportedAuthorityFormat {
                message: "this server cannot return the stored result".into(),
            })?;
        Ok((revision, body))
    }
}

// ============================================================================
// Decisions and audit rows
// ============================================================================

#[derive(Serialize)]
struct AuditRow<'a> {
    version: u32,
    commit_id: &'a str,
    revision: u64,
    command: u8,
    restore_generation: u64,
    receipt: Option<Uuid>,
    operation_id: Uuid,
    principal: &'a str,
    family: &'a str,
    request_id: &'a str,
    request_digest: &'a str,
    occurred_at_ms: i64,
    identity: &'a str,
    permissions: &'a Permissions,
    decisions: [&'a Decision; 1],
}

/// The ledger prefix that a decision used.
#[derive(Serialize)]
pub(super) struct Permissions {
    pub(super) sequence: u64,
    pub(super) event_id: String,
}

#[derive(Serialize)]
pub(super) struct Decision {
    pub(super) id: String,
    pub(super) at_ms: i64,
    pub(super) securable: String,
    pub(super) privilege: String,
    pub(super) allow_via: String,
    pub(super) reason: String,
}

/// An allow decision with its evidence. A refusal has no such value, so nothing
/// can be staged for it.
pub(super) struct Allow {
    pub(super) permissions: Permissions,
    pub(super) decision: Decision,
}

impl Allow {
    /// Decides one attempt. Returns nothing when it is refused, or when the
    /// permissions do not say which ledger prefix they come from.
    pub(super) fn decide(
        authorizer: &CatalogAuthorizer,
        caller: &CatalogCaller,
        request: &AccessRequest<'_>,
        securable: &str,
        privilege: &str,
    ) -> Option<Self> {
        if authorizer.mode() != DecisionMode::Enforce {
            return None;
        }
        let decision = authorizer.authorize(caller, request);
        let Verdict::Allow(allow_via) = decision.verdict() else {
            return None;
        };
        Some(Self {
            permissions: Permissions {
                sequence: authorizer.view().sequence()?,
                event_id: decision.evidence()?.permission_watermark().into(),
            },
            decision: Decision {
                id: Ulid::new().to_string(),
                at_ms: Utc::now().timestamp_millis(),
                securable: securable.into(),
                privilege: privilege.into(),
                allow_via: allow_via.as_str().into(),
                reason: "requirements_satisfied".into(),
            },
        })
    }
}

/// Stages a cell that must not exist yet.
async fn put_new(txn: &mut PointTxn, key: &str, value: Bytes, expiry: Option<i64>) -> Result<()> {
    txn.assert_absent(key).await.map_err(engine_error)?;
    match expiry {
        Some(expiry) => txn.put_with_expiry(key, value.to_vec(), expiry).await,
        None => txn.put(key, value.to_vec()).await,
    }
    .map_err(engine_error)
}

// ============================================================================
// Answers
// ============================================================================

/// A complete response, frozen before its command is published.
pub(super) struct Answer {
    /// Names the encoding of `body`, with its version.
    pub(super) kind: &'static str,
    pub(super) body: Box<RawValue>,
}

impl Answer {
    pub(super) fn catalog(body: &CatalogBody) -> Result<Self> {
        Self::new(CatalogBody::TYPE, body)
    }

    pub(super) fn schema(body: &SchemaBody) -> Result<Self> {
        Self::new(SchemaBody::TYPE, body)
    }

    fn new(kind: &'static str, body: &impl Serialize) -> Result<Self> {
        let body = to_raw_value(body).map_err(|error| serialization_error(&error))?;
        Ok(Self { kind, body })
    }
}

/// A catalog as the API returns it. Receipts store it as `catalog.v1`, so a
/// change of these fields needs a new type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogBody {
    /// Immutable ID.
    pub id: String,
    /// Name.
    pub name: String,
    /// Comment, left out if there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Creation time (ISO 8601).
    pub created_at: String,
    /// Time of the last change (ISO 8601).
    pub updated_at: String,
}

impl CatalogBody {
    pub(super) const TYPE: &'static str = "catalog.v1";

    pub(super) fn new(catalog: Catalog) -> Result<Self> {
        Ok(Self {
            id: catalog.id,
            name: catalog.name,
            description: catalog.description,
            created_at: timestamp(catalog.created_at)?,
            updated_at: timestamp(catalog.updated_at)?,
        })
    }
}

/// A schema as the API returns it. Receipts store it as `schema.v1`, so a
/// change of these fields needs a new type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaBody {
    /// Immutable ID.
    pub id: String,
    /// Name of the parent catalog in the request.
    pub catalog: String,
    /// Name.
    pub name: String,
    /// Comment, left out if there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Creation time (ISO 8601).
    pub created_at: String,
    /// Time of the last change (ISO 8601).
    pub updated_at: String,
}

impl SchemaBody {
    pub(super) const TYPE: &'static str = "schema.v1";

    pub(super) fn new(catalog: &str, schema: Schema) -> Result<Self> {
        Ok(Self {
            id: schema.id,
            catalog: catalog.into(),
            name: schema.name,
            description: schema.description,
            created_at: timestamp(schema.created_at)?,
            updated_at: timestamp(schema.updated_at)?,
        })
    }
}

fn timestamp(ms: i64) -> Result<String> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|time| time.to_rfc3339())
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: "a stored time is out of range".into(),
        })
}

#[cfg(test)]
mod tests;
