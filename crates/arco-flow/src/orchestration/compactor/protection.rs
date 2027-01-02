//! Stored formats of a protected push workspace, and who may read them.
//!
//! A protected workspace is decided once, by a create-only reservation with
//! other content than an ordinary one. Its pending pointer, every selected
//! pointer and every manifest repeat the reservation's origin ID. The pointer
//! also holds a history ID, which changes when a lost pointer is restored.
//!
//! [`WorkspaceMode`] says whether a component serves protected workspaces. No
//! released build can choose that, so it refuses a valid protected form as
//! firmly as a damaged one. Paths that do not pass a mode refuse too.
//!
//! A component in protected mode refuses every effect in any other workspace.
//! [`Admission`] is its proof that the stored forms agree.
//!
//! Every form is canonical JSON with no unknown fields. Its version is checked
//! first, because nothing else in an unknown version has a meaning.

#[cfg(test)]
pub(in crate::orchestration) mod fixtures;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod workspace_tests;

use arco_core::ScopedStorage;
use arco_core::canonical_json::to_canonical_bytes;
use serde::de::{DeserializeOwned, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use ulid::Ulid;

use super::manifest::{
    OrchestrationManifest, OrchestrationManifestPointer, manifest_supports, parse_manifest_id,
};
use super::pointer::LogicalPointer;
use crate::error::{
    Error, PROTECTED_STATE_DAMAGED, PROTECTED_WORKSPACE, Result, WORKSPACE_REQUIRES_RECREATION,
};
use crate::orchestration::LedgerWriter;
use crate::orchestration::events::OrchestrationEvent;
use crate::orchestration::fold_capabilities::{COMPLETION_RECORD_V1, LEASE_EXPIRY_V1};
use crate::paths::orchestration_manifest_snapshot_path;

/// Content of the reservation of an ordinary workspace.
pub(super) const ORDINARY_RESERVATION: &[u8] = b"v1";

const RESERVATION_VERSION: u64 = 2;
const POINTER_VERSION: u64 = 1;
const PROTECTED_MODE: &str = "protected";
const PENDING_V1: &str = "pending-v1";
const PENDING_V2: &str = "pending-v2";
const PENDING_PREFIX: &str = "pending-v";

/// Whether a component serves protected workspaces or ordinary ones.
///
/// It is set when the component is built. Stored data never selects it: an old
/// pointer could otherwise switch the protection off. Only unit tests can build
/// the protected mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::orchestration) struct WorkspaceMode {
    protected: bool,
}

impl WorkspaceMode {
    /// Serves ordinary workspaces, and refuses every protected form.
    pub(in crate::orchestration) const UNPROTECTED: Self = Self { protected: false };
    /// Serves protected workspaces, and refuses effects in every other one.
    #[cfg(test)]
    pub(in crate::orchestration) const PROTECTED: Self = Self { protected: true };

    pub(in crate::orchestration) const fn is_protected(self) -> bool {
        self.protected
    }
}

/// The IDs that every publication copies from the pointer before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::orchestration) struct ProtectedIds {
    /// Equal to the origin in the reservation and in every manifest.
    pub(in crate::orchestration) origin_id: Ulid,
    /// Only in the pointer. A restore of a lost pointer changes it.
    pub(super) history_id: Ulid,
}

/// Proof that a component may cause effects in its workspace.
///
/// It holds the storage that was judged, and appends only there. So no caller
/// can use it for another workspace, root or bucket.
///
/// For an ordinary workspace it proves nothing, as before: taking it reads no
/// storage.
#[must_use]
pub(in crate::orchestration) struct Admission {
    workspace: WorkspaceMode,
    storage: ScopedStorage,
}

impl Admission {
    pub(super) const fn new(workspace: WorkspaceMode, storage: ScopedStorage) -> Self {
        Self { workspace, storage }
    }

    /// Appends a batch to the workspace that was admitted. The caller still holds
    /// the compaction lock under which it took this admission.
    ///
    /// This is the only way to append to a protected workspace.
    ///
    /// # Errors
    ///
    /// Returns the first error encountered while writing the batch.
    pub(in crate::orchestration) async fn append(
        &self,
        events: Vec<OrchestrationEvent>,
    ) -> Result<()> {
        let ledger = LedgerWriter::new(self.storage.clone());
        ledger.append_all(events).await
    }

    /// The capabilities that each compaction request must name.
    pub(in crate::orchestration) fn required_capabilities(&self) -> BTreeSet<String> {
        if self.workspace.is_protected() {
            protected_capabilities()
        } else {
            BTreeSet::new()
        }
    }
}

/// What every manifest of a protected workspace must record.
pub(super) fn protected_capabilities() -> BTreeSet<String> {
    BTreeSet::from([COMPLETION_RECORD_V1.into(), LEASE_EXPIRY_V1.into()])
}

/// The first capability of a protected workspace that `manifest` does not record.
pub(super) fn missing_capability(manifest: &OrchestrationManifest) -> Option<String> {
    protected_capabilities()
        .into_iter()
        .find(|capability| !manifest_supports(manifest, capability))
}

/// Why stored bytes are not a protected form that this build knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum FormatError {
    #[error("its format version is unknown")]
    UnknownVersion,
    #[error("it is damaged: {0}")]
    Damaged(&'static str),
    #[error("it belongs to another workspace")]
    Foreign,
}

/// The reservation that makes a scope protected for ever.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProtectedReservation {
    format_version: u64,
    mode: String,
    origin_id: Ulid,
    tenant_id: String,
    workspace_id: String,
}

/// The pointer of a protected workspace before its first publication.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProtectedPending {
    bootstrap: String,
    origin_id: Ulid,
    history_id: Ulid,
}

/// The pointer of a protected workspace with a selected manifest.
///
/// The ordinary pointer is nested. Builds that do not know this form require
/// `manifest_path` at the top level, so they fail instead of following it.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
// The stored name. No other pointer form may have a field called this.
#[allow(clippy::struct_field_names)]
pub(super) struct ProtectedPointer {
    protected_pointer_version: u64,
    origin_id: Ulid,
    history_id: Ulid,
    pointer: OrchestrationManifestPointer,
}

impl ProtectedReservation {
    pub(super) fn decode(
        bytes: &[u8],
        tenant_id: &str,
        workspace_id: &str,
    ) -> std::result::Result<Self, FormatError> {
        let value = json(bytes)?;
        require_version(value.get("format_version"), RESERVATION_VERSION)?;
        let reservation: Self = canonical(bytes)?;
        if reservation.mode != PROTECTED_MODE {
            return Err(FormatError::Damaged("its mode is unknown"));
        }
        require_id(reservation.origin_id)?;
        if reservation.tenant_id != tenant_id || reservation.workspace_id != workspace_id {
            return Err(FormatError::Foreign);
        }
        Ok(reservation)
    }
}

impl ProtectedPending {
    const fn ids(&self) -> ProtectedIds {
        ProtectedIds {
            origin_id: self.origin_id,
            history_id: self.history_id,
        }
    }

    pub(super) fn decode(bytes: &[u8]) -> std::result::Result<Self, FormatError> {
        match json(bytes)?.get("bootstrap").and_then(Value::as_str) {
            Some(PENDING_V2) => {}
            Some(PENDING_V1) => {
                return Err(FormatError::Damaged("an ordinary pending pointer has IDs"));
            }
            Some(version) if version.starts_with(PENDING_PREFIX) => {
                return Err(FormatError::UnknownVersion);
            }
            _ => return Err(FormatError::Damaged("it has no format version")),
        }
        let pending: Self = canonical(bytes)?;
        require_id(pending.origin_id)?;
        require_id(pending.history_id)?;
        Ok(pending)
    }
}

impl ProtectedPointer {
    const fn ids(&self) -> ProtectedIds {
        ProtectedIds {
            origin_id: self.origin_id,
            history_id: self.history_id,
        }
    }

    pub(super) fn decode(bytes: &[u8]) -> std::result::Result<Self, FormatError> {
        let value = json(bytes)?;
        require_version(value.get("protected_pointer_version"), POINTER_VERSION)?;
        let protected: Self = canonical(bytes)?;
        require_id(protected.origin_id)?;
        require_id(protected.history_id)?;
        let pointer = &protected.pointer;
        if parse_manifest_id(&pointer.manifest_id).is_err()
            || pointer.manifest_path != orchestration_manifest_snapshot_path(&pointer.manifest_id)
        {
            return Err(FormatError::Damaged("its manifest path is not canonical"));
        }
        if !pointer.parent_pointer_hash.as_deref().is_none_or(is_sha256) {
            return Err(FormatError::Damaged("its parent hash is not a SHA-256"));
        }
        Ok(protected)
    }
}

/// Decodes a logical pointer that has any sign of a protected form.
///
/// `value` is the parsed form of `bytes`. Returns `None` for an ordinary pointer,
/// and for anything that only the ordinary decoder can judge.
///
/// # Errors
///
/// Refuses a protected form that is damaged or unknown, and a valid one unless
/// `workspace` is protected.
pub(super) fn decode_pointer(
    workspace: WorkspaceMode,
    value: &Value,
    bytes: &[u8],
) -> Result<Option<(LogicalPointer, ProtectedIds)>> {
    let has_ids = value.get("origin_id").is_some() || value.get("history_id").is_some();
    let bootstrap = value.get("bootstrap").and_then(Value::as_str);
    let decoded = if value.get("protected_pointer_version").is_some() {
        ProtectedPointer::decode(bytes)
            .map(|form| (form.ids(), LogicalPointer::Selected(form.pointer)))
    } else if bootstrap.is_some_and(|version| {
        version.starts_with(PENDING_PREFIX) && (has_ids || version != PENDING_V1)
    }) {
        ProtectedPending::decode(bytes).map(|form| (form.ids(), LogicalPointer::Pending))
    } else if has_ids {
        Err(FormatError::Damaged("it has no format version"))
    } else {
        return Ok(None);
    };
    match decoded {
        Ok((ids, logical)) if workspace.is_protected() => Ok(Some((logical, ids))),
        Err(error) if workspace.is_protected() => {
            Err(damaged_state(format!("its pointer is refused, {error}")))
        }
        decoded => Err(refusal("pointer", decoded.map(drop))),
    }
}

/// Encodes the pointer that selects the next manifest of a protected workspace.
pub(super) fn encode_pointer(
    ids: ProtectedIds,
    pointer: &OrchestrationManifestPointer,
) -> Result<Vec<u8>> {
    to_canonical_bytes(&ProtectedPointer {
        protected_pointer_version: POINTER_VERSION,
        origin_id: ids.origin_id,
        history_id: ids.history_id,
        pointer: pointer.clone(),
    })
    .map_err(|error| {
        Error::serialization(format!("failed to serialize protected pointer: {error}"))
    })
}

/// Encodes the reservation that makes the scope of `storage` protected.
pub(super) fn encode_reservation(storage: &ScopedStorage, origin_id: Ulid) -> Result<Vec<u8>> {
    to_canonical_bytes(&ProtectedReservation {
        format_version: RESERVATION_VERSION,
        mode: PROTECTED_MODE.into(),
        origin_id,
        tenant_id: storage.tenant_id().into(),
        workspace_id: storage.workspace_id().into(),
    })
    .map_err(|error| {
        Error::serialization(format!(
            "failed to serialize protected reservation: {error}"
        ))
    })
}

/// Encodes the pointer of a protected workspace that has not published yet.
pub(super) fn encode_pending(ids: ProtectedIds) -> Result<Vec<u8>> {
    to_canonical_bytes(&ProtectedPending {
        bootstrap: PENDING_V2.into(),
        origin_id: ids.origin_id,
        history_id: ids.history_id,
    })
    .map_err(|error| {
        Error::serialization(format!(
            "failed to serialize protected pending pointer: {error}"
        ))
    })
}

/// Returns the origin in the reservation of a protected workspace.
///
/// # Errors
///
/// Refuses any other reservation.
pub(super) fn reserved_origin(storage: &ScopedStorage, bytes: &[u8]) -> Result<Ulid> {
    if bytes == ORDINARY_RESERVATION {
        return Err(requires_recreation("its reservation is an ordinary one"));
    }
    ProtectedReservation::decode(bytes, storage.tenant_id(), storage.workspace_id())
        .map(|reservation| reservation.origin_id)
        .map_err(|error| damaged_state(format!("its reservation is refused, {error}")))
}

/// Requires that the reservation of this scope is the ordinary one.
///
/// # Errors
///
/// Refuses a protected reservation and any content that this build does not
/// know. Nobody can replace a reservation, so retrying is useless.
pub(super) fn require_ordinary_reservation(storage: &ScopedStorage, bytes: &[u8]) -> Result<()> {
    if bytes == ORDINARY_RESERVATION {
        return Ok(());
    }
    let decoded = ProtectedReservation::decode(bytes, storage.tenant_id(), storage.workspace_id());
    Err(refusal("reservation", decoded.map(drop)))
}

/// Parses a stored manifest. Every product reader uses this function.
///
/// # Errors
///
/// Returns [`Error::ProtectedWorkspace`] if the manifest has the field of a
/// protected origin, whatever else is wrong with it. Returns what `damaged`
/// makes of any other parser error.
pub(in crate::orchestration) fn parse_manifest(
    bytes: &[u8],
    damaged: impl FnOnce(serde_json::Error) -> Error,
) -> Result<OrchestrationManifest> {
    serde_json::from_slice(bytes).map_err(|error| {
        // Only a failed parse pays for this second look.
        let origin = serde_json::from_slice::<Value>(bytes)
            .ok()
            .and_then(|manifest| manifest.get("protected_origin_id").cloned());
        origin.map_or_else(
            || damaged(error),
            |origin| refusal("manifest", check_manifest_origin(&origin)),
        )
    })
}

/// The manifest fields that a refusal may name. They decide what admission reads.
const NAMED_MANIFEST_FIELDS: [&str; 10] = [
    "protected_origin_id",
    "manifest_id",
    "schema_version",
    "fold_capabilities",
    "fold_capability_base_schema_version",
    "worker_pull",
    "l0_deltas",
    "deletions",
    "base_snapshot",
    "delete_channel_version",
];

/// Whether any object of a JSON text has a key twice, at any depth, and which.
///
/// Parsing into a [`Value`] silently keeps the last of them. Then a manifest
/// could be admitted for something that it also contradicts.
///
/// It never holds a stored name, which can have any length or come from a user.
/// The parser applies its own recursion limit.
struct RepeatedKey(Option<&'static str>);

impl<'de> Deserialize<'de> for RepeatedKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_any(RepeatedKeyVisitor)
    }
}

struct RepeatedKeyVisitor;

impl<'de> Visitor<'de> for RepeatedKeyVisitor {
    type Value = RepeatedKey;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_i64<E>(self, _: i64) -> std::result::Result<Self::Value, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_u64<E>(self, _: u64) -> std::result::Result<Self::Value, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut items: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut first = None;
        while let Some(RepeatedKey(inner)) = items.next_element()? {
            first = first.or(inner);
        }
        Ok(RepeatedKey(first))
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut entries: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut first = None;
        let mut keys = BTreeSet::new();
        while let Some((key, RepeatedKey(inner))) = entries.next_entry::<String, RepeatedKey>()? {
            first = first.or(inner);
            if let Some(repeated) = keys.replace(key) {
                let known = NAMED_MANIFEST_FIELDS
                    .into_iter()
                    .find(|name| *name == repeated);
                first = first.or_else(|| Some(known.unwrap_or("a field with another name")));
            }
        }
        Ok(RepeatedKey(first))
    }
}

/// Parses the manifest that a protected pointer selects.
///
/// # Errors
///
/// Refuses a manifest that cannot be parsed, that lacks the origin of that
/// pointer, that has another ID than the pointer names, or that has any key twice
/// in one object. No refusal copies text from the manifest.
pub(in crate::orchestration) fn parse_protected_manifest(
    bytes: &[u8],
    origin_id: Ulid,
    manifest_id: &str,
) -> Result<OrchestrationManifest> {
    // The parser's own message can contain a stored string of any length.
    let unreadable = |_: serde_json::Error| damaged_state("its manifest cannot be parsed");
    let RepeatedKey(repeated) = serde_json::from_slice(bytes).map_err(unreadable)?;
    if let Some(name) = repeated {
        return Err(damaged_state(format!(
            "its manifest has a field more than once: {name}"
        )));
    }
    let mut fields: serde_json::Map<String, Value> =
        serde_json::from_slice(bytes).map_err(unreadable)?;
    // The field itself refuses every other reader.
    let origin = fields.remove("protected_origin_id");
    if origin != Some(Value::String(origin_id.to_string())) {
        return Err(damaged_state(
            "its manifest does not have the origin of its pointer",
        ));
    }
    if fields.get("manifest_id").and_then(Value::as_str) != Some(manifest_id) {
        return Err(damaged_state(
            "its manifest does not have the ID that its pointer names",
        ));
    }
    let mut manifest: OrchestrationManifest =
        serde_json::from_value(Value::Object(fields)).map_err(unreadable)?;
    manifest.protected_origin_id = Some(origin_id);
    Ok(manifest)
}

/// Fails to deserialize a manifest that names a protected origin.
///
/// A reader that bypasses [`parse_manifest`] still cannot accept the manifest.
/// It only reports it with a less precise error.
pub(super) fn refuse_manifest_origin<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Ulid>, D::Error>
where
    D: Deserializer<'de>,
{
    let origin = Value::deserialize(deserializer)?;
    let decoded = check_manifest_origin(&origin);
    Err(D::Error::custom(refusal_message("manifest", decoded)))
}

fn check_manifest_origin(origin: &Value) -> std::result::Result<(), FormatError> {
    origin
        .as_str()
        .and_then(|text| {
            Ulid::from_string(text)
                .ok()
                .filter(|id| id.to_string() == text)
        })
        .ok_or(FormatError::Damaged("an ID is not a ULID"))
        .and_then(require_id)
}

/// Refuses a workspace that was not protected from its start.
///
/// Use this only if the scope holds something ordinary that a restore cannot
/// replace. For anything else that is wrong, use [`damaged_state`].
pub(super) fn requires_recreation(why: impl std::fmt::Display) -> Error {
    Error::WorkspaceRequiresRecreation {
        message: format!("{WORKSPACE_REQUIRES_RECREATION}: {why}"),
    }
}

/// Refuses a protected workspace whose stored forms are damaged, missing or do
/// not match. Recovery may be possible and is not certain: a restore itself
/// refuses a scope whose reservation is foreign, has another origin, or is missing
/// while the scope holds data. So this asks the operator to check, and never to
/// create a new workspace.
pub(in crate::orchestration) fn damaged_state(why: impl std::fmt::Display) -> Error {
    Error::ProtectedWorkspaceDamaged {
        message: format!("{PROTECTED_STATE_DAMAGED}: {why}"),
    }
}

fn refusal(what: &str, decoded: std::result::Result<(), FormatError>) -> Error {
    Error::ProtectedWorkspace {
        message: refusal_message(what, decoded),
    }
}

fn refusal_message(what: &str, decoded: std::result::Result<(), FormatError>) -> String {
    match decoded {
        Ok(()) => format!("{PROTECTED_WORKSPACE}: refused its {what}"),
        Err(error) => format!("{PROTECTED_WORKSPACE}: refused its {what}, {error}"),
    }
}

fn json(bytes: &[u8]) -> std::result::Result<Value, FormatError> {
    serde_json::from_slice(bytes).map_err(|_| FormatError::Damaged("it is not JSON"))
}

fn require_version(version: Option<&Value>, expected: u64) -> std::result::Result<(), FormatError> {
    match version.and_then(Value::as_u64) {
        Some(version) if version == expected => Ok(()),
        Some(_) => Err(FormatError::UnknownVersion),
        None => Err(FormatError::Damaged("it has no format version")),
    }
}

/// Parses `bytes` and requires that they are what this build would write.
///
/// This also catches what parsing tolerates: unknown fields of the nested
/// pointer, defaults, repeated keys, and IDs in another spelling.
fn canonical<T: Serialize + DeserializeOwned>(bytes: &[u8]) -> std::result::Result<T, FormatError> {
    let form: T = serde_json::from_slice(bytes)
        .map_err(|_| FormatError::Damaged("its fields do not match its format version"))?;
    if to_canonical_bytes(&form).is_ok_and(|canonical| canonical == bytes) {
        Ok(form)
    } else {
        Err(FormatError::Damaged("it is not in the written form"))
    }
}

fn require_id(id: Ulid) -> std::result::Result<(), FormatError> {
    if id.is_nil() {
        return Err(FormatError::Damaged("an ID is empty"));
    }
    Ok(())
}

fn is_sha256(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}
