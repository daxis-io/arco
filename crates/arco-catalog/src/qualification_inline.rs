//! Shared wire format and recovery rules for the catalog qualification actors.

#![allow(
    missing_docs,
    reason = "qualification fixtures, excluded from normal builds"
)]
#![allow(clippy::indexing_slicing, reason = "string keys index JSON objects")]

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_core::storage::{MemoryBackend, WritePrecondition, WriteResult};
use arco_core::{ReplayBinding, ScopedStorage, StorageBackend};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::catalog_authority::{is_keyed_create_receipt, validate_recovery_receipt};
use crate::{
    ArcoStateAdmin, ArcoStateReader, CatalogError, ControlMvpPaths, ControlMvpStateStore,
    StateScope,
};

pub const VERSION: u32 = 9001;
pub const RETENTION_VERSION: u32 = 9002;
pub const CAP: usize = 64 * 1024;
pub const HEAD: &str = "control/v1/domains/catalog/head/current.json";
pub type Objects = BTreeMap<String, Bytes>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Head {
    /// Outer qualification format.
    pub format_version: u32,
    /// Embedded format-9 pointer.
    pub pointer: Value,
    /// Relative canonical paths -> exact base64 wire bytes, for one revision only.
    pub inline: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Selected retry record.
    pub native_create_retry: Option<CreateRetry>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateBinding {
    pub receipt_key: Vec<u8>,
    pub caller: ReplayBinding,
}

// Every durable state carries its pinned pointer and create binding. Each transition advances
// `generation`, so earlier HEAD bytes never reappear. A bare legacy spent record has no
// binding, parses as closed, and never matches a permit.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum CreateRetry {
    Ready {
        pointer_sha256: String,
        request: CreateBinding,
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision: Option<String>,
    },
    Spent {
        #[serde(default)]
        pointer_sha256: Option<String>,
        #[serde(default)]
        request: Option<CreateBinding>,
        #[serde(default)]
        generation: Option<u64>,
        // A reopened permit's decision stays with the spend, so it cannot be fenced again.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision: Option<String>,
    },
    Fenced {
        pointer_sha256: String,
        request: CreateBinding,
        generation: u64,
        decision: String,
    },
}

/// Returns the digest of the canonical inner pointer.
///
/// # Errors
/// Returns an error if the pointer cannot be canonicalized.
pub fn pointer_sha256(pointer: &Value) -> crate::Result<String> {
    let bytes = arco_core::canonical_json::to_canonical_bytes(pointer).map_err(|error| {
        CatalogError::InvariantViolation {
            message: error.to_string(),
        }
    })?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

// Exact shapes of the bounded one-reopen protocol. The witness Ready(1) and its spend Spent(2)
// are undecided. The fence Fenced(3) and the reopened Ready(4) and its spend Spent(5) carry one
// nonempty decision. Every other (state, generation, decision) tuple is malformed.
#[must_use]
pub fn legal_lineage(state: &str, generation: u64, decision: Option<&str>) -> bool {
    let decided = decision.is_some_and(|value| !value.trim().is_empty());
    match (state, generation) {
        ("ready", 1) | ("spent", 2) => decision.is_none(),
        ("fenced", 3) | ("ready", 4) | ("spent", 5) => decided,
        _ => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryAction {
    Fence,
    Reopen,
}

impl RecoveryAction {
    #[must_use]
    pub fn source(self) -> (&'static str, u64) {
        match self {
            Self::Fence => ("spent", 2),
            Self::Reopen => ("fenced", 3),
        }
    }
}

/// Derives the next state of the bounded one-reopen protocol from its selected record.
///
/// # Errors
/// Refuses an unsupported cut or a mismatch with the selected retry record.
pub fn next_permit(
    head: &Head,
    action: RecoveryAction,
    expected: (&str, u64),
    pointer_digest: &str,
    binding: &CreateBinding,
    approved_decision: &str,
) -> std::result::Result<CreateRetry, &'static str> {
    if head.format_version != VERSION || !head.inline.is_empty() {
        return Err("unsupported recovery cut");
    }
    let Some(retry) = head.native_create_retry.as_ref() else {
        return Err("no retry permit is selected");
    };
    let (state, pointer, request, generation, decision) = match retry {
        CreateRetry::Spent {
            pointer_sha256: Some(pointer),
            request: Some(request),
            generation: Some(generation),
            decision,
        } => ("spent", pointer, request, *generation, decision.clone()),
        CreateRetry::Ready {
            pointer_sha256: pointer,
            request,
            generation,
            decision,
        } => ("ready", pointer, request, *generation, decision.clone()),
        CreateRetry::Fenced {
            pointer_sha256: pointer,
            request,
            generation,
            decision,
        } => (
            "fenced",
            pointer,
            request,
            *generation,
            Some(decision.clone()),
        ),
        CreateRetry::Spent { .. } => return Err("legacy unbound spent record"),
    };
    if !legal_lineage(state, generation, decision.as_deref()) {
        return Err("retry lineage is not a legal protocol shape");
    }
    if (state, generation) != expected {
        return Err("selected lineage differs from the approved state and generation");
    }
    if pointer != pointer_digest {
        return Err("retry record pointer does not match");
    }
    if request.receipt_key != binding.receipt_key {
        return Err("create key does not match the original binding");
    }
    if request.caller.principal_id != binding.caller.principal_id {
        return Err("principal does not match the original binding");
    }
    if request.caller.operation_family != binding.caller.operation_family {
        return Err("operation does not match the original binding");
    }
    if request.caller.request_digest != binding.caller.request_digest {
        return Err("request digest does not match the original binding");
    }
    if request.caller.scope != binding.caller.scope {
        return Err("scope does not match the original binding");
    }
    if approved_decision.trim().is_empty() {
        return Err("outgoing retry lineage requires a nonempty decision");
    }
    match action {
        RecoveryAction::Fence if state == "spent" && decision.is_none() => {
            Ok(CreateRetry::Fenced {
                pointer_sha256: pointer.clone(),
                request: request.clone(),
                generation: 3,
                decision: approved_decision.to_owned(),
            })
        }
        RecoveryAction::Fence => Err("a permit decision was already consumed for this create"),
        RecoveryAction::Reopen
            if state == "fenced" && decision.as_deref() == Some(approved_decision) =>
        {
            Ok(CreateRetry::Ready {
                pointer_sha256: pointer.clone(),
                request: request.clone(),
                generation: 4,
                decision,
            })
        }
        RecoveryAction::Reopen => Err("decision does not match the fenced record"),
    }
}

/// Reads the exact bound receipt from the selected cut, without returning its body.
///
/// # Errors
/// Refuses invalid scope, unreadable state, and invalid or expired receipts.
pub async fn has_create_receipt(
    store: &ScopedStorage,
    head: &Head,
    create: &CreateBinding,
) -> Result<bool> {
    if head.format_version != VERSION
        || !is_keyed_create_receipt(&create.receipt_key)
        || !create.caller.scope.is(store.scope())
        || create.caller.operation_family != "create_catalog"
    {
        return Err("invalid recovery create binding or HEAD format".into());
    }
    create.caller.validate()?;
    let cut = open_cut(store, head.clone()).await?;
    let scope = StateScope::new(store.tenant_id(), store.workspace_id(), "catalog");
    let store = ControlMvpStateStore::new(cut.memory, scope)?;
    let selected = store.current_state_token().await?;
    let reader = store.read_at(selected.clone()).await?;
    let Some(bytes) = reader.get(&create.receipt_key).await? else {
        return Ok(false);
    };
    validate_recovery_receipt(&bytes, &create.caller, &selected)?;
    Ok(true)
}

/// Reads a required string field.
///
/// # Errors
/// Returns an error for a missing or non-string field.
pub fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .ok_or_else(|| format!("missing {name}").into())
}

/// Reads a required immutable object ID.
///
/// # Errors
/// Returns an error for an invalid ID.
pub fn id<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    let id = field(value, name)?;
    if id.is_empty() || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
        return Err("unexpected immutable ID".into());
    }
    Ok(id)
}

/// Reads the logical sequence of a pointer.
///
/// # Errors
/// Returns an error if the sequence is missing or invalid.
pub fn sequence(pointer: &Value) -> Result<u64> {
    pointer["logical_sequence"]
        .as_u64()
        .ok_or_else(|| "missing sequence".into())
}

// Derive every address and digest from the pinned pointer and its authenticated children.
// Unconsumed inline entries are rejected before publishing any immutable.
/// Reads an immutable object and verifies its length and digest.
///
/// # Errors
/// Returns an error for missing, unreadable or invalid object bytes.
pub async fn object(
    store: &ScopedStorage,
    inline: &mut BTreeMap<String, String>,
    path: &str,
    digest: &str,
    from_slot: bool,
) -> Result<Bytes> {
    let data = if from_slot {
        STANDARD
            .decode(inline.remove(path).ok_or("incomplete inline closure")?)?
            .into()
    } else {
        store.get_range(path, 0..(CAP + 1) as u64).await?
    };
    if data.len() > CAP || format!("{:x}", Sha256::digest(&data)) != digest {
        return Err(format!("invalid immutable bytes at {path}").into());
    }
    Ok(data)
}

async fn put_private(memory: &ScopedStorage, path: &str, data: Bytes) -> Result<()> {
    match memory
        .put_raw(path, data, WritePrecondition::DoesNotExist)
        .await?
    {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { .. } => Err("duplicate path in rendered cut".into()),
    }
}

pub struct Cut {
    pub memory: ScopedStorage,
    pub manifest: Value,
    pub spill: Objects,
}

/// Hydrates and validates the bounded qualification cut in private memory.
///
/// # Errors
/// Returns an error for an unsupported cut or an invalid or unreadable object.
pub async fn open_cut(store: &ScopedStorage, mut head: Head) -> Result<Cut> {
    let scope = StateScope::new(store.tenant_id(), store.workspace_id(), "catalog");
    let seq = sequence(&head.pointer)?;
    if !matches!(head.format_version, VERSION | RETENTION_VERSION)
        || head.pointer["format_version"] != 9
        || head.pointer["scope"] != serde_json::to_value(&scope)?
        || !(1..=3).contains(&seq)
        || !matches!(head.inline.len(), 0 | 4)
        || (head.native_create_retry.is_some()
            && (head.format_version != VERSION || !head.inline.is_empty() || seq >= 3))
    {
        return Err("unsupported inline cut".into());
    }
    let paths = ControlMvpPaths::new("catalog");
    let memory = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        store.tenant_id(),
        store.workspace_id(),
    )?;
    put_private(&memory, HEAD, serde_json::to_vec(&head.pointer)?.into()).await?;
    let has_slot = !head.inline.is_empty();
    let mut spill = Objects::new();
    let path = paths.manifest_object(id(&head.pointer, "manifest_id")?);
    let manifest_digest = field(&head.pointer, "manifest_checksum_sha256")?;
    let data = object(store, &mut head.inline, &path, manifest_digest, has_slot).await?;
    let manifest = serde_json::from_slice::<Value>(&data)?["payload"].take();
    put_private(&memory, &path, data.clone()).await?;
    if has_slot {
        spill.insert(path, data);
    }
    if head.format_version == RETENTION_VERSION {
        check_retention_manifest(&manifest)?;
    }
    let refs = manifest["tx_refs"].as_array().ok_or("missing tx_refs")?;
    if refs.len() as u64 != seq
        || manifest["logical_sequence"] != seq
        || manifest["manifest_id"] != head.pointer["manifest_id"]
        || manifest["scope"] != head.pointer["scope"]
    {
        return Err("expected uncompacted small-create manifest".into());
    }
    for (i, tx) in refs.iter().enumerate() {
        let from_slot = has_slot && i + 1 == refs.len();
        let tx_path = paths.tx_object(id(tx, "tx_id")?);
        let tx_digest = field(tx, "checksum_sha256")?;
        let tx_data = object(store, &mut head.inline, &tx_path, tx_digest, from_slot).await?;
        let tx_payload = &serde_json::from_slice::<Value>(&tx_data)?["payload"];
        let segment = &tx_payload["l0_segment"];
        let segment_id = id(segment, "segment_id")?;
        let seg_path = paths.l0_segment_object(segment_id);
        let idx_path = paths.segment_index(segment_id);
        let segment_digest = field(segment, "checksum_sha256")?;
        let seg_data = object(
            store,
            &mut head.inline,
            &seg_path,
            segment_digest,
            from_slot,
        )
        .await?;
        let index_digest = field(segment, "index_checksum_sha256")?;
        let idx_data = object(store, &mut head.inline, &idx_path, index_digest, from_slot).await?;
        for (path, data) in [
            (tx_path, tx_data),
            (seg_path, seg_data),
            (idx_path, idx_data),
        ] {
            put_private(&memory, &path, data.clone()).await?;
            if from_slot {
                spill.insert(path, data);
            }
        }
    }
    if !head.inline.is_empty() {
        return Err("unexpected inline artifact".into());
    }
    Ok(Cut {
        memory,
        manifest,
        spill,
    })
}

/// Checks the additional restrictions of the retention experiment.
///
/// # Errors
/// Returns an error if the manifest requires unsupported state or maintenance.
pub fn check_retention_manifest(manifest: &Value) -> Result<()> {
    if manifest["format_version"] != 9
        || manifest["base_states"] != json!([])
        || manifest["anchor_states"] != json!([])
        || !manifest["maintenance_intent"].is_null()
        || !manifest["retention_horizon"].is_null()
        || !manifest["equivalence"].is_null()
        || !manifest["age_anchor"].is_null()
    {
        return Err("unsupported retention manifest".into());
    }
    Ok(())
}
