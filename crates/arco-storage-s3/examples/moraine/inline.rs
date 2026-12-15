//! Two-create experiment. Opt-in qualification actors select this HEAD encoding.

// serde_json object reads return Null for absent fields; writes below target known objects.
#![allow(clippy::indexing_slicing, reason = "string keys index JSON objects")]
#[allow(dead_code, reason = "only the loopback actor uses rolling activation")]
#[path = "rolling.rs"]
pub mod rolling;

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_catalog::{
    ArcoStateAdmin, ArcoStateReader, ControlCatalogAuthority, ControlMvpPaths,
    ControlMvpStateStore, ScanRequest, StateScope,
};
use arco_core::ScopedStorage;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[path = "retention.rs"]
mod retention;

use super::{Result, TENANT, keyed_create, moraine::NoDelivery};

const VERSION: u32 = 9001;
const CAP: usize = 64 * 1024;
const HEAD: &str = "control/v1/domains/catalog/head/current.json";
type Objects = BTreeMap<String, Bytes>;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    format_version: u32,
    pointer: Value,
    // Relative canonical paths -> exact base64 wire bytes, for one revision only.
    inline: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_create_retry: Option<rolling::CreateRetry>,
}

fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .ok_or_else(|| format!("missing {name}").into())
}

fn id<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    let id = field(value, name)?;
    if id.is_empty() || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
        return Err("unexpected immutable ID".into());
    }
    Ok(id)
}

fn sequence(pointer: &Value) -> Result<u64> {
    pointer["logical_sequence"]
        .as_u64()
        .ok_or_else(|| "missing sequence".into())
}

fn revision(pointer: &Value) -> Value {
    json!([
        pointer["scope"],
        pointer["logical_sequence"],
        pointer["manifest_id"],
        pointer["manifest_checksum_sha256"]
    ])
}

// Derive every address and digest from the pinned pointer and its authenticated children.
// Unconsumed inline entries are rejected before publishing any immutable.
async fn object(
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

struct Cut {
    memory: ScopedStorage,
    manifest: Value,
    spill: Objects,
}

async fn open_cut(store: &ScopedStorage, workspace: &str, mut head: Head) -> Result<Cut> {
    let scope = StateScope::new(TENANT, workspace, "catalog");
    let seq = sequence(&head.pointer)?;
    if !matches!(head.format_version, VERSION | retention::VERSION)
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
    let memory = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, workspace)?;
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
    if head.format_version == retention::VERSION {
        retention::check_manifest(&manifest)?;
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

async fn pin_image(store: &ScopedStorage) -> Result<(Value, ObjectMeta)> {
    let (bytes, meta) = store.get_bounded_with_meta(HEAD, CAP).await?;
    if meta.size == 0 || meta.size > CAP as u64 {
        return Err("HEAD byte cap".into());
    }
    if meta.etag.as_deref().is_none_or(str::is_empty)
        || meta.version.is_empty()
        || meta.size != bytes.len() as u64
    {
        return Err("invalid pinned HEAD metadata".into());
    }
    Ok((serde_json::from_slice(&bytes)?, meta))
}

async fn pin(store: &ScopedStorage, seed_format: Option<u32>) -> Result<(Head, ObjectMeta)> {
    let (value, meta) = pin_image(store).await?;
    let head = if let Some(format) = seed_format
        && value["format_version"] == 9
        && sequence(&value)? == 1
    {
        Head {
            format_version: format,
            pointer: value,
            inline: BTreeMap::new(),
            native_create_retry: None,
        }
    } else {
        serde_json::from_value(value)?
    };
    Ok((head, meta))
}

async fn materialize(store: &ScopedStorage, objects: Objects) -> Result<()> {
    let mut ordered: Vec<_> = objects.into_iter().collect();
    ordered.sort_by_key(|(path, _)| {
        if path.contains("/manifests/") {
            2
        } else {
            u8::from(path.contains("/transactions/"))
        }
    });
    for (path, bytes) in ordered {
        let write = store
            .put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await;
        if matches!(write, Ok(WriteResult::Success { .. })) {
            continue;
        }
        // Both an existing immutable and a lost reply require the original bytes.
        if store.get_range(&path, 0..bytes.len() as u64 + 1).await? != bytes {
            return Err(format!("immutable collision at {path}: {write:?}").into());
        }
    }
    Ok(())
}

async fn exact(memory: ScopedStorage, scope: StateScope) -> Result<Value> {
    let store = ControlMvpStateStore::new(memory, scope)?;
    let token = store.current_state_token().await?;
    let reader = store.read_at(token.clone()).await?;
    let mut result = json!({"status": "read"});
    for (name, prefix) in [("rows", vec![1, 1]), ("receipts", vec![3])] {
        let page = reader.scan(ScanRequest::new(prefix)).await?;
        if page.continuation().is_some() {
            return Err("unexpected paginated cut".into());
        }
        result[name] = Value::Array(
            page.entries()
                .iter()
                .map(|item| serde_json::from_slice(item.value().bytes()))
                .collect::<serde_json::Result<_>>()?,
        );
    }
    let outbox = store.projection_outbox_at(token).await?;
    result["intents"] = Value::Array(
        outbox
            .iter()
            .map(|r| {
                Ok(json!({
                    "id": r.record_id(), "payload": serde_json::from_slice::<Value>(r.payload())?
                }))
            })
            .collect::<serde_json::Result<_>>()?,
    );
    Ok(result)
}

fn parent_pointer(pointer: &Value, manifest: &Value) -> Result<Value> {
    id(manifest, "base_manifest_id")?;
    let digest = field(manifest, "parent_manifest_sha256")?;
    if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid parent digest".into());
    }
    let mut parent = pointer.clone();
    parent["logical_sequence"] = json!(sequence(pointer)? - 1);
    parent["manifest_id"] = manifest["base_manifest_id"].clone();
    parent["manifest_checksum_sha256"] = manifest["parent_manifest_sha256"].clone();
    Ok(parent)
}

async fn read_ticket(
    store: &ScopedStorage,
    workspace: &str,
    mut cut: Cut,
    previous: &Value,
    ticket: &str,
    format: u32,
    meta: &ObjectMeta,
) -> Result<Value> {
    let requested: Value = serde_json::from_str(ticket)?;
    if requested != revision(previous) {
        // Only the immediate, authenticated parent is in this experiment's contract.
        let parent = parent_pointer(previous, &cut.manifest)?;
        if requested != revision(&parent) {
            return Err("revision outside selected lineage".into());
        }
        if format == retention::VERSION && !retention::protected(meta, retention::now()?)? {
            return Err("displaced token expired".into());
        }
        cut = open_cut(
            store,
            workspace,
            Head {
                format_version: format,
                pointer: parent,
                inline: BTreeMap::new(),
                native_create_retry: None,
            },
        )
        .await?;
    }
    exact(cut.memory, StateScope::new(TENANT, workspace, "catalog")).await
}

async fn candidate_objects(
    memory: &ScopedStorage,
    before: &[arco_core::scoped_storage::ScopedPath],
) -> Result<Objects> {
    let paths = ControlMvpPaths::new("catalog");
    let mut objects = Objects::new();
    for path in memory.list(&paths.base_prefix()).await? {
        if path.as_str() != HEAD && !before.contains(&path) {
            objects.insert(
                path.as_str().to_owned(),
                memory.get_raw(path.as_str()).await?,
            );
        }
    }
    if objects.len() != 4 || objects.values().any(|data| data.len() > CAP) {
        return Err("candidate exceeds small-create closure".into());
    }
    Ok(objects)
}

async fn replay(
    authority: &ControlCatalogAuthority,
    key: &str,
    name: &str,
    description: &str,
) -> Result<Value> {
    let Some((catalog, receipt)) = authority
        .replay_inline_fixture_create(key, name, description)
        .await?
    else {
        return Ok(json!({"status": "unresolved", "boundary": "receipt-absent"}));
    };
    Ok(json!({
        "status": "replayed", "value": super::keyed::catalog_value(&catalog),
        "receipt": serde_json::from_slice::<Value>(&receipt)?
    }))
}

#[cfg(feature = "moraine-staging")]
#[allow(dead_code, reason = "only the staging actor replays the warm cuts")]
pub async fn replay_warm(
    store: &ScopedStorage,
    workspace: &str,
    [key, name, description]: &[String; 3],
    expected_slot_objects: usize,
) -> Result<Value> {
    let (head, _) = pin(store, None).await?;
    let slot_objects = head.inline.len();
    if head.format_version != retention::VERSION
        || sequence(&head.pointer)? != 3
        || slot_objects != expected_slot_objects
    {
        return Err("unexpected warm replay layout".into());
    }
    let selected = revision(&head.pointer);
    let cut = open_cut(store, workspace, head).await?;
    let authority =
        ControlCatalogAuthority::new(cut.memory, StateScope::new(TENANT, workspace, "catalog"))?;
    let mut outcome = replay(&authority, key, name, description).await?;
    outcome["selected_revision"] = selected;
    outcome["slot_objects"] = json!(slot_objects);
    Ok(outcome)
}

// Shared source is also compiled by the loopback-only example.
#[cfg(feature = "moraine-staging")]
#[allow(dead_code, reason = "only the staging actor opens both warm cuts")]
pub async fn verify_pair(store: &ScopedStorage, workspace: &str, arm: &str) -> Result<Value> {
    if !matches!(arm, "stock" | "inline" | "canonical") {
        return Err("invalid verification arm".into());
    }
    let stock = arm == "stock";
    let (value, meta) = pin_image(store).await?;
    let head = if stock {
        Head {
            format_version: VERSION,
            pointer: value,
            inline: BTreeMap::new(),
            native_create_retry: None,
        }
    } else {
        serde_json::from_value(value)?
    };
    let format = head.format_version;
    let debt = head.inline.len();
    if sequence(&head.pointer)? != 3
        || format != if stock { VERSION } else { retention::VERSION }
        || debt != if arm == "inline" { 4 } else { 0 }
    {
        return Err("unexpected final layout".into());
    }
    let deferred: Vec<_> = head.inline.keys().cloned().collect();
    for path in &deferred {
        if store.head_raw(path).await?.is_some() {
            return Err("selected slot already canonical".into());
        }
    }
    let latest = head.pointer.clone();
    let cut = open_cut(store, workspace, head).await?;
    let parent = parent_pointer(&latest, &cut.manifest)?;
    if !stock && !retention::protected(&meta, retention::now()?)? {
        return Err("displaced token expired".into());
    }
    let prior = open_cut(
        store,
        workspace,
        Head {
            format_version: format,
            pointer: parent.clone(),
            inline: BTreeMap::new(),
            native_create_retry: None,
        },
    )
    .await?;
    let seed = parent_pointer(&parent, &prior.manifest)?;
    let scope = StateScope::new(TENANT, workspace, "catalog");
    Ok(json!({"status":"verified","deferred":deferred,
        "revisions":[revision(&seed),revision(&parent),revision(&latest)],
        "first":exact(prior.memory, scope.clone()).await?,
        "second":exact(cut.memory, scope).await?}))
}

pub async fn operation(
    store: ScopedStorage,
    workspace: &str,
    command: &str,
    args: &[String],
    report_deferred: bool,
) -> Result<Value> {
    if !workspace.starts_with("inline-proof-") {
        return Err("dedicated inline-proof workspace required".into());
    }
    let scope = StateScope::new(TENANT, workspace, "catalog");
    let seed_format = match command {
        "inline-first" | "inline-replay" => Some(VERSION),
        "inline-retention-first" => Some(retention::VERSION),
        _ => None,
    };
    if command == "inline-retention-first" && !workspace.starts_with("inline-proof-retention-") {
        return Err("dedicated retention workspace required".into());
    }
    let (head, meta) = pin(&store, seed_format).await?;
    let format = head.format_version;
    if command == "inline-collect" && (format != retention::VERSION || !args.is_empty()) {
        return Err("collection requires retention format and no arguments".into());
    }
    let previous = head.pointer.clone();
    let cut = open_cut(&store, workspace, head).await?;
    if command == "inline-collect" {
        return retention::collect(&store, workspace, &previous, &cut, &meta).await;
    }
    if let ("inline-exact", [ticket]) = (command, args) {
        return read_ticket(&store, workspace, cut, &previous, ticket, format, &meta).await;
    }
    let Cut { memory, spill, .. } = cut;
    let [key, name, description] = args else {
        return Err("expected keyed create".into());
    };
    let authority = ControlCatalogAuthority::new(memory.clone(), scope)?
        .with_inline_fixture_ids()
        .with_projection_notifier(Arc::new(NoDelivery));
    let seq = sequence(&previous)?;
    let inline = match (command, seq, spill.len()) {
        ("inline-replay", _, _)
        | ("inline-first", 2..=3, _)
        | ("inline-successor" | "inline-canonical", 3, _) => {
            return replay(&authority, key, name, description).await;
        }
        ("inline-canonical", 2, 4) => false,
        ("inline-first" | "inline-retention-first", 1, 0) | ("inline-successor", 2, 4) => true,
        _ => return Err("unsupported writer or cut".into()),
    };
    let paths = ControlMvpPaths::new("catalog");
    let before = memory.list(&paths.base_prefix()).await?;
    let value = keyed_create(&authority, key, name, description).await?;
    let pointer = serde_json::from_slice::<Value>(&memory.get_raw(HEAD).await?)?;
    if pointer == previous {
        return Ok(json!({"status": "replayed", "value": value}));
    }
    let objects = candidate_objects(&memory, &before).await?;
    if format == retention::VERSION {
        retention::check_successor(&objects, &pointer, &previous)?;
    }
    let head = Head {
        format_version: format,
        pointer,
        inline: if inline {
            objects
                .iter()
                .map(|(p, b)| (p.clone(), STANDARD.encode(b)))
                .collect()
        } else {
            BTreeMap::new()
        },
        native_create_retry: None,
    };
    let bytes = serde_json::to_vec(&head)?;
    if bytes.len() > CAP {
        return Err("HEAD byte cap".into());
    }
    materialize(&store, spill).await?;
    if !inline {
        materialize(&store, objects).await?;
    }
    let condition = WritePrecondition::MatchesVersion(meta.version);
    match store.put_raw(HEAD, bytes.into(), condition).await {
        Ok(WriteResult::Success { .. }) => {
            let mut ack =
                json!({"status":"returned", "value":value, "revision":revision(&head.pointer)});
            if report_deferred {
                ack["deferred"] = json!(head.inline.keys().collect::<Vec<_>>());
            }
            Ok(ack)
        }
        Ok(WriteResult::PreconditionFailed { .. }) => Err("HEAD CAS lost".into()),
        Err(error) => Ok(json!({
            "status": "unresolved", "boundary": "final-head-put", "error": error.to_string()
        })),
    }
}
