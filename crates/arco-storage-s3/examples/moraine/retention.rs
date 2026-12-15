//! Bounded loopback collector for two small creates after one stock seed.
use std::collections::{BTreeMap, BTreeSet};

use arco_core::storage::ObjectMeta;
use chrono::{DateTime, Utc};

use super::{
    ControlMvpPaths, Cut, HEAD, Head, Result, ScopedStorage, Value, field, id, json, object,
    open_cut, parent_pointer, revision, sequence,
};

pub(super) const VERSION: u32 = 9002;
const DAY: i64 = 86_400;
const SKEW: i64 = 3_600;

pub(super) fn now() -> Result<i64> {
    let seconds = std::env::var("ARCO_FIXTURE_NOW_SECONDS")?.parse()?;
    if seconds <= 0 {
        return Err("invalid fixture clock".into());
    }
    Ok(seconds)
}

fn age(stamp: Option<DateTime<Utc>>, now: i64) -> Result<i64> {
    // The S3 adapter decodes a missing Last-Modified header as the Unix epoch.
    let stamp = stamp
        .map(|t| t.timestamp())
        .filter(|&t| t > 0)
        .ok_or("missing storage timestamp")?;
    let elapsed = now - stamp;
    if elapsed < -SKEW {
        return Err("storage timestamp exceeds skew allowance".into());
    }
    Ok(elapsed)
}

pub(super) fn protected(head: &ObjectMeta, now: i64) -> Result<bool> {
    Ok(age(head.last_modified, now)? <= 30 * DAY + SKEW)
}

pub(super) fn check_manifest(manifest: &Value) -> Result<()> {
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

pub(super) fn check_successor(
    objects: &super::Objects,
    pointer: &Value,
    previous: &Value,
) -> Result<()> {
    let path = ControlMvpPaths::new("catalog").manifest_object(id(pointer, "manifest_id")?);
    let manifest =
        serde_json::from_slice::<Value>(objects.get(&path).ok_or("missing rendered manifest")?)?;
    check_manifest(&manifest["payload"])?;
    if revision(&parent_pointer(pointer, &manifest["payload"])?) != revision(previous) {
        return Err("successor does not displace pinned cut".into());
    }
    Ok(())
}

fn known_immutable(path: &str) -> bool {
    [
        ("manifests/", ".json"),
        ("transactions/", ".json"),
        ("segments/l0/", ".arrow"),
        ("indexes/", ".idx"),
    ]
    .into_iter()
    .any(|(prefix, suffix)| {
        path.strip_prefix(prefix)
            .and_then(|p| p.strip_suffix(suffix))
            .is_some_and(|s| {
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
    })
}

async fn live_paths(
    store: &ScopedStorage,
    workspace: &str,
    pointer: &Value,
    cut: &Cut,
    keep_parent: bool,
) -> Result<BTreeSet<String>> {
    let paths = ControlMvpPaths::new("catalog");
    let base = paths.base_prefix();
    let mut live = BTreeSet::new();
    // The private image includes canonical names for all slot bytes, even before spill.
    for path in cut.memory.list(&base).await? {
        live.insert(path.to_string());
    }
    // The seed remains a permanent root in this bounded experiment.
    let tx = &cut.manifest["tx_refs"][1];
    let tx_path = paths.tx_object(id(tx, "tx_id")?);
    let data = cut.memory.get_raw(&tx_path).await?;
    let tx: Value = serde_json::from_slice(&data)?;
    live.insert(paths.manifest_object(id(&tx["payload"], "base_manifest_id")?));

    let parent = parent_pointer(pointer, &cut.manifest)?;
    if keep_parent {
        let prior = open_cut(
            store,
            workspace,
            Head {
                format_version: VERSION,
                pointer: parent,
                inline: BTreeMap::new(),
                native_create_retry: None,
            },
        )
        .await?;
        for path in prior.memory.list(&base).await? {
            live.insert(path.to_string());
        }
    } else {
        // The selected manifest still links to these bytes after the token expires.
        let path = paths.manifest_object(id(&parent, "manifest_id")?);
        let digest = field(&parent, "manifest_checksum_sha256")?;
        let bytes = object(store, &mut BTreeMap::new(), &path, digest, false).await?;
        let envelope: Value = serde_json::from_slice(&bytes)?;
        check_manifest(&envelope["payload"])?;
        live.insert(path);
    }
    Ok(live)
}

fn require_candidate_version(meta: &ObjectMeta) -> Result<()> {
    // The S3 adapter encodes its CAS token as JSON even when VersionId is absent.
    let token: Value = serde_json::from_str(&meta.version)?;
    if token["version"]
        .as_str()
        .is_none_or(|v| v.trim().is_empty() || v == "null")
    {
        return Err("candidate requires a direct version ID".into());
    }
    Ok(())
}

pub(super) async fn collect(
    store: &ScopedStorage,
    workspace: &str,
    pointer: &Value,
    cut: &Cut,
    head: &ObjectMeta,
) -> Result<Value> {
    let now = now()?;
    let keep_parent = protected(head, now)?;
    let seq = sequence(pointer)?;
    if !(2..=3).contains(&seq) || (seq == 2 && cut.spill.len() != 4) {
        return Err("unsupported collection cut".into());
    }

    let paths = ControlMvpPaths::new("catalog");
    let base = format!("{}/", paths.base_prefix());
    let live = live_paths(store, workspace, pointer, cut, keep_parent).await?;
    // Even an exactly full page has a cursor. Refuse it rather than sweep a partial
    // inventory. Validate the full plan before the first DELETE.
    let mut required = live.clone();
    required.retain(|p| !cut.spill.contains_key(p));
    let page = store.list_page_meta(&base, None, 64).await?;
    if page.next_start_after.is_some() {
        return Err("inventory exceeds fixture bound".into());
    }
    let mut candidates = Vec::new();
    let mut listed_head = false;
    for obj in page.objects {
        let path = obj.path.as_str();
        required.remove(path);
        let elapsed = age(obj.last_modified, now)?;
        if obj.etag.as_deref().is_none_or(str::is_empty) {
            return Err("missing inventory identity".into());
        }
        // ListObjectsV2 omits VersionId. Compare the metadata shared with HEAD;
        // the final direct HEAD recheck below still compares the pinned version.
        let matches_listing = |meta: &ObjectMeta| {
            meta.etag == obj.etag
                && meta.size == obj.size
                && meta.last_modified == obj.last_modified
        };
        if path == HEAD {
            listed_head = matches_listing(head);
            continue;
        }
        let rel = path.strip_prefix(&base).ok_or("outside catalog")?;
        if !known_immutable(rel) {
            return Err("unsupported catalog inventory".into());
        }
        // Before CAS a canonical successor can be paused arbitrarily long.
        // All candidate render IDs use the disjoint inline namespace.
        let pending_render = seq == 2
            && rel
                .rsplit('/')
                .next()
                .is_some_and(|name| name.starts_with("inline-"));
        let floor = if rel.starts_with("manifests/") {
            30 * DAY + SKEW
        } else {
            7 * DAY + SKEW
        };
        if !live.contains(path) && !pending_render && elapsed > floor {
            let meta = store.head_raw(path).await?.ok_or("candidate missing")?;
            if !matches_listing(&meta) {
                return Err("candidate differs from listing".into());
            }
            require_candidate_version(&meta)?;
            candidates.push((path.to_owned(), meta));
        }
    }
    if !required.is_empty() {
        return Err("incomplete live inventory".into());
    }
    if !listed_head
        || store
            .head_raw(HEAD)
            .await?
            .is_none_or(|m| m.version != head.version || m.last_modified != head.last_modified)
    {
        return Err("collection HEAD changed or missing".into());
    }
    let mut deleted = Vec::new();
    for (path, first) in candidates {
        // This recheck narrows the race window. The following unconditioned
        // DELETE is still separate and assumes the isolated fixture's writers.
        let last = store.head_raw(&path).await?.ok_or("candidate missing")?;
        require_candidate_version(&last)?;
        if last.version != first.version
            || last.etag != first.etag
            || last.size != first.size
            || last.last_modified != first.last_modified
        {
            return Err("candidate changed between direct HEADs".into());
        }
        store.delete(&path).await?;
        deleted.push(path);
    }
    Ok(
        json!({"status":"collected","deleted": deleted, "head_modified":head.last_modified,"parent_protected":keep_parent}),
    )
}
