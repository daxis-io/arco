//! Stored encodings of `docs/spec/indexed-catalog-format-v1.md`.
//!
//! This module has no I/O and no cache. Every decoder checks bounds, the one
//! allowed encoding and the structure, so callers never see a half-checked value.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Error, Result, encode, invalid};

pub(crate) const HEAD_PATH: &str = "indexed/head";
pub(crate) const WIDTH: usize = 16;
pub(crate) const MAX_LEVEL: u8 = 7;
pub(crate) const MAX_KEY: usize = 640;
pub(crate) const MAX_VALUE: usize = 2_048;
/// Largest page a reader accepts. Writers cut pages at [`WRITE_PAGE`].
pub(crate) const MAX_PAGE: usize = 65_536;
pub(crate) const WRITE_PAGE: usize = 32_768;
pub(crate) const MAX_HEAD: usize = 262_144;
pub(crate) const MAX_HEAD_METADATA: usize = 65_536;
pub(crate) const MAX_HEAD_PAGES: usize = 512;
pub(crate) const MAX_RECENT: usize = 8;
pub(crate) const MAX_PACKS: usize = 16;
pub(crate) const MAX_PACK: usize = 4_194_304;
pub(crate) const MAX_PACK_INDEX: usize = 98_304;
pub(crate) const MAX_PACK_PAGES: usize = 900;
pub(crate) const MAX_PACK_ROOTS: usize = 64;
pub(crate) const MAX_CHECKPOINT: usize = 1_048_576;
pub(crate) const MAX_CHECKPOINT_ENTRIES: usize = 128;
pub(crate) const MAX_CHECKPOINT_LEVEL: u8 = 3;
pub(crate) const MAX_CHECKPOINT_PACKS: u64 = 2_097_152;
/// A pack up to this size is read whole if its index is not known. Packs of single
/// creates measured at most 302,371 bytes.
pub(crate) const SMALL_PACK: u64 = 327_680;
/// The most bytes that one operation reads as whole packs before it knows that it
/// needs them. The largest measured create after a restart read 2.8 MB in all.
pub(crate) const MAX_WHOLE_BYTES: u64 = 3_145_728;
const MAX_SCOPE: usize = 256;
const MODE: &str = "direct_head";

const VERSION: u32 = 1;
const HEADER: usize = 16;
const HEAD_MAGIC: &[u8; 8] = b"ARCOHEAD";
const PACK_MAGIC: &[u8; 8] = b"ARCOPACK";
const CHECKPOINT_MAGIC: &[u8; 8] = b"ARCOCKPT";

/// Page bytes by digest. Slices share the object they were read from.
pub(crate) type Pages = BTreeMap<String, Bytes>;
type Lengths = BTreeMap<String, u64>;

pub(crate) fn digest(scope: &str, domain: &str, bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    digest_input(domain, scope, bytes, |part| hash.update(part));
    hex::encode(hash.finalize())
}

/// The exact bytes that a digest or a token tag covers.
pub(crate) fn digest_input(domain: &str, scope: &str, bytes: &[u8], mut add: impl FnMut(&[u8])) {
    add(b"arco/indexed/v1");
    for part in [domain.as_bytes(), scope.as_bytes(), bytes] {
        add(&(part.len() as u64).to_be_bytes());
        add(part);
    }
}

fn lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(crate) fn is_digest(value: &str) -> bool {
    lower_hex(value, 64)
}
pub(crate) fn is_id(value: &str) -> bool {
    lower_hex(value, 32)
}
/// The format's own strings never need a JSON escape.
fn plain(value: &str, max: usize) -> bool {
    (1..=max).contains(&value.len())
        && value
            .bytes()
            .all(|b| (0x21..=0x7e).contains(&b) && b != b'"' && b != b'\\')
}
pub(crate) fn is_key(value: &str) -> bool {
    plain(value, MAX_KEY)
}

pub(crate) fn pack_path(id: &str) -> String {
    format!("indexed/packs/{id}")
}
pub(crate) fn checkpoint_path(id: &str) -> String {
    format!("indexed/checkpoints/{id}")
}

/// Parses the one allowed encoding. Re-encoding also catches omitted fields,
/// whitespace, escapes and another field or map order.
pub(crate) fn canonical<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T> {
    let value = serde_json::from_slice(bytes)?;
    if encode(&value)? != bytes {
        return Err(invalid("encoding is not canonical"));
    }
    Ok(value)
}

fn frame<'a>(
    magic: &[u8; 8],
    metadata: &impl Serialize,
    payload: impl IntoIterator<Item = &'a Bytes>,
) -> Result<(Vec<u8>, usize)> {
    let metadata = encode(metadata)?;
    let length = u32::try_from(metadata.len()).map_err(|_| invalid("metadata length"))?;
    let mut bytes = Vec::with_capacity(HEADER + metadata.len());
    bytes.extend(magic);
    bytes.extend(VERSION.to_be_bytes());
    bytes.extend(length.to_be_bytes());
    bytes.extend(metadata);
    let start = bytes.len();
    for part in payload {
        bytes.extend_from_slice(part);
    }
    Ok((bytes, start))
}

/// Returns the payload start. The version is checked before metadata is parsed.
fn open_frame(magic: &[u8; 8], bytes: &[u8]) -> Result<usize> {
    let word = |at: usize| -> Option<u32> {
        let word = bytes.get(at..at + 4)?;
        Some(u32::from_be_bytes(word.try_into().ok()?))
    };
    if bytes.get(..8) != Some(magic.as_slice()) {
        return Err(invalid("object magic"));
    }
    match word(8) {
        Some(VERSION) => {}
        Some(_) => return Err(Error::Unsupported("object version")),
        None => return Err(invalid("short frame")),
    }
    let length = word(12).ok_or_else(|| invalid("short frame"))? as usize;
    match HEADER.checked_add(length) {
        Some(end) if end <= bytes.len() => Ok(end),
        _ => Err(invalid("metadata length")),
    }
}

fn metadata<T: DeserializeOwned + Serialize>(bytes: &[u8], end: usize) -> Result<T> {
    canonical(
        bytes
            .get(HEADER..end)
            .ok_or_else(|| invalid("metadata length"))?,
    )
}

fn validate_lengths(pages: &Lengths, limit: usize) -> Result<u64> {
    if pages.len() > limit
        || pages
            .iter()
            .any(|(digest, bytes)| !is_digest(digest) || !(1..=MAX_PAGE as u64).contains(bytes))
    {
        return Err(invalid("page directory"));
    }
    Ok(pages.values().sum())
}

fn lengths(pages: &Pages) -> Lengths {
    pages
        .iter()
        .map(|(digest, bytes)| (digest.clone(), bytes.len() as u64))
        .collect()
}

fn slice_pages(bytes: &Bytes, start: usize, directory: &Lengths) -> Result<Pages> {
    let mut at = start;
    let mut pages = Pages::new();
    for (digest, length) in directory {
        let end = at + *length as usize;
        if end > bytes.len() {
            return Err(invalid("page directory coverage"));
        }
        pages.insert(digest.clone(), bytes.slice(at..end));
        at = end;
    }
    if at != bytes.len() {
        return Err(invalid("page directory coverage"));
    }
    Ok(pages)
}

mod base64_bytes {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(value: &[u8], to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(&STANDARD.encode(value))
    }
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(from)?;
        STANDARD.decode(text).map_err(D::Error::custom)
    }
}

/// Reference to a large value object. Version 1 checks it but never writes one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ValueRef {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub bytes: u64,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cell {
    pub generation: u64,
    pub expires_at_ms: Option<i64>,
    #[serde(with = "base64_bytes")]
    pub value: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<ValueRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ref {
    pub digest: String,
    pub bytes: u64,
    pub level: u8,
    pub count: u64,
    /// The revision that created the page, which also gives its place.
    pub revision: u64,
    pub first: String,
    pub last: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Node {
    #[serde(rename = "leaf.v1")]
    Leaf(Vec<(String, Cell)>),
    #[serde(rename = "branch.v1")]
    Branch(Vec<Ref>),
}

/// The most entries below a page of `level` with `width` entries in each page.
fn most_below(width: usize, level: u8) -> u64 {
    (width as u64).saturating_pow(u32::from(level) + 1)
}

pub(crate) fn validate_ref(page: &Ref) -> Result<()> {
    let keys = if page.count == 0 {
        page.level == 0 && page.first.is_empty() && page.last.is_empty()
    } else {
        is_key(&page.first) && is_key(&page.last) && page.first <= page.last
    };
    if !keys
        || !is_digest(&page.digest)
        || !(1..=MAX_PAGE as u64).contains(&page.bytes)
        || page.level > MAX_LEVEL
        || page.count > most_below(WIDTH, page.level)
    {
        return Err(invalid("page reference"));
    }
    Ok(())
}

fn validate_cell(cell: &Cell, revision: u64) -> bool {
    cell.generation <= revision
        && cell.value.len() <= MAX_VALUE
        && cell.object.as_ref().is_none_or(|object| {
            is_id(&object.id)
                && is_digest(&object.digest)
                && (1..=MAX_PACK as u64).contains(&object.bytes)
                && (1..=32).contains(&object.kind.len())
                && object
                    .kind
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
        })
}

/// Checks a page and computes everything its reference must say about it.
fn describe(scope: &str, node: &Node, bytes: &[u8], revision: u64) -> Result<Ref> {
    let (level, count, first, last) = match node {
        Node::Leaf(entries) => {
            let ordered = entries.windows(2).all(|pair| pair[0].0 < pair[1].0);
            if entries.len() > WIDTH
                || !ordered
                || entries
                    .iter()
                    .any(|(key, cell)| !is_key(key) || !validate_cell(cell, revision))
            {
                return Err(invalid("leaf entries"));
            }
            let key = |entry: Option<&(String, Cell)>| {
                entry.map_or_else(String::new, |(key, _)| key.clone())
            };
            (
                0,
                entries.len() as u64,
                key(entries.first()),
                key(entries.last()),
            )
        }
        Node::Branch(children) => {
            let (Some(first), Some(last)) = (children.first(), children.last()) else {
                return Err(invalid("empty branch"));
            };
            if children.len() > WIDTH || !children.windows(2).all(|p| p[0].last < p[1].first) {
                return Err(invalid("branch children"));
            }
            let mut count = 0_u64;
            for child in children {
                validate_ref(child)?;
                if child.count == 0 || child.level != first.level || child.revision > revision {
                    return Err(invalid("branch children"));
                }
                count = count
                    .checked_add(child.count)
                    .ok_or_else(|| invalid("cell count"))?;
            }
            (
                first.level + 1,
                count,
                first.first.clone(),
                last.last.clone(),
            )
        }
    };
    let page = Ref {
        digest: digest(scope, "page", bytes),
        bytes: bytes.len() as u64,
        level,
        count,
        revision,
        first,
        last,
    };
    validate_ref(&page)?;
    Ok(page)
}

/// Whether a page that was checked under `owner` also matches `page`. Two revisions
/// can create the same bytes, so only the creating revision may differ.
pub(crate) fn same_page(owner: &Ref, node: &Node, page: &Ref) -> bool {
    let newest = match node {
        Node::Leaf(cells) => cells.iter().map(|(_, cell)| cell.generation).max(),
        Node::Branch(children) => children.iter().map(|child| child.revision).max(),
    };
    newest.is_none_or(|newest| newest <= page.revision)
        && *owner
            == Ref {
                revision: owner.revision,
                ..page.clone()
            }
}

/// Encodes a page created by `revision`. Cutting pages is the tree's job.
pub(crate) fn encode_page(scope: &str, node: &Node, revision: u64) -> Result<(Ref, Bytes)> {
    let bytes = encode(node)?;
    let page = describe(scope, node, &bytes, revision)?;
    Ok((page, Bytes::from(bytes)))
}

/// Authenticates first: only correct bytes can be reported as unsupported.
fn unknown_tag(bytes: &[u8], known: [&[u8]; 2]) -> bool {
    bytes.starts_with(b"{\"") && !known.iter().any(|tag| bytes.starts_with(tag))
}

pub(crate) fn decode_page(scope: &str, expected: &Ref, bytes: &[u8]) -> Result<Node> {
    validate_ref(expected)?;
    if bytes.len() as u64 != expected.bytes || digest(scope, "page", bytes) != expected.digest {
        return Err(invalid("page digest"));
    }
    if unknown_tag(bytes, [b"{\"leaf.v1\":", b"{\"branch.v1\":"]) {
        return Err(Error::Unsupported("page type"));
    }
    let node: Node = canonical(bytes)?;
    if describe(scope, &node, bytes, expected.revision)? != *expected {
        return Err(invalid("page differs from its reference"));
    }
    Ok(node)
}

/// Identity that the allocation record gives one root.
///
/// An operation ID is never reused. A replaced backing storage would be a new
/// incarnation of the same operation, and it is another root as well.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Allocation {
    pub(crate) id: Uuid,
    pub(crate) incarnation: u64,
}

impl Allocation {
    /// Names the root of one provisioning operation. Incarnations start at 1.
    pub const fn new(operation_id: Uuid, incarnation: u64) -> Self {
        Self {
            id: operation_id,
            incarnation,
        }
    }

    /// The operation ID of the allocation record.
    pub const fn operation_id(&self) -> Uuid {
        self.id
    }

    /// The incarnation of the root within its provisioning operation.
    pub const fn incarnation(&self) -> u64 {
        self.incarnation
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Write {
    pub sequence: u64,
    pub attempt: String,
}

/// The last entry of a permission ledger prefix. HEAD names the settled prefix
/// that every request on it uses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Permissions {
    /// Place of the entry in the ledger.
    pub sequence: u64,
    /// The entry in that place, which is created once.
    pub event_id: String,
}

/// An immutable permission snapshot selected by HEAD. The caller authenticates
/// the object and proves the ledger prefix leading to the named position.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionCheckpoint {
    /// Last ledger entry applied to the snapshot.
    pub position: Permissions,
    /// Lowercase hexadecimal digest of the checkpoint.
    pub digest: String,
    /// Encoded length of the checkpoint object in bytes.
    pub bytes: u64,
}

impl PermissionCheckpoint {
    fn validate(&self, named: Option<&Permissions>) -> Result<()> {
        let Some(named) = named else {
            return Err(invalid("permission checkpoint without a position"));
        };
        if self.position.sequence == 0
            || !plain(&self.position.event_id, 128)
            || !is_digest(&self.digest)
            || !(1..=1_048_576).contains(&self.bytes)
            || !matches!(
                named.sequence.checked_sub(self.position.sequence),
                Some(0..=8)
            )
            || (self.position.sequence == named.sequence && self.position != *named)
        {
            return Err(invalid("permission checkpoint"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct History {
    pub oldest: u64,
    pub retention_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Root {
    pub revision: u64,
    pub commit_id: String,
    pub committed_at_ms: i64,
    pub catalog: Ref,
    pub records: Ref,
}

impl Root {
    pub(crate) fn trees(&self) -> [&Ref; 2] {
        [&self.catalog, &self.records]
    }

    fn validate(&self) -> Result<()> {
        for tree in self.trees() {
            validate_ref(tree)?;
            if tree.revision > self.revision {
                return Err(invalid("root is older than its tree"));
            }
        }
        if !is_digest(&self.commit_id) || self.committed_at_ms <= 0 {
            return Err(invalid("root identity or time"));
        }
        Ok(())
    }
}

/// Consecutive revisions with times that never go down.
fn validate_roots(roots: &[Root]) -> Result<()> {
    for root in roots {
        root.validate()?;
    }
    if !roots.windows(2).all(|pair| {
        pair[0].revision.checked_add(1) == Some(pair[1].revision)
            && pair[0].committed_at_ms <= pair[1].committed_at_ms
    }) {
        return Err(invalid("root order"));
    }
    Ok(())
}

pub(crate) fn commit_id(
    scope: &str,
    allocation: &Allocation,
    revision: u64,
    attempt: &str,
) -> Result<String> {
    Ok(digest(
        scope,
        "commit",
        &encode(&(&allocation.id, allocation.incarnation, revision, attempt))?,
    ))
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PackRef {
    pub object: String,
    pub bytes: u64,
    pub digest: String,
    pub index_bytes: u64,
    pub index_digest: String,
    pub first: u64,
    pub last: u64,
}

impl PackRef {
    fn validate(&self) -> Result<()> {
        if !is_id(&self.object)
            || !is_digest(&self.digest)
            || !is_digest(&self.index_digest)
            || self.bytes > MAX_PACK as u64
            || self.index_bytes <= HEADER as u64
            || self.index_bytes > MAX_PACK_INDEX as u64
            || self.index_bytes > self.bytes
            || self.first > self.last
        {
            return Err(invalid("pack reference"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pointer {
    pub object: String,
    pub offset: u64,
    pub bytes: u64,
    pub digest: String,
    pub level: u8,
    pub count: u64,
    pub first: u64,
    pub last: u64,
}

impl Pointer {
    /// Whether both describe the same page, wherever it is stored.
    pub(crate) fn same_page(&self, other: &Self) -> bool {
        *self
            == Self {
                object: self.object.clone(),
                offset: self.offset,
                ..other.clone()
            }
    }

    fn validate(&self) -> Result<()> {
        if !is_id(&self.object)
            || !is_digest(&self.digest)
            || !(1..=MAX_PAGE as u64).contains(&self.bytes)
            || self
                .offset
                .checked_add(self.bytes)
                .is_none_or(|end| end > MAX_CHECKPOINT as u64)
            || self.level > MAX_CHECKPOINT_LEVEL
            || self.count == 0
            || self.count > most_below(MAX_CHECKPOINT_ENTRIES, self.level).min(MAX_CHECKPOINT_PACKS)
            || self.first > self.last
        {
            return Err(invalid("checkpoint pointer"));
        }
        Ok(())
    }
}

/// Requires ranges to follow `next` without a gap and returns the revision after them.
fn cover(next: u64, ranges: impl Iterator<Item = (u64, u64)>) -> Result<u64> {
    let mut next = next;
    for (first, last) in ranges {
        if first != next {
            return Err(invalid("revision coverage"));
        }
        next = last
            .checked_add(1)
            .ok_or_else(|| invalid("revision overflow"))?;
    }
    Ok(next)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HeadMetadata {
    pub scope: String,
    pub allocation: Allocation,
    mode: String,
    pub write: Write,
    pub restore_generation: u64,
    pub permissions: Option<Permissions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_checkpoint: Option<PermissionCheckpoint>,
    pub history: History,
    pub current: Root,
    pub recent: Vec<Root>,
    pub packs: Vec<PackRef>,
    pub checkpoint: Option<Pointer>,
    pages: Lengths,
}

impl HeadMetadata {
    /// Checked both before a permission CAS and when comparing witnessed HEADs.
    /// A checkpoint may be backfilled at the exact legacy position. After that
    /// it is immutable until a later permission publication advances it.
    pub(crate) fn keeps_permissions(&self, previous: &Self) -> bool {
        let Some(old) = &previous.permissions else {
            return true;
        };
        let Some(new) = &self.permissions else {
            return false;
        };
        if new.sequence < old.sequence || (new.sequence == old.sequence && new != old) {
            return false;
        }
        if self.permission_checkpoint == previous.permission_checkpoint {
            return true;
        }
        let Some(checkpoint) = &self.permission_checkpoint else {
            return false;
        };
        if new == old {
            return previous.permission_checkpoint.is_none() && checkpoint.position == *old;
        }
        // A replacement must advance the old checkpoint. When it covers a
        // previously observed position exactly it must identify the same entry.
        previous
            .permission_checkpoint
            .as_ref()
            .is_none_or(|prior| checkpoint.position.sequence > prior.position.sequence)
            && (checkpoint.position.sequence != old.sequence || checkpoint.position == *old)
    }
}

/// A checked HEAD. Carrying `metadata` forward keeps fields a writer does not change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub metadata: HeadMetadata,
    pages: Pages,
}

impl Head {
    /// The first HEAD of an allocation, with two empty trees at revision 0.
    pub(crate) fn genesis(
        scope: &str,
        allocation: Allocation,
        attempt: &str,
        retention_ms: u64,
        now_ms: i64,
    ) -> Result<Self> {
        let (empty, bytes) = encode_page(scope, &Node::Leaf(Vec::new()), 0)?;
        let root = Root {
            revision: 0,
            commit_id: commit_id(scope, &allocation, 0, attempt)?,
            committed_at_ms: now_ms,
            catalog: empty.clone(),
            records: empty.clone(),
        };
        let mut head = Self {
            metadata: HeadMetadata {
                scope: scope.into(),
                allocation,
                mode: MODE.into(),
                write: Write {
                    sequence: 1,
                    attempt: attempt.into(),
                },
                restore_generation: 0,
                permissions: None,
                permission_checkpoint: None,
                history: History {
                    oldest: 0,
                    retention_ms,
                },
                current: root.clone(),
                recent: vec![root],
                packs: Vec::new(),
                checkpoint: None,
                pages: Lengths::new(),
            },
            pages: Pages::new(),
        };
        head.set_pages(Pages::from([(empty.digest, bytes)]));
        Ok(head)
    }

    pub(crate) fn pages(&self) -> &Pages {
        &self.pages
    }

    pub(crate) fn set_pages(&mut self, pages: Pages) {
        self.metadata.pages = lengths(&pages);
        self.pages = pages;
    }

    /// Every HEAD write goes through here, so no two HEADs have equal bytes.
    pub(crate) fn begin_write(&mut self, attempt: &str) -> Result<()> {
        self.metadata.write = Write {
            sequence: self
                .metadata
                .write
                .sequence
                .checked_add(1)
                .ok_or_else(|| invalid("write sequence overflow"))?,
            attempt: attempt.into(),
        };
        Ok(())
    }

    fn validate(&self, scope: &str) -> Result<()> {
        let head = &self.metadata;
        if head.mode != MODE {
            return Err(Error::Unsupported("publication mode"));
        }
        if head.scope != scope || !plain(scope, MAX_SCOPE) {
            return Err(invalid("HEAD scope"));
        }
        if head.allocation.incarnation == 0
            || head.write.sequence == 0
            || !is_id(&head.write.attempt)
            || head
                .permissions
                .as_ref()
                .is_some_and(|prefix| !plain(&prefix.event_id, 128))
            || head.history.oldest > head.current.revision
            || head.recent.len() > MAX_RECENT
            || head.packs.len() > MAX_PACKS
        {
            return Err(invalid("HEAD fields"));
        }
        if let Some(checkpoint) = &head.permission_checkpoint {
            checkpoint.validate(head.permissions.as_ref())?;
        }
        validate_lengths(&head.pages, MAX_HEAD_PAGES)?;
        head.current.validate()?;
        validate_roots(&head.recent)?;
        let mut next = 0;
        if let Some(checkpoint) = &head.checkpoint {
            checkpoint.validate()?;
            next = cover(next, [(checkpoint.first, checkpoint.last)].into_iter())?;
        }
        for pack in &head.packs {
            pack.validate()?;
        }
        next = cover(next, head.packs.iter().map(|pack| (pack.first, pack.last)))?;
        let recent = next;
        next = cover(
            next,
            head.recent
                .iter()
                .map(|root| (root.revision, root.revision)),
        )?;
        if next.checked_sub(1) != Some(head.current.revision)
            || head.recent.last().is_some_and(|root| *root != head.current)
        {
            return Err(invalid("current root differs from selected roots"));
        }
        if head.recent.iter().any(|root| {
            root.trees()
                .iter()
                .any(|tree| tree.revision >= recent && !self.pages.contains_key(&tree.digest))
        }) || (head.recent.is_empty() && !self.pages.is_empty())
        {
            return Err(invalid("HEAD pages differ from recent roots"));
        }
        Ok(())
    }

    /// Fails as temporary when only packing can make room.
    pub(crate) fn encode(&self) -> Result<Bytes> {
        let (bytes, start) = frame(HEAD_MAGIC, &self.metadata, self.pages.values())?;
        if bytes.len() > MAX_HEAD
            || start - HEADER > MAX_HEAD_METADATA
            || self.pages.len() > MAX_HEAD_PAGES
            || self.metadata.recent.len() > MAX_RECENT
        {
            return Err(Error::Backpressure("HEAD is full; pack before retry"));
        }
        self.validate(&self.metadata.scope)?;
        Ok(Bytes::from(bytes))
    }

    pub(crate) fn decode(scope: &str, bytes: &Bytes) -> Result<Self> {
        if bytes.len() > MAX_HEAD {
            return Err(invalid("HEAD byte bound"));
        }
        let start = open_frame(HEAD_MAGIC, bytes)?;
        if start - HEADER > MAX_HEAD_METADATA {
            return Err(invalid("HEAD metadata bound"));
        }
        let metadata: HeadMetadata = metadata(bytes, start).map_err(|error| {
            // A new mode may come with fields this version cannot parse.
            #[derive(Deserialize)]
            struct Probe {
                mode: String,
            }
            match serde_json::from_slice::<Probe>(&bytes[HEADER..start]) {
                Ok(probe) if probe.mode != MODE => Error::Unsupported("publication mode"),
                _ => error,
            }
        })?;
        validate_lengths(&metadata.pages, MAX_HEAD_PAGES)?;
        let pages = slice_pages(bytes, start, &metadata.pages)?;
        let head = Self { metadata, pages };
        head.validate(scope)?;
        Ok(head)
    }
}

/// The checked first `index_bytes` of a pack.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PackIndex {
    scope: String,
    pub base: u64,
    pub first: u64,
    pub last: u64,
    pub roots: Vec<Root>,
    pages: Lengths,
}

impl PackIndex {
    /// Object range of one page.
    pub(crate) fn range(&self, pack: &PackRef, digest: &str) -> Option<std::ops::Range<u64>> {
        let length = *self.pages.get(digest)?;
        let before: u64 = self
            .pages
            .range::<str, _>((Bound::Unbounded, Bound::Excluded(digest)))
            .map(|(_, bytes)| bytes)
            .sum();
        let start = pack.index_bytes + before;
        Some(start..start + length)
    }

    pub(crate) fn root(&self, revision: u64) -> Option<&Root> {
        self.roots.iter().find(|root| root.revision == revision)
    }

    /// Whether one pack can hold this pack and the `next` one.
    pub(crate) fn joins(&self, next: &Self, base: u64) -> Result<bool> {
        let mut union = self.clone();
        union.base = base;
        union.last = next.last;
        union.roots.extend(next.roots.iter().cloned());
        union.pages.extend(next.pages.clone());
        let start = HEADER + encode(&union)?.len();
        Ok(union.fits(start))
    }

    /// Checks every limit of a pack whose pages begin at `start`.
    fn fits(&self, start: usize) -> bool {
        start as u64 + self.pages.values().sum::<u64>() <= MAX_PACK as u64
            && start <= MAX_PACK_INDEX
            && self.pages.len() <= MAX_PACK_PAGES
            && self.roots.len() <= MAX_PACK_ROOTS
    }
}

/// Renders a pack for revisions `first..=last`. `roots` may leave out trimmed ones.
/// Every page is hashed here, so that a damaged one never gets into a new pack.
pub(crate) fn encode_pack(
    scope: &str,
    object: &str,
    base: u64,
    (first, last): (u64, u64),
    roots: Vec<Root>,
    pages: &Pages,
) -> Result<(PackRef, PackIndex, Bytes)> {
    if pages
        .iter()
        .any(|(expected, bytes)| digest(scope, "page", bytes) != *expected)
    {
        return Err(invalid("page digest"));
    }
    let index = PackIndex {
        scope: scope.into(),
        base,
        first,
        last,
        roots,
        pages: lengths(pages),
    };
    let (bytes, start) = frame(PACK_MAGIC, &index, pages.values())?;
    if !index.fits(start) {
        return Err(Error::Backpressure("pack is full"));
    }
    let pack = PackRef {
        object: object.into(),
        bytes: bytes.len() as u64,
        digest: digest(scope, "pack", &bytes),
        index_bytes: start as u64,
        index_digest: digest(scope, "pack-index", &bytes[..start]),
        first,
        last,
    };
    decode_pack_index(scope, &pack, &bytes[..start])?;
    Ok((pack, index, Bytes::from(bytes)))
}

pub(crate) fn decode_pack_index(scope: &str, pack: &PackRef, bytes: &[u8]) -> Result<PackIndex> {
    pack.validate()?;
    if bytes.len() as u64 != pack.index_bytes
        || digest(scope, "pack-index", bytes) != pack.index_digest
    {
        return Err(invalid("pack index digest"));
    }
    if open_frame(PACK_MAGIC, bytes)? != bytes.len() {
        return Err(invalid("pack index length"));
    }
    let index: PackIndex = metadata(bytes, bytes.len())?;
    let total = validate_lengths(&index.pages, MAX_PACK_PAGES)?;
    validate_roots(&index.roots)?;
    if index.scope != scope
        || (index.first, index.last) != (pack.first, pack.last)
        || index.roots.len() > MAX_PACK_ROOTS
        || index
            .roots
            .first()
            .is_some_and(|root| root.revision < index.first)
        || index
            .roots
            .last()
            .is_some_and(|root| root.revision != index.last)
        || pack.index_bytes + total != pack.bytes
    {
        return Err(invalid("pack index fields"));
    }
    Ok(index)
}

/// Opens a whole pack. Its digest covers all bytes; each page is still checked
/// against its reference or by [`encode_pack`] before it is used.
pub(crate) fn decode_pack(
    scope: &str,
    pack: &PackRef,
    bytes: &Bytes,
) -> Result<(PackIndex, Pages)> {
    pack.validate()?;
    if bytes.len() as u64 != pack.bytes || digest(scope, "pack", bytes) != pack.digest {
        return Err(invalid("pack digest"));
    }
    let start = pack.index_bytes as usize;
    let index = decode_pack_index(scope, pack, &bytes[..start])?;
    let pages = slice_pages(bytes, start, &index.pages)?;
    Ok((index, pages))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum CheckpointPage {
    #[serde(rename = "checkpoint-leaf.v1")]
    Leaf(Vec<PackRef>),
    #[serde(rename = "checkpoint-branch.v1")]
    Branch(Vec<Pointer>),
}

/// Level, pack count and revision range of a checkpoint page.
fn describe_checkpoint(page: &CheckpointPage) -> Result<(u8, u64, u64, u64)> {
    let bounded = |length: usize| (1..=MAX_CHECKPOINT_ENTRIES).contains(&length);
    let (level, count, ranges): (u8, u64, Vec<(u64, u64)>) = match page {
        CheckpointPage::Leaf(packs) => {
            if !bounded(packs.len()) {
                return Err(invalid("checkpoint entries"));
            }
            for pack in packs {
                pack.validate()?;
            }
            (
                0,
                packs.len() as u64,
                packs.iter().map(|pack| (pack.first, pack.last)).collect(),
            )
        }
        CheckpointPage::Branch(children) => {
            let level = children.first().map_or(0, |child| child.level);
            if !bounded(children.len()) {
                return Err(invalid("checkpoint entries"));
            }
            let mut count = 0_u64;
            for child in children {
                child.validate()?;
                if child.level != level {
                    return Err(invalid("checkpoint level"));
                }
                count = count
                    .checked_add(child.count)
                    .ok_or_else(|| invalid("checkpoint count"))?;
            }
            (
                level + 1,
                count,
                children.iter().map(|c| (c.first, c.last)).collect(),
            )
        }
    };
    let first = ranges.first().map_or(0, |range| range.0);
    let next = cover(first, ranges.into_iter())?;
    Ok((level, count, first, next - 1))
}

/// Collects the new pages of one checkpoint object, children before parents.
pub(crate) struct CheckpointWriter {
    scope: String,
    object: String,
    base: u64,
    offset: u64,
    pages: Vec<Bytes>,
}

impl CheckpointWriter {
    pub(crate) fn new(scope: &str, object: &str, base: u64) -> Self {
        Self {
            scope: scope.into(),
            object: object.into(),
            base,
            offset: 0,
            pages: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, page: &CheckpointPage) -> Result<Pointer> {
        let (level, count, first, last) = describe_checkpoint(page)?;
        let bytes = Bytes::from(encode(page)?);
        // The object starts with its metadata, whose length does not depend on pages.
        let start = frame(CHECKPOINT_MAGIC, &self.metadata(), [])?.1 as u64;
        let pointer = Pointer {
            object: self.object.clone(),
            offset: start + self.offset,
            bytes: bytes.len() as u64,
            digest: digest(&self.scope, "checkpoint-page", &bytes),
            level,
            count,
            first,
            last,
        };
        pointer.validate()?;
        self.offset += bytes.len() as u64;
        self.pages.push(bytes);
        Ok(pointer)
    }

    fn metadata(&self) -> CheckpointMetadata {
        CheckpointMetadata {
            scope: self.scope.clone(),
            base: self.base,
        }
    }

    pub(crate) fn finish(self) -> Result<Bytes> {
        let (bytes, _) = frame(CHECKPOINT_MAGIC, &self.metadata(), &self.pages)?;
        if self.pages.is_empty() || bytes.len() > MAX_CHECKPOINT {
            return Err(invalid("checkpoint object bound"));
        }
        Ok(Bytes::from(bytes))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointMetadata {
    scope: String,
    base: u64,
}

pub(crate) fn decode_checkpoint_page(
    scope: &str,
    pointer: &Pointer,
    bytes: &[u8],
) -> Result<CheckpointPage> {
    pointer.validate()?;
    if bytes.len() as u64 != pointer.bytes
        || digest(scope, "checkpoint-page", bytes) != pointer.digest
    {
        return Err(invalid("checkpoint page digest"));
    }
    if unknown_tag(
        bytes,
        [b"{\"checkpoint-leaf.v1\":", b"{\"checkpoint-branch.v1\":"],
    ) {
        return Err(Error::Unsupported("checkpoint page type"));
    }
    let page: CheckpointPage = canonical(bytes)?;
    if describe_checkpoint(&page)? != (pointer.level, pointer.count, pointer.first, pointer.last) {
        return Err(invalid("checkpoint page differs from its pointer"));
    }
    Ok(page)
}

/// Reads `base` from the start of a pack or checkpoint object that nothing selects.
pub(crate) fn object_base(scope: &str, bytes: &[u8]) -> Result<u64> {
    #[derive(Deserialize)]
    struct Origin {
        scope: String,
        base: u64,
    }
    let magic = if bytes.starts_with(PACK_MAGIC) {
        PACK_MAGIC
    } else {
        CHECKPOINT_MAGIC
    };
    let end = open_frame(magic, bytes)?;
    let origin: Origin = serde_json::from_slice(&bytes[HEADER..end])?;
    if origin.scope != scope {
        return Err(invalid("object scope"));
    }
    Ok(origin.base)
}

#[cfg(test)]
#[path = "format_tests.rs"]
mod tests;
