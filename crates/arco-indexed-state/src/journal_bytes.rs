//! Pure diagnostics over captured canonical HEAD bytes, outside ACK timing.
//! Inline traversal stops at external references; this is not a GC reachability proof.
use super::*;
use serde_json::value::RawValue;
use std::collections::BTreeSet;

/// Nonoverlapping components of the exact serialized HEAD.
#[derive(Debug, Default, Serialize)]
pub struct WireBytes {
    /// Complete captured body size.
    pub total: usize,
    /// Outer braces plus format/scope fields.
    pub fixed_metadata: usize,
    /// Current token field, including its preceding comma.
    pub current: usize,
    /// Recent token field, including its preceding comma.
    pub recent: usize,
    /// Selected pack references, not their object bytes.
    pub packs: usize,
    /// Archive reference field, zero when absent; not archive object bytes.
    pub archive: usize,
    /// Base64 characters of inline page values, excluding quotes and map keys.
    pub inline_base64: usize,
    /// Remaining inline field bytes, including keys, quotes and separators.
    pub inline_framing: usize,
}

/// Disjoint decoded page-byte components; row values can repeat across pages.
#[derive(Debug, Default, Serialize)]
pub struct PageBytes {
    /// Distinct pages in this category.
    pub count: usize,
    /// Canonical page JSON bytes before outer inline base64 encoding.
    pub decoded: usize,
    /// Raw cell value bytes whose generation equals the current revision.
    pub current_generation_values: usize,
    /// Raw cell value bytes from earlier generations.
    pub older_generation_values: usize,
    /// Extra characters from base64 encoding cell values inside page JSON.
    pub value_encoding_overhead: usize,
    /// Page JSON other than cell-value characters, including keys and references.
    pub metadata_and_framing: usize,
}

/// Captured-body accounting only; never a read, authorization or retention capability.
#[derive(Debug, Serialize)]
pub struct HeadByteLedger {
    /// Exact serialized-body partition.
    pub wire: WireBytes,
    /// Inline pages observed from the current root, stopping at external boundaries.
    pub current_inline: PageBytes,
    /// Inline pages observed only from recent roots in that same partial traversal.
    pub recent_only_observed: PageBytes,
    /// Other serialized inline pages; not a declaration that they are reclaimable.
    pub unclassified_inline: PageBytes,
    /// Unique external boundary references; their contents are not inspected.
    pub external_boundaries: usize,
    /// Raw size of all serialized inline pages.
    pub decoded_inline_bytes: usize,
    /// Outer inline base64 characters minus decoded page bytes.
    pub outer_encoding_overhead: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHead<'a> {
    #[serde(borrow)]
    format: &'a RawValue,
    scope: &'a RawValue,
    current: &'a RawValue,
    recent: &'a RawValue,
    inline: &'a RawValue,
    packs: &'a RawValue,
    archive: Option<&'a RawValue>,
}

fn field(name: &str, raw: &RawValue, comma: bool) -> usize {
    name.len() + 3 + raw.get().len() + usize::from(comma)
}

type Pages = BTreeMap<String, (Ref, Node)>;

fn walk(
    reference: &Ref,
    pages: &Pages,
    seen: &mut BTreeSet<String>,
    external: &mut BTreeMap<String, Ref>,
) -> Result<()> {
    let Some((actual, node)) = pages.get(&reference.digest) else {
        index::validate_ref(reference)?;
        if external
            .insert(reference.digest.clone(), reference.clone())
            .is_some_and(|old| old != *reference)
        {
            return Err(invalid("ledger external reference binding"));
        }
        return Ok(());
    };
    if actual != reference {
        return Err(invalid("ledger inline parent reference binding"));
    }
    if seen.insert(reference.digest.clone())
        && let Node::Branch(children) = node
    {
        for child in children {
            walk(child, pages, seen, external)?;
        }
    }
    Ok(())
}

impl PageBytes {
    fn add(&mut self, reference: &Ref, node: &Node, revision: u64) -> Result<()> {
        self.count += 1;
        self.decoded += reference.bytes;
        let mut raw_values = 0;
        let mut encoded_values = 0;
        if let Node::Leaf(rows) = node {
            for (_, cell) in rows {
                if cell.generation > revision {
                    return Err(invalid("ledger future row generation"));
                }
                if let Some(value) = &cell.value {
                    raw_values += value.len();
                    encoded_values += byte_string::encode(value).len();
                    if cell.generation == revision {
                        self.current_generation_values += value.len();
                    } else {
                        self.older_generation_values += value.len();
                    }
                }
            }
        }
        self.value_encoding_overhead += encoded_values - raw_values;
        self.metadata_and_framing += reference.bytes - encoded_values;
        Ok(())
    }
}

/// Inspects already captured bytes under an authority's scope without any I/O or cache access.
/// Requires the existing canonical V3/V4 representation. Counts are diagnostic;
/// external pack/archive contents and obsolete in-memory staged pages are unknown.
pub fn inspect(authority: &Authority, bytes: &[u8]) -> Result<HeadByteLedger> {
    if bytes.len() > MAX_HEAD_BYTES {
        return Err(Error::Backpressure("ledger HEAD byte limit"));
    }
    let head: Head = serde_json::from_slice(bytes)?;
    authority.validate_head(&head)?;
    if encode(&head)? != bytes {
        return Err(invalid("ledger requires canonical HEAD bytes"));
    }
    let raw: RawHead<'_> = serde_json::from_slice(bytes)?;
    let inline_base64 = head.inline.values().map(String::len).sum();
    let wire = WireBytes {
        total: bytes.len(),
        fixed_metadata: 2 + field("format", raw.format, false) + field("scope", raw.scope, true),
        current: field("current", raw.current, true),
        recent: field("recent", raw.recent, true),
        packs: field("packs", raw.packs, true),
        archive: raw.archive.map_or(0, |v| field("archive", v, true)),
        inline_base64,
        inline_framing: field("inline", raw.inline, true) - inline_base64,
    };
    if wire.total
        != wire.fixed_metadata
            + wire.current
            + wire.recent
            + wire.packs
            + wire.archive
            + wire.inline_base64
            + wire.inline_framing
    {
        return Err(invalid("ledger wire partition"));
    }
    let mut pages = Pages::new();
    for (digest, value) in &head.inline {
        let bytes = byte_string::decode(value, MAX_NODE_BYTES)?;
        let node: Node = serde_json::from_slice(&bytes)?;
        let (reference, canonical) = index::reference(&head.scope, &node)?;
        if &reference.digest != digest || canonical != bytes {
            return Err(invalid("ledger inline canonical page or digest"));
        }
        pages.insert(digest.clone(), (reference, node));
    }
    let mut current = BTreeSet::new();
    let mut recent = BTreeSet::new();
    let mut external = BTreeMap::new();
    walk(&head.current.state, &pages, &mut current, &mut external)?;
    for token in &head.recent {
        walk(&token.state, &pages, &mut recent, &mut external)?;
    }
    let mut result = HeadByteLedger {
        wire,
        current_inline: PageBytes::default(),
        recent_only_observed: PageBytes::default(),
        unclassified_inline: PageBytes::default(),
        external_boundaries: external.len(),
        decoded_inline_bytes: 0,
        outer_encoding_overhead: 0,
    };
    for (digest, (reference, node)) in pages {
        result.decoded_inline_bytes += reference.bytes;
        let category = if current.contains(&digest) {
            &mut result.current_inline
        } else if recent.contains(&digest) {
            &mut result.recent_only_observed
        } else {
            &mut result.unclassified_inline
        };
        category.add(&reference, &node, head.current.revision)?;
    }
    result.outer_encoding_overhead = result.wire.inline_base64 - result.decoded_inline_bytes;
    Ok(result)
}
