//! Ordered, content-addressed copy-on-write pages. No authority is cached here.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Error, Result, Work, encode, invalid};

pub(crate) const WIDTH: usize = 16;
pub(crate) const MAX_DEPTH: u8 = 8;
pub(crate) const MAX_NODE_BYTES: usize = 64 * 1024;
pub(crate) const MAX_KEY_BYTES: usize = 1024;
pub(crate) const MAX_VALUE_BYTES: usize = 2048;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cell {
    pub generation: u64,
    pub expires_at_ms: Option<i64>,
    #[serde(with = "crate::byte_string")]
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ref {
    pub digest: String,
    pub bytes: usize,
    pub level: u8,
    pub count: u64,
    pub first: String,
    pub last: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Node {
    Leaf(Vec<(String, Cell)>),
    Branch(Vec<Ref>),
}

pub(crate) fn digest(scope: &str, bytes: &[u8]) -> String {
    commitment(scope, b"page", bytes)
}

pub(crate) fn commitment(scope: &str, domain: &[u8], bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(b"arco/incremental-catalog-probe/v3");
    hash.update((domain.len() as u64).to_be_bytes());
    hash.update(domain);
    hash.update((scope.len() as u64).to_be_bytes());
    hash.update(scope.as_bytes());
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
    hex::encode(hash.finalize())
}

pub(crate) fn reference(scope: &str, node: &Node) -> Result<(Ref, Vec<u8>)> {
    let bytes = encode(node)?;
    if bytes.len() > MAX_NODE_BYTES {
        return Err(Error::Backpressure("index page exceeds byte limit"));
    }
    let (level, count, first, last) = match node {
        Node::Leaf(entries) => {
            if entries.len() > WIDTH {
                return Err(invalid("index leaf width"));
            }
            let mut previous: Option<&str> = None;
            for (key, cell) in entries {
                if key.is_empty()
                    || key.len() > MAX_KEY_BYTES
                    || previous.is_some_and(|p| p >= key.as_str())
                    || cell
                        .value
                        .as_ref()
                        .is_some_and(|v| v.len() > MAX_VALUE_BYTES)
                {
                    return Err(invalid("index leaf ordering or value bound"));
                }
                previous = Some(key);
            }
            (
                0,
                entries.len() as u64,
                entries.first().map_or("", |(key, _)| key).to_owned(),
                entries.last().map_or("", |(key, _)| key).to_owned(),
            )
        }
        Node::Branch(children) => {
            if children.is_empty() || children.len() > WIDTH {
                return Err(invalid("index branch width"));
            }
            let first = children.first().ok_or_else(|| invalid("empty branch"))?;
            let mut previous: Option<&str> = None;
            let mut count = 0_u64;
            for child in children {
                validate_ref(child)?;
                if child.count == 0
                    || child.level != first.level
                    || previous.is_some_and(|p| p >= child.first.as_str())
                {
                    return Err(invalid("index child ordering or depth"));
                }
                count = count
                    .checked_add(child.count)
                    .ok_or_else(|| invalid("row count overflow"))?;
                previous = Some(&child.last);
            }
            let last = children.last().ok_or_else(|| invalid("empty branch"))?;
            (
                first.level + 1,
                count,
                first.first.clone(),
                last.last.clone(),
            )
        }
    };
    let reference = Ref {
        digest: digest(scope, &bytes),
        bytes: bytes.len(),
        level,
        count,
        first,
        last,
    };
    validate_ref(&reference)?;
    Ok((reference, bytes))
}

pub(crate) fn validate_ref(reference: &Ref) -> Result<()> {
    let valid_hash = reference.digest.len() == 64
        && reference
            .digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if !valid_hash
        || reference.bytes == 0
        || reference.bytes > MAX_NODE_BYTES
        || reference.level > MAX_DEPTH
        || reference.first.len() > MAX_KEY_BYTES
        || reference.last.len() > MAX_KEY_BYTES
        || (reference.count == 0
            && (reference.level != 0 || !reference.first.is_empty() || !reference.last.is_empty()))
        || (reference.count != 0
            && (reference.first.is_empty() || reference.first > reference.last))
    {
        return Err(invalid("invalid index reference"));
    }
    Ok(())
}

pub(crate) fn decode(scope: &str, expected: &Ref, bytes: &[u8], work: &mut Work) -> Result<Node> {
    if bytes.len() != expected.bytes
        || bytes.len() > MAX_NODE_BYTES
        || digest(scope, bytes) != expected.digest
    {
        return Err(invalid("index page digest or byte bound"));
    }
    let node: Node = serde_json::from_slice(bytes)?;
    let (actual, _) = reference(scope, &node)?;
    if actual != *expected {
        return Err(invalid("index page differs from parent reference"));
    }
    work.nodes_authenticated += 1;
    Ok(node)
}

pub(crate) fn choose(children: &[Ref], key: &str) -> Result<usize> {
    children
        .iter()
        .position(|child| key <= child.last.as_str())
        .or_else(|| children.len().checked_sub(1))
        .ok_or_else(|| invalid("empty index branch"))
}

pub(crate) fn store_node(
    scope: &str,
    node: Node,
    pending: &mut BTreeMap<String, Vec<u8>>,
    work: &mut Work,
) -> Result<Ref> {
    let (reference, bytes) = reference(scope, &node)?;
    work.nodes_hashed += 1;
    work.bytes_hashed += bytes.len() as u64;
    pending.insert(reference.digest.clone(), bytes);
    Ok(reference)
}

pub(crate) fn bulk(
    scope: &str,
    rows: BTreeMap<String, Cell>,
) -> Result<(Ref, BTreeMap<String, Vec<u8>>)> {
    bulk_with_fill(scope, rows, WIDTH)
}

pub(crate) fn bulk_with_fill(
    scope: &str,
    rows: BTreeMap<String, Cell>,
    fill: usize,
) -> Result<(Ref, BTreeMap<String, Vec<u8>>)> {
    let rows: Vec<_> = rows.into_iter().collect();
    let mut nodes = BTreeMap::new();
    let mut work = Work::default();
    let mut level = Vec::new();
    if rows.is_empty() {
        level.push(store_node(
            scope,
            Node::Leaf(Vec::new()),
            &mut nodes,
            &mut work,
        )?);
    } else {
        for chunk in rows.chunks(fill) {
            level.push(store_node(
                scope,
                Node::Leaf(chunk.to_vec()),
                &mut nodes,
                &mut work,
            )?);
        }
    }
    while level.len() > 1 {
        level = level
            .chunks(fill)
            .map(|chunk| store_node(scope, Node::Branch(chunk.to_vec()), &mut nodes, &mut work))
            .collect::<Result<_>>()?;
    }
    let root = level.pop().ok_or_else(|| invalid("bulk root missing"))?;
    Ok((root, nodes))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn page_vectors_bind_scope_generation_tombstones_and_expiry() {
        let vectors: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../vectors/page-v3.json")).unwrap();
        for vector in vectors {
            let scope = vector["scope"].as_str().unwrap();
            let node: Node = serde_json::from_value(vector["node"].clone()).unwrap();
            let (owner, wire) = reference(scope, &node).unwrap();
            assert_eq!(wire, vector["wire"].as_str().unwrap().as_bytes());
            assert_eq!(owner.digest, vector["digest"].as_str().unwrap());
            decode(scope, &owner, &wire, &mut Work::default()).unwrap();
            let mut wrong = owner.clone();
            wrong.count += 1;
            assert!(decode(scope, &wrong, &wire, &mut Work::default()).is_err());
            assert_ne!(
                digest(scope, &wire),
                commitment(scope, b"pack-index", &wire)
            );
        }
    }

    #[test]
    fn compact_cells_distinguish_empty_live_values_and_tombstones() {
        let live = Cell {
            generation: 1,
            expires_at_ms: None,
            value: Some(vec![]),
        };
        let dead = Cell {
            value: None,
            ..live.clone()
        };
        assert_eq!(serde_json::to_value(&live).unwrap()["value"], "");
        assert!(serde_json::to_value(&dead).unwrap()["value"].is_null());
        for cell in [live, dead] {
            assert_eq!(
                serde_json::from_slice::<Cell>(&encode(&cell).unwrap()).unwrap(),
                cell
            );
        }
        assert!(
            serde_json::from_str::<Cell>(
                r#"{"generation":1,"expires_at_ms":null,"value":[0,255]}"#
            )
            .is_err()
        );
    }

    #[test]
    fn malformed_bounds_order_and_overlapping_branches_are_rejected() {
        let cell = Cell {
            generation: 1,
            expires_at_ms: None,
            value: Some(vec![1]),
        };
        assert!(
            reference(
                "scope",
                &Node::Leaf(vec![("z".into(), cell.clone()), ("a".into(), cell.clone())])
            )
            .is_err()
        );
        let (owner, _) = reference("scope", &Node::Leaf(vec![("key".into(), cell)])).unwrap();
        assert!(reference("scope", &Node::Branch(vec![owner.clone(), owner.clone()])).is_err());
        let live = Cell {
            generation: 1,
            expires_at_ms: None,
            value: Some(vec![1]),
        };
        let (left, _) = reference(
            "scope",
            &Node::Leaf(vec![("a".into(), live.clone()), ("m".into(), live.clone())]),
        )
        .unwrap();
        let (right, _) = reference(
            "scope",
            &Node::Leaf(vec![("g".into(), live.clone()), ("z".into(), live)]),
        )
        .unwrap();
        let overlapping = Node::Branch(vec![left, right]);
        assert!(reference("scope", &overlapping).is_err());
        // A matching digest is insufficient: raw wire with overlapping intervals
        // must fail even when its claimed outer bounds and count look plausible.
        let wire = encode(&overlapping).unwrap();
        let forged = Ref {
            digest: digest("scope", &wire),
            bytes: wire.len(),
            level: 1,
            count: 4,
            first: "a".into(),
            last: "z".into(),
        };
        assert!(decode("scope", &forged, &wire, &mut Work::default()).is_err());
        let mut bad = owner;
        bad.level = MAX_DEPTH + 1;
        assert!(validate_ref(&bad).is_err());
    }
}
