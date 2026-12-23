//! Fixture-only physical HEAD envelope. Logical V3/V4 state is unchanged.
//!
//! Eight magic/version bytes, a big-endian u32 metadata length, canonical JSON
//! metadata, then raw inline page bytes in digest order. Offsets are relative to
//! the page payload and must cover it contiguously. Content authentication stays
//! with the existing selected-page reader; framing is not a new trust source.
use super::{
    Authority, Error, Head, MAX_HEAD_BYTES, Result, Span, byte_string, encode, hex_hash, invalid,
};
use crate::index::MAX_NODE_BYTES;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const MAGIC: &[u8; 8] = b"ARCOHF01";
const HEADER: usize = 12;
const MAX_METADATA: usize = 64 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    head: Head,
    pages: BTreeMap<String, Span>,
}

pub(super) fn encode_head(head: &Head) -> Result<Vec<u8>> {
    // Preserve the old logical capacity rather than admitting bigger tails.
    if encode(head)?.len() > MAX_HEAD_BYTES {
        return Err(Error::Backpressure("HEAD byte limit; pack before retry"));
    }
    let (metadata, payload) = frame_parts(head, MAX_HEAD_BYTES)?;
    if metadata.len() > MAX_METADATA || HEADER + metadata.len() + payload.len() > MAX_HEAD_BYTES {
        return Err(Error::Backpressure("physical HEAD byte limit"));
    }
    let mut bytes = Vec::with_capacity(HEADER + metadata.len() + payload.len());
    bytes.extend(MAGIC);
    bytes.extend((metadata.len() as u32).to_be_bytes());
    bytes.extend(metadata);
    bytes.extend(payload);
    Ok(bytes)
}

fn frame_parts(head: &Head, payload_limit: usize) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut metadata = Metadata {
        head: head.clone(),
        pages: BTreeMap::new(),
    };
    metadata.head.inline.clear();
    let mut payload = Vec::new();
    for (digest, text) in &head.inline {
        if !hex_hash(digest) {
            return Err(invalid("framed page digest key"));
        }
        let bytes = byte_string::decode(text, MAX_NODE_BYTES)?;
        if bytes.is_empty() || payload.len() + bytes.len() > payload_limit {
            return Err(invalid("framed page payload bound"));
        }
        metadata.pages.insert(
            digest.clone(),
            Span {
                offset: payload.len() as u64,
                bytes: bytes.len(),
            },
        );
        payload.extend(bytes);
    }
    Ok((encode(&metadata)?, payload))
}

#[cfg(feature = "test-utils")]
pub(super) fn candidate_sizes_fixture(head: &Head) -> Result<Comparison> {
    let (metadata, payload) = frame_parts(head, usize::MAX)?;
    let framing_bytes = HEADER + metadata.len();
    Ok(Comparison {
        json_bytes: encode(head)?.len(),
        framed_bytes: framing_bytes + payload.len(),
        framing_bytes,
        raw_page_bytes: payload.len(),
        removed_outer_base64_bytes: head.inline.values().map(String::len).sum::<usize>()
            - payload.len(),
    })
}

pub(super) fn decode_head(bytes: &[u8]) -> Result<Head> {
    if bytes.len() < HEADER || bytes.len() > MAX_HEAD_BYTES || &bytes[..8] != MAGIC {
        return Err(invalid("framed HEAD version or byte bound"));
    }
    let length = u32::from_be_bytes(
        bytes[8..HEADER]
            .try_into()
            .map_err(|_| invalid("framed header"))?,
    ) as usize;
    if length > MAX_METADATA || length > bytes.len() - HEADER {
        return Err(invalid("framed metadata bound"));
    }
    let metadata_bytes = &bytes[HEADER..HEADER + length];
    let mut metadata: Metadata = serde_json::from_slice(metadata_bytes)?;
    if !metadata.head.inline.is_empty() || encode(&metadata)? != metadata_bytes {
        return Err(invalid("noncanonical framed metadata"));
    }
    let payload = &bytes[HEADER + length..];
    let mut offset = 0;
    for (digest, span) in metadata.pages {
        if !hex_hash(&digest)
            || span.offset != offset as u64
            || span.bytes == 0
            || span.bytes > MAX_NODE_BYTES
            || span.bytes > payload.len().saturating_sub(offset)
        {
            return Err(invalid("framed page span"));
        }
        let end = offset + span.bytes;
        metadata
            .head
            .inline
            .insert(digest, byte_string::encode(&payload[offset..end]));
        offset = end;
    }
    if offset != payload.len() || encode(&metadata.head)?.len() > MAX_HEAD_BYTES {
        return Err(invalid("framed trailing bytes or logical HEAD bound"));
    }
    Ok(metadata.head)
}

/// Pure byte comparison of the two physical representations of the same HEAD.
#[derive(Debug, Serialize)]
pub struct Comparison {
    /// Canonical legacy JSON body length, including inline base64.
    pub json_bytes: usize,
    /// Framed body length, including metadata, span directory and header.
    pub framed_bytes: usize,
    /// Complete framed metadata and header bytes, excluding raw pages.
    pub framing_bytes: usize,
    /// Canonical page bytes copied unchanged into the envelope.
    pub raw_page_bytes: usize,
    /// Page base64 expansion removed before charging the new framing.
    pub removed_outer_base64_bytes: usize,
}

/// Compares already captured bytes under the selected explicit codec, without I/O.
///
/// This validates the existing logical inventory and round-trip equivalence. It
/// does not authenticate external pages, change storage/cache/Work, or measure
/// timing. The in-memory representation still uses legacy inline byte strings.
pub fn inspect(authority: &Authority, bytes: &[u8]) -> Result<Comparison> {
    if bytes.len() > MAX_HEAD_BYTES {
        return Err(invalid("captured HEAD bound"));
    }
    let head: Head = if authority.context.framed {
        decode_head(bytes)?
    } else {
        serde_json::from_slice(bytes)?
    };
    authority.validate_head(&head)?;
    let json = encode(&head)?;
    let framed = encode_head(&head)?;
    let selected = if authority.context.framed {
        &framed
    } else {
        &json
    };
    if selected.as_slice() != bytes || encode(&decode_head(&framed)?)? != json {
        return Err(invalid("captured HEAD canonical round trip"));
    }
    let raw_page_bytes = head.inline.values().try_fold(0, |sum, text| {
        Ok::<_, Error>(sum + byte_string::decode(text, MAX_NODE_BYTES)?.len())
    })?;
    Ok(Comparison {
        json_bytes: json.len(),
        framed_bytes: framed.len(),
        framing_bytes: framed.len() - raw_page_bytes,
        raw_page_bytes,
        removed_outer_base64_bytes: head.inline.values().map(String::len).sum::<usize>()
            - raw_page_bytes,
    })
}

/// Returns the canonical JSON size and raw inline pages of a captured framed HEAD.
#[cfg(feature = "test-utils")]
pub fn inline_pages_fixture(bytes: &[u8]) -> Result<(usize, BTreeMap<String, Vec<u8>>)> {
    let head = decode_head(bytes)?;
    let size = encode(&head)?.len();
    let pages = head
        .inline
        .into_iter()
        .map(|(digest, value)| Ok((digest, byte_string::decode(&value, MAX_NODE_BYTES)?)))
        .collect::<Result<_>>()?;
    Ok((size, pages))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use serde_json::{Value, json};

    fn vectors() -> Vec<Value> {
        serde_json::from_str(include_str!("../vectors/head-frame-v1.json")).unwrap()
    }

    fn sample() -> Vec<u8> {
        let head: Head = serde_json::from_value(vectors()[2]["head"].clone()).unwrap();
        encode_head(&head).unwrap()
    }

    // Frozen pre-optimization caller; keep it here to compare identical inputs.
    fn previous_head_bytes(authority: &Authority, head: &Head) -> Result<bytes::Bytes> {
        authority.validate_head(head)?;
        let bytes = encode(head)?;
        if bytes.len() > MAX_HEAD_BYTES {
            return Err(Error::Backpressure("HEAD byte limit; pack before retry"));
        }
        if authority.context.framed {
            Ok(bytes::Bytes::from(encode_head(head)?))
        } else {
            Ok(bytes::Bytes::from(bytes))
        }
    }

    fn publication_fixture(rows: usize, framed: bool) -> (Authority, Head) {
        use crate::index::{Cell, bulk};
        use arco_core::{MemoryBackend, ScopedStorage};
        use std::sync::Arc;
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "cpu", "fixture").unwrap();
        let authority = if framed {
            Authority::new_framed_fixture(storage)
        } else {
            Authority::new(storage)
        };
        let (state, pages) = bulk(
            &authority.context.scope,
            (0..rows)
                .map(|i| {
                    (
                        format!("key/{i:06}"),
                        Cell {
                            generation: 0,
                            expires_at_ms: None,
                            value: Some(vec![i as u8; 1024]),
                        },
                    )
                })
                .collect(),
        )
        .unwrap();
        let token = crate::Token {
            scope: authority.context.scope.clone(),
            revision: 0,
            logical_id: "a".repeat(64),
            state,
            committed_at_ms: None,
        };
        let head = Head {
            format: crate::FORMAT.into(),
            scope: authority.context.scope.clone(),
            current: token.clone(),
            recent: vec![token],
            inline: if rows == 0 {
                BTreeMap::new()
            } else {
                pages
                    .into_iter()
                    .map(|(key, bytes)| (key, byte_string::encode(&bytes)))
                    .collect()
            },
            packs: Vec::new(),
            archive: None,
        };
        (authority, head)
    }

    #[test]
    fn publication_encoding_preserves_bytes_and_rejection_errors() {
        for framed in [false, true] {
            for rows in [0, 32, 96] {
                let (authority, head) = publication_fixture(rows, framed);
                assert_eq!(
                    authority.head_bytes(&head).unwrap(),
                    previous_head_bytes(&authority, &head).unwrap()
                );
                let mut invalid = head.clone();
                invalid.scope = "other".into();
                let mut oversized = head;
                oversized
                    .inline
                    .insert("f".repeat(64), "A".repeat(MAX_HEAD_BYTES));
                for rejected in [invalid, oversized] {
                    assert_eq!(
                        authority.head_bytes(&rejected).unwrap_err().to_string(),
                        previous_head_bytes(&authority, &rejected)
                            .unwrap_err()
                            .to_string()
                    );
                }
            }
        }
    }

    #[test]
    #[ignore = "release CPU diagnostic; run explicitly without storage or ACK timing"]
    fn framed_publication_cpu() {
        use std::hint::black_box;
        use std::time::Instant;
        let mut report = Vec::new();
        for rows in [0, 32, 96] {
            let (authority, head) = publication_fixture(rows, true);
            let expected = previous_head_bytes(&authority, &head).unwrap();
            assert_eq!(authority.head_bytes(&head).unwrap(), expected);
            for _ in 0..100 {
                black_box(previous_head_bytes(&authority, black_box(&head)).unwrap());
                black_box(authority.head_bytes(black_box(&head)).unwrap());
            }
            let mut blocks = Vec::new();
            for block in 0..20 {
                let mut ns = [0_u128; 2];
                for lane in if block % 2 == 0 { [0, 1] } else { [1, 0] } {
                    let start = Instant::now();
                    for _ in 0..250 {
                        black_box(if lane == 0 {
                            previous_head_bytes(&authority, black_box(&head)).unwrap()
                        } else {
                            authority.head_bytes(black_box(&head)).unwrap()
                        });
                    }
                    ns[lane] = start.elapsed().as_nanos();
                }
                blocks.push(json!({"block":block,"baseline_ns":ns[0],"candidate_ns":ns[1],"encodes_each":250}));
            }
            report.push(
                json!({"rows":rows,"logical_head_bytes":encode(&head).unwrap().len(),
                "physical_bytes":expected.len(),"blocks":blocks}),
            );
        }
        if let Ok(path) = std::env::var("ARCO_HEAD_ENCODE_CPU_REPORT") {
            std::fs::write(path,encode(&json!({"profile":if cfg!(debug_assertions) {"debug"} else {"release"},
                "scope":"same-process alternating paired CPU encoding; identical bytes; no storage/ACK/latency qualification",
                "baseline":"a6e56fdf head_bytes caller using unchanged frame encoder", "samples":report})).unwrap()).unwrap();
        }
    }

    fn split(frame: &[u8]) -> (Value, Vec<u8>) {
        let n = u32::from_be_bytes(frame[8..12].try_into().unwrap()) as usize;
        (
            serde_json::from_slice(&frame[12..12 + n]).unwrap(),
            frame[12 + n..].to_vec(),
        )
    }

    fn frame(metadata: Value, payload: &[u8]) -> Vec<u8> {
        // Round through the Rust type to preserve canonical struct field order.
        let metadata: Metadata = serde_json::from_value(metadata).unwrap();
        let meta = encode(&metadata).unwrap();
        let mut bytes = MAGIC.to_vec();
        bytes.extend((meta.len() as u32).to_be_bytes());
        bytes.extend(meta);
        bytes.extend(payload);
        bytes
    }

    #[test]
    fn independent_physical_vectors_preserve_every_logical_byte_and_page_digest() {
        for vector in vectors() {
            let head: Head = serde_json::from_value(vector["head"].clone()).unwrap();
            let actual = encode_head(&head).unwrap();
            assert_eq!(hex::encode(&actual), vector["frame_hex"]);
            assert_eq!(
                encode(&decode_head(&actual).unwrap()).unwrap(),
                encode(&head).unwrap()
            );
            for (digest, page) in head.inline {
                let page = byte_string::decode(&page, MAX_NODE_BYTES).unwrap();
                assert_eq!(crate::index::digest(&head.scope, &page), digest);
                let node: crate::index::Node = serde_json::from_slice(&page).unwrap();
                let (reference, canonical) = crate::index::reference(&head.scope, &node).unwrap();
                assert_eq!(canonical, page);
                assert_eq!(reference.digest, digest);
            }
        }
    }

    #[test]
    fn truncated_unknown_overlapping_gapped_and_unbounded_frames_fail_closed() {
        let good = sample();
        for end in 0..good.len() {
            assert!(decode_head(&good[..end]).is_err(), "truncation {end}");
        }
        let mut bad = good.clone();
        bad[7] = b'2';
        assert!(decode_head(&bad).is_err());
        let mut bad = good.clone();
        bad[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_head(&bad).is_err());
        assert!(decode_head(&vec![0; MAX_HEAD_BYTES + 1]).is_err());
        assert!(decode_head(br#"{"format":"arco-indexed-journal-probe-v3"}"#).is_err());
        let (meta, payload) = split(&good);
        let digest = meta["pages"]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .clone();
        for span in [
            json!({"offset":1,"bytes":payload.len()}),
            json!({"offset":0,"bytes":0}),
            json!({"offset":0,"bytes":MAX_NODE_BYTES+1}),
            json!({"offset":0,"bytes":payload.len()+1}),
            json!({"offset":u64::MAX,"bytes":1}),
        ] {
            let mut bad = meta.clone();
            bad["pages"][&digest] = span;
            assert!(decode_head(&frame(bad, &payload)).is_err());
        }
        let mut bad = meta.clone();
        bad["pages"]["f".repeat(64)] = json!({"offset":0,"bytes":payload.len()});
        assert!(decode_head(&frame(bad, &payload)).is_err());
        let mut bad = meta.clone();
        bad["pages"]["invalid"] = json!({"offset":payload.len(),"bytes":1});
        assert!(decode_head(&frame(bad, &payload)).is_err());
        let mut trailing = good.clone();
        trailing.push(0);
        assert!(decode_head(&trailing).is_err());
        let mut bad = meta;
        bad["head"]["inline"][&digest] = json!("AQ==");
        assert!(decode_head(&frame(bad, &payload)).is_err());
    }

    #[test]
    fn noncanonical_duplicate_and_unknown_metadata_and_logical_expansion_are_rejected() {
        let good = sample();
        let (meta, payload) = split(&good);
        let typed: Metadata = serde_json::from_value(meta.clone()).unwrap();
        let canonical = encode(&typed).unwrap();
        let text = String::from_utf8(canonical.clone()).unwrap();
        let digest = meta["pages"].as_object().unwrap().keys().next().unwrap();
        let span = format!("\"{digest}\":{{\"offset\":0,\"bytes\":{}}}", payload.len());
        for body in [
            format!("{text} "),
            text.replacen(&span, &format!("{span},{span}"), 1),
            text.replacen("\"head\":", "\"unknown\":0,\"head\":", 1),
        ] {
            let mut bad = MAGIC.to_vec();
            bad.extend((body.len() as u32).to_be_bytes());
            bad.extend(body.as_bytes());
            bad.extend(&payload);
            assert!(decode_head(&bad).is_err());
        }
        let mut huge = meta;
        huge["head"]["scope"] = json!("x".repeat(MAX_METADATA));
        assert!(decode_head(&frame(huge, &payload)).is_err());
        // A physical frame can fit while the old logical representation exceeds
        // its bound. Neither encoder nor decoder may silently raise that limit.
        let mut head: Head = serde_json::from_value(vectors()[0]["head"].clone()).unwrap();
        let mut metadata = Metadata {
            head: head.clone(),
            pages: BTreeMap::new(),
        };
        let page = vec![b'x'; 50_000];
        let mut raw: Vec<u8> = Vec::new();
        for i in 0..4 {
            let key = format!("{i:064x}");
            head.inline.insert(key.clone(), byte_string::encode(&page));
            metadata.pages.insert(
                key,
                Span {
                    offset: raw.len() as u64,
                    bytes: page.len(),
                },
            );
            raw.extend(&page);
        }
        assert!(encode_head(&head).is_err());
        let body = encode(&metadata).unwrap();
        let mut bad = MAGIC.to_vec();
        bad.extend((body.len() as u32).to_be_bytes());
        bad.extend(body);
        bad.extend(raw);
        assert!(bad.len() < MAX_HEAD_BYTES);
        assert!(decode_head(&bad).is_err());
    }
}
