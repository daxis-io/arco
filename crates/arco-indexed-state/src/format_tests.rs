#![allow(clippy::unwrap_used)]

use serde_json::Value;

use super::*;

fn vectors() -> Value {
    serde_json::from_str(include_str!("../vectors/format-v1.json")).unwrap()
}
fn object(value: &Value) -> Bytes {
    Bytes::from(hex::decode(value.as_str().unwrap()).unwrap())
}
fn typed<T: DeserializeOwned>(value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap()
}
fn scope(vectors: &Value) -> &str {
    vectors["scope"].as_str().unwrap()
}

/// Rebuilds a frame around edited metadata text.
fn edit(bytes: &Bytes, from: &str, to: &str) -> Bytes {
    let start = HEADER + u32::from_be_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let text = std::str::from_utf8(&bytes[HEADER..start]).unwrap();
    assert!(text.contains(from), "{from}");
    let text = text.replacen(from, to, 1);
    let mut out = bytes[..12].to_vec();
    out.extend((text.len() as u32).to_be_bytes());
    out.extend(text.as_bytes());
    out.extend(&bytes[start..]);
    Bytes::from(out)
}
fn cell(generation: u64, bytes: usize) -> Cell {
    Cell {
        generation,
        expires_at_ms: None,
        value: vec![7; bytes],
        object: None,
    }
}

#[test]
fn genesis_matches_the_independent_encoder() {
    let vectors = vectors();
    let head = Head::genesis(
        scope(&vectors),
        typed(&vectors["allocation"]),
        vectors["genesis_attempt"].as_str().unwrap(),
        2_592_000_000,
        vectors["genesis_time"].as_i64().unwrap(),
    )
    .unwrap();
    let bytes = head.encode().unwrap();
    assert_eq!(bytes, object(&vectors["genesis"]));
    assert_eq!(head.metadata.current, typed(&vectors["root0"]));
    assert_eq!(Head::decode(scope(&vectors), &bytes).unwrap(), head);
}

#[test]
fn full_head_round_trips_and_its_pages_match_their_references() {
    let vectors = vectors();
    let bytes = object(&vectors["head"]);
    let head = Head::decode(scope(&vectors), &bytes).unwrap();
    assert_eq!(head.encode().unwrap(), bytes);
    assert_eq!(head.metadata.current, typed(&vectors["root2"]));
    assert_eq!(head.metadata.permissions.as_ref().unwrap().sequence, 9);

    let tree = &head.metadata.current.catalog;
    let Node::Branch(children) =
        decode_page(scope(&vectors), tree, &head.pages()[&tree.digest]).unwrap()
    else {
        panic!("branch expected");
    };
    for child in &children {
        let bytes = &head.pages()[&child.digest];
        let node = decode_page(scope(&vectors), child, bytes).unwrap();
        let (again, encoded) = encode_page(scope(&vectors), &node, child.revision).unwrap();
        assert_eq!((&again, &encoded), (child, bytes));
        // The creating revision is part of the reference, not of the page bytes.
        let mut later = child.clone();
        later.revision += 5;
        assert!(decode_page(scope(&vectors), &later, bytes).is_ok());
        later.count += 1;
        assert!(decode_page(scope(&vectors), &later, bytes).is_err());
    }
    assert!(
        decode_page(
            "tenant=other/metastore=main",
            tree,
            &head.pages()[&tree.digest]
        )
        .is_err()
    );
}

#[test]
fn permission_checkpoint_is_optional_canonical_and_bounds_replay() {
    let vectors = vectors();
    let scope = scope(&vectors);
    let legacy = object(&vectors["head"]);
    let mut head = Head::decode(scope, &legacy).unwrap();
    assert_eq!(head.metadata.permission_checkpoint, None);
    let explicit_null = edit(
        &legacy,
        r#""history":"#,
        r#""permission_checkpoint":null,"history":"#,
    );
    assert!(Head::decode(scope, &explicit_null).is_err());

    // The legacy vector names sequence 9. Sequence 1 is the oldest allowed.
    head.metadata.permission_checkpoint = Some(PermissionCheckpoint {
        position: Permissions {
            sequence: 1,
            event_id: "first".into(),
        },
        digest: "a".repeat(64),
        bytes: 1_048_576,
    });
    let bytes = head.encode().unwrap();
    assert_eq!(Head::decode(scope, &bytes).unwrap(), head);
    for (from, to) in [
        (
            r#""sequence":1,"event_id":"first""#,
            r#""sequence":0,"event_id":"first""#,
        ),
        (r#""sequence":9,"event_id""#, r#""sequence":10,"event_id""#),
        (
            r#""sequence":1,"event_id":"first""#,
            r#""sequence":9,"event_id":"first""#,
        ),
        (
            r#""sequence":1,"event_id":"first""#,
            r#""sequence":10,"event_id":"first""#,
        ),
        (r#""event_id":"first""#, r#""event_id":"""#),
        (r#""digest":"aaaaaaaaaaaa"#, r#""digest":"Aaaaaaaaaaaa"#),
        (r#""digest":"aaaaaaaaaaaa"#, r#""digest":"aaaaaaaaaaa"#),
        (r#""bytes":1048576"#, r#""bytes":0"#),
        (r#""bytes":1048576"#, r#""bytes":1048577"#),
    ] {
        assert!(
            Head::decode(scope, &edit(&bytes, from, to)).is_err(),
            "{to}"
        );
    }
    head.metadata.permissions = None;
    assert!(matches!(head.encode(), Err(Error::Invalid(_))));
}

#[test]
fn packs_and_checkpoints_match_the_independent_encoder() {
    let vectors = vectors();
    let scope = scope(&vectors);
    for vector in vectors["packs"].as_array().unwrap() {
        let bytes = object(&vector["object"]);
        let pack: PackRef = typed(&vector["ref"]);
        let (index, pages) = decode_pack(scope, &pack, &bytes).unwrap();
        for (digest, page) in &pages {
            let range = index.range(&pack, digest).unwrap();
            assert_eq!(&bytes.slice(range.start as usize..range.end as usize), page);
        }
        assert!(index.range(&pack, &"0".repeat(64)).is_none());
        let rendered = encode_pack(
            scope,
            &pack.object,
            vector["base"].as_u64().unwrap(),
            (pack.first, pack.last),
            typed(&vector["roots"]),
            &pages,
        )
        .unwrap();
        assert_eq!(rendered, (pack.clone(), index, bytes.clone()));

        let mut damaged = bytes.to_vec();
        *damaged.last_mut().unwrap() ^= 1;
        assert!(decode_pack(scope, &pack, &Bytes::from(damaged)).is_err());
        let mut other = pack;
        other.last += 1;
        assert!(decode_pack(scope, &other, &bytes).is_err());
    }

    let vector = &vectors["checkpoint"];
    let bytes = object(&vector["object"]);
    let pointer: Pointer = typed(&vector["pointer"]);
    let page = &bytes[pointer.offset as usize..];
    let decoded = decode_checkpoint_page(scope, &pointer, page).unwrap();
    let mut writer =
        CheckpointWriter::new(scope, &pointer.object, vector["base"].as_u64().unwrap());
    assert_eq!(writer.push(&decoded).unwrap(), pointer);
    assert_eq!(writer.finish().unwrap(), bytes);
}

#[test]
fn commit_ids_bind_allocation_revision_and_attempt() {
    let vectors = vectors();
    let allocation: Allocation = typed(&vectors["allocation"]);
    let attempt = format!("{:032x}", 0xB1);
    let id = commit_id(scope(&vectors), &allocation, 1, &attempt).unwrap();
    assert_eq!(id, vectors["root1"]["commit_id"].as_str().unwrap());
    let other = Allocation {
        incarnation: 2,
        ..allocation
    };
    assert_ne!(commit_id(scope(&vectors), &other, 1, &attempt).unwrap(), id);
    assert_ne!(
        commit_id(scope(&vectors), &allocation, 2, &attempt).unwrap(),
        id
    );
}

#[test]
fn unknown_versions_modes_and_page_types_are_unsupported_not_corrupt() {
    let vectors = vectors();
    let scope = scope(&vectors);
    let bytes = object(&vectors["head"]);
    let unsupported = |bytes: &Bytes| {
        assert!(matches!(
            Head::decode(scope, bytes),
            Err(Error::Unsupported(_))
        ));
    };
    let mut version = bytes.to_vec();
    version[11] = 2;
    unsupported(&Bytes::from(version));
    unsupported(&edit(&bytes, "\"direct_head\"", "\"log\""));
    // A later mode may add fields.
    unsupported(&edit(&bytes, "\"direct_head\"", "\"log\",\"log\":1"));

    let page = br#"{"leaf.v2":[]}"#;
    let mut reference: Ref = typed(&vectors["root0"]["catalog"]);
    reference.digest = digest(scope, "page", page);
    assert!(matches!(
        decode_page(scope, &reference, page),
        Err(Error::Unsupported(_))
    ));
    // Wrong bytes are corrupt, whatever tag they carry.
    reference.digest = "0".repeat(64);
    assert!(matches!(
        decode_page(scope, &reference, page),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn head_refuses_every_other_encoding_and_broken_structure() {
    let vectors = vectors();
    let scope = scope(&vectors);
    let bytes = object(&vectors["head"]);
    for (from, to) in [
        ("{\"scope\"", "{ \"scope\""),
        ("\"restore_generation\":0", "\"restore_generation\":00"),
        ("\"restore_generation\":0,", ""),
        (
            "\"restore_generation\":0",
            "\"restore_generation\":0,\"extra\":1",
        ),
        ("tenant=acme", "tenant=\\u0061cme"),
        ("tenant=acme", "tenant=other"),
        ("\"sequence\":6", "\"sequence\":0"),
        ("\"incarnation\":1", "\"incarnation\":0"),
        ("018f0000-", "018F0000-"),
        ("018f0000-", "018f0000"),
        ("\"oldest\":0", "\"oldest\":3"),
        ("\"event_id\":\"event-9\"", "\"event_id\":\"\""),
        // The checkpoint covers revision 0 and the pack revision 1.
        (
            "\"count\":1,\"first\":0,\"last\":0",
            "\"count\":1,\"first\":0,\"last\":1",
        ),
    ] {
        let edited = edit(&bytes, from, to);
        assert!(
            matches!(
                Head::decode(scope, &edited),
                Err(Error::Invalid(_) | Error::Json(_))
            ),
            "{from} -> {to}"
        );
    }
    for cut in [0, 7, 11, 15, 16, 200, bytes.len() - 1] {
        assert!(Head::decode(scope, &bytes.slice(..cut)).is_err());
    }
    let mut longer = bytes.to_vec();
    longer.push(0);
    assert!(Head::decode(scope, &Bytes::from(longer)).is_err());

    let mut head = Head::decode(scope, &bytes).unwrap();
    head.set_pages(Pages::new());
    assert!(head.encode().is_err(), "recent root without its pages");
}

#[test]
fn each_head_write_changes_the_bytes() {
    let vectors = vectors();
    let before = object(&vectors["head"]);
    let mut head = Head::decode(scope(&vectors), &before).unwrap();
    let attempt = head.metadata.write.attempt.clone();
    head.begin_write(&attempt).unwrap();
    assert_eq!(head.metadata.write.sequence, 7);
    assert_ne!(head.encode().unwrap(), before);
}

#[test]
fn pages_refuse_bad_order_generation_keys_and_overlap() {
    let encode = |node: &Node| encode_page("scope", node, 3);
    let entry = |key: &str| (key.to_owned(), cell(3, 1));
    assert!(encode(&Node::Leaf(vec![entry("a"), entry("b")])).is_ok());
    assert!(encode(&Node::Leaf(vec![entry("b"), entry("a")])).is_err());
    assert!(encode(&Node::Leaf(vec![entry("a"), entry("a")])).is_err());
    assert!(encode(&Node::Leaf(vec![("a".into(), cell(4, 1))])).is_err());
    assert!(encode(&Node::Leaf(vec![("a".into(), cell(3, MAX_VALUE + 1))])).is_err());
    for key in [
        "",
        "a b",
        "a\"b",
        "a\\b",
        "\u{e9}",
        &"k".repeat(MAX_KEY + 1),
    ] {
        assert!(encode(&Node::Leaf(vec![entry(key)])).is_err(), "{key}");
    }
    let page = |first: &str, last: &str| {
        encode(&Node::Leaf(vec![entry(first), entry(last)]))
            .unwrap()
            .0
    };
    assert!(encode(&Node::Branch(vec![page("a", "b"), page("c", "d")])).is_ok());
    assert!(encode(&Node::Branch(vec![page("a", "c"), page("b", "d")])).is_err());
    assert!(encode(&Node::Branch(Vec::new())).is_err());
    let mut newer = page("a", "b");
    newer.revision = 4;
    assert!(encode(&Node::Branch(vec![newer])).is_err());
}

#[test]
fn declared_sizes_at_the_longest_key_are_exact() {
    let key = "k".repeat(MAX_KEY);
    let length = |value: &dyn erased::Encode| value.bytes() + 1;
    let hash = "f".repeat(64);
    let id = "f".repeat(32);
    let entry = (
        key.clone(),
        Cell {
            generation: u64::MAX,
            expires_at_ms: Some(i64::MAX),
            value: vec![255; MAX_VALUE],
            object: Some(ValueRef {
                id: id.clone(),
                kind: "t".repeat(32),
                bytes: MAX_PACK as u64,
                digest: hash.clone(),
            }),
        },
    );
    assert_eq!(length(&entry), 3_645);
    let child = Ref {
        digest: hash.clone(),
        bytes: MAX_PAGE as u64,
        level: MAX_LEVEL,
        count: 16_000_000,
        revision: u64::MAX,
        first: key.clone(),
        last: key,
    };
    assert_eq!(length(&child), 1_452);
    assert_eq!(length(&Node::Branch(vec![child.clone(); WIDTH])), 23_248);
    let root = Root {
        revision: u64::MAX,
        commit_id: hash.clone(),
        committed_at_ms: i64::MAX,
        catalog: child.clone(),
        records: child,
    };
    assert_eq!(length(&root), 3_075);
    let pack = PackRef {
        object: id.clone(),
        bytes: MAX_PACK as u64,
        digest: hash.clone(),
        index_bytes: MAX_PACK_INDEX as u64,
        index_digest: hash.clone(),
        first: u64::MAX,
        last: u64::MAX,
    };
    assert_eq!(length(&pack), 297);
    assert_eq!(
        length(&CheckpointPage::Leaf(vec![pack; MAX_CHECKPOINT_ENTRIES])),
        38_041
    );
    let pointer = Pointer {
        object: id,
        offset: MAX_CHECKPOINT as u64,
        bytes: MAX_PAGE as u64,
        digest: hash,
        level: MAX_CHECKPOINT_LEVEL,
        count: 2_097_152,
        first: u64::MAX,
        last: u64::MAX,
    };
    assert_eq!(length(&pointer), 236);
    assert_eq!(
        length(&CheckpointPage::Branch(vec![
            pointer;
            MAX_CHECKPOINT_ENTRIES
        ])),
        30_235
    );
}

#[test]
fn counts_are_bounded_by_level() {
    let pointer = |level: u8, count: u64, first: u64| Pointer {
        object: "f".repeat(32),
        offset: 1,
        bytes: 1,
        digest: "f".repeat(64),
        level,
        count,
        first,
        last: first,
    };
    let page = |children| CheckpointWriter::new("scope", &"f".repeat(32), 1).push(&children);
    for (level, most) in [(0, 128), (1, 16_384), (2, MAX_CHECKPOINT_PACKS)] {
        let branch = |count| page(CheckpointPage::Branch(vec![pointer(level, count, 0)]));
        assert!(branch(most).is_ok(), "{level}");
        assert!(branch(most + 1).is_err(), "{level}");
    }
    // Two counts whose sum is the largest integer.
    let halves = vec![pointer(2, u64::MAX / 2, 0), pointer(2, u64::MAX / 2 + 1, 1)];
    assert!(page(CheckpointPage::Branch(halves)).is_err());

    let leaf = Node::Leaf(vec![("a".into(), cell(3, 1))]);
    let mut child = encode_page("scope", &leaf, 3).unwrap().0;
    child.count = 16;
    assert!(encode_page("scope", &Node::Branch(vec![child.clone()]), 3).is_ok());
    child.count = 17;
    assert!(encode_page("scope", &Node::Branch(vec![child]), 3).is_err());
}

mod erased {
    /// Encoded length of any stored part.
    pub(super) trait Encode {
        fn bytes(&self) -> usize;
    }
    impl<T: serde::Serialize> Encode for T {
        fn bytes(&self) -> usize {
            serde_json::to_vec(self).unwrap().len()
        }
    }
}
