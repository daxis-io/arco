#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;

use arco_core::MemoryBackend;
use arco_core::storage::WritePrecondition;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::*;
use crate::orchestration::compactor::bootstrap::reserve_for_restore;
use crate::orchestration::compactor::pointer::{self, LogicalPointer};

// The fixtures and their digests were written by a separate script with another
// JSON and SHA-256 implementation. Do not regenerate them from this code.
const ORIGIN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const HISTORY: &str = "01BX5ZZKBKACTAV9WEVGEMMVRZ";

const RESERVATION: &str = r#"{"format_version":2,"mode":"protected","origin_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","tenant_id":"tenant","workspace_id":"workspace"}"#;
const RESERVATION_SHA256: &str = "8bcc5f18c70ca7fc2e9a0230c759c941f80e366683e1e56d23425811c1349867";

const PENDING: &str = r#"{"bootstrap":"pending-v2","history_id":"01BX5ZZKBKACTAV9WEVGEMMVRZ","origin_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}"#;
const PENDING_SHA256: &str = "322c2ee5e0257ca9731bf2d03b76685430453a519fc2534cdf96fdfc87e2260f";

const POINTER: &str = r#"{"history_id":"01BX5ZZKBKACTAV9WEVGEMMVRZ","origin_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","pointer":{"epoch":9,"manifest_id":"00000000000000000007","manifest_path":"state/orchestration/manifests/00000000000000000007.json","parent_pointer_hash":"sha256:abababababababababababababababababababababababababababababababab","updated_at":"2027-01-01T00:00:00.123456789Z"},"protected_pointer_version":1}"#;
const POINTER_SHA256: &str = "ef67b52f584f60d7c19bf211a371b28170858cd9d7b0707657ed09d753bc421e";

/// An ordinary manifest, and the same one with an origin.
const ORDINARY_MANIFEST: &str = r#"{"manifest_id":"00000000000000000007","epoch":9,"previous_manifest_path":"state/orchestration/manifests/00000000000000000006.json","schema_version":1,"revision_ulid":"01CAT3X5Y5G9A62FH1FA6T9GVR","published_at":"2027-01-01T00:00:00Z","watermarks":{"last_processed_at":"1970-01-01T00:00:00Z"},"base_snapshot":{"published_at":"1970-01-01T00:00:00Z","tables":{},"delete_channel_version":0},"l0_deltas":[],"l0_count":0,"l0_limits":{"max_count":10,"max_rows":100000,"max_age_seconds":300}}"#;
const ORDINARY_MANIFEST_SHA256: &str =
    "751671bd0893b5b2cf40036265dc70cdb2e78d3c7333768e019fc87ae67945cd";
const MANIFEST: &str = r#"{"manifest_id":"00000000000000000007","epoch":9,"previous_manifest_path":"state/orchestration/manifests/00000000000000000006.json","schema_version":1,"revision_ulid":"01CAT3X5Y5G9A62FH1FA6T9GVR","published_at":"2027-01-01T00:00:00Z","watermarks":{"last_processed_at":"1970-01-01T00:00:00Z"},"base_snapshot":{"published_at":"1970-01-01T00:00:00Z","tables":{},"delete_channel_version":0},"l0_deltas":[],"l0_count":0,"l0_limits":{"max_count":10,"max_rows":100000,"max_age_seconds":300},"protected_origin_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}"#;
const MANIFEST_SHA256: &str = "73a6c106a6417dd6f2019db01f685896ecf11fa4fb511401ad301b85bdf47e6f";

fn digest(text: &str) -> String {
    format!("{:x}", Sha256::digest(text))
}

fn id(text: &str) -> Ulid {
    Ulid::from_string(text).unwrap()
}

fn storage() -> ScopedStorage {
    ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
}

/// Changes one field. A null value removes it.
fn with(text: &str, path: &[&str], value: Value) -> String {
    let mut form: Value = serde_json::from_str(text).unwrap();
    let (last, parents) = path.split_last().unwrap();
    let mut object = &mut form;
    for key in parents {
        object = object.get_mut(*key).unwrap();
    }
    let object = object.as_object_mut().unwrap();
    if value.is_null() {
        object.remove(*last).unwrap();
    } else {
        object.insert((*last).to_owned(), value);
    }
    String::from_utf8(to_canonical_bytes(&form).unwrap()).unwrap()
}

fn envelope(logical: &str) -> String {
    json!({
        "envelope_version": 1,
        "logical_pointer_base64": STANDARD.encode(logical),
        "claim": {"lease_sequence": 1, "acquisition_id": "test"},
    })
    .to_string()
}

fn decode_pointer(text: &str) -> Result<pointer::DecodedPointer> {
    pointer::decode(Bytes::copy_from_slice(text.as_bytes()))
}

/// Returns the message of the typed refusal, which callers treat as a conflict.
fn refused<T>(result: Result<T>) -> String {
    match result {
        Err(error) => {
            assert!(error.refuses_legacy_pointer_effects(), "{error}");
            assert_eq!(error.workspace_refusal_message(), Some(error.to_string()));
            match error {
                Error::ProtectedWorkspace { message } => {
                    assert!(message.starts_with(PROTECTED_WORKSPACE), "{message}");
                    message
                }
                other => panic!("not the typed refusal: {other:?}"),
            }
        }
        Ok(_) => panic!("accepted a protected form"),
    }
}

#[test]
fn fixtures_have_their_independent_digests_and_are_what_the_types_write() {
    for (text, expected) in [
        (RESERVATION, RESERVATION_SHA256),
        (PENDING, PENDING_SHA256),
        (POINTER, POINTER_SHA256),
        (ORDINARY_MANIFEST, ORDINARY_MANIFEST_SHA256),
        (MANIFEST, MANIFEST_SHA256),
    ] {
        assert_eq!(digest(text), expected, "{text}");
    }

    let reservation = ProtectedReservation {
        format_version: 2,
        mode: "protected".into(),
        origin_id: id(ORIGIN),
        tenant_id: "tenant".into(),
        workspace_id: "workspace".into(),
    };
    assert_eq!(
        to_canonical_bytes(&reservation).unwrap(),
        RESERVATION.as_bytes()
    );
    assert_eq!(
        ProtectedReservation::decode(RESERVATION.as_bytes(), "tenant", "workspace").unwrap(),
        reservation
    );

    let pending = ProtectedPending {
        bootstrap: "pending-v2".into(),
        origin_id: id(ORIGIN),
        history_id: id(HISTORY),
    };
    assert_eq!(to_canonical_bytes(&pending).unwrap(), PENDING.as_bytes());
    assert_eq!(
        ProtectedPending::decode(PENDING.as_bytes()).unwrap(),
        pending
    );

    let selected = ProtectedPointer {
        protected_pointer_version: 1,
        origin_id: id(ORIGIN),
        history_id: id(HISTORY),
        pointer: OrchestrationManifestPointer {
            manifest_id: "00000000000000000007".into(),
            manifest_path: "state/orchestration/manifests/00000000000000000007.json".into(),
            epoch: 9,
            parent_pointer_hash: Some(format!("sha256:{}", "ab".repeat(32))),
            updated_at: "2027-01-01T00:00:00.123456789Z".parse().unwrap(),
        },
    };
    assert_eq!(to_canonical_bytes(&selected).unwrap(), POINTER.as_bytes());
    let decoded = ProtectedPointer::decode(POINTER.as_bytes()).unwrap();
    assert_eq!(decoded.origin_id, id(ORIGIN));
    assert_eq!(decoded.history_id, id(HISTORY));
    assert_eq!(decoded.pointer.epoch, 9);

    // The first publication has no parent, so the field is absent.
    let first = with(POINTER, &["pointer", "parent_pointer_hash"], Value::Null);
    assert!(ProtectedPointer::decode(first.as_bytes()).is_ok());
}

#[test]
fn the_manifest_field_is_absent_from_ordinary_bytes_and_refused_when_present() {
    let mut manifest: OrchestrationManifest = serde_json::from_str(ORDINARY_MANIFEST).unwrap();
    assert_eq!(manifest.protected_origin_id, None);
    assert_eq!(serde_json::to_string(&manifest).unwrap(), ORDINARY_MANIFEST);

    let mut next = manifest.clone();
    next.manifest_id = "00000000000000000008".into();
    next.previous_manifest_path =
        Some("state/orchestration/manifests/00000000000000000007.json".into());
    assert_eq!(next.validate_succession(&manifest), Ok(()));
    manifest.protected_origin_id = Some(id(ORIGIN));
    assert_eq!(serde_json::to_string(&manifest).unwrap(), MANIFEST);
    assert!(next.validate_succession(&manifest).is_err(), "removed");
    next.protected_origin_id = Some(id(HISTORY));
    assert!(next.validate_succession(&manifest).is_err(), "changed");
    next.protected_origin_id = Some(id(ORIGIN));
    assert_eq!(next.validate_succession(&manifest), Ok(()));
    manifest.protected_origin_id = None;
    assert!(next.validate_succession(&manifest).is_err(), "added");

    for (origin, why) in [
        (json!(ORIGIN), None),
        (json!(ORIGIN.to_lowercase()), Some("not a ULID")),
        (json!("workspace"), Some("not a ULID")),
        (json!(7), Some("not a ULID")),
        (Value::Null, Some("not a ULID")),
        (json!(Ulid::nil().to_string()), Some("an ID is empty")),
    ] {
        let mut stored: Value = serde_json::from_str(ORDINARY_MANIFEST).unwrap();
        stored
            .as_object_mut()
            .unwrap()
            .insert("protected_origin_id".into(), origin);
        let bytes = serde_json::to_vec(&stored).unwrap();
        let message = refused(parse_manifest(&bytes, |error| panic!("untyped: {error}")));
        assert!(message.contains("refused its manifest"), "{message}");
        assert_eq!(message.contains("damaged"), why.is_some(), "{message}");
        assert!(message.contains(why.unwrap_or_default()), "{message}");
        // A reader that bypasses the function cannot accept the manifest either.
        let error = serde_json::from_value::<OrchestrationManifest>(stored.clone())
            .expect_err("a manifest with an origin");
        assert!(error.to_string().contains(PROTECTED_WORKSPACE), "{error}");
        // Another fault in the same manifest does not hide the refusal.
        stored.as_object_mut().unwrap().remove("manifest_id");
        stored["epoch"] = json!("nine");
        let bytes = serde_json::to_vec(&stored).unwrap();
        refused(parse_manifest(&bytes, |error| panic!("untyped: {error}")));
    }
}

#[test]
fn other_manifest_parser_errors_keep_the_words_of_their_reader() {
    let parse = |text: &str| {
        parse_manifest(text.as_bytes(), |error| {
            Error::serialization(format!("reader: {error}"))
        })
    };
    assert_eq!(
        parse(ORDINARY_MANIFEST).unwrap().manifest_id,
        "00000000000000000007"
    );
    for text in [
        with(ORDINARY_MANIFEST, &["epoch"], json!("nine")),
        "[]".to_owned(),
        "{".to_owned(),
        String::new(),
    ] {
        let error = parse(&text).expect_err("a damaged manifest");
        assert!(!error.refuses_legacy_pointer_effects(), "{error}");
        assert_eq!(error.workspace_refusal_message(), None);
        assert!(
            matches!(&error, Error::Serialization { message } if message.starts_with("reader: ")),
            "{error:?}"
        );
    }
}

/// Returns the calls in `source` that parse JSON into a manifest, or that do not
/// name the type they parse into. Inference can hide a manifest there.
fn direct_manifest_parses(source: &str) -> Vec<String> {
    let is_manifest = |target: &str| {
        target
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .any(|word| word == "OrchestrationManifest")
    };
    // Unit tests may read what they wrote.
    let source = source.split("\nmod tests {").next().unwrap();
    if !is_manifest(source) {
        return Vec::new();
    }
    let mut found = Vec::new();
    for (at, _) in source.match_indices("serde_json::from_") {
        let call = source[at..].split('(').next().unwrap();
        let statement = source[..at].rsplit([';', '{', '}']).next().unwrap();
        let target = call
            .split_once("::<")
            .or_else(|| statement.split_once("let ")?.1.split_once(':'))
            .map(|(_, target)| target);
        if target.is_none_or(is_manifest) {
            found.push(format!("{}{call}", statement.trim_start()));
        }
    }
    found
}

#[test]
fn product_code_parses_manifests_only_with_parse_manifest() {
    let uses = "fn f(m: OrchestrationManifest) {";
    for (code, allowed) in [
        (
            "let m: OrchestrationManifest = serde_json::from_slice(b)?;",
            false,
        ),
        ("serde_json::from_slice::<OrchestrationManifest>(b)", false),
        ("serde_json::from_slice(b).map_err(e)", false),
        ("let m = serde_json::from_value(v)?;", false),
        (
            "let p: OrchestrationManifestPointer = serde_json::from_slice(b)?;",
            true,
        ),
        ("let r = serde_json::from_str::<Record>(s)?;", true),
    ] {
        let found = direct_manifest_parses(&format!("{uses} {code} }}"));
        assert_eq!(found.is_empty(), allowed, "{code}");
    }

    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut pending = vec![crates.join("arco-flow/src"), crates.join("arco-api/src")];
    let mut readers = 0;
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if name.contains("tests") {
                continue;
            }
            if path.is_dir() {
                pending.push(path);
            } else if name.ends_with(".rs") && name != "protection.rs" {
                let source = std::fs::read_to_string(&path).unwrap();
                readers += source.matches("parse_manifest(&").count();
                let found = direct_manifest_parses(&source);
                assert!(
                    found.is_empty(),
                    "{}: use protection::parse_manifest for a manifest, and name the type \
                     of anything else: {found:#?}",
                    path.display()
                );
            }
        }
    }
    assert!(readers > 0, "the scan found no reader at all");
}

fn protected_manifest(text: &str) -> Result<OrchestrationManifest> {
    parse_protected_manifest(text.as_bytes(), id(ORIGIN), "00000000000000000007")
}

/// Puts more fields in front of the others of [`MANIFEST`].
fn manifest_with(fields: &str) -> String {
    let rest = MANIFEST.strip_prefix('{').expect("an object");
    format!("{{{fields},{rest}")
}

fn damage(text: &str) -> String {
    match protected_manifest(text) {
        Err(Error::ProtectedWorkspaceDamaged { message }) => message,
        Err(other) => panic!("another refusal: {other:?}"),
        Ok(_) => panic!("the manifest was accepted"),
    }
}

#[test]
fn a_protected_manifest_repeats_no_key_at_any_depth() {
    protected_manifest(MANIFEST).expect("healthy manifest");
    for (fields, named) in [
        (r#""manifest_id":"0""#, "manifest_id"),
        (r#""other":{"deletions":1,"deletions":2}"#, "deletions"),
        // In the second element of an array, and in an array of an array.
        (
            r#""other":[{"deletions":1},{"a":{"deletions":1,"deletions":1}}]"#,
            "deletions",
        ),
        (
            r#""other":[[{"worker_pull":1,"worker_pull":1}]]"#,
            "worker_pull",
        ),
        // One key in two spellings.
        (r#""other":{"deletions":1,"\u0064eletions":2}"#, "deletions"),
        (
            r#""other":[{"x":1,"y":2,"x":1}]"#,
            "a field with another name",
        ),
    ] {
        let message = damage(&manifest_with(fields));
        let expected = format!("more than once: {named}");
        assert!(message.ends_with(&expected), "{fields}: {message}");
    }
}

/// Keys chosen by users may be equal to each other in different objects, and to
/// the names of manifest fields.
#[test]
fn a_healthy_nested_manifest_is_accepted() {
    let artifact = |path: &str| json!({"path": path, "checksum_sha256": "00", "byte_size": 1});
    let tables = json!({
        "runs": artifact("runs"),
        "catalog_run_index_by_org": {
            "": artifact("empty"),
            "deletions": artifact("a"),
            "path": artifact("b"),
            "org \"quoted\" \u{e9}": "legacy/path",
        },
    });
    let mut healthy: Value = serde_json::from_str(MANIFEST).expect("fixture");
    healthy["base_snapshot"]["tables"] = tables.clone();
    healthy["other"] = json!([{"a": [1, -1, 1.5, true, null]}, {"a": {"a": {"a": "a"}}}]);
    let parsed = protected_manifest(&healthy.to_string()).expect("healthy manifest");
    assert_eq!(
        serde_json::to_value(&parsed.base_snapshot.tables).expect("tables"),
        tables
    );
    assert_eq!(parsed.protected_origin_id, Some(id(ORIGIN)));
}

#[test]
fn no_refusal_of_a_manifest_copies_its_text() {
    let long = "n".repeat(4 << 20);
    let wrong_type = MANIFEST.replacen(r#""epoch":9"#, &format!(r#""epoch":"{long}""#), 1);
    assert_ne!(wrong_type, MANIFEST);
    for (text, why) in [
        (
            manifest_with(&format!(r#""{long}":1,"{long}":2"#)),
            "more than once: a field with another name",
        ),
        (
            manifest_with(&format!(r#""other":[{{"{long}":1,"{long}":2}}]"#)),
            "more than once: a field with another name",
        ),
        (wrong_type, "its manifest cannot be parsed"),
        // Deeper than the parser's recursion limit, which must stay in force.
        (
            manifest_with(&format!(
                r#""other":{}{}"#,
                "[".repeat(10_000),
                "]".repeat(10_000)
            )),
            "its manifest cannot be parsed",
        ),
    ] {
        let message = damage(&text);
        assert!(message.len() < 300, "{} bytes", message.len());
        assert!(message.ends_with(why), "{message}");
    }
}

/// These decoders compare the stored bytes with what this build would write, so
/// they refuse a repeated key at any depth, also when both values are equal.
#[test]
fn a_reservation_and_a_pointer_repeat_no_key() {
    let twice = |text: &str, field: &str| {
        let changed = text.replacen(field, &format!("{field},{field}"), 1);
        assert_ne!(changed, text, "{field}");
        changed
    };
    let origin = format!(r#""origin_id":"{ORIGIN}""#);
    for field in [origin.as_str(), r#""format_version":2"#] {
        let stored = twice(RESERVATION, field);
        let decoded = ProtectedReservation::decode(stored.as_bytes(), "tenant", "workspace");
        assert!(
            matches!(decoded, Err(FormatError::Damaged(_))),
            "{decoded:?}"
        );
    }
    for field in [origin.as_str(), r#""bootstrap":"pending-v2""#] {
        let decoded = ProtectedPending::decode(twice(PENDING, field).as_bytes());
        assert!(
            matches!(decoded, Err(FormatError::Damaged(_))),
            "{decoded:?}"
        );
    }
    // The last two are in the nested ordinary pointer.
    for field in [
        origin.as_str(),
        r#""protected_pointer_version":1"#,
        r#""epoch":9"#,
        r#""manifest_id":"00000000000000000007""#,
    ] {
        let decoded = ProtectedPointer::decode(twice(POINTER, field).as_bytes());
        assert!(
            matches!(decoded, Err(FormatError::Damaged(_))),
            "{decoded:?}"
        );
    }
}

#[test]
fn unknown_versions_are_not_called_damaged() {
    for version in [0, 1, 3, 99] {
        // The other fields of an unknown version may mean anything.
        for text in [
            with(RESERVATION, &["format_version"], json!(version)),
            format!(r#"{{"format_version":{version},"new":true}}"#),
        ] {
            assert_eq!(
                ProtectedReservation::decode(text.as_bytes(), "tenant", "workspace"),
                Err(FormatError::UnknownVersion),
                "{text}"
            );
        }
    }
    for version in [0, 2, 99] {
        let text = with(POINTER, &["protected_pointer_version"], json!(version));
        assert_eq!(
            ProtectedPointer::decode(text.as_bytes()).err(),
            Some(FormatError::UnknownVersion)
        );
        assert!(refused(decode_pointer(&text)).contains("format version is unknown"));
    }
    for text in [
        with(PENDING, &["bootstrap"], json!("pending-v3")),
        r#"{"bootstrap":"pending-v3"}"#.to_owned(),
    ] {
        assert_eq!(
            ProtectedPending::decode(text.as_bytes()),
            Err(FormatError::UnknownVersion)
        );
        assert!(refused(decode_pointer(&text)).contains("format version is unknown"));
    }
}

#[test]
fn a_reservation_with_any_wrong_field_is_damaged_or_foreign() {
    let decode = |text: &str| ProtectedReservation::decode(text.as_bytes(), "tenant", "workspace");
    for field in ["mode", "origin_id", "tenant_id", "workspace_id"] {
        for value in [Value::Null, json!(7)] {
            let text = with(RESERVATION, &[field], value);
            assert!(
                matches!(decode(&text), Err(FormatError::Damaged(_))),
                "{text}"
            );
        }
    }
    for text in [
        with(RESERVATION, &["format_version"], Value::Null),
        with(RESERVATION, &["format_version"], json!("2")),
        with(RESERVATION, &["mode"], json!("unprotected")),
        with(RESERVATION, &["origin_id"], json!(ORIGIN.to_lowercase())),
        with(RESERVATION, &["origin_id"], json!(Ulid::nil().to_string())),
        with(RESERVATION, &["extra"], json!(true)),
        format!("{RESERVATION}\n"),
        RESERVATION.replace(":2,", ": 2,"),
        RESERVATION.replace(
            r#"{"format_version":2,"#,
            r#"{"format_version":2,"format_version":2,"#,
        ),
        String::new(),
        "v2".to_owned(),
        "[]".to_owned(),
    ] {
        assert!(
            matches!(decode(&text), Err(FormatError::Damaged(_))),
            "{text}"
        );
    }
    for field in ["tenant_id", "workspace_id"] {
        let text = with(RESERVATION, &[field], json!("other"));
        assert_eq!(decode(&text), Err(FormatError::Foreign));
    }
}

#[test]
fn a_pointer_with_any_wrong_field_is_damaged() {
    let other_path = "state/orchestration/manifests/00000000000000000008.json";
    let mut damaged = vec![
        with(PENDING, &["extra"], json!(true)),
        with(PENDING, &["bootstrap"], json!("pending-v1")),
        with(PENDING, &["bootstrap"], Value::Null),
        with(PENDING, &["origin_id"], json!(ORIGIN.to_lowercase())),
        with(PENDING, &["history_id"], json!(Ulid::nil().to_string())),
        format!(" {PENDING}"),
        with(POINTER, &["extra"], json!(true)),
        with(POINTER, &["manifest_path"], json!(other_path)),
        with(POINTER, &["protected_pointer_version"], Value::Null),
        with(POINTER, &["protected_pointer_version"], json!("1")),
        with(POINTER, &["history_id"], json!(HISTORY.to_lowercase())),
        with(POINTER, &["origin_id"], json!(Ulid::nil().to_string())),
        with(POINTER, &["pointer"], json!({"bootstrap": "pending-v1"})),
        with(POINTER, &["pointer", "extra"], json!(true)),
        with(POINTER, &["pointer", "manifest_path"], json!(other_path)),
        with(POINTER, &["pointer", "manifest_id"], json!("7")),
        with(
            POINTER,
            &["pointer", "parent_pointer_hash"],
            json!("sha256:AB"),
        ),
        format!("{POINTER}\n"),
    ];
    for field in ["origin_id", "history_id"] {
        damaged.push(with(PENDING, &[field], Value::Null));
        damaged.push(with(POINTER, &[field], Value::Null));
    }
    damaged.push(with(POINTER, &["pointer"], Value::Null));
    for field in ["manifest_id", "manifest_path", "epoch", "updated_at"] {
        damaged.push(with(POINTER, &["pointer", field], Value::Null));
    }
    for text in damaged {
        for stored in [text.clone(), envelope(&text)] {
            let message = refused(decode_pointer(&stored));
            assert!(message.contains("it is damaged"), "{text}: {message}");
        }
    }
}

#[test]
fn the_shared_decoder_refuses_valid_protected_pointers_with_and_without_a_claim() {
    for text in [PENDING, POINTER] {
        for stored in [text.to_owned(), envelope(text)] {
            assert_eq!(
                refused(decode_pointer(&stored)),
                format!("{PROTECTED_WORKSPACE}: refused its pointer")
            );
        }
        // The envelope itself keeps its rules.
        let nested = decode_pointer(&envelope(&envelope(text)))
            .expect_err("a nested envelope")
            .to_string();
        assert!(nested.contains("nested pointer envelope"), "{nested}");
    }
}

#[test]
fn a_restore_writes_the_same_bytes_as_the_fixtures() {
    let ids = ProtectedIds {
        origin_id: id(ORIGIN),
        history_id: id(HISTORY),
    };
    let reservation = encode_reservation(&storage(), ids.origin_id).unwrap();
    assert_eq!(reservation, RESERVATION.as_bytes());
    assert_eq!(encode_pending(ids).unwrap(), PENDING.as_bytes());
    let pointer = ProtectedPointer::decode(POINTER.as_bytes()).unwrap();
    let encoded = encode_pointer(ids, &pointer.pointer).unwrap();
    assert_eq!(encoded, POINTER.as_bytes());
}

/// A derived decoder also takes the fields of a struct as an array, by position.
#[test]
fn no_protected_form_and_no_claim_can_be_an_array() {
    let values = |text: &str| -> String {
        let form: Value = serde_json::from_str(text).unwrap();
        let fields: Vec<_> = form.as_object().unwrap().values().cloned().collect();
        Value::Array(fields).to_string()
    };
    let reservation = json!([2, "protected", ORIGIN, "tenant", "workspace"]).to_string();
    assert!(serde_json::from_str::<ProtectedReservation>(&reservation).is_ok());
    assert!(ProtectedReservation::decode(reservation.as_bytes(), "tenant", "workspace").is_err());
    let pending = json!(["pending-v2", ORIGIN, HISTORY]).to_string();
    assert!(serde_json::from_str::<ProtectedPending>(&pending).is_ok());
    assert!(ProtectedPending::decode(pending.as_bytes()).is_err());
    let mut form: Value = serde_json::from_str(POINTER).unwrap();
    let nested = json!([
        form["pointer"]["manifest_id"],
        form["pointer"]["manifest_path"],
        form["pointer"]["epoch"],
        form["pointer"]["parent_pointer_hash"],
        form["pointer"]["updated_at"],
    ]);
    form["pointer"] = nested;
    let nested = String::from_utf8(to_canonical_bytes(&form).unwrap()).unwrap();
    assert!(serde_json::from_str::<ProtectedPointer>(&nested).is_ok());
    for stored in [nested, values(POINTER), pending] {
        assert!(ProtectedPointer::decode(stored.as_bytes()).is_err());
        assert!(decode_pointer(&stored).is_err(), "{stored}");
    }

    let wrapped = envelope(r#"{"bootstrap":"pending-v1"}"#);
    assert!(decode_pointer(&wrapped).is_ok());
    let claim = with(&wrapped, &["claim"], json!([1, "test"]));
    let error = decode_pointer(&claim).expect_err("a claim without names");
    assert!(error.refuses_legacy_pointer_effects(), "{error}");
    assert!(error.to_string().contains("its claim is not an object"));
    assert!(decode_pointer(&values(&wrapped)).is_err());
}

#[test]
fn ordinary_pointers_decode_as_before() {
    let pending = r#"{"bootstrap":"pending-v1"}"#;
    let selected = r#"{"manifest_path":"state/orchestration/manifests/00000000000000000007.json","updated_at":"2027-01-01T00:00:00Z","unknown":1}"#;
    for stored in [pending.to_owned(), envelope(pending)] {
        let decoded = decode_pointer(&stored).unwrap();
        assert!(matches!(decoded.logical, LogicalPointer::Pending));
        assert_eq!(decoded.logical_bytes, pending);
    }
    for stored in [selected.to_owned(), envelope(selected)] {
        let decoded = decode_pointer(&stored).unwrap();
        assert!(matches!(decoded.logical, LogicalPointer::Selected(_)));
        assert_eq!(decoded.logical_bytes, selected);
    }
    // These failed before this module existed, and keep their own error.
    for stored in [
        r#"{ "bootstrap": "pending-v1" }"#,
        r#"{"bootstrap":"other"}"#,
        "{}",
        "[]",
    ] {
        assert!(matches!(
            decode_pointer(stored),
            Err(Error::Serialization { message }) if !message.contains(PROTECTED_WORKSPACE)
        ));
    }
}

/// The pointer as every release from v0.1.0 to v0.3.0, and commit `23c32638`,
/// declares it. The declaration is the same in all of them.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct OldPointer {
    #[serde(default = "old_manifest_id")]
    manifest_id: String,
    manifest_path: String,
    #[serde(default)]
    epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_pointer_hash: Option<String>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

fn old_manifest_id() -> String {
    "00000000000000000000".into()
}

#[test]
fn the_decoding_rule_of_older_builds_refuses_both_protected_pointers() {
    // v0.3.0 and earlier parse the stored bytes as this type. `23c32638` first
    // takes the exact bytes of `pending-v1`, then does the same.
    const OLD_PENDING: &str = r#"{"bootstrap":"pending-v1"}"#;
    for text in [PENDING, POINTER] {
        assert_ne!(text, OLD_PENDING);
        let error = serde_json::from_str::<OldPointer>(text).expect_err("an older build");
        assert!(
            error.to_string().contains("missing field `manifest_path`"),
            "{error}"
        );
    }
    // The rule is not simply strict: the nested pointer alone would pass.
    let form: Value = serde_json::from_str(POINTER).unwrap();
    assert!(serde_json::from_value::<OldPointer>(form["pointer"].clone()).is_ok());
}

#[tokio::test]
async fn a_restore_keeps_and_judges_the_reservation_that_is_already_there() {
    const PATH: &str = "state/orchestration/bootstrap-reservation.v1";

    let empty = storage();
    reserve_for_restore(&empty).await.unwrap();
    assert_eq!(empty.get_raw(PATH).await.unwrap(), "v1");
    reserve_for_restore(&empty).await.unwrap();

    for (content, why) in [
        (RESERVATION.to_owned(), None),
        (
            with(RESERVATION, &["format_version"], json!(3)),
            Some("format version is unknown"),
        ),
        (
            with(RESERVATION, &["workspace_id"], json!("other")),
            Some("another workspace"),
        ),
        ("v2".to_owned(), Some("damaged")),
        ("v1\n".to_owned(), Some("damaged")),
        (String::new(), Some("damaged")),
    ] {
        let storage = storage();
        storage
            .put_raw(
                PATH,
                Bytes::from(content.clone()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let message = refused(reserve_for_restore(&storage).await);
        assert!(
            message.contains(why.unwrap_or("refused its reservation")),
            "{message}"
        );
        assert_eq!(storage.get_raw(PATH).await.unwrap(), content);
        assert_eq!(storage.list_meta("").await.unwrap().len(), 1);
    }
}
