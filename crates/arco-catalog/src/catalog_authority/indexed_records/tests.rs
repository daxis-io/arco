use std::collections::BTreeMap;
use std::sync::Arc;

use arco_core::ControlPlaneScope;
use arco_core::storage::MemoryBackend;
use arco_indexed_state::{Allocation, FIRST_INCARNATION};
use serde_json::Value;

use super::*;
use crate::catalog_authority::{SCHEMA_KIND, name_index_key};

const NOW: i64 = 1_766_000_000_000;
/// Its time is `NOW`.
const KEY: &str = "019b2dcd-7c00-7000-8000-0000000000aa";
const PARENT: &str = "018f0000-0000-7000-8000-0000000000c1";
const SCHEMA: &str = "019b2dcd-7c00-7000-8000-0000000000d1";

/// Made by `experiments/incremental-catalog-probe/vectors/check_format_v1.py`.
#[derive(Deserialize)]
struct Vectors {
    scope: String,
    request: String,
    request_digest: String,
    commit_id: String,
    rows: BTreeMap<String, Row>,
}

#[derive(Deserialize, Debug, PartialEq)]
struct Row {
    key: String,
    value: String,
}

impl Vectors {
    fn load() -> Self {
        serde_json::from_str(include_str!("../../../vectors/indexed-records-v1.json")).unwrap()
    }

    fn row(&self, name: &str) -> &Row {
        self.rows.get(name).unwrap()
    }
}

fn row((key, value): (String, Bytes)) -> Row {
    Row {
        key,
        value: String::from_utf8(value.to_vec()).unwrap(),
    }
}

fn authority() -> Authority {
    let scope = ControlPlaneScope::new("acme", "main", "main").unwrap();
    let storage =
        ScopedStorage::new_metastore_scoped(Arc::new(MemoryBackend::new()), &scope).unwrap();
    Authority::new(
        storage,
        Allocation::new(Uuid::from_u128(1), FIRST_INCARNATION),
    )
}

fn caller(principal: &str) -> CatalogCaller {
    let scope = ControlPlaneScope::new("acme", "main", "main").unwrap();
    CatalogCaller::new(principal, scope, None)
}

#[derive(Serialize)]
struct Input<'a> {
    catalog: &'a str,
    description: &'a str,
    name: &'a str,
}

fn request(principal: &str, key: Option<&str>) -> Request {
    let input = Input {
        catalog: "sales",
        description: "the \"raw\" data",
        name: "raw",
    };
    let mut request = Request::freeze(
        &authority(),
        "create_schema",
        &input,
        &caller(principal),
        key,
    )
    .unwrap();
    request.record_id = "019b2dcd-7c00-7000-8000-0000000000e1".into();
    request.occurred_at_ms = NOW;
    request
}

fn source() -> Source {
    Source {
        commit_id: Vectors::load().commit_id,
        revision: 7,
        command: 0,
        restore_generation: 0,
    }
}

fn answer() -> Answer {
    Answer::schema(&SchemaBody {
        id: SCHEMA.into(),
        catalog: "sales".into(),
        name: "raw".into(),
        description: Some("the \"raw\" data".into()),
        created_at: timestamp(NOW).unwrap(),
        updated_at: timestamp(NOW).unwrap(),
    })
    .unwrap()
}

fn allow() -> Allow {
    Allow {
        permissions: Permissions {
            sequence: 9,
            event_id: "event-9".into(),
        },
        decision: Decision {
            id: "01KCPWTZ000000000000000000".into(),
            at_ms: NOW,
            securable: format!("CATALOG:{PARENT}"),
            privilege: "CREATE_SCHEMA".into(),
            allow_via: "v2".into(),
            reason: "requirements_satisfied".into(),
        },
    }
}

#[test]
fn rows_equal_the_vectors_of_the_independent_encoder() {
    let vectors = Vectors::load();
    assert_eq!(vectors.scope, "tenant=acme/metastore=main");
    let request = request("alice", Some(KEY));
    assert_eq!(
        authority().record_digest(RecordDigest::Request, vectors.request.as_bytes()),
        vectors.request_digest
    );
    assert_eq!(request.digest, vectors.request_digest);

    assert!(key_starts_new_work(Uuid::parse_str(KEY).unwrap(), NOW));

    let name_key = name_index_key(SCHEMA_KIND, Some(PARENT), "raw");
    let name = to_stored(&name_key, Bytes::from_static(SCHEMA.as_bytes())).unwrap();
    let stored_key = format!("kv/{}", hex::encode(&name_key));
    assert_eq!(&row((stored_key, name.clone())), vectors.row("name"));
    assert_eq!(
        from_stored(&name_key, name.to_vec()).unwrap(),
        SCHEMA.as_bytes()
    );
    let guard = new_guard(SCHEMA_KIND, SCHEMA, "alice").unwrap();
    assert_eq!(&row(guard), vectors.row("guard"));

    let target = format!("CATALOG:{PARENT}");
    let (key, value, expiry) = request
        .receipt_row(&source(), &target, &answer())
        .unwrap()
        .unwrap();
    assert_eq!(expiry, NOW + CATALOG_RECEIPT_RETENTION_MS);
    let receipt: Receipt = decode(&value, "receipt").unwrap();
    assert_eq!(receipt.result.body.unwrap().get(), answer().body.get());
    assert_eq!(&row((key, value)), vectors.row("receipt"));
    let audit = request.audit_row(&source(), &allow()).unwrap();
    assert_eq!(&row(audit), vectors.row("audit"));
}

#[test]
fn a_row_in_any_other_form_is_refused() {
    let vectors = Vectors::load();
    let guard = &vectors.row("guard").value;
    let receipt = &vectors.row("receipt").value;
    let read = |text: &str| decode::<Guard>(text.as_bytes(), "guard").map(|_| ());
    read(guard).unwrap();
    let version = guard.replace("\"version\":1", "\"version\":2");
    assert!(matches!(
        read(&version),
        Err(CatalogError::UnsupportedAuthorityFormat { .. })
    ));
    for other in [
        guard.replace(':', ": "),
        guard.replace("\"active\"", "\"unknown\""),
        guard.replace("\"owner\":\"alice\",", ""),
        guard.replace('}', ",\"more\":1}"),
        "{\"version\":1,\"state\":\"active\",\"owner\":\"alice\"}".into(),
    ] {
        assert!(read(&other).is_err(), "{other}");
    }
    // An absent value must be written as null, and a UUID in one form.
    for other in [
        receipt.replace(
            "\"type\":\"schema.v1\",\"body\":",
            "\"type\":\"schema.v1\",\"was\":",
        ),
        receipt.replacen(KEY, &KEY.replace('-', ""), 1),
    ] {
        assert!(decode::<Receipt>(other.as_bytes(), "receipt").is_err());
    }
}

#[test]
fn one_key_gives_two_callers_two_receipts_and_operations() {
    let (alice, bob) = (request("alice", Some(KEY)), request("bob", Some(KEY)));
    assert_ne!(alice.receipt_key(), bob.receipt_key());
    assert_ne!(alice.operation_id, bob.operation_id);
    assert_eq!(alice.digest, bob.digest);
    let again = request("alice", Some(KEY));
    assert_eq!(alice.receipt_key(), again.receipt_key());
    assert_eq!(alice.operation_id, again.operation_id);
    assert_eq!(alice.operation_id.get_version_num(), 8);

    let (one, two) = (request("alice", None), request("alice", None));
    assert_ne!(one.operation_id, two.operation_id);
    let none = one.receipt_row(&source(), "CATALOG:x", &answer()).unwrap();
    assert!(none.is_none());
    let (_, audit) = one.audit_row(&source(), &allow()).unwrap();
    let audit: Value = serde_json::from_slice(&audit).unwrap();
    assert_eq!(audit.get("receipt"), Some(&Value::Null));
}

#[test]
fn the_request_digest_covers_the_family_and_leaves_out_absent_inputs() {
    #[derive(Serialize)]
    struct Later<'a> {
        catalog: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        comment: Option<&'a str>,
    }
    let digest = |family, comment| {
        let input = Later {
            catalog: "sales",
            comment,
        };
        Request::freeze(&authority(), family, &input, &caller("alice"), None)
            .unwrap()
            .digest
    };
    let plain = authority().record_digest(
        RecordDigest::Request,
        b"{\"family\":\"a\",\"input\":{\"catalog\":\"sales\"}}",
    );
    assert_eq!(digest("a", None), plain);
    assert_ne!(digest("a", Some("")), plain);
    assert_ne!(digest("b", None), plain);
}

/// The sizes that section 11 of the specification promises.
#[test]
fn records_with_every_field_at_its_limit_have_the_promised_size() {
    let mut request = request(&"p".repeat(MAX_PRINCIPAL), Some(KEY));
    request.family = Box::leak("f".repeat(MAX_LABEL).into_boxed_str());
    request.record_id = "r".repeat(MAX_LABEL);
    request.occurred_at_ms = i64::MAX;
    let source = Source {
        commit_id: "c".repeat(64),
        revision: u64::MAX,
        command: 63,
        restore_generation: u64::MAX,
    };
    let answer = Answer {
        kind: Box::leak("t".repeat(MAX_LABEL).into_boxed_str()),
        body: RawValue::from_string("{}".into()).unwrap(),
    };
    let target = "s".repeat(MAX_SECURABLE);
    let (_, receipt, _) = request
        .receipt_row(&source, &target, &answer)
        .unwrap()
        .unwrap();
    assert_eq!(receipt.len() - "{}".len(), 940);

    let mut allow = Allow {
        permissions: Permissions {
            sequence: u64::MAX,
            event_id: "e".repeat(MAX_EVENT_ID),
        },
        decision: Decision {
            id: "0".repeat(26),
            at_ms: i64::MAX,
            securable: target,
            privilege: "p".repeat(MAX_CODE),
            allow_via: "v".repeat(MAX_CODE),
            reason: "r".repeat(MAX_LABEL),
        },
    };
    let (_, audit) = request.audit_row(&source, &allow).unwrap();
    let decision = serde_json::to_string(&allow.decision).unwrap().len();
    assert_eq!(decision, 386, "387 with the comma before the next one");
    // The specification counts an i64 and the 20-digit revision of `source`, whose
    // identity is one of the 64-byte strings and is short here.
    let identity = MAX_LABEL - UNCHECKED_IDENTITY.len();
    assert_eq!(audit.len() + identity - decision, 1_113);

    // One byte more is refused, counted after JSON encoding.
    allow.decision.securable.push('s');
    assert!(matches!(
        request.audit_row(&source, &allow),
        Err(CatalogError::Validation { .. })
    ));
    for principal in ["p".repeat(MAX_PRINCIPAL + 1), "\"".repeat(MAX_PRINCIPAL)] {
        let frozen = Request::freeze(&authority(), "f", &(), &caller(&principal), None);
        assert!(matches!(frozen, Err(CatalogError::Validation { .. })));
    }
}

#[test]
fn only_ids_that_a_records_key_can_hold_get_a_guard() {
    for id in [SCHEMA, "a", "A.b_c-9", &"x".repeat(128)] {
        assert_eq!(guard_key(2, id), Some(format!("guard/2/{id}")));
    }
    for id in ["", "a/b", "a b", "\u{e9}", &"x".repeat(129)] {
        assert_eq!(guard_key(2, id), None, "{id}");
        assert!(new_guard(2, id, "alice").is_err());
    }
}

#[test]
fn a_key_starts_new_work_only_near_its_own_time() {
    let now = 1_800_000_000_000_i64;
    let key = |ms: i64| {
        uuid::Builder::from_unix_timestamp_millis(ms.unsigned_abs(), &[7; 10]).into_uuid()
    };
    for (created, allowed) in [
        (now, true),
        (now - KEY_WINDOW_MS, true),
        (now - KEY_WINDOW_MS - 1, false),
        (now + KEY_FUTURE_MS, true),
        (now + KEY_FUTURE_MS + 1, false),
    ] {
        assert_eq!(key_starts_new_work(key(created), now), allowed, "{created}");
    }
}
