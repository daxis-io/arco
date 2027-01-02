use std::ops::Range;
use std::time::Duration;

use arco_core::storage::{ObjectMeta, StorageBackend};
use arco_core::{WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;

use super::super::enrollment::Authority;
use super::super::{MAX_INTEGER, MAX_NAMED_LIFETIME_MS, MIN_NAMED_LIFETIME_MS};
use super::*;

const ENDPOINT: &str = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";

/// Answers only the identity question. Any I/O is an error.
struct R2Identity;

fn no_io<T>() -> arco_core::Result<T> {
    Err(arco_core::Error::InvalidInput("identity only".into()))
}

#[async_trait]
impl StorageBackend for R2Identity {
    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        endpoint == ENDPOINT && bucket == "test-bucket"
    }
    async fn get(&self, _: &str) -> arco_core::Result<Bytes> {
        no_io()
    }
    async fn get_range(&self, _: &str, _: Range<u64>) -> arco_core::Result<Bytes> {
        no_io()
    }
    async fn put(&self, _: &str, _: Bytes, _: WritePrecondition) -> arco_core::Result<WriteResult> {
        no_io()
    }
    async fn delete(&self, _: &str) -> arco_core::Result<()> {
        no_io()
    }
    async fn list(&self, _: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        no_io()
    }
    async fn head(&self, _: &str) -> arco_core::Result<Option<ObjectMeta>> {
        no_io()
    }
    async fn signed_url(&self, _: &str, _: Duration) -> arco_core::Result<String> {
        no_io()
    }
}

fn r2() -> ScopedStorage {
    ScopedStorage::new(Arc::new(R2Identity), "tenant", "workspace").unwrap()
}

#[test]
fn enrollment_is_bound_to_its_physical_workspace() {
    let bytes = vector("enrollment-r2.json");
    let record = Enrollment::decode(&bytes, &r2()).unwrap();
    assert_eq!(record.encode(&r2()).unwrap(), bytes);

    let authority = "another storage authority";
    assert_refused(Enrollment::decode(&bytes, &storage()), authority);
    let memory = vector("enrollment-memory.json");
    assert_refused(Enrollment::decode(&memory, &r2()), authority);
    for (endpoint, bucket) in [
        ("https://other.example.com", "test-bucket"),
        (ENDPOINT, "copied-bucket"),
    ] {
        let mut copied = record.clone();
        copied.authority = Authority::R2 {
            endpoint: endpoint.into(),
            bucket: bucket.into(),
        };
        let copied = canonical(&copied).unwrap();
        assert_refused(Enrollment::decode(&copied, &r2()), authority);
    }
    for (tenant, workspace) in [("other", "workspace"), ("tenant", "other")] {
        let foreign = ScopedStorage::new(storage().backend().clone(), tenant, workspace).unwrap();
        assert_refused(
            Enrollment::decode(&memory, &foreign),
            "belongs to another workspace",
        );
    }
}

#[test]
fn enrollment_refuses_every_invalid_field() {
    let cases: [(&str, Change<Value>); 12] = [
        ("unsupported", |v| v["version"] = json!(2)),
        ("unsupported", |v| v["version"] = json!(0)),
        ("unsupported", |v| v["record_type"] = json!("other")),
        ("invalid hold enrollment identity", |v| {
            v["allocation_id"] = json!(Uuid::nil());
        }),
        ("invalid hold enrollment identity", |v| {
            v["genesis_publication_id"] = json!(PLAN.to_lowercase());
        }),
        ("invalid hold enrollment identity", |v| {
            v["epoch_floor"] = json!(0);
        }),
        ("outside 0 to 2^53", |v| {
            v["epoch_floor"] = json!(1_u64 << 53);
        }),
        ("not canonical", |v| {
            v["allocation_id"] = json!("5D3F0C5E-6A0B-4A53-9D0F-2F6F1F0E7A11");
        }),
        ("unknown field", |v| v["note"] = json!(1)),
        ("missing field", |v| {
            v.as_object_mut().unwrap().remove("created_ms");
        }),
        ("unknown variant", |v| {
            v["authority"] = json!({"kind": "gcs"});
        }),
        ("byte limit", |v| v["tenant"] = json!("t".repeat(5000))),
    ];
    for (expected, change) in cases {
        let bytes = changed("enrollment-memory.json", change);
        assert_refused(Enrollment::decode(&bytes, &storage()), expected);
    }
}

fn decode(bytes: &[u8]) -> Result<HoldSet> {
    HoldSet::decode(bytes, &enrollment(), &storage())
}

#[track_caller]
fn refused(name: &str, expected: &str, change: impl FnOnce(&mut Value)) {
    assert_refused(decode(&changed(name, change)), expected);
}

const TWO: &str = "02-two-owners.json";
const RENEWED: &str = "03-renewed.json";

#[test]
fn only_exact_canonical_bytes_decode() {
    let text = String::from_utf8(vector(TWO)).unwrap();
    let canonical = "not canonical";
    assert_refused(decode(format!("{text} ").as_bytes()), canonical);
    assert_refused(decode(format!("{text}\n").as_bytes()), canonical);
    assert_refused(decode(text.replacen(':', ": ", 1).as_bytes()), canonical);
    let moved = text.replacen(r#""encoder":"arco.canonical-json.v1","#, "", 1);
    let moved = moved.replacen('{', r#"{"encoder":"arco.canonical-json.v1","#, 1);
    assert_refused(decode(moved.as_bytes()), canonical);
    let twice = text.replacen('{', r#"{"version":1,"#, 1);
    assert_refused(decode(twice.as_bytes()), "duplicate field");
    // The open identity object has no typed fields, so only the encoding shows a duplicate.
    let twice = text.replacen(
        r#""bundle_version":1"#,
        r#""bundle_version":1,"bundle_version":1"#,
        1,
    );
    assert_refused(decode(twice.as_bytes()), canonical);
    // A nullable field may not be left out.
    let absent = text.replacen(r#""owner_kind":"flow_reader","#, "", 1);
    assert_refused(decode(absent.as_bytes()), "");
    let genesis = String::from_utf8(vector("01-genesis.json")).unwrap();
    let absent = genesis.replacen(r#""previous":null,"#, "", 1);
    assert_refused(decode(absent.as_bytes()), canonical);
    assert_refused(decode(&vec![b' '; 1024 * 1024 + 1]), "byte limit");
}

#[test]
fn envelope_scope_and_chain_are_exact() {
    let unsupported = "unsupported hold set envelope";
    refused(TWO, unsupported, |v| v["version"] = json!(0));
    refused(TWO, unsupported, |v| v["version"] = json!(2));
    refused(TWO, unsupported, |v| v["encoder"] = json!("other.v1"));
    refused(TWO, unsupported, |v| v["policy_version"] = json!(2));
    refused(TWO, "unknown field", |v| v["etag"] = json!("x"));
    refused(TWO, "missing field", |v| {
        v.as_object_mut().unwrap().remove("batch_id");
    });
    let foreign = "another allocation";
    refused(TWO, foreign, |v| v["tenant"] = json!("other"));
    refused(TWO, foreign, |v| v["workspace"] = json!("other"));
    refused(TWO, foreign, |v| {
        v["allocation_id"] = json!(Uuid::from_u128(7));
    });

    let follow = "does not follow its predecessor";
    let first = "only the exact first generation";
    refused(TWO, follow, |v| v["generation"] = json!(0));
    refused(TWO, follow, |v| v["generation"] = json!(3));
    refused(TWO, follow, |v| v["publication_kind"] = json!("genesis"));
    refused(TWO, follow, |v| {
        v["previous"]["publication_id"] = v["publication_id"].clone();
    });
    refused(TWO, follow, |v| v["previous"]["sha256"] = json!("short"));
    refused(TWO, first, |v| v["previous"] = Value::Null);
    refused("01-genesis.json", first, |v| v["generation"] = json!(2));
    refused("01-genesis.json", first, |v| {
        v["publication_kind"] = json!("commit");
    });
    refused("01-genesis.json", first, |v| {
        v["time_floor_ms"] = json!(START + 1);
    });
    let publication = "invalid hold set publication";
    refused(TWO, publication, |v| v["time_floor_ms"] = json!(START - 1));
    refused(TWO, publication, |v| v["batch_id"] = json!("short"));
    refused(TWO, publication, |v| v["publication_id"] = json!("short"));
}

#[test]
fn hold_rows_are_checked_one_by_one() {
    let identity = "invalid hold or owner identity";
    refused(TWO, identity, |v| {
        v["holds"][0]["hold_id"] = json!(format!("pin_{PLAN}"));
    });
    refused(TWO, identity, |v| {
        v["holds"][0]["owner"]["plan_id"] = json!("short");
    });
    refused(TWO, identity, |v| {
        v["holds"][0]["owner"]["reader_id"] = json!("r".repeat(65));
    });
    refused(TWO, identity, |v| {
        v["holds"][1]["owner"]["owner_ref"] = json!("o".repeat(129));
    });
    refused(TWO, identity, |v| {
        v["holds"][1]["owner"]["owner_ref"] = json!("");
    });
    refused(TWO, identity, |v| {
        v["holds"][1]["owner"]["owner_ref"] = json!("a@b");
    });
    for field in [
        "principal_sha256",
        "request_id",
        "request_sha256",
        "descriptor_sha256",
    ] {
        refused(TWO, "raw SHA-256", |v| {
            v["holds"][0][field] = json!("AB".repeat(32));
        });
    }
    refused(TWO, "missing field", |v| {
        v["holds"][0]
            .as_object_mut()
            .unwrap()
            .remove("request_sha256");
    });
    refused(TWO, "one revision", |v| {
        v["holds"][0]["revision"] = json!(2);
    });
    let change = "invalid hold revision or change time";
    refused(TWO, change, |v| v["holds"][1]["revision"] = json!(0));
    refused(TWO, change, |v| {
        v["holds"][1]["created_ms"] = json!(START + 9999);
    });
    refused(TWO, change, |v| {
        v["holds"][1]["changed_ms"] = json!(START + 10_001);
    });
    refused(TWO, "out of order", |v| {
        v["holds"].as_array_mut().unwrap().reverse();
    });
    refused(TWO, "duplicated", |v| {
        let hold = v["holds"][0].clone();
        v["holds"].as_array_mut().unwrap().insert(0, hold);
    });
    refused(TWO, "share one acquisition request", |v| {
        v["holds"][1]["request_id"] = v["holds"][0]["request_id"].clone();
    });
}

#[test]
fn deadlines_are_exact_integers_in_range() {
    let changed_ms = START + 10_000;
    refused(TWO, "fixed lifetime", |v| {
        v["holds"][0]["deadline_ms"] = json!(changed_ms + 299_999);
    });
    for deadline in [
        changed_ms - 1,
        changed_ms,
        changed_ms + MIN_NAMED_LIFETIME_MS - 1,
        changed_ms + MAX_NAMED_LIFETIME_MS + 1,
    ] {
        refused(TWO, "lifetime is out of range", |v| {
            v["holds"][1]["deadline_ms"] = json!(deadline);
        });
    }
    refused(TWO, "outside 0 to 2^53", |v| {
        v["holds"][1]["deadline_ms"] = json!(MAX_INTEGER + 1);
    });
    for wrong in ["1.5", "1e3", "-1", "\"1800000000000\"", "null"] {
        let text = String::from_utf8(vector(TWO)).unwrap();
        let deadline = format!(r#""deadline_ms":{}"#, changed_ms + 3_600_000);
        let bytes = text.replace(&deadline, &format!(r#""deadline_ms":{wrong}"#));
        assert_ne!(bytes, text);
        assert_refused(decode(bytes.as_bytes()), "cannot be decoded");
    }
}

#[test]
fn descriptors_are_complete_used_and_authentic() {
    refused(TWO, "hold has no descriptor", |v| {
        v["descriptors"] = json!([]);
    });
    refused("06-compacted.json", "descriptor has no hold", |v| {
        v["descriptors"] =
            serde_json::from_slice::<Value>(&vector(TWO)).unwrap()["descriptors"].clone();
    });
    let mut wrong = stored(TWO);
    for hold in &mut wrong.holds {
        hold.descriptor_sha256 = label("other");
    }
    wrong.descriptors[0].sha256 = label("other");
    assert_refused(
        decode(&canonical(&wrong).unwrap()),
        "descriptor differs from its digest",
    );

    let replaced = |change: &dyn Fn(&mut Descriptor)| {
        let mut set = stored(TWO);
        let entry = &mut set.descriptors[0];
        change(&mut entry.descriptor);
        entry.sha256 = sha256_hex(&canonical(&entry.descriptor).unwrap());
        for hold in &mut set.holds {
            hold.descriptor_sha256 = entry.sha256.clone();
        }
        decode(&canonical(&set).unwrap())
    };
    assert_refused(
        replaced(&|d| d.input_identity["extra"] = json!(1)),
        "identity keys differ",
    );
    assert_refused(
        replaced(&|d| {
            let identity = d.input_identity.as_object_mut().unwrap();
            identity.remove("table_fingerprint");
        }),
        "identity keys differ",
    );
    assert_refused(
        replaced(&|d| d.input_identity["table_fingerprint"] = json!("f".repeat(17_000))),
        "descriptor exceeds its byte limit",
    );
    // The existing descriptor rules still apply to the embedded form.
    let existing = "invalid managed Delta snapshot descriptor";
    assert_refused(
        replaced(&|d| d.input_identity["tenant"] = json!("other")),
        existing,
    );
    assert_refused(replaced(&|d| d.objects[2].byte_size += 1), existing);
    // Another spelling of the same table would give one version two digests.
    assert_refused(
        replaced(&|d| {
            let identity = d.input_identity.as_object_mut().unwrap();
            identity.insert("table_id".into(), json!("00000000000000000000000000000001"));
            identity.remove("snapshot_id");
            let snapshot = sha256_hex(&canonical(&identity).unwrap());
            identity.insert("snapshot_id".into(), json!(snapshot));
        }),
        "table ID is not canonical",
    );
}

#[test]
fn receipts_are_checked_by_result() {
    let index = |name: &str, request: &str| {
        let id = label(&format!("request:{request}"));
        let receipts = stored(name).receipts;
        receipts
            .iter()
            .position(|row| row.request_id == id)
            .unwrap()
    };
    let fit = "do not fit its result";
    let grant = index(TWO, "flow-acquire");
    for field in [
        "owner_kind",
        "hold_id",
        "revision",
        "deadline_ms",
        "descriptor_sha256",
        "snapshot_id",
    ] {
        refused(TWO, fit, |v| v["receipts"][grant][field] = Value::Null);
    }
    refused(TWO, fit, |v| v["receipts"][grant]["revision"] = json!(2));
    let renewal = index(RENEWED, "named-renew-1");
    refused(RENEWED, fit, |v| {
        v["receipts"][renewal]["revision"] = json!(1);
    });
    refused(RENEWED, fit, |v| {
        v["receipts"][renewal]["owner_kind"] = json!("flow_reader");
    });
    let release = index("04-released.json", "flow-release");
    for (field, value) in [
        ("deadline_ms", json!(START)),
        ("snapshot_id", json!(label("x"))),
        ("revision", json!(2)),
        ("hold_id", Value::Null),
    ] {
        refused("04-released.json", fit, |v| {
            v["receipts"][release][field] = value;
        });
    }
    let lost = index("09-abandoned-key.json", "lost-acquire");
    refused("09-abandoned-key.json", fit, |v| {
        v["receipts"][lost]["owner_kind"] = json!("named");
    });
    refused("09-abandoned-key.json", fit, |v| {
        v["receipts"][lost]["revision"] = json!(1);
    });

    let range = "generation is out of range";
    refused(TWO, range, |v| v["receipts"][0]["generation"] = json!(3));
    refused(TWO, range, |v| v["receipts"][0]["generation"] = json!(1));
    refused(TWO, "ends before its key", |v| {
        v["receipts"][0]["retain_until_ms"] = json!(START);
    });
    refused(TWO, "invalid receipt identity", |v| {
        v["receipts"][0]["request_id"] = json!("short");
    });
    refused(TWO, "out of order", |v| {
        v["receipts"].as_array_mut().unwrap().reverse();
    });
    refused(TWO, "duplicated", |v| {
        let receipt = v["receipts"][0].clone();
        v["receipts"].as_array_mut().unwrap().insert(0, receipt);
    });
}

#[test]
fn receipts_agree_with_live_holds() {
    let disagree = "disagrees with its live hold";
    let find = |v: &mut Value, request: &str| {
        let id = json!(label(&format!("request:{request}")));
        let rows = v["receipts"].as_array().unwrap();
        rows.iter().position(|row| row["request_id"] == id).unwrap()
    };
    for (field, value) in [
        ("request_sha256", json!(label("other"))),
        ("snapshot_id", json!(label("other"))),
        ("descriptor_sha256", json!(label("other"))),
        ("owner_kind", json!("named")),
        ("deadline_ms", json!(START)),
    ] {
        refused(TWO, disagree, |v| {
            let row = find(v, "flow-acquire");
            v["receipts"][row][field] = value;
        });
    }
    refused(RENEWED, disagree, |v| {
        let row = find(v, "named-renew-1");
        v["receipts"][row]["revision"] = json!(3);
    });
    // An ended hold cannot still have a row.
    refused("04-released.json", disagree, |v| {
        let row = find(v, "flow-release");
        v["receipts"][row]["hold_id"] = json!(NAMED);
        v["receipts"][row]["owner_kind"] = json!("named");
    });
    refused("09-abandoned-key.json", "request of another hold", |v| {
        let row = find(v, "flow-acquire");
        for field in [
            "owner_kind",
            "hold_id",
            "revision",
            "deadline_ms",
            "descriptor_sha256",
            "snapshot_id",
        ] {
            v["receipts"][row][field] = Value::Null;
        }
        v["receipts"][row]["result"] = json!("abandoned");
    });
}

#[test]
fn each_accounting_field_must_match() {
    for field in [
        "named_holds",
        "flow_holds",
        "descriptor_bytes",
        "receipt_bytes",
        "dependency_paths",
        "reserved_receipts",
    ] {
        refused(TWO, "accounting differs", |v| {
            let value = v["accounting"][field].as_u64().unwrap();
            v["accounting"][field] = json!(value + 1);
        });
    }
}
