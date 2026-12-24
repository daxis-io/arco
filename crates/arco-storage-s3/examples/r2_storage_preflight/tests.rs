#![allow(clippy::unwrap_used)]

use super::*;

const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
const R2: &str = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";
const EU: &str = "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com";
const BUCKET: &str = "arco-synthetic-bucket";

fn config() -> Value {
    json!({
        "account_id": ACCOUNT,
        "jurisdiction": "default",
        "endpoint": R2,
        "bucket": BUCKET,
        "region": "auto",
        "path_style": true,
        "validate_certificates": true,
        "endpoint_override": null,
        "tested_backup": true,
        "no_expiring_lifecycle_rules": true,
        "no_locks_on_mutable_prefixes": true,
    })
}

fn check(config: &Value) -> Result<Value, &'static str> {
    preflight(config.to_string().as_bytes())
}

#[test]
fn default_endpoint_emits_allowlisted_receipt() {
    let receipt = check(&config()).unwrap();
    assert_eq!(
        receipt,
        json!({
            "schema_version": 1,
            "preflight": "passed",
            "qualification": "not_run",
            "account_id": "[redacted]",
            "jurisdiction": "default",
            "attestations": {
                "tested_backup": true,
                "no_expiring_lifecycle_rules": true,
                "no_locks_on_mutable_prefixes": true,
            },
            "attestation_basis": "Operator claims only. No provider evidence was collected.",
        })
    );
    let output = receipt.to_string();
    for value in [ACCOUNT, R2, BUCKET] {
        assert!(!output.contains(value));
    }
}

#[test]
fn jurisdiction_endpoint_emits_receipt_with_equivalent_override() {
    let mut input = config();
    input["jurisdiction"] = json!("eu");
    input["endpoint"] = json!(EU);
    input["endpoint_override"] = json!(format!("{EU}:443/").to_ascii_uppercase());
    let receipt = check(&input).unwrap();
    assert_eq!(receipt["jurisdiction"], "eu");
    assert_eq!(receipt["preflight"], "passed");
    assert_eq!(receipt["qualification"], "not_run");
}

#[test]
fn every_missing_field_is_named() {
    let valid = config();
    for field in valid.as_object().unwrap().keys() {
        let mut input = valid.clone();
        input.as_object_mut().unwrap().remove(field);
        assert!(check(&input).unwrap_err().starts_with(&format!("{field}:")));
    }
}

#[test]
fn false_and_mismatched_fields_are_named() {
    for (field, wrong) in [
        ("account_id", json!("invalid")),
        ("account_id", json!("ffffffffffffffffffffffffffffffff")),
        ("jurisdiction", json!("unknown")),
        ("jurisdiction", json!("eu")),
        ("endpoint", json!("https://example.invalid")),
        ("bucket", json!("s3://arco-synthetic-bucket")),
        ("bucket", json!("-leading-hyphen")),
        ("bucket", json!("a".repeat(64))),
        ("region", json!("us-east-1")),
        ("path_style", json!(false)),
        ("validate_certificates", json!(false)),
        ("endpoint_override", json!(EU)),
        ("endpoint_override", json!("")),
        ("endpoint_override", json!(false)),
        ("tested_backup", json!(false)),
        ("no_expiring_lifecycle_rules", json!(false)),
        ("no_locks_on_mutable_prefixes", json!(false)),
    ] {
        let mut input = config();
        input[field] = wrong;
        assert!(check(&input).unwrap_err().starts_with(&format!("{field}:")));
    }

    let valid = config();
    for field in valid.as_object().unwrap().keys() {
        let mut input = valid.clone();
        input[field] = json!({"wrong": "type"});
        assert!(check(&input).unwrap_err().starts_with(&format!("{field}:")));
    }
}

#[test]
fn endpoint_verdict_matches_adapter_on_shared_cases() {
    for (endpoint, jurisdiction, accepted) in [
        (R2.to_owned(), "default", true),
        (format!("{R2}:443/").to_ascii_uppercase(), "default", true),
        (EU.to_owned(), "eu", true),
        (R2.replace(".r2.", ".us.r2."), "us", true),
        (R2.replace(".r2.", ".fedramp.r2."), "fedramp", true),
        (R2.replace(".r2.", ".unknown.r2."), "default", false),
        (R2.replace(".r2.", ".r%32."), "default", false),
        (R2.replace("0123", "zzzz"), "default", false),
        (R2.replace("https://", "https://bucket."), "default", false),
        (R2.replace("https:", "http:"), "default", false),
        (format!("{R2}:8443"), "default", false),
        (format!("{R2}/bucket"), "default", false),
        (format!("{R2}."), "default", false),
        (format!("{R2}?query"), "default", false),
        (format!("{R2}#fragment"), "default", false),
        (format!("{R2}.example.invalid"), "default", false),
        (
            "https://s3.us-east-1.amazonaws.com".into(),
            "default",
            false,
        ),
    ] {
        let adapter_result = r2_origin(&AmazonS3Builder::new().with_endpoint(&endpoint));
        let adapter_accepts = matches!(adapter_result, Ok(Some(_)));
        assert_eq!(adapter_accepts, accepted, "{endpoint}");
        let mut input = config();
        input["endpoint"] = json!(&endpoint);
        input["jurisdiction"] = json!(jurisdiction);
        assert_eq!(check(&input).is_ok(), adapter_accepts, "{endpoint}");
    }
}

#[test]
fn rejects_unknown_duplicate_and_secret_looking_input_without_echoing() {
    const SENTINEL: &str = "synthetic-secret-do-not-print";
    for (field, value, error_prefix) in [
        ("unexpected", json!(true), "invalid config"),
        ("aws_secret_access_key", json!(SENTINEL), "invalid config"),
        (SENTINEL, json!(true), "invalid config"),
        (
            "endpoint",
            json!(format!("{R2}?token={SENTINEL}")),
            "endpoint:",
        ),
        (
            "endpoint_override",
            json!(R2.replace("https://", &format!("https://user:{SENTINEL}@"))),
            "endpoint_override:",
        ),
        ("bucket", json!(format!("Bearer {SENTINEL}")), "bucket:"),
    ] {
        let mut input = config();
        input[field] = value;
        let error = check(&input).unwrap_err();
        assert!(error.starts_with(error_prefix));
        assert!(!error.contains(SENTINEL));
    }

    let input = config().to_string();
    let duplicate = format!(
        "{{\"bucket\":\"{SENTINEL}\",{}",
        input.trim_start_matches('{')
    );
    let error = preflight(duplicate.as_bytes()).unwrap_err();
    assert!(error.starts_with("invalid config"));
    assert!(!error.contains(SENTINEL));
    assert_eq!(preflight(b"[]").unwrap_err(), INVALID_CONFIG);
}

#[test]
fn qualification_is_always_not_run_and_cannot_be_supplied() {
    let mut input = config();
    assert_eq!(check(&input).unwrap()["qualification"], "not_run");
    for verdict in ["not_run", "pass", "passed"] {
        input["qualification"] = json!(verdict);
        assert!(check(&input).unwrap_err().starts_with("invalid config"));
    }
}
