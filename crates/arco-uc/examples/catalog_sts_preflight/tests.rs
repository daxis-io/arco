use super::*;

const TABLE_ID: &str = "019b2345-789a-7000-8000-0123456789ab";
const PREFIX: &str =
    "s3://arco-test-fixtures/arco-qualification/catalog-sts/019b2345-789a-7000-8000-0123456789ab/";
const READER: &str = "arn:aws:iam::111122223333:role/arco/fixture-reader";

fn fixture() -> (Value, Value, Value) {
    let binding = json!({
        "tenant": "test-tenant",
        "workspace": "test-workspace",
        "table_id": TABLE_ID,
        "url": format!("{PREFIX}table/"),
        "external_location_id": "fixture-location",
        "storage_credential_id": "fixture-storage",
        "role_arn": READER,
        "region": "us-east-2",
        "max_ttl_seconds": 900,
    });
    let observed = json!({
        "environment": "staging",
        "origin": "https://staging.example.invalid",
        "deployment_id": "synthetic-api-revision-1",
        "source_commit": "a".repeat(40),
        "artifact_sha256": "b".repeat(64),
        "effective_config_sha256": "c".repeat(64),
        "binding_sha256": sha256(binding.to_string().as_bytes()),
    });
    let approval = json!({
        "schema_version": 1,
        "authorized_action": "catalog_sts_staging_qualification",
        "authorization_id": "019b2345-789a-7000-8000-0123456789ac",
        "expires_at": "2026-12-23T00:00:00Z",
        "target": observed,
        "fixture": {
            "table_id": TABLE_ID,
            "bucket": "arco-test-fixtures",
            "sibling_url": format!("{PREFIX}table-sibling/"),
            "expected_delta_version": 3,
            "expected_row_count": 2,
            "expected_total_amount": 42,
        },
        "approved_reader_role_arn": READER,
    });
    (approval, observed, binding)
}

fn now() -> DateTime<Utc> {
    "2026-12-22T00:00:00Z".parse().unwrap()
}

fn check(approval: &Value, observed: &Value, binding: &Value) -> Result<Value, &'static str> {
    let approval = approval.to_string();
    preflight(
        approval.as_bytes(),
        &sha256(approval.as_bytes()),
        observed.to_string().as_bytes(),
        binding.to_string().as_bytes(),
        now(),
    )
}

#[test]
fn passing_preflight_only_emits_unrun_evidence() {
    let (approval, observed, binding) = fixture();
    let receipt = check(&approval, &observed, &binding).unwrap();
    assert_eq!(
        receipt,
        json!({
            "schema_version": 1,
            "preflight": "passed",
            "qualification": "not_run",
            "live_blocker": "arco_authoritative_delta_pin_required",
            "approval_sha256": sha256(approval.to_string().as_bytes()),
            "observed_target_sha256": sha256(observed.to_string().as_bytes()),
            "binding_sha256": sha256(binding.to_string().as_bytes()),
            "expected_read": {"delta_version": 3, "row_count": 2, "total_amount": 42},
            "admitted_read": {
                "origin": observed["origin"],
                "authorization_expires_at": approval["expires_at"],
                "tenant": binding["tenant"],
                "workspace": binding["workspace"],
                "table_id": binding["table_id"],
                "url": binding["url"],
                "region": binding["region"],
            },
            "steps": {
                "catalog_selected_delta_datafusion_read": "not_run",
                "sibling_get_denied": "not_run",
                "sibling_list_denied": "not_run",
                "write_denied": "not_run",
                "expired_session_denied": "not_run",
                "renewal_after_revoke_denied": "not_run",
                "renewal_after_rebind_denied": "not_run",
                "correlated_secret_free_audit": "not_run",
            },
        }),
    );
}

#[test]
fn rejects_missing_expired_or_unpinned_authorization() {
    let (approval, observed, binding) = fixture();
    let raw = approval.to_string();
    assert_eq!(
        preflight(raw.as_bytes(), &"0".repeat(64), b"", b"", now()),
        Err("approval_digest_mismatch"),
    );
    for (field, bad) in [
        ("schema_version", json!(2)),
        ("authorized_action", json!("deploy")),
        ("expires_at", json!("2026-12-22T00:00:00Z")),
        ("authorization_id", json!(Uuid::nil())),
    ] {
        let mut bad_approval = approval.clone();
        bad_approval[field] = bad;
        assert_eq!(
            check(&bad_approval, &observed, &binding),
            Err("operator_authorization_required"),
        );
    }
    let mut missing = approval;
    missing.as_object_mut().unwrap().remove("authorization_id");
    assert_eq!(
        check(&missing, &observed, &binding),
        Err("invalid_approval")
    );
}

#[test]
fn rejects_wrong_environment_and_target_or_config_drift() {
    let (mut approval, observed, binding) = fixture();
    for (field, bad) in [
        ("environment", json!("production")),
        ("origin", json!("https://different.example.invalid")),
        ("deployment_id", json!("other-revision")),
        ("source_commit", json!("e".repeat(40))),
        ("artifact_sha256", json!("e".repeat(64))),
        ("effective_config_sha256", json!("e".repeat(64))),
        ("binding_sha256", json!("e".repeat(64))),
    ] {
        let mut drift = observed.clone();
        drift[field] = bad;
        assert_eq!(
            check(&approval, &drift, &binding),
            Err("target_provenance_mismatch"),
        );
    }
    approval["target"]["environment"] = json!("production");
    assert_eq!(
        check(&approval, &approval["target"], &binding),
        Err("staging_scope_required"),
    );
    approval["target"]["environment"] = json!("staging");
    approval["target"]["origin"] = json!("https://user:password@staging.example.invalid");
    assert_eq!(
        check(&approval, &approval["target"], &binding),
        Err("invalid_target_origin"),
    );
    let mut binding_with_whitespace = binding.to_string().into_bytes();
    binding_with_whitespace.push(b'\n');
    let (approval, observed, _) = fixture();
    let raw = approval.to_string();
    assert_eq!(
        preflight(
            raw.as_bytes(),
            &sha256(raw.as_bytes()),
            observed.to_string().as_bytes(),
            &binding_with_whitespace,
            now(),
        ),
        Err("binding_digest_mismatch"),
    );
}

#[test]
fn requires_a_canonical_https_origin_and_exact_observed_match() {
    let (mut approval, mut observed, binding) = fixture();
    for origin in [
        "http://staging.example.invalid",
        "https://user@staging.example.invalid",
        "https://staging.example.invalid/api",
        "https://staging.example.invalid/?target=other",
        "https://staging.example.invalid/#fragment",
        "https://staging.example.invalid/./",
        "https://STAGING.example.invalid",
        "https://staging.example.invalid:443",
        "https://staging.example.invalid\\",
    ] {
        observed["origin"] = json!(origin);
        approval["target"] = observed.clone();
        assert_eq!(
            check(&approval, &observed, &binding),
            Err("invalid_target_origin"),
            "{origin}"
        );
    }
    for origin in [
        "https://staging.example.invalid",
        "https://staging.example.invalid/",
        "https://staging.example.invalid:8443",
    ] {
        observed["origin"] = json!(origin);
        approval["target"] = observed.clone();
        let receipt = check(&approval, &observed, &binding).unwrap();
        assert_eq!(receipt["admitted_read"]["origin"], origin);
        observed["origin"] = json!("https://other.example.invalid");
        assert_eq!(
            check(&approval, &observed, &binding),
            Err("target_provenance_mismatch")
        );
    }
}

#[test]
fn rejects_different_role_table_and_overlapping_or_unreserved_prefixes() {
    let (mut approval, mut observed, mut binding) = fixture();
    approval["approved_reader_role_arn"] = json!("arn:aws:iam::111122223333:role/other-reader");
    assert_eq!(
        check(&approval, &observed, &binding),
        Err("reader_role_mismatch")
    );
    approval["approved_reader_role_arn"] = json!(READER);
    for sibling in [
        format!("{PREFIX}table/"),
        format!("{PREFIX}table/other/"),
        PREFIX.to_string(),
        "s3://other-bucket/table-sibling/".to_string(),
    ] {
        approval["fixture"]["sibling_url"] = json!(sibling);
        assert_eq!(
            check(&approval, &observed, &binding),
            Err("invalid_reserved_fixture")
        );
    }
    approval["fixture"]["sibling_url"] = json!(format!("{PREFIX}table-sibling/"));
    for (bad, reason) in [
        (
            json!("s3://arco-test-fixtures/ordinary/table/"),
            "invalid_reserved_fixture",
        ),
        (json!(format!("{PREFIX}table/%2e%2e/")), "invalid_binding"),
    ] {
        binding["url"] = bad;
        observed["binding_sha256"] = json!(sha256(binding.to_string().as_bytes()));
        approval["target"] = observed.clone();
        assert_eq!(check(&approval, &observed, &binding), Err(reason));
    }
    let (mut approval, observed, binding) = fixture();
    approval["fixture"]["table_id"] = json!("019b2345-789a-7000-8000-0123456789ad");
    assert_eq!(
        check(&approval, &observed, &binding),
        Err("invalid_reserved_fixture")
    );
}

#[test]
fn rejects_credential_fields_and_live_invocation() {
    let (mut approval, mut observed, mut binding) = fixture();
    observed["raw_response"] = json!("test-secret");
    assert_eq!(
        check(&approval, &observed, &binding),
        Err("invalid_observed_target")
    );
    observed.as_object_mut().unwrap().remove("raw_response");
    binding["session_token"] = json!("test-secret");
    observed["binding_sha256"] = json!(sha256(binding.to_string().as_bytes()));
    approval["target"] = observed.clone();
    assert_eq!(
        check(&approval, &observed, &binding),
        Err("invalid_binding")
    );
    approval["live_outcomes"] = json!({"write_denied": "passed"});
    assert_eq!(
        check(&approval, &observed, &binding),
        Err("invalid_approval")
    );
    let args = ["live", "missing", "missing", "missing", "missing"].map(OsString::from);
    assert_eq!(run(&args), Err(USAGE));
}
