//! Offline admission checks for the staging UC AWS S3 table READ proof.

use std::ffi::OsString;
use std::fs;
use std::io::{self, Write};
use std::process::ExitCode;

use arco_uc::s3_table_read::{S3TableReadBinding, S3TableReadProvider};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;
use uuid::Uuid;

const USAGE: &str =
    "usage: catalog_sts_preflight preflight APPROVAL APPROVAL_SHA256 OBSERVED_TARGET BINDING";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    schema_version: u32,
    authorized_action: String,
    authorization_id: Uuid,
    expires_at: DateTime<Utc>,
    target: Target,
    fixture: Fixture,
    approved_reader_role_arn: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    table_id: Uuid,
    bucket: String,
    sibling_url: String,
    expected_delta_version: i64,
    expected_row_count: u64,
    expected_total_amount: i64,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Target {
    environment: String,
    origin: String,
    deployment_id: String,
    source_commit: String,
    artifact_sha256: String,
    effective_config_sha256: String,
    binding_sha256: String,
}

fn hex_id(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && value.bytes().any(|b| b != b'0')
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl Target {
    fn validate(&self) -> Result<(), &'static str> {
        if self.environment != "staging" {
            return Err("staging_scope_required");
        }
        let origin = Url::parse(&self.origin).map_err(|_| "invalid_target_origin")?;
        if origin.scheme() != "https"
            || self.origin.strip_suffix('/').unwrap_or(&self.origin)
                != origin.origin().ascii_serialization()
        {
            return Err("invalid_target_origin");
        }
        if self.deployment_id.is_empty()
            || !self
                .deployment_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
            || !hex_id(&self.source_commit, 40)
            || !hex_id(&self.artifact_sha256, 64)
            || !hex_id(&self.effective_config_sha256, 64)
            || !hex_id(&self.binding_sha256, 64)
        {
            return Err("invalid_target_provenance");
        }
        Ok(())
    }
}

fn preflight(
    approval_bytes: &[u8],
    approval_sha256: &str,
    observed_target_bytes: &[u8],
    binding_bytes: &[u8],
    now: DateTime<Utc>,
) -> Result<Value, &'static str> {
    if sha256(approval_bytes) != approval_sha256 {
        return Err("approval_digest_mismatch");
    }
    let approval: Approval =
        serde_json::from_slice(approval_bytes).map_err(|_| "invalid_approval")?;
    if approval.schema_version != 1
        || approval.authorized_action != "catalog_sts_staging_qualification"
        || approval.authorization_id.is_nil()
        || approval.expires_at <= now
    {
        return Err("operator_authorization_required");
    }
    approval.target.validate()?;
    let observed: Target =
        serde_json::from_slice(observed_target_bytes).map_err(|_| "invalid_observed_target")?;
    if observed != approval.target {
        return Err("target_provenance_mismatch");
    }
    if sha256(binding_bytes) != observed.binding_sha256 {
        return Err("binding_digest_mismatch");
    }
    let binding: S3TableReadBinding =
        serde_json::from_slice(binding_bytes).map_err(|_| "invalid_binding")?;
    binding.validate().map_err(|_| "invalid_binding")?;
    let S3TableReadProvider::Aws { role_arn, region } = binding.provider else {
        return Err("invalid_binding");
    };
    if role_arn != approval.approved_reader_role_arn {
        return Err("reader_role_mismatch");
    }
    let fixture = approval.fixture;
    let reserved = format!(
        "s3://{}/arco-qualification/catalog-sts/{}/",
        fixture.bucket, fixture.table_id
    );
    if binding.table_id != fixture.table_id
        || binding.url != format!("{reserved}table/")
        || fixture.sibling_url != format!("{reserved}table-sibling/")
        || fixture.expected_delta_version < 0
        || fixture.expected_row_count == 0
    {
        return Err("invalid_reserved_fixture");
    }
    Ok(json!({
        "schema_version": 1,
        "preflight": "passed",
        "qualification": "not_run",
        "live_blocker": "arco_authoritative_delta_pin_required",
        "approval_sha256": approval_sha256,
        "observed_target_sha256": sha256(observed_target_bytes),
        "binding_sha256": observed.binding_sha256,
        "admitted_read": {
            "origin": observed.origin,
            "authorization_expires_at": approval.expires_at,
            "tenant": binding.tenant,
            "workspace": binding.workspace,
            "table_id": binding.table_id,
            "url": binding.url,
            "region": region,
        },
        "expected_read": {
            "delta_version": fixture.expected_delta_version,
            "row_count": fixture.expected_row_count,
            "total_amount": fixture.expected_total_amount,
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
        }
    }))
}

fn run(args: &[OsString]) -> Result<Value, &'static str> {
    let [command, approval, digest, observed_target, binding] = args else {
        return Err(USAGE);
    };
    if command != "preflight" {
        return Err(USAGE);
    }
    preflight(
        &fs::read(approval).map_err(|_| "approval_unreadable")?,
        digest.to_str().ok_or("invalid_approval_digest")?,
        &fs::read(observed_target).map_err(|_| "observed_target_unreadable")?,
        &fs::read(binding).map_err(|_| "binding_unreadable")?,
        Utc::now(),
    )
}

fn main() -> ExitCode {
    match run(&std::env::args_os().skip(1).collect::<Vec<_>>()) {
        Ok(receipt) => match writeln!(io::stdout().lock(), "{receipt}") {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::FAILURE,
        },
        Err(reason) => {
            let _ = writeln!(io::stderr().lock(), "{reason}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[path = "catalog_sts_preflight/tests.rs"]
mod tests;
