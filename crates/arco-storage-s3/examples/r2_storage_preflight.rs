//! Offline preflight for an Arco Cloudflare R2 storage bucket.

use std::fs;
use std::io::{self, Write};
use std::process::ExitCode;

use arco_storage_s3::r2_origin;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const USAGE: &str = "usage: r2_storage_preflight CONFIG.json";
const INVALID_CONFIG: &str = "invalid config JSON or unknown or duplicate field";

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    account_id: Value,
    jurisdiction: Value,
    endpoint: Value,
    bucket: Value,
    region: Value,
    path_style: Value,
    validate_certificates: Value,
    proxy_ca_certificate_configured: Value,
    skip_signature: Value,
    s3_express: Value,
    #[serde(deserialize_with = "present_override")]
    endpoint_override: Option<Value>,
    tested_backup: Value,
    no_expiring_lifecycle_rules: Value,
    no_locks_on_mutable_prefixes: Value,
}

// An explicit null attests that the override is unset. Omission is an error.
fn present_override<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(input).map(Some)
}

fn preflight(input: &[u8]) -> Result<Value, &'static str> {
    if !input.trim_ascii_start().starts_with(b"{") {
        return Err(INVALID_CONFIG);
    }
    let config: Config = serde_json::from_slice(input).map_err(|_| INVALID_CONFIG)?;
    let account = config
        .account_id
        .as_str()
        .filter(|id| id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .ok_or("account_id: expected 32 hexadecimal characters")?
        .to_ascii_lowercase();
    let suffix = match config.jurisdiction.as_str() {
        Some("default") => "",
        Some("eu") => ".eu",
        Some("us") => ".us",
        Some("fedramp") => ".fedramp",
        _ => return Err("jurisdiction: expected default, eu, us or fedramp"),
    };
    let endpoint = config
        .endpoint
        .as_str()
        .ok_or("endpoint: expected an R2 account origin")?;
    let builder = AmazonS3Builder::new().with_endpoint(endpoint);
    let origin = r2_origin(&builder)
        .ok()
        .flatten()
        .ok_or("endpoint: expected a supported HTTPS R2 account origin")?;
    if !origin.starts_with(&format!("https://{account}.")) {
        return Err("account_id: does not match endpoint");
    }
    if origin != format!("https://{account}{suffix}.r2.cloudflarestorage.com") {
        return Err("jurisdiction: does not match endpoint");
    }
    let valid_bucket = config.bucket.as_str().is_some_and(|bucket| {
        (3..=63).contains(&bucket.len())
            && !bucket.starts_with('-')
            && !bucket.ends_with('-')
            && bucket
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    });
    if !valid_bucket {
        return Err("bucket: expected a bare R2 bucket name");
    }
    if config.region.as_str() != Some("auto") {
        return Err("region: expected auto");
    }
    if config.path_style.as_bool() != Some(true) {
        return Err("path_style: must be true");
    }
    if config.validate_certificates.as_bool() != Some(true) {
        return Err("validate_certificates: must be true");
    }
    if config.proxy_ca_certificate_configured.as_bool() != Some(false) {
        return Err("proxy_ca_certificate_configured: must be false");
    }
    if config.skip_signature.as_bool() != Some(false) {
        return Err("skip_signature: must be false");
    }
    if config.s3_express.as_bool() != Some(false) {
        return Err("s3_express: must be false");
    }
    match config.endpoint_override {
        Some(Value::Null) => {}
        Some(Value::String(endpoint)) => {
            let builder = builder.with_config(AmazonS3ConfigKey::S3Endpoint, endpoint);
            if r2_origin(&builder).ok().flatten().as_deref() != Some(origin.as_str()) {
                return Err("endpoint_override: conflicts with endpoint");
            }
        }
        _ => return Err("endpoint_override: expected null or an R2 account origin"),
    }
    for (attestation, error) in [
        (config.tested_backup, "tested_backup: must be true"),
        (
            config.no_expiring_lifecycle_rules,
            "no_expiring_lifecycle_rules: must be true",
        ),
        (
            config.no_locks_on_mutable_prefixes,
            "no_locks_on_mutable_prefixes: must be true",
        ),
    ] {
        if attestation.as_bool() != Some(true) {
            return Err(error);
        }
    }
    Ok(json!({
        "schema_version": 1,
        "preflight": "inputs_accepted",
        "qualification": "not_run",
        "config_sha256": format!("{:x}", Sha256::digest(input)),
        "account_id": "[redacted]",
        "attestations": {
            "tested_backup": true,
            "no_expiring_lifecycle_rules": true,
            "no_locks_on_mutable_prefixes": true,
        },
        "attestation_basis": "Operator claims only. No provider evidence was collected.",
    }))
}

fn run() -> Result<Value, &'static str> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or(USAGE)?;
    if args.next().is_some() {
        return Err(USAGE);
    }
    preflight(&fs::read(path).map_err(|_| "config file could not be opened")?)
}

fn main() -> ExitCode {
    match run() {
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
#[path = "r2_storage_preflight/tests.rs"]
mod tests;
