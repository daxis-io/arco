//! Offline tenant identity administration with operator storage credentials.
//!
//! No argument supplies a bearer token, a tenant override or an audit sink.

use std::fs::File;
use std::io::{self, Read, Write};
use std::process::ExitCode;

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use arco_api::config::{IndexedCatalogConfig, JwtConfig, indexed_catalog_from_env};
use arco_catalog::CatalogError;
use arco_catalog::identity::commands::{IdentityCommand, IdentityRequest, execute};

const USAGE: &str = "arco-api tenant-identity --config FILE";
const MAX_INPUT: usize = 16 * 1024;

fn read_request(file: impl Read) -> Result<IdentityRequest> {
    let mut bytes = Vec::new();
    file.take(MAX_INPUT as u64 + 1)
        .read_to_end(&mut bytes)
        .context("read tenant identity request")?;
    ensure!(
        bytes.len() <= MAX_INPUT,
        "tenant identity request too large"
    );
    // A serde diagnostic can quote an unknown field, credential or subject.
    serde_json::from_slice(&bytes).map_err(|error| {
        anyhow!(
            "invalid tenant identity request at line {}, column {}",
            error.line(),
            error.column()
        )
    })
}

/// Read an optional, non-empty UTF-8 deployment setting.
pub(super) fn setting(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value.trim().to_owned())),
        Err(std::env::VarError::NotPresent) => Ok(None),
        _ => bail!("invalid or empty setting {name}"),
    }
}

/// Reject obvious aliases while keeping actual bucket separation an operator duty.
pub(super) fn bucket_name(value: &str) -> &str {
    let name = value.split_once("://").map_or(value, |(_, name)| name);
    name.split_once('/').map_or(name, |(bucket, _)| bucket)
}

// Check every independently configured dimension before constructing a backend.
// A tenant can be set up before the first metastore exists.
fn checked_registry<'a>(
    request: &IdentityRequest,
    issuer: &str,
    claim: &str,
    data: &str,
    registry: Option<&'a str>,
    binding: Option<&'a IndexedCatalogConfig>,
) -> Result<&'a str> {
    ensure!(
        request.issuer == issuer && request.claim == claim,
        "request must match ARCO_JWT_ISSUER and ARCO_JWT_USER_CLAIM"
    );
    if let Some(binding) = binding {
        ensure!(
            request.tenant == binding.tenant_id,
            "ARCO_INDEXED_CATALOG names another tenant"
        );
        ensure!(
            binding.workspace_id == binding.metastore_id
                && !binding.operation_id.is_nil()
                && arco_core::ControlPlaneScope::workspace_alias(
                    &binding.tenant_id,
                    &binding.workspace_id,
                )
                .is_ok(),
            "invalid indexed metastore allocation"
        );
        ensure!(
            registry.is_none_or(|value| value == binding.registry_bucket),
            "identity and metastore registries disagree"
        );
    }
    if let IdentityCommand::RegisterMetastore { id, operation_id } = &request.command {
        ensure!(
            binding.is_some_and(
                |binding| binding.metastore_id == *id && binding.operation_id == *operation_id
            ),
            "registration must match the allocation in ARCO_INDEXED_CATALOG"
        );
    }
    let registry = registry
        .or_else(|| binding.map(|value| value.registry_bucket.as_str()))
        .context("set ARCO_IDENTITY_REGISTRY_BUCKET or ARCO_INDEXED_CATALOG")?;
    ensure!(
        registry == registry.trim()
            && !bucket_name(registry).is_empty()
            && !bucket_name(data).is_empty()
            && !bucket_name(registry).eq_ignore_ascii_case(bucket_name(data)),
        "identity registry and data require separate buckets"
    );
    Ok(registry)
}

fn failure(error: &CatalogError) -> anyhow::Error {
    // Storage and validation details may contain sensitive fields.
    match error {
        CatalogError::AuditUnavailable => anyhow!("operator audit attempt was not acknowledged"),
        CatalogError::OutcomeUnavailable { .. } => {
            anyhow!("identity outcome unavailable, reconcile the original key before proceeding")
        }
        CatalogError::Validation { .. } => anyhow!("invalid identity command or key"),
        CatalogError::PreconditionFailed { .. } => {
            anyhow!("identity command refused, check registration, administrator and retry inputs")
        }
        CatalogError::AlreadyExists { .. } => anyhow!("identity reservation already exists"),
        CatalogError::NotFound { .. } => anyhow!("identity record not found"),
        _ => anyhow!("identity command unconfirmed, retry with exactly the same request and key"),
    }
}

/// Runs one trusted operator request without starting HTTP or a worker.
pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nOffline only. Set ARCO_STORAGE_BUCKET, ARCO_JWT_ISSUER, ARCO_JWT_USER_CLAIM (default sub), and ARCO_IDENTITY_REGISTRY_BUCKET or ARCO_INDEXED_CATALOG. Use the same JSON request and UUIDv7 key on retries."
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let [flag, path] = args.as_slice() else {
        bail!("{USAGE}");
    };
    ensure!(flag == "--config" && !path.starts_with("--"), "{USAGE}");
    let request = read_request(File::open(path).context("open tenant identity request")?)?;
    let bucket = setting("ARCO_STORAGE_BUCKET")?.context("ARCO_STORAGE_BUCKET is required")?;
    let registry = setting("ARCO_IDENTITY_REGISTRY_BUCKET")?;
    let binding =
        indexed_catalog_from_env().map_err(|_| anyhow!("invalid ARCO_INDEXED_CATALOG"))?;
    let issuer = setting("ARCO_JWT_ISSUER")?.context("ARCO_JWT_ISSUER is required")?;
    let claim = setting("ARCO_JWT_USER_CLAIM")?.unwrap_or_else(|| JwtConfig::default().user_claim);
    let registry = checked_registry(
        &request,
        &issuer,
        &claim,
        &bucket,
        registry.as_deref(),
        binding.as_ref(),
    )?;
    let registry = arco_storage::from_bucket(registry)
        .map_err(|_| anyhow!("cannot open identity registry"))?;
    let data =
        arco_storage::from_bucket(&bucket).map_err(|_| anyhow!("cannot open identity storage"))?;
    let outcome = Box::pin(execute(registry, data, &bucket, &request))
        .await
        .map_err(|error| failure(&error))?;
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, &outcome)?;
    writeln!(output)?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests;
