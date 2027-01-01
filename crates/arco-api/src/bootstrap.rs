//! Offline ADR-045 bootstrap command. Storage credentials authorize the operator.

use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arco_api::config::Config as ApiConfig;
use arco_api::indexed_permissions::PermissionPublisher;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::ledger::bootstrap::{BootstrapSpec, NamedIdentityCut, OrphanRecovery};
use arco_catalog::table_location::overlapping_tables;
use arco_catalog::{CatalogAuthority, CatalogAuthorityKind, StateScope, Tier1Compactor};
use arco_core::{ControlPlaneScope, ScopedStorage};
use serde::Deserialize;

const USAGE: &str = "arco-api bootstrap-metastore TENANT WORKSPACE OPERATOR --principal ID
  --issuer ISSUER --principal-claim CLAIM
  [--metastore ID --identity-manifest ID --identity-sequence N] [--recover]
arco-api bootstrap-metastore --config FILE [--recover]
arco-api bootstrap-metastore --config FILE --recover-orphaned-slot --accept-forward-only";

const OVERLAP_USAGE: &str = "arco-api list-overlapping-tables TENANT WORKSPACE";

const FIRST_ADMIN_USAGE: &str =
    "arco-api grant-first-admin TENANT WORKSPACE OPERATOR --principal ID";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    tenant: String,
    workspace: String,
    operator: String,
    metastore: Option<String>,
    bootstrap: BootstrapSpec,
    orphan_recovery: Option<OrphanRecovery>,
}

#[derive(Default)]
struct Options {
    recover: bool,
    orphan: bool,
    accept_forward_only: bool,
}

impl Config {
    fn from_args(args: &[String]) -> Result<(Self, Options)> {
        let (mut config, flags) = if let [flag, path, flags @ ..] = args
            && flag == "--config"
        {
            let file = std::fs::File::open(path).context("open bootstrap configuration")?;
            (
                Some(serde_json::from_reader(file).context("decode bootstrap configuration")?),
                flags,
            )
        } else {
            (None, args)
        };
        let mut options = Options::default();
        let (scope, mut flags) = if config.is_some() {
            (None, flags.iter())
        } else if let [tenant, workspace, operator, flags @ ..] = flags
            && [tenant, workspace, operator]
                .iter()
                .all(|arg| !arg.starts_with('-'))
        {
            (Some((tenant, workspace, operator)), flags.iter())
        } else {
            bail!("usage: {USAGE}");
        };
        let mut fields = std::collections::BTreeMap::new();
        while let Some(flag) = flags.next() {
            let flag = flag.as_str();
            match flag {
                "--recover" if !options.recover => options.recover = true,
                "--recover-orphaned-slot" if !options.orphan => options.orphan = true,
                "--accept-forward-only" if !options.accept_forward_only => {
                    options.accept_forward_only = true;
                }
                "--principal"
                | "--metastore"
                | "--identity-manifest"
                | "--identity-sequence"
                | "--issuer"
                | "--principal-claim"
                    if config.is_none() && !fields.contains_key(flag) =>
                {
                    let value = flags
                        .next()
                        .filter(|value| !value.starts_with("--"))
                        .with_context(|| format!("missing value for {flag}"))?;
                    fields.insert(flag, value.clone());
                }
                _ => bail!("unknown or duplicate option {flag}\nusage: {USAGE}"),
            }
        }
        if let Some((tenant, workspace, operator)) = scope {
            let cut = match (
                fields.remove("--identity-manifest"),
                fields.remove("--identity-sequence"),
            ) {
                (Some(manifest_id), Some(sequence)) => Some(NamedIdentityCut {
                    manifest_id,
                    sequence: sequence.parse()?,
                }),
                (None, None) => None,
                _ => bail!("both --identity-manifest and --identity-sequence are required"),
            };
            let binding = match (
                fields.remove("--issuer"),
                fields.remove("--principal-claim"),
            ) {
                (Some(issuer), Some(claim)) => Some(IdentityBinding::new(issuer, claim)),
                (None, None) => None,
                _ => bail!("both --issuer and --principal-claim are required"),
            };
            config = Some(Self {
                tenant: tenant.clone(),
                workspace: workspace.clone(),
                operator: operator.clone(),
                metastore: fields.remove("--metastore"),
                bootstrap: BootstrapSpec {
                    principal: fields
                        .remove("--principal")
                        .context("--principal is required")?,
                    break_glass: Vec::new(),
                    probe_principals: Vec::new(),
                    starter_grants: Vec::new(),
                    identity_cut: cut,
                    binding,
                },
                orphan_recovery: None,
            });
        }
        let config = config.context("bootstrap configuration is required")?;
        options.validate(&config)?;
        Ok((config, options))
    }
}

impl Options {
    fn validate(&self, config: &Config) -> Result<()> {
        ensure!(
            !(self.recover && self.orphan),
            "--recover and --recover-orphaned-slot are mutually exclusive"
        );
        ensure!(
            self.orphan == self.accept_forward_only,
            "--recover-orphaned-slot requires --accept-forward-only"
        );
        ensure!(
            config.bootstrap.binding.is_some(),
            "--issuer and --principal-claim (or bootstrap.binding) are required"
        );
        ensure!(
            self.orphan == config.orphan_recovery.is_some(),
            "orphan recovery requires --config with a dedicated recovery attestation"
        );
        Ok(())
    }
}

#[cfg(feature = "experimental-indexed-catalog")]
async fn indexed_bootstrap(
    config: &Config,
    ledger: &MetastoreLedger,
    publisher: &PermissionPublisher,
    bucket: &str,
    recover: bool,
    tenant_identity: bool,
) -> Result<serde_json::Value> {
    use crate::tenant_identity::{bucket_name, setting};
    use arco_api::config::JwtConfig;

    let (allocation, registry) = publisher.allocation();
    if !tenant_identity {
        return Ok(serde_json::to_value(
            Box::pin(ledger.bootstrap_unregistered_metastore(
                &config.bootstrap,
                &config.operator,
                recover,
                registry,
                bucket,
            ))
            .await?,
        )?);
    }
    let issuer = setting("ARCO_JWT_ISSUER")?.context("ARCO_JWT_ISSUER is required")?;
    let claim = setting("ARCO_JWT_USER_CLAIM")?.unwrap_or_else(|| JwtConfig::default().user_claim);
    ensure!(
        config.bootstrap.binding.as_ref() == Some(&IdentityBinding::new(issuer, claim)),
        "bootstrap identity must match ARCO_JWT_ISSUER and ARCO_JWT_USER_CLAIM"
    );
    ensure!(
        setting("ARCO_IDENTITY_REGISTRY_BUCKET")?
            .is_none_or(|name| name == allocation.registry_bucket)
            && !bucket_name(&allocation.registry_bucket).eq_ignore_ascii_case(bucket_name(bucket)),
        "identity and metastore require the same registry, separate from catalog data"
    );
    let report = Box::pin(ledger.bootstrap_indexed_metastore(
        &config.bootstrap,
        &config.operator,
        recover,
        registry,
        bucket,
        allocation.operation_id,
    ))
    .await?;
    Ok(serde_json::to_value(report)?)
}

/// Executes bootstrap without starting the HTTP server.
pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args = args.collect::<Vec<_>>();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nRequires an active slot protocol and offline operator storage credentials. --recover only resumes the existing receipt with the same principal and identity; it never replaces an administrator. Orphaned-slot recovery is forward-only below release 1 and does not open the scope. For an indexed metastore, set ARCO_INDEXED_CATALOG as for its server: the command then also publishes the permissions. Without it the command refuses before it changes anything, also with --recover. With ARCO_INDEXED_TENANT_IDENTITY=true, first set up the tenant and onboard its principals. Use the same JWT issuer and user claim as the indexed server. Registration precedes bootstrap and cannot be moved to another allocation."
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let (config, options) = Config::from_args(&args)?;
    let bucket =
        std::env::var("ARCO_STORAGE_BUCKET").context("bootstrap requires ARCO_STORAGE_BUCKET")?;
    let backend = arco_storage::from_bucket(&bucket)?;
    let publisher =
        PermissionPublisher::from_env(&config.tenant, &config.workspace, &bucket, &backend).await?;
    ensure!(
        publisher.is_none() || (config.metastore.is_none() && config.orphan_recovery.is_none()),
        "an indexed metastore is bootstrapped without --metastore and without orphan recovery"
    );
    let tenant_identity = arco_api::config::indexed_tenant_identity_from_env()?;
    ensure!(
        !tenant_identity || publisher.is_some(),
        "ARCO_INDEXED_TENANT_IDENTITY requires ARCO_INDEXED_CATALOG"
    );
    let storage = if let Some(id) = config.metastore.as_deref() {
        let scope = ControlPlaneScope::new(&config.tenant, &config.workspace, id)?;
        ScopedStorage::new_metastore_scoped(backend, &scope)?
    } else {
        ScopedStorage::new(backend, &config.tenant, &config.workspace)?
    };
    let mut ledger = MetastoreLedger::new(storage)?;
    if publisher.is_some() {
        ledger = ledger.published_by_caller();
    }
    let report = if publisher.is_some() {
        #[cfg(not(feature = "experimental-indexed-catalog"))]
        bail!("indexed bootstrap requires experimental-indexed-catalog");
        #[cfg(feature = "experimental-indexed-catalog")]
        Box::pin(indexed_bootstrap(
            &config,
            &ledger,
            publisher.as_ref().context("indexed publisher required")?,
            &bucket,
            options.recover,
            tenant_identity,
        ))
        .await?
    } else if let Some(mut approval) = config.orphan_recovery {
        approval.accept_forward_only = options.accept_forward_only;
        writeln!(
            io::stderr().lock(),
            "Recovery mode is forward-only below release 1. The scope must stay closed."
        )?;
        serde_json::to_value(
            ledger
                .recover_orphaned_metastore(&config.bootstrap, &config.operator, &approval)
                .await?,
        )?
    } else {
        serde_json::to_value(
            ledger
                .bootstrap_metastore(&config.bootstrap, &config.operator, options.recover)
                .await?,
        )?
    };
    if let Some(publisher) = publisher {
        publisher.publish().await.context(
            "the bootstrap is in the ledger, but its publication could not be confirmed, so it \
             may or may not be in effect; run it again with --recover",
        )?;
    }
    serde_json::to_writer_pretty(io::stdout().lock(), &report)?;
    writeln!(io::stdout().lock())?;
    Ok(ExitCode::SUCCESS)
}

/// Makes the first administrator of a workspace whose ledger protocol is not
/// active yet, without starting the HTTP server.
pub async fn grant_first_administrator(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args = args.collect::<Vec<_>>();
    let [tenant, workspace, operator, flag, principal] = args.as_slice() else {
        bail!("usage: {FIRST_ADMIN_USAGE}");
    };
    ensure!(flag == "--principal", "usage: {FIRST_ADMIN_USAGE}");
    let bucket = std::env::var("ARCO_STORAGE_BUCKET")
        .context("grant-first-admin requires ARCO_STORAGE_BUCKET")?;
    let backend = arco_storage::from_bucket(&bucket)?;
    let ledger = MetastoreLedger::new(ScopedStorage::new(backend, tenant, workspace)?)?;
    let changed = ledger
        .grant_first_administrator(principal, operator)
        .await?;
    let report = serde_json::json!({ "principal": principal, "changed": changed });
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(ExitCode::SUCCESS)
}

/// Prints the tables of a workspace that share files. The catalog refuses to
/// register such a table now, and leaves the ones from before as they are.
pub async fn list_overlapping_tables(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args = args.collect::<Vec<_>>();
    let [tenant, workspace] = args.as_slice() else {
        bail!("usage: {OVERLAP_USAGE}");
    };
    let bucket = std::env::var("ARCO_STORAGE_BUCKET")
        .context("list-overlapping-tables requires ARCO_STORAGE_BUCKET")?;
    let storage = ScopedStorage::new(arco_storage::from_bucket(&bucket)?, tenant, workspace)?;
    let bindings = ApiConfig::from_env()?.catalog_authority_bindings()?;
    let authority = match bindings.resolve(tenant, workspace) {
        CatalogAuthorityKind::Legacy => {
            let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
            CatalogAuthority::legacy_existing(storage, compactor)
        }
        CatalogAuthorityKind::ControlV1 => CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(tenant, workspace, "catalog"),
            &bindings,
        )?,
    };
    let (_, tables) = authority.tables_at_current_cut().await?;
    let pairs = overlapping_tables(tenant, workspace, &tables);
    let report = serde_json::json!({ "tables": tables.len(), "overlapping": pairs });
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(ExitCode::SUCCESS)
}
