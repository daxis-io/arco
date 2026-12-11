//! Offline ADR-045 dry run. No server bootstrap or mutation subcommands.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::migration::{ApprovedMappings, PlanOptions, plan};
use arco_catalog::catalog_authority::CatalogAuthorityKind;
use arco_core::{ControlPlaneScope, ScopedStorage};

const USAGE: &str = "arco-api authz-migrate --plan TENANT WORKSPACE --authority legacy|control-v1 [--metastore ID] [--clock-skew-ms MS] [--approved-mappings FILE] [--identity-binding FILE]";

#[derive(Debug)]
struct Arguments {
    tenant: String,
    workspace: String,
    metastore: Option<String>,
    authority: CatalogAuthorityKind,
    clock_skew_ms: Option<i64>,
    approvals: Option<PathBuf>,
    binding: Option<PathBuf>,
}

impl Arguments {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self> {
        if args.next().as_deref() != Some("--plan") {
            bail!("only --plan is supported\nusage: {USAGE}");
        }
        let tenant = args.next().context(USAGE)?;
        let workspace = args.next().context(USAGE)?;
        if tenant.starts_with('-') || workspace.starts_with('-') {
            bail!("usage: {USAGE}");
        }
        let mut authority = None;
        let mut metastore = None;
        let mut clock_skew_ms = None;
        let mut approvals = None;
        let mut binding = None;
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .filter(|v| !v.starts_with("--"))
                .context(USAGE)?;
            match flag.as_str() {
                "--authority" if authority.is_none() => {
                    authority = Some(match value.as_str() {
                        "legacy" => CatalogAuthorityKind::Legacy,
                        "control-v1" => CatalogAuthorityKind::ControlV1,
                        _ => bail!("unknown catalog authority {value:?}"),
                    });
                }
                "--metastore" if metastore.is_none() => metastore = Some(value),
                "--clock-skew-ms" if clock_skew_ms.is_none() => {
                    let ms = value.parse::<i64>().context("invalid --clock-skew-ms")?;
                    if ms < 1 {
                        bail!("--clock-skew-ms must be positive");
                    }
                    clock_skew_ms = Some(ms);
                }
                "--approved-mappings" if approvals.is_none() => approvals = Some(value.into()),
                "--identity-binding" if binding.is_none() => binding = Some(value.into()),
                _ => bail!("unknown or duplicate flag {flag:?}\nusage: {USAGE}"),
            }
        }
        Ok(Self {
            tenant,
            workspace,
            metastore,
            authority: authority.context(USAGE)?,
            clock_skew_ms,
            approvals,
            binding,
        })
    }
}

pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nRead-only offline preview on the configured ARCO_STORAGE_BUCKET. No repair, apply, or verify."
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let args = Arguments::parse(args.into_iter())?;
    let scope = ControlPlaneScope::new(
        &args.tenant,
        &args.workspace,
        args.metastore.as_deref().unwrap_or(&args.workspace),
    )?;
    let options = PlanOptions {
        authority: args.authority,
        clock_skew_ms: args.clock_skew_ms,
        approvals: read_input::<ApprovedMappings>(args.approvals.as_deref()).await?,
        identity_binding: read_input::<IdentityBinding>(args.binding.as_deref()).await?,
    };
    let bucket =
        std::env::var("ARCO_STORAGE_BUCKET").context("planning requires ARCO_STORAGE_BUCKET")?;
    let backend = arco_storage::from_bucket(&bucket)?;
    let storage = if args.metastore.is_some() {
        ScopedStorage::new_metastore_scoped(backend, &scope)?
    } else {
        ScopedStorage::new(backend, &args.tenant, &args.workspace)?
    };
    let report = plan(storage, options).await?;
    let mut output = io::stdout().lock();
    serde_json::to_writer_pretty(&mut output, &report)?;
    writeln!(output)?;
    Ok(if report.has_blockers() {
        ExitCode::from(2)
    } else {
        ExitCode::SUCCESS
    })
}

async fn read_input<T: serde::de::DeserializeOwned>(path: Option<&Path>) -> Result<Option<T>> {
    let Some(path) = path else {
        return Ok(None);
    };
    let bytes = tokio::fs::read(path)
        .await
        .with_context(|| format!("read {}", path.display()))?;
    let input =
        serde_json::from_slice(&bytes).with_context(|| format!("decode {}", path.display()))?;
    Ok(Some(input))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &str) -> Result<Arguments> {
        Arguments::parse(args.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn accepts_only_an_explicit_plan_and_catalog_authority() -> Result<()> {
        let args = parse(
            "--plan acme ws --authority control-v1 --metastore m --clock-skew-ms 1000 --approved-mappings a.json --identity-binding b.json",
        )?;
        assert_eq!(args.tenant, "acme");
        assert_eq!(args.workspace, "ws");
        assert_eq!(args.metastore.as_deref(), Some("m"));
        assert_eq!(args.authority, CatalogAuthorityKind::ControlV1);
        assert_eq!(args.clock_skew_ms, Some(1000));
        assert_eq!(args.approvals, Some(PathBuf::from("a.json")));
        assert_eq!(args.binding, Some(PathBuf::from("b.json")));
        for invalid in [
            "--apply acme ws --authority legacy",
            "--verify acme ws --authority legacy",
            "--plan acme ws",
            "--plan acme ws --authority legacy --apply x",
            "--plan acme ws --authority legacy --authority control-v1",
            "--plan acme ws --authority legacy --clock-skew-ms 0",
            "--plan acme ws --authority legacy --approved-mappings",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_subcommands_do_not_open_storage() -> Result<()> {
        for arg in ["--apply", "--verify"] {
            let Err(error) = run([arg.into()].into_iter()).await else {
                bail!("unsupported subcommand was accepted: {arg}");
            };
            assert!(error.to_string().contains("only --plan is supported"));
        }
        Ok(())
    }
}
