//! Standalone `arco-api` binary entrypoint.
//!
//! Loads configuration from environment variables and starts the HTTP server.
//!
//! `arco-api healthcheck [--ready] [--addr HOST:PORT | --port PORT]
//! [--timeout-secs SECONDS]` probes the local `/health` (or `/ready`) endpoint
//! and exits 0 when it answers 2xx, 1 otherwise, and 2 for invalid
//! arguments. `--addr` and `--port` are mutually exclusive. It reads only
//! `ARCO_HTTP_PORT` (default 8080), so it works in images without `curl`.

#![forbid(unsafe_code)]
#![deny(rust_2018_idioms)]

#[allow(
    dead_code,
    reason = "offline activation has no reviewed authority input yet"
)]
mod authz_deployment;
mod authz_migrate;
mod bootstrap;
mod catalog_storage;
mod ledger_repair;
#[cfg(feature = "experimental-indexed-catalog")]
mod tenant_identity;

use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context as _, Result};

use arco_api::config::Config;
use arco_api::server::Server;
use arco_core::lifecycle::{HealthcheckArgs, Lifecycle, USAGE_ERROR_EXIT_CODE, run_healthcheck};
use arco_core::observability::{LogFormat, init_logging};
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_storage::from_bucket;

const DEFAULT_HTTP_PORT: u16 = 8080;

fn choose_log_format(config: &Config) -> LogFormat {
    if config.debug {
        LogFormat::Pretty
    } else {
        LogFormat::Json
    }
}

fn healthcheck_port() -> Result<u16> {
    match std::env::var("ARCO_HTTP_PORT") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .trim()
            .parse::<u16>()
            .with_context(|| format!("ARCO_HTTP_PORT must be a u16, got {raw:?}")),
        _ => Ok(DEFAULT_HTTP_PORT),
    }
}

async fn healthcheck(args: impl Iterator<Item = String>) -> ExitCode {
    let parsed = healthcheck_port()
        .and_then(|port| HealthcheckArgs::parse(args, port).map_err(anyhow::Error::from));
    match parsed {
        Ok(args) => ExitCode::from(run_healthcheck(&args).await),
        Err(error) => {
            use std::io::Write as _;
            let _ = writeln!(std::io::stderr().lock(), "arco-api healthcheck: {error:#}");
            ExitCode::from(USAGE_ERROR_EXIT_CODE)
        }
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let mut args = std::env::args().skip(1);
    let enrollment = match args.next().as_deref() {
        Some("healthcheck") => return Ok(healthcheck(args).await),
        Some("metastore-ledger-repair") => return ledger_repair::run(args).await,
        Some("authz-migrate") => return authz_migrate::run(args).await,
        Some("authz-cutover") => anyhow::bail!(
            "authz-cutover is unavailable in P3a; activation and retirement belong to P3d cutover"
        ),
        Some("bootstrap-metastore") => return Box::pin(bootstrap::run(args)).await,
        Some("list-overlapping-tables") => {
            return Box::pin(bootstrap::list_overlapping_tables(args)).await;
        }
        Some("grant-first-admin") => {
            return Box::pin(bootstrap::grant_first_administrator(args)).await;
        }
        #[cfg(feature = "experimental-indexed-catalog")]
        Some("tenant-identity") => return tenant_identity::run(args).await,
        #[cfg(not(feature = "experimental-indexed-catalog"))]
        Some("tenant-identity") => {
            anyhow::bail!("tenant-identity requires the experimental-indexed-catalog feature")
        }
        Some("advance-catalog-authorization") => {
            return catalog_storage::advance_authorization(args).await;
        }
        Some(command @ ("provision-catalog" | "serve-enrolled")) => {
            let path = args
                .next()
                .context("catalog allocation configuration path is required")?;
            anyhow::ensure!(
                args.next().is_none(),
                "unexpected catalog allocation argument"
            );
            let enrollment = catalog_storage::Enrollment::load(std::path::Path::new(&path))?;
            if command == "provision-catalog" {
                enrollment.provision().await?;
                return Ok(ExitCode::SUCCESS);
            }
            Some(enrollment)
        }
        None => None,
        Some(command) => anyhow::bail!("unknown arco-api command: {command}"),
    };

    let config = Config::from_env()?;

    init_logging(choose_log_format(&config));
    arco_catalog::retention_coordination::log_readable_versions();

    // Validate the lifecycle settings before any other startup work, and
    // install the signal handlers so a signal during startup is drained too.
    let lifecycle = Lifecycle::from_env()?;
    lifecycle
        .install_signal_handlers()
        .context("install shutdown signal handlers")?;
    // Binary boundary: arm the process exit (and its deadline watchdog);
    // `main` ends with `finish`, so exactly one path exits the process.
    let exit = lifecycle
        .arm_process_exit()
        .context("arm the shutdown watchdog")?;
    exit.finish(serve(config, &lifecycle, enrollment).await)
}

async fn serve(
    config: Config,
    lifecycle: &Lifecycle,
    enrollment: Option<catalog_storage::Enrollment>,
) -> Result<()> {
    let storage: Arc<dyn StorageBackend> = if let Some(bucket) = config.storage.bucket.as_deref() {
        let backend = if bucket.trim().starts_with("s3://") || bucket.trim().starts_with("s3a://") {
            "S3"
        } else if bucket.trim().starts_with("az://") || bucket.trim().starts_with("azure://") {
            "Azure"
        } else {
            "GCS"
        };
        tracing::info!(bucket = %bucket, backend = backend, "Using object storage backend");
        from_bucket(bucket)?
    } else {
        if !config.debug {
            anyhow::bail!("ARCO_STORAGE_BUCKET is required when ARCO_DEBUG=false");
        }
        tracing::warn!("ARCO_STORAGE_BUCKET not set; using in-memory storage backend (debug only)");
        Arc::new(MemoryBackend::new())
    };

    let storage = if let Some(enrollment) = enrollment {
        enrollment.open(&config, storage).await?
    } else {
        storage
    };
    let indexed_registry = config
        .indexed_catalog
        .as_ref()
        .map(|binding| from_bucket(&binding.registry_bucket))
        .transpose()?;
    let mut server = Server::with_storage_backend(config, storage);
    if let Some(registry) = indexed_registry {
        server = server.open_indexed_catalog(registry).await?;
    }
    // A signal during startup (for example while credentials are discovered)
    // exits cleanly before anything is served.
    if let Some(bound) = lifecycle
        .unless_shutdown(server.bind(lifecycle.clone()))
        .await
    {
        bound?.run().await?;
    }
    Ok(())
}
