//! # arco-cli
//!
//! Command-line interface for Arco orchestration.
//!
//! ## Commands
//!
//! - `arco deploy` - Deploy an asset manifest
//! - `arco dev --check` - Check local orchestration development readiness
//! - `arco run` - Trigger a materialization run
//! - `arco status` - Check run status
//! - `arco logs` - View task logs
//! - `arco backfill-run-key` - Backfill `run_key` fingerprints
//!
//! ## Configuration
//!
//! The CLI uses environment variables or command-line flags for settings:
//!
//! - `ARCO_API_URL` - API endpoint (default: `http://localhost:8080`)
//! - `ARCO_WORKSPACE_ID` - Workspace ID
//! - `ARCO_API_TOKEN` - API authentication token

#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![deny(rust_2018_idioms)]
#![warn(clippy::pedantic)]
// CLI uses print! macros intentionally
#![allow(clippy::print_stdout)]
#![allow(clippy::print_stderr)]

pub mod client;
pub mod commands;

use arco_core::Redacted;
use clap::{Parser, Subcommand, builder::TypedValueParser};

/// Arco CLI - Orchestration command-line interface.
#[derive(Debug, Parser)]
#[command(name = "arco")]
#[command(author, version, about, long_about = None)]
pub struct Cli {
    /// API server URL.
    #[arg(
        long,
        env = "ARCO_API_URL",
        default_value = "http://localhost:8080",
        hide_env_values = true,
        value_parser = clap::builder::StringValueParser::new().map(Redacted::new)
    )]
    pub api_url: Redacted<String>,

    /// Workspace ID.
    #[arg(long, env = "ARCO_WORKSPACE_ID")]
    pub workspace_id: Option<String>,

    /// API authentication token.
    #[arg(long, env = "ARCO_API_TOKEN", hide_env_values = true,
          value_parser = clap::builder::StringValueParser::new().map(Redacted::new))]
    pub api_token: Option<Redacted<String>>,

    /// Output format.
    #[arg(long, default_value = "text")]
    pub format: OutputFormat,

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Commands,
}

impl Cli {
    /// Get the effective configuration.
    #[must_use]
    pub fn config(&self) -> Config {
        Config {
            api_url: self.api_url.clone(),
            workspace_id: self.workspace_id.clone(),
            api_token: self.api_token.clone(),
            format: self.format.clone(),
        }
    }
}

/// CLI subcommands.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Deploy an asset manifest.
    Deploy(commands::deploy::DeployArgs),
    /// Check local orchestration development readiness.
    Dev(commands::dev::DevArgs),
    /// Trigger a materialization run.
    Run(commands::run::RunArgs),
    /// Check run status.
    Status(commands::status::StatusArgs),
    /// View task logs.
    Logs(commands::logs::LogsArgs),
    /// Backfill missing `run_key` fingerprints.
    BackfillRunKey(commands::run_key_backfill::RunKeyBackfillArgs),
}

/// Output format.
#[derive(Debug, Clone, Default, clap::ValueEnum)]
pub enum OutputFormat {
    /// Human-readable text output.
    #[default]
    Text,
    /// JSON output.
    Json,
    /// Table output.
    Table,
}

/// CLI configuration.
#[derive(Debug, Clone, Default)]
pub struct Config {
    /// API server URL.
    pub api_url: Redacted<String>,
    /// Workspace ID.
    pub workspace_id: Option<String>,
    /// API authentication token.
    pub api_token: Option<Redacted<String>>,
    /// Output format.
    pub format: OutputFormat,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_diagnostics_redact_api_token() {
        let sentinel = "cli-api-token-sentinel";
        let password = "cli-api-url-password-sentinel";
        let url = format!("https://user:{password}@api.example");
        let cli = Cli::parse_from([
            "arco",
            "--api-token",
            sentinel,
            "--api-url",
            &url,
            "status",
            "--list",
        ]);
        let config = cli.config();
        for (field, value) in [("api_token", sentinel), ("api_url", password)] {
            assert!(
                !format!("{cli:?}").contains(value),
                "{field} leaked in Cli Debug"
            );
            assert!(
                !format!("{config:?}").contains(value),
                "{field} leaked in Config Debug"
            );
        }
        assert_eq!(config.api_token.as_ref().unwrap().expose_str(), sentinel);
    }

    #[test]
    fn cli_help_hides_credential_environment_values() {
        const CHILD: &str = "ARCO_CLI_HELP_REDACTION_TEST_CHILD";
        const TEST: &str = "tests::cli_help_hides_credential_environment_values";
        const TOKEN: &str = "cli-help-api-token-sentinel";
        const PASSWORD: &str = "cli-help-api-url-password-sentinel";

        if std::env::var_os(CHILD).is_some() {
            let help = Cli::try_parse_from(["arco", "--help"]).expect_err("render CLI help");
            assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
            let help = help.to_string();
            for (name, value) in [("ARCO_API_TOKEN", TOKEN), ("ARCO_API_URL", PASSWORD)] {
                assert!(help.contains(name), "{name} is missing from help");
                assert!(!help.contains(value), "{name} value leaked in help");
            }
            return;
        }

        // Run this parser in a child process with its own environment.
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", TEST])
            .env(CHILD, "1")
            .env("ARCO_API_TOKEN", TOKEN)
            .env(
                "ARCO_API_URL",
                format!("https://user:{PASSWORD}@api.example"),
            )
            .output()
            .expect("run CLI help check in child");
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && log.contains(&format!("test {TEST} ... ok")),
            "CLI help check child failed: {log}"
        );
    }

    #[test]
    fn test_cli_config_from_flags() {
        let cli = Cli::parse_from([
            "arco",
            "--api-url",
            "https://api.example.com",
            "--workspace-id",
            "workspace-123",
            "--api-token",
            "token-abc",
            "--format",
            "json",
            "status",
            "--list",
        ]);

        let config = cli.config();
        assert_eq!(config.api_url.expose_str(), "https://api.example.com");
        assert_eq!(config.workspace_id.as_deref(), Some("workspace-123"));
        assert_eq!(
            config.api_token.as_ref().map(Redacted::expose_str),
            Some("token-abc")
        );
        assert!(matches!(config.format, OutputFormat::Json));
    }

    #[test]
    fn dev_check_is_the_only_advertised_dev_mode() {
        let cli = Cli::parse_from(["arco", "dev", "--check"]);

        let Commands::Dev(args) = cli.command else {
            panic!("expected dev command");
        };
        assert!(args.check);
    }

    #[test]
    fn bare_dev_command_is_rejected_until_end_to_end_loop_exists() {
        let result = Cli::try_parse_from(["arco", "dev"]);

        assert!(result.is_err());
    }
}
