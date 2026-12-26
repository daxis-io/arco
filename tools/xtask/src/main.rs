//! Workspace automation tasks.
//!
//! Run with: `cargo xtask <command>`

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use chrono::Utc;
use clap::{Parser, Subcommand};
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

use arco_catalog::lock::LockInfo;
use arco_catalog::manifest::{
    CatalogDomainManifest, DomainManifestPointer, ExecutionsManifest, LineageManifest,
    RootManifest, SearchManifest, SnapshotInfo,
};
use arco_core::{CatalogDomain, CatalogPaths, Error as CoreError, ScopedStorage};
use arco_storage::from_bucket;

/// Expected tool versions (should match CI)
mod versions {
    pub const RUST_CHANNEL: &str = "1.95";
    pub const CARGO_DENY_MIN: &str = "0.18.9";
    pub const BUF_VERSION: &str = "1.70.0";
}

const PROTO_POST_HARD_CUT_BASELINE: &str = "proto-baselines/post-hard-cut-v1.binpb";

#[derive(Parser)]
#[command(name = "xtask", about = "Arco workspace automation")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run all CI checks locally
    Ci,
    /// Validate workspace conventions
    Lint,
    /// Generate coverage report
    Coverage,
    /// Validate toolchain + configs are consistent with CI
    Doctor,
    /// Check ADR conformance
    AdrCheck,
    /// Enforce repository hygiene invariants
    RepoHygieneCheck,
    /// Verify local CI helper coverage matches release-critical GitHub Actions gates
    CiParity,
    /// Check the frozen post-hard-cut protobuf contract baseline
    ProtoBreakingCheck,
    /// Verify catalog integrity (schemas, golden files, workspace checks)
    VerifyIntegrity {
        /// Show detailed output
        #[arg(long, short)]
        verbose: bool,
        /// Report issues without failing
        #[arg(long)]
        dry_run: bool,
        /// Fail if any active lock is present (maintenance windows only)
        #[arg(long)]
        lock_strict: bool,
        /// Tenant ID for storage integrity checks
        #[arg(long, value_name = "TENANT", requires = "workspace")]
        tenant: Option<String>,
        /// Workspace ID for storage integrity checks
        #[arg(long, value_name = "WORKSPACE", requires = "tenant")]
        workspace: Option<String>,
        /// Storage bucket override (defaults to ARCO_STORAGE_BUCKET)
        #[arg(long, value_name = "BUCKET")]
        bucket: Option<String>,
    },
    /// Keep SQL runtimes and query-engine dependencies outside Arco.
    EngineBoundaryCheck,
    /// Enforce API-to-flow contract boundary drift guards.
    FlowBoundaryCheck,
    ParityMatrixCheck,
    /// Generate endpoint inventory from vendored Unity Catalog OSS OpenAPI fixture
    UcOpenapiInventory,
    /// Generate endpoint inventory from vendored Unity Catalog Delta OpenAPI fixture
    UcDeltaOpenapiInventory,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Ci => run_ci(),
        Commands::Lint => run_lint(),
        Commands::Coverage => run_coverage(),
        Commands::Doctor => run_doctor(),
        Commands::AdrCheck => run_adr_check(),
        Commands::RepoHygieneCheck => run_repo_hygiene_check(),
        Commands::CiParity => run_ci_parity_check(),
        Commands::ProtoBreakingCheck => run_proto_breaking_check(),
        Commands::ParityMatrixCheck => run_parity_matrix_check(),
        Commands::UcOpenapiInventory => run_uc_openapi_inventory(),
        Commands::UcDeltaOpenapiInventory => run_uc_delta_openapi_inventory(),
        Commands::EngineBoundaryCheck => run_engine_boundary_check(),
        Commands::FlowBoundaryCheck => run_flow_boundary_check(),
        Commands::VerifyIntegrity {
            verbose,
            dry_run,
            lock_strict,
            tenant,
            workspace,
            bucket,
        } => run_verify_integrity(verbose, dry_run, lock_strict, tenant, workspace, bucket),
    }
}

fn generate_openapi_inventory(
    spec_path: &Path,
    output_path: &Path,
    doc_title: &str,
    source_ref: &str,
) -> Result<()> {
    type OperationEntry = (String, String, Option<String>, Option<String>);
    type OperationsByTag = HashMap<String, Vec<OperationEntry>>;

    let yaml = std::fs::read_to_string(spec_path)
        .with_context(|| format!("read OpenAPI fixture at {}", spec_path.display()))?;
    if yaml.contains("PLACEHOLDER") || yaml.contains("REPLACE_ME") {
        anyhow::bail!(
            "OpenAPI fixture at {} is a placeholder; replace it with a pinned upstream {source_ref} and record the commit hash in the header",
            spec_path.display()
        );
    }

    let spec_yaml: serde_yaml::Value =
        serde_yaml::from_str(&yaml).context("parse OpenAPI fixture YAML")?;
    let spec: serde_json::Value =
        serde_json::to_value(spec_yaml).context("convert OpenAPI spec to JSON")?;
    let spec_sha256 = format!("{:x}", Sha256::digest(yaml.as_bytes()));

    let title = spec
        .get("info")
        .and_then(|info| info.get("title"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("Unity Catalog OpenAPI");
    let version = spec
        .get("info")
        .and_then(|info| info.get("version"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown");

    let servers = spec
        .get("servers")
        .and_then(serde_json::Value::as_array)
        .map(|servers| {
            servers
                .iter()
                .filter_map(|server| server.get("url").and_then(serde_json::Value::as_str))
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let spec_paths = spec
        .get("paths")
        .and_then(serde_json::Value::as_object)
        .context("OpenAPI spec missing `paths` object")?;

    let mut by_tag: OperationsByTag = HashMap::new();

    for (path, path_item) in spec_paths {
        let Some(path_item) = path_item.as_object() else {
            continue;
        };

        for (method, operation) in path_item {
            if !is_http_method(method) {
                continue;
            }
            let Some(operation) = operation.as_object() else {
                continue;
            };

            let tags = operation
                .get("tags")
                .and_then(serde_json::Value::as_array)
                .map(|tags| {
                    tags.iter()
                        .filter_map(|tag| tag.as_str())
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let operation_id = operation
                .get("operationId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let summary = operation
                .get("summary")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);

            let tags = if tags.is_empty() {
                vec!["Untagged".to_string()]
            } else {
                tags
            };

            for tag in tags {
                by_tag.entry(tag).or_default().push((
                    method.to_uppercase(),
                    path.to_string(),
                    operation_id.clone(),
                    summary.clone(),
                ));
            }
        }
    }

    for entries in by_tag.values_mut() {
        entries.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    }

    let mut tags: Vec<_> = by_tag.keys().cloned().collect();
    tags.sort();

    let manual_block = read_manual_block(output_path)?;

    let mut md = String::new();
    md.push_str(&format!("# {doc_title}\n\n"));
    md.push_str(&format!("**Spec SHA256:** `{spec_sha256}`  \n"));
    md.push_str(&format!("**Spec fixture:** `{}`  \n", spec_path.display()));
    md.push_str(&format!("**Spec title:** {title}  \n"));
    md.push_str(&format!("**Spec version:** {version}  \n"));
    if !servers.is_empty() {
        md.push_str("**Servers:**\n");
        for server in &servers {
            md.push_str(&format!("- `{server}`\n"));
        }
        md.push('\n');
    }

    md.push_str("<!-- BEGIN GENERATED -->\n\n");
    for tag in tags {
        md.push_str(&format!("## {tag}\n\n"));
        let Some(entries) = by_tag.get(&tag) else {
            continue;
        };
        for (method, path, operation_id, summary) in entries {
            md.push_str(&format!("- `{method} {path}`"));
            if let Some(operation_id) = operation_id {
                md.push_str(&format!(" _(operationId: `{operation_id}`)_"));
            }
            if let Some(summary) = summary {
                md.push_str(&format!(" — {summary}"));
            }
            md.push('\n');
        }
        md.push('\n');
    }
    md.push_str("<!-- END GENERATED -->\n\n");

    md.push_str("## Manual annotations\n\n");
    md.push_str("<!-- BEGIN MANUAL -->\n");
    md.push_str(manual_block.trim());
    md.push('\n');
    md.push_str("<!-- END MANUAL -->\n");

    std::fs::write(output_path, md)
        .with_context(|| format!("write inventory markdown to {}", output_path.display()))?;

    println!(
        "Wrote OpenAPI endpoint inventory to {}",
        output_path.display()
    );
    Ok(())
}

fn run_uc_openapi_inventory() -> Result<()> {
    generate_openapi_inventory(
        Path::new("crates/arco-uc/tests/fixtures/unitycatalog-openapi.yaml"),
        Path::new("docs/guide/src/reference/unity-catalog-openapi-inventory.md"),
        "Unity Catalog OSS OpenAPI Endpoint Inventory (Pinned)",
        "api/all.yaml",
    )
}

fn run_uc_delta_openapi_inventory() -> Result<()> {
    generate_openapi_inventory(
        Path::new("crates/arco-uc/tests/fixtures/unitycatalog-delta-openapi.yaml"),
        Path::new("docs/guide/src/reference/unity-catalog-delta-openapi-inventory.md"),
        "Unity Catalog Delta OpenAPI Endpoint Inventory (Pinned)",
        "api/delta.yaml",
    )
}

fn is_http_method(key: &str) -> bool {
    matches!(
        key,
        "get" | "post" | "put" | "delete" | "patch" | "head" | "options" | "trace"
    )
}

fn read_manual_block(path: &Path) -> Result<String> {
    if !path.exists() {
        return Ok(String::new());
    }
    let contents = std::fs::read_to_string(path)
        .with_context(|| format!("read existing inventory file at {}", path.display()))?;
    let Some(start) = contents.find("<!-- BEGIN MANUAL -->") else {
        return Ok(String::new());
    };
    let Some(end) = contents.find("<!-- END MANUAL -->") else {
        return Ok(String::new());
    };
    Ok(contents[start + "<!-- BEGIN MANUAL -->".len()..end]
        .trim()
        .to_string())
}

fn run_ci() -> Result<()> {
    println!("Running CI checks...\n");

    run_doctor()?;
    run_adr_check()?;
    run_engine_boundary_check()?;
    run_flow_boundary_check()?;
    run_parity_matrix_check()?;
    run_repo_hygiene_check()?;
    run_cmd("buf", &["lint", "proto/"])?;
    run_proto_breaking_check()?;

    run_cmd("cargo", &["check", "--workspace", "--all-features"])?;
    run_cmd("cargo", &["fmt", "--all", "--check"])?;
    // Same command as the CI clippy job: --all-targets keeps test, bench and
    // example code inside the lint gate (#331).
    run_cmd(
        "cargo",
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    // `test = false` keeps this target out of --all-targets.
    run_cmd(
        "cargo",
        &[
            "clippy",
            "--locked",
            "-p",
            "arco-api",
            "--features",
            "experimental-indexed-catalog",
            "--test",
            "indexed_catalog_http",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    run_cmd(
        "cargo",
        &[
            "test",
            "--workspace",
            "--all-features",
            "--exclude",
            "arco-flow",
        ],
    )?;
    run_cmd(
        "cargo",
        &["test", "-p", "arco-flow", "--all-features", "--no-run"],
    )?;
    run_cmd(
        "cargo",
        &["test", "-p", "arco-flow", "--features", "test-utils"],
    )?;
    run_cmd_with_env(
        "cargo",
        &["doc", "--workspace", "--all-features", "--no-deps"],
        &[("RUSTDOCFLAGS", "-D warnings")],
    )?;
    run_cmd("cargo", &["deny", "check", "bans", "licenses", "sources"])?;
    run_cmd("cargo", &["deny", "check", "advisories"])?;

    println!("\nAll CI checks passed!");
    Ok(())
}

fn run_proto_breaking_check() -> Result<()> {
    println!("Checking frozen post-cut protobuf contract baseline...\n");

    if !Path::new(PROTO_POST_HARD_CUT_BASELINE).exists() {
        anyhow::bail!(
            "missing frozen proto baseline image at {PROTO_POST_HARD_CUT_BASELINE}; regenerate it from the intended post-cut surface before running this check"
        );
    }

    run_cmd(
        "buf",
        &[
            "breaking",
            "proto",
            "--against",
            PROTO_POST_HARD_CUT_BASELINE,
        ],
    )?;

    println!("\nFrozen post-cut protobuf contract baseline check passed!");
    Ok(())
}

fn run_ci_parity_check() -> Result<()> {
    println!("Checking local CI parity guardrails...\n");

    let ci = read_text(".github/workflows/ci.yml")?;
    let security_audit = read_text(".github/workflows/security-audit.yml")?;
    let release_sbom = read_text(".github/workflows/release-sbom.yml")?;
    let deny_toml = read_text("deny.toml")?;

    let mut errors = Vec::new();

    require_contains(&mut errors, "ci.yml", &ci, "Install protoc");
    require_contains(&mut errors, "ci.yml", &ci, "cargo xtask doctor");
    require_contains(&mut errors, "ci.yml", &ci, "cargo xtask verify-integrity");
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "cargo xtask engine-boundary-check",
    );
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "cargo xtask parity-matrix-check",
    );
    require_contains(&mut errors, "ci.yml", &ci, "cargo xtask repo-hygiene-check");
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "python3 .github/scripts/check_advisory_exceptions.py",
    );
    require_contains(&mut errors, "ci.yml", &ci, "buf lint proto/");
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "cargo xtask proto-breaking-check",
    );
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "git diff --quiet FETCH_HEAD HEAD -- proto-baselines/post-hard-cut-v1.binpb",
    );
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "git diff --quiet FETCH_HEAD HEAD -- proto/STYLE.md",
    );
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        "The frozen baseline check above remains authoritative for this hard-cut window.",
    );
    require_contains(
        &mut errors,
        "ci.yml",
        &ci,
        &format!("version: '{}'", versions::BUF_VERSION),
    );
    require_contains(&mut errors, "ci.yml", &ci, "uv sync --locked --extra dev");
    require_absent(&mut errors, "ci.yml", &ci, "pip install -e \".[dev]\"");

    require_contains(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "uv sync --locked --extra dev",
    );
    require_contains(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "pip-audit==${PIP_AUDIT_VERSION}",
    );
    require_contains(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "check_advisory_exceptions.py --check-expiry",
    );
    require_contains(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "name: Security Audit Status",
    );
    require_contains(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "GITHUB_STEP_SUMMARY",
    );
    require_contains(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "::error title=Security Audit failed::",
    );
    require_absent(
        &mut errors,
        "security-audit.yml",
        &security_audit,
        "pip install -e \".[dev]\"",
    );
    // Write permissions are confined to the alert job by structure rather than
    // banned outright: Security Audit Alert is the one job with issues: write.
    check_security_audit_jobs(&security_audit, &mut errors);
    check_advisory_exception_lanes(&ci, &mut errors);

    require_contains(&mut errors, "deny.toml", &deny_toml, "yanked = \"deny\"");
    require_contains(
        &mut errors,
        "release-sbom.yml",
        &release_sbom,
        "if [ \"${run_conclusion}\" = \"success\" ] && [ \"${discipline_conclusion}\" = \"success\" ]; then",
    );
    require_absent(
        &mut errors,
        "release-sbom.yml",
        &release_sbom,
        "falling back to successful CI run conclusion",
    );
    require_workflow_actions_pinned(&mut errors)?;

    if !errors.is_empty() {
        println!("CI parity errors:");
        for err in &errors {
            println!("  - {err}");
        }
        anyhow::bail!("CI parity check failed with {} issue(s)", errors.len());
    }

    println!("Local CI parity guardrails passed!");
    Ok(())
}

/// Scheduled Security Audit jobs that each run one check, with the command each
/// must run. They must not depend on one another, so a failing check can never
/// skip another.
const SECURITY_AUDIT_CHECKS: [(&str, &str); 4] = [
    ("cargo-deny-advisories", "cargo deny check advisories"),
    (
        "advisory-exceptions",
        "check_advisory_exceptions.py --check-expiry --warn-within-days",
    ),
    (
        "cargo-deny-policy",
        "cargo deny check bans licenses sources",
    ),
    ("python-audit", "pip-audit"),
];

/// The only Security Audit job allowed to hold a write permission.
const SECURITY_AUDIT_ALERT_JOB: &str = "audit-alert";

/// Expressions the alert step may interpolate into its environment besides
/// `needs.<check>.result`. The alert script validates each value before any
/// of it reaches issue text.
const SECURITY_AUDIT_ALERT_EXPRESSIONS: [&str; 6] = [
    "github.token",
    "github.repository",
    "github.run_id",
    "inputs.exercise_alert",
    "vars.SECURITY_AUDIT_ASSIGNEE",
    "needs.advisory-exceptions.outputs.upcoming_lapses",
];

const ADVISORY_EXCEPTION_CHECKER: &str = "python3 .github/scripts/check_advisory_exceptions.py";

/// Enforce the scheduled Security Audit's job structure: one job per check,
/// a read-only consolidated status, and a single least-privilege alert job.
fn check_security_audit_jobs(workflow: &str, errors: &mut Vec<String>) {
    const FILE: &str = "security-audit.yml";
    let doc: serde_yaml::Value = match serde_yaml::from_str(workflow) {
        Ok(doc) => doc,
        Err(err) => {
            errors.push(format!("{FILE}: invalid YAML: {err}"));
            return;
        }
    };

    if workflow_permissions(&doc) != Some(permission_set(&[("contents", "read")])) {
        errors.push(format!(
            "{FILE}: workflow-level permissions must be exactly contents: read"
        ));
    }
    let Some(jobs) = doc.get("jobs").and_then(serde_yaml::Value::as_mapping) else {
        errors.push(format!("{FILE}: missing jobs"));
        return;
    };

    for (id, command) in SECURITY_AUDIT_CHECKS {
        let Some(check) = jobs.get(id) else {
            errors.push(format!("{FILE}: missing check job `{id}`"));
            continue;
        };
        if !workflow_job_needs(check).is_empty() {
            errors.push(format!(
                "{FILE}: check job `{id}` must not depend on another job; a failing \
                 dependency would skip it"
            ));
        }
        if workflow_step_running(check, command).is_none() {
            errors.push(format!("{FILE}: check job `{id}` must run `{command}`"));
        }
    }

    let exported = jobs
        .get("advisory-exceptions")
        .and_then(|job| job.get("outputs"))
        .and_then(|outputs| outputs.get("upcoming_lapses"))
        .and_then(serde_yaml::Value::as_str);
    if !exported.is_some_and(|value| value.contains("outputs.upcoming_lapses")) {
        errors.push(format!(
            "{FILE}: `advisory-exceptions` must export `upcoming_lapses` so the alert \
             fires before an exception lapses"
        ));
    }

    for (id, job) in jobs {
        let id = id.as_str().unwrap_or_default();
        if id != SECURITY_AUDIT_ALERT_JOB && grants_write(job.get("permissions")) {
            errors.push(format!(
                "{FILE}: only `{SECURITY_AUDIT_ALERT_JOB}` may hold a write permission; \
                 `{id}` has one"
            ));
        }
    }

    match jobs.get("audit-status") {
        Some(status) => check_security_audit_status(status, errors),
        None => errors.push(format!("{FILE}: missing job `audit-status`")),
    }
    match jobs.get(SECURITY_AUDIT_ALERT_JOB) {
        Some(alert) => check_security_audit_alert(alert, errors),
        None => errors.push(format!("{FILE}: missing job `{SECURITY_AUDIT_ALERT_JOB}`")),
    }
}

fn check_security_audit_status(status: &serde_yaml::Value, errors: &mut Vec<String>) {
    const FILE: &str = "security-audit.yml";
    if status.get("name").and_then(serde_yaml::Value::as_str) != Some("Security Audit Status") {
        errors.push(format!(
            "{FILE}: `audit-status` must keep the name `Security Audit Status`"
        ));
    }
    if !workflow_guard(status).is_some_and(|guard| guard.contains("always()")) {
        errors.push(format!(
            "{FILE}: `audit-status` must run with `if: ${{{{ always() }}}}` to report \
             every check"
        ));
    }
    if workflow_permissions(status) != Some(permission_set(&[("contents", "read")])) {
        errors.push(format!(
            "{FILE}: `audit-status` must stay read-only (contents: read)"
        ));
    }
    require_check_results(errors, "audit-status", status);
}

fn check_security_audit_alert(alert: &serde_yaml::Value, errors: &mut Vec<String>) {
    const FILE: &str = "security-audit.yml";
    const JOB: &str = SECURITY_AUDIT_ALERT_JOB;
    if alert.get("name").and_then(serde_yaml::Value::as_str) != Some("Security Audit Alert") {
        errors.push(format!(
            "{FILE}: `{JOB}` must be named `Security Audit Alert`"
        ));
    }
    match workflow_guard(alert) {
        None => errors.push(format!(
            "{FILE}: `{JOB}` must declare its guard as a ${{{{ ... }}}} expression; a \
             bare leading `!` is a YAML tag"
        )),
        Some(guard) => {
            for required in [
                "!cancelled()",
                "github.ref == 'refs/heads/main'",
                "github.event_name == 'schedule'",
                "github.event_name == 'workflow_dispatch'",
            ] {
                if !guard.contains(required) {
                    errors.push(format!("{FILE}: `{JOB}` guard must include `{required}`"));
                }
            }
        }
    }
    if workflow_permissions(alert)
        != Some(permission_set(&[("contents", "read"), ("issues", "write")]))
    {
        errors.push(format!(
            "{FILE}: `{JOB}` permissions must be exactly contents: read, issues: write"
        ));
    }
    let concurrency = alert.get("concurrency");
    let named_group = concurrency
        .and_then(|concurrency| concurrency.get("group"))
        .and_then(serde_yaml::Value::as_str)
        .is_some_and(|group| !group.is_empty());
    let keeps_in_flight = concurrency
        .and_then(|concurrency| concurrency.get("cancel-in-progress"))
        .and_then(serde_yaml::Value::as_bool)
        == Some(false);
    let serialized = named_group && keeps_in_flight;
    if !serialized {
        errors.push(format!(
            "{FILE}: `{JOB}` must serialize issue updates with a named concurrency group \
             and cancel-in-progress: false"
        ));
    }

    for step in workflow_job_steps(alert) {
        let uses = step
            .get("uses")
            .and_then(serde_yaml::Value::as_str)
            .unwrap_or_default();
        let persists = step
            .get("with")
            .and_then(|with| with.get("persist-credentials"))
            .and_then(serde_yaml::Value::as_bool);
        if uses.starts_with("actions/checkout@") && persists != Some(false) {
            errors.push(format!(
                "{FILE}: `{JOB}` checkout must set persist-credentials: false"
            ));
        }
        if workflow_step_run(step).contains("${{") {
            errors.push(format!(
                "{FILE}: `{JOB}` run scripts must not interpolate expressions; pass values \
                 through env"
            ));
        }
        if let Some(env) = step.get("env").and_then(serde_yaml::Value::as_mapping) {
            for (name, value) in env {
                let name = name.as_str().unwrap_or_default();
                for expression in workflow_expressions(value.as_str().unwrap_or_default()) {
                    if !is_security_audit_alert_expression(expression) {
                        errors.push(format!(
                            "{FILE}: `{JOB}` env `{name}` interpolates `{expression}`; only job \
                             results, the run identity and validated exception output may \
                             reach the issue"
                        ));
                    }
                }
            }
        }
    }

    let Some(step) =
        workflow_step_running(alert, "python3 .github/scripts/security_audit_alert.py")
    else {
        errors.push(format!(
            "{FILE}: `{JOB}` must run python3 .github/scripts/security_audit_alert.py"
        ));
        return;
    };
    require_check_results(errors, JOB, alert);
    if workflow_step_env(step, "UPCOMING_LAPSES")
        != Some("${{ needs.advisory-exceptions.outputs.upcoming_lapses }}")
    {
        errors.push(format!(
            "{FILE}: `{JOB}` must pass UPCOMING_LAPSES from \
             `needs.advisory-exceptions.outputs.upcoming_lapses`"
        ));
    }
}

/// Require `job` to need every check and to hand each result to its script.
fn require_check_results(errors: &mut Vec<String>, id: &str, job: &serde_yaml::Value) {
    const FILE: &str = "security-audit.yml";
    let needs = workflow_job_needs(job);
    let results = workflow_job_steps(job)
        .iter()
        .find_map(|step| workflow_step_env(step, "AUDIT_RESULTS"))
        .unwrap_or_default();
    for (check, _) in SECURITY_AUDIT_CHECKS {
        if !needs.contains(&check) {
            errors.push(format!("{FILE}: `{id}` must need `{check}`"));
        }
        let pair = format!("{check}=${{{{ needs.{check}.result }}}}");
        if !results.contains(&pair) {
            errors.push(format!("{FILE}: `{id}` AUDIT_RESULTS must name `{pair}`"));
        }
    }
}

fn is_security_audit_alert_expression(expression: &str) -> bool {
    SECURITY_AUDIT_ALERT_EXPRESSIONS.contains(&expression)
        || SECURITY_AUDIT_CHECKS
            .iter()
            .any(|(check, _)| expression == format!("needs.{check}.result"))
}

/// Pull requests warn about exception review dates; release tags fail on them.
fn check_advisory_exception_lanes(ci: &str, errors: &mut Vec<String>) {
    const FILE: &str = "ci.yml";
    let doc: serde_yaml::Value = match serde_yaml::from_str(ci) {
        Ok(doc) => doc,
        Err(err) => {
            errors.push(format!("{FILE}: invalid YAML: {err}"));
            return;
        }
    };
    let job = |id: &str| doc.get("jobs").and_then(|jobs| jobs.get(id));

    let release_gate = format!("{ADVISORY_EXCEPTION_CHECKER} --check-expiry");
    let release_gated = job("release-tag-discipline")
        .and_then(|discipline| workflow_step_running(discipline, &release_gate))
        .is_some();
    if !release_gated {
        errors.push(format!(
            "{FILE}: `release-tag-discipline` must run `{release_gate}` so a release tag \
             cannot ship a lapsed advisory exception"
        ));
    }

    let Some(step) = job("deny-advisories")
        .and_then(|deny| workflow_step_running(deny, ADVISORY_EXCEPTION_CHECKER))
    else {
        errors.push(format!(
            "{FILE}: `deny-advisories` must run `{ADVISORY_EXCEPTION_CHECKER}`"
        ));
        return;
    };
    let run = workflow_step_run(step);
    if !run.contains("check_advisory_exceptions.py --warn-within-days") {
        errors.push(format!(
            "{FILE}: `deny-advisories` must warn ahead of review dates with \
             `check_advisory_exceptions.py --warn-within-days`"
        ));
    }
    if run.contains("--check-expiry") {
        errors.push(format!(
            "{FILE}: `deny-advisories` must not fail pull requests on review dates; only \
             Release Tag Discipline and the scheduled audit pass --check-expiry"
        ));
    }
    if workflow_guard(step) != Some("${{ !cancelled() }}") {
        errors.push(format!(
            "{FILE}: `deny-advisories` must run the exception check with \
             `if: ${{{{ !cancelled() }}}}` so a failing advisories step cannot hide it"
        ));
    }
}

fn workflow_job_needs(job: &serde_yaml::Value) -> Vec<&str> {
    match job.get("needs") {
        Some(serde_yaml::Value::String(one)) => vec![one.as_str()],
        Some(serde_yaml::Value::Sequence(many)) => {
            many.iter().filter_map(serde_yaml::Value::as_str).collect()
        }
        _ => Vec::new(),
    }
}

fn workflow_job_steps(job: &serde_yaml::Value) -> &[serde_yaml::Value] {
    job.get("steps")
        .and_then(serde_yaml::Value::as_sequence)
        .map_or(&[], Vec::as_slice)
}

fn workflow_step_run(step: &serde_yaml::Value) -> &str {
    step.get("run")
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_default()
}

fn workflow_step_running<'a>(
    job: &'a serde_yaml::Value,
    command: &str,
) -> Option<&'a serde_yaml::Value> {
    workflow_job_steps(job)
        .iter()
        .find(|step| workflow_step_run(step).contains(command))
}

fn workflow_step_env<'a>(step: &'a serde_yaml::Value, name: &str) -> Option<&'a str> {
    step.get("env")?.get(name)?.as_str()
}

/// The `if:` of a job or step, only when it is a plain `${{ ... }}` string.
/// A tagged scalar (a guard written with a bare leading `!`) does not count.
fn workflow_guard(value: &serde_yaml::Value) -> Option<&str> {
    match value.get("if") {
        Some(serde_yaml::Value::String(guard))
            if guard.starts_with("${{") && guard.trim_end().ends_with("}}") =>
        {
            Some(guard.as_str())
        }
        _ => None,
    }
}

fn workflow_permissions(value: &serde_yaml::Value) -> Option<BTreeMap<String, String>> {
    value
        .get("permissions")?
        .as_mapping()?
        .iter()
        .map(|(scope, access)| Some((scope.as_str()?.to_string(), access.as_str()?.to_string())))
        .collect()
}

fn permission_set(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(scope, access)| ((*scope).to_string(), (*access).to_string()))
        .collect()
}

fn grants_write(permissions: Option<&serde_yaml::Value>) -> bool {
    match permissions {
        Some(serde_yaml::Value::String(all)) => all.contains("write"),
        Some(serde_yaml::Value::Mapping(scopes)) => scopes
            .values()
            .any(|access| !matches!(access.as_str(), Some("read" | "none"))),
        _ => false,
    }
}

/// The trimmed inner text of every `${{ ... }}` expression in `value`.
fn workflow_expressions(value: &str) -> Vec<&str> {
    let mut expressions = Vec::new();
    let mut rest = value;
    while let Some(start) = rest.find("${{") {
        let after = &rest[start + 3..];
        let Some(end) = after.find("}}") else {
            expressions.push(after.trim());
            break;
        };
        expressions.push(after[..end].trim());
        rest = &after[end + 2..];
    }
    expressions
}

fn require_workflow_actions_pinned(errors: &mut Vec<String>) -> Result<()> {
    let workflows_dir = Path::new(".github/workflows");
    for entry in std::fs::read_dir(workflows_dir).context("read .github/workflows")? {
        let entry = entry.context("read workflow directory entry")?;
        let path = entry.path();
        let Some(extension) = path.extension().and_then(|extension| extension.to_str()) else {
            continue;
        };
        if extension != "yml" && extension != "yaml" {
            continue;
        }

        let workflow = std::fs::read_to_string(&path)
            .with_context(|| format!("read workflow {}", path.display()))?;
        for (line_number, line) in workflow.lines().enumerate() {
            let trimmed = line.trim();
            let Some(reference) = workflow_action_reference(trimmed) else {
                continue;
            };
            let Some((_, revision)) = reference.split_once('@') else {
                errors.push(format!(
                    "{}:{} uses `{reference}` without an explicit revision",
                    path.display(),
                    line_number + 1
                ));
                continue;
            };
            let revision = revision
                .split_whitespace()
                .next()
                .expect("action reference should include a revision");
            if !is_commit_sha(revision) {
                errors.push(format!(
                    "{}:{} uses floating action reference `{reference}`; pin a commit SHA and keep the tag in a comment",
                    path.display(),
                    line_number + 1
                ));
            }
        }
    }

    Ok(())
}

fn workflow_action_reference(line: &str) -> Option<&str> {
    let reference = line
        .strip_prefix("- uses: ")
        .or_else(|| line.strip_prefix("uses: "))?;
    if reference.starts_with("./") {
        return None;
    }
    Some(reference)
}

fn is_commit_sha(revision: &str) -> bool {
    revision.len() == 40 && revision.chars().all(|c| c.is_ascii_hexdigit())
}

fn read_text(path: &str) -> Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("read {path}"))
}

fn require_contains(errors: &mut Vec<String>, file: &str, text: &str, needle: &str) {
    if !text.contains(needle) {
        errors.push(format!("{file}: missing required text `{needle}`"));
    }
}

fn require_absent(errors: &mut Vec<String>, file: &str, text: &str, needle: &str) {
    if text.contains(needle) {
        errors.push(format!("{file}: forbidden text still present `{needle}`"));
    }
}

/// One-line switch that promotes dangling doc references from a warning to a
/// hard failure.
///
/// The dangling-reference check currently reports references to design
/// documents that live on branches this branch depends on (the design-docs
/// branch and the specs/planner-seam PR). Until those land, `repo-hygiene-check`
/// is an unconditional required CI step, so making the check fatal now would
/// turn every unrelated pull request red. Ship it warn-only, then flip this
/// constant to `true` (deleting nothing else) once the dependencies are on the
/// default branch and the reported list is empty.
///
/// `ARCO_HYGIENE_DANGLING_FATAL=1` forces fatal behavior without editing code,
/// which is how the tests exercise the fatal path and how a maintainer can
/// confirm the list is empty before flipping the constant.
const DANGLING_DOC_REFERENCES_FATAL: bool = false;

/// Environment override for [`DANGLING_DOC_REFERENCES_FATAL`].
const DANGLING_DOC_REFERENCES_FATAL_ENV: &str = "ARCO_HYGIENE_DANGLING_FATAL";

fn dangling_doc_references_are_fatal() -> bool {
    if DANGLING_DOC_REFERENCES_FATAL {
        return true;
    }
    std::env::var(DANGLING_DOC_REFERENCES_FATAL_ENV)
        .map(|value| {
            let value = value.trim();
            value == "1" || value.eq_ignore_ascii_case("true")
        })
        .unwrap_or(false)
}

/// Prints the non-fatal dangling-reference report to stdout and, when running
/// under GitHub Actions, to the job summary so the list is visible without
/// expanding logs.
fn report_dangling_doc_references(warnings: &[String]) -> Result<()> {
    println!("================================================================");
    println!(
        "WARNING: {} dangling doc reference(s) (non-fatal for now)",
        warnings.len()
    );
    println!("================================================================");
    for warning in warnings {
        println!("  - {warning}");
    }
    println!(
        "These citations name documents that are not tracked on this branch.\n\
         The check is warn-only until the branches that add those documents land;\n\
         set {DANGLING_DOC_REFERENCES_FATAL_ENV}=1 to fail on them locally, and flip\n\
         DANGLING_DOC_REFERENCES_FATAL in tools/xtask/src/main.rs once the list is empty."
    );
    println!("================================================================\n");

    if let Ok(summary_path) = std::env::var("GITHUB_STEP_SUMMARY")
        && !summary_path.is_empty()
    {
        let mut summary = String::new();
        summary.push_str("### Dangling doc references (warn-only)\n\n");
        summary.push_str(&format!(
            "`repo-hygiene-check` found **{}** citation(s) of documents that are not \
                 tracked on this branch. This does not fail the build yet.\n\n",
            warnings.len()
        ));
        for warning in warnings {
            summary.push_str(&format!("- `{warning}`\n"));
        }
        summary.push_str(&format!(
            "\nSet `{DANGLING_DOC_REFERENCES_FATAL_ENV}=1` to fail on these, and flip \
                 `DANGLING_DOC_REFERENCES_FATAL` in `tools/xtask/src/main.rs` once the list \
                 is empty.\n"
        ));

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&summary_path)
            .with_context(|| format!("open GITHUB_STEP_SUMMARY at {summary_path}"))?;
        file.write_all(summary.as_bytes())
            .with_context(|| format!("write GITHUB_STEP_SUMMARY at {summary_path}"))?;
    }

    Ok(())
}

fn run_repo_hygiene_check() -> Result<()> {
    println!("Running repository hygiene checks...\n");

    let mut errors = Vec::new();
    errors.extend(check_mdbook_summary_refs(Path::new(
        "docs/guide/src/SUMMARY.md",
    ))?);

    let tracked = tracked_files()?;
    let dangling = check_dangling_doc_references(&tracked)?;
    let mut dangling_warnings = Vec::new();
    if dangling_doc_references_are_fatal() {
        errors.extend(dangling);
    } else {
        dangling_warnings = dangling;
    }

    for path in &tracked {
        if is_tracked_infrastructure_file(path) {
            errors.push(format!(
                "{path}: tracked infrastructure file; infrastructure-as-code belongs in the \
                 private operations repository, not in this cloud-neutral tree"
            ));
        }
    }

    let forbidden_paths = forbidden_path_markers();
    for path in &tracked {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("read tracked file at {path}"));
            }
        };
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };

        for term in scan_text_for_banned_terms(&text) {
            errors.push(format!("{path}: banned term '{term}'"));
        }

        let lower = text.to_ascii_lowercase();
        if scans_forbidden_path_markers(path) {
            for marker in &forbidden_paths {
                if lower.contains(marker) && !is_allowed_forbidden_path_marker(path, marker) {
                    errors.push(format!(
                        "{path}: forbidden path reference '{marker}' (this scan runs over its \
                         own sources too; if the literal is genuinely needed in code, a test, \
                         or a comment, build it by concatenation instead of spelling it, \
                         e.g. format!(\"{{}}/{{}}/\", \"{}\", \"{}\"))",
                        "docs", "plans"
                    ));
                }
            }
        }

        if is_workflow_file(path) {
            errors.extend(scan_workflow_credential_wiring(path, &text));
        }

        for hit in scan_proto_denylist(path, &text) {
            if is_allowed_proto_denylist_hit(path, &hit) {
                continue;
            }
            errors.push(format!("{path}: legacy proto symbol '{hit}'"));
        }
    }

    if !dangling_warnings.is_empty() {
        report_dangling_doc_references(&dangling_warnings)?;
    }

    if !errors.is_empty() {
        println!("Repository hygiene errors:");
        for err in &errors {
            println!("  - {err}");
        }
        anyhow::bail!(
            "repository hygiene check failed with {} issue(s)",
            errors.len()
        );
    }

    if dangling_warnings.is_empty() {
        println!("Repository hygiene checks passed!");
    } else {
        println!(
            "Repository hygiene checks passed ({} dangling doc reference warning(s) above).",
            dangling_warnings.len()
        );
    }
    Ok(())
}

fn tracked_files() -> Result<Vec<String>> {
    let output = Command::new("git")
        .args(["ls-files"])
        .output()
        .context("run `git ls-files` for tracked file enumeration")?;
    if !output.status.success() {
        anyhow::bail!("`git ls-files` failed while enumerating tracked files");
    }

    let stdout =
        String::from_utf8(output.stdout).context("parse `git ls-files` output as UTF-8")?;
    Ok(stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect())
}

fn check_mdbook_summary_refs(summary_path: &Path) -> Result<Vec<String>> {
    let summary = std::fs::read_to_string(summary_path)
        .with_context(|| format!("read {}", summary_path.display()))?;
    let summary_dir = summary_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));

    let mut errors = Vec::new();
    for raw_link in extract_summary_links(&summary) {
        let link = raw_link.split('#').next().unwrap_or("").trim();
        if link.is_empty() {
            continue;
        }
        if link.starts_with("http://")
            || link.starts_with("https://")
            || link.starts_with("mailto:")
            || !link.ends_with(".md")
        {
            continue;
        }

        let resolved = summary_dir.join(link);
        if !resolved.is_file() {
            errors.push(format!(
                "{}: broken SUMMARY reference '{}'",
                summary_path.display(),
                raw_link
            ));
        }
    }

    Ok(errors)
}

fn extract_summary_links(text: &str) -> Vec<String> {
    let mut links = Vec::new();
    for line in text.lines() {
        let mut rest = line;
        while let Some(start) = rest.find("](") {
            let after = &rest[start + 2..];
            let Some(end) = after.find(')') else {
                break;
            };
            links.push(after[..end].to_string());
            rest = &after[end + 1..];
        }
    }
    links
}

/// Directory prefixes whose citations inside docs must resolve to tracked
/// paths. Built by concatenation so this file does not trip its own
/// forbidden-path-marker scan.
fn doc_citation_prefixes() -> [String; 2] {
    [
        format!("{}/{}/", "docs", "plans"),
        format!("{}/{}/", "docs", "spec"),
    ]
}

/// Flags citations of plan/spec paths that do not resolve to tracked files.
///
/// Landed plans and guides cite sibling design documents by repository path
/// (inside backticks, markdown links, or plain prose). A citation that names a
/// path absent from the repository is a dangling reference: the cited contract
/// cannot be reviewed from the branch that depends on it.
fn check_dangling_doc_references(tracked: &[String]) -> Result<Vec<String>> {
    let docs_prefix = format!("{}/", "docs");
    let mut errors = Vec::new();
    for path in tracked {
        if !path.starts_with(&docs_prefix) || !path.ends_with(".md") {
            continue;
        }
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("read tracked doc at {path}"));
            }
        };
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };

        for cited in scan_doc_path_citations(&text) {
            if !cited_doc_path_exists(&cited, tracked) {
                errors.push(format!("{path}: dangling doc reference '{cited}'"));
            }
        }
    }
    Ok(errors)
}

/// Phrases that mark prose as a *record that a path was deleted* rather than a
/// citation of a live document.
///
/// Landed plans record their integration baseline, which routinely names files
/// the baseline no longer tracks (`status: D <path>`, `with tracked deletion
/// <path>`). Those sentences assert the file's absence; flagging them as
/// dangling references would demand that a document re-add the very file it
/// reports as removed. Matched case-insensitively.
const DOC_DELETION_RECORD_MARKERS: [&str; 4] =
    ["tracked deletion", "status: d ", "deleted:", "deletion of"];

fn line_opens_deletion_record(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    DOC_DELETION_RECORD_MARKERS
        .iter()
        .any(|marker| lower.contains(marker))
}

/// A deletion record ends at the sentence that opened it. Markdown hard-wraps
/// prose, so the cited path frequently lands on a continuation line after the
/// marker (`... with tracked deletion\n  path; root was\n  not modified.`).
/// The record therefore stays open until a blank line or a sentence terminator.
fn line_closes_deletion_record(line: &str) -> bool {
    let trimmed = line.trim_end();
    trimmed.is_empty() || trimmed.ends_with(['.', '!', '?'])
}

/// Returns the fence character and run length when `line` opens or closes a
/// fenced code block (``` or ~~~, three or more characters).
fn markdown_fence_marker(line: &str) -> Option<(char, usize)> {
    let trimmed = line.trim_start();
    let first = trimmed.chars().next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let run = trimmed.chars().take_while(|ch| *ch == first).count();
    (run >= 3).then_some((first, run))
}

/// Extracts plan/spec path citations from markdown text.
///
/// Citations inside backticks and markdown links are included. Citations that
/// are embedded in a longer token (URLs, absolute filesystem paths, or other
/// nested path segments) are skipped, as are bare directory mentions without a
/// concrete name after the prefix. Trailing sentence punctuation is trimmed.
///
/// Three classes of line are skipped entirely because they are not citations of
/// a live document:
///
/// * fenced code blocks (``` / ~~~), which quote command output and integration
///   baselines verbatim;
/// * deletion records (see [`DOC_DELETION_RECORD_MARKERS`]);
/// * filename *templates* such as `<plans-dir>/YYYY-MM-DD-<slice-name>.md`,
///   detected by a `<` immediately after the scanned path, which instruct
///   future authors rather than naming a tracked artifact.
fn scan_doc_path_citations(text: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut cited = Vec::new();
    let prefixes = doc_citation_prefixes();
    let mut open_fence: Option<(char, usize)> = None;
    let mut in_deletion_record = false;

    for line in text.lines() {
        if let Some((fence_char, fence_run)) = markdown_fence_marker(line) {
            match open_fence {
                Some((open_char, open_run)) => {
                    if fence_char == open_char && fence_run >= open_run {
                        open_fence = None;
                    }
                }
                None => open_fence = Some((fence_char, fence_run)),
            }
            continue;
        }
        if open_fence.is_some() {
            continue;
        }

        in_deletion_record = in_deletion_record || line_opens_deletion_record(line);
        let skip_line = in_deletion_record;
        if line_closes_deletion_record(line) {
            in_deletion_record = false;
        }
        if skip_line {
            continue;
        }

        let bytes = line.as_bytes();
        for prefix in &prefixes {
            let mut search_from = 0usize;
            while let Some(found) = line[search_from..].find(prefix.as_str()) {
                let idx = search_from + found;
                search_from = idx + prefix.len();

                if idx > 0 {
                    let prev = bytes[idx - 1];
                    if is_word_byte(prev) || matches!(prev, b'/' | b'.' | b'-') {
                        continue;
                    }
                }

                let mut end = idx + prefix.len();
                while end < bytes.len() && is_doc_citation_byte(bytes[end]) {
                    end += 1;
                }

                // A naming template (`.../YYYY-MM-DD-<slice-name>.md`) stops the
                // scan at `<`; the text before it is an instruction for future
                // files, not a path that must already be tracked.
                if bytes.get(end) == Some(&b'<') {
                    continue;
                }

                while end > idx + prefix.len()
                    && matches!(bytes[end - 1], b'.' | b',' | b';' | b':' | b'/')
                {
                    end -= 1;
                }
                if end == idx + prefix.len() {
                    continue;
                }

                let citation = line[idx..end].to_string();
                if seen.insert(citation.clone()) {
                    cited.push(citation);
                }
            }
        }
    }
    cited
}

const fn is_doc_citation_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'/')
}

/// A cited doc path exists when it is a tracked file or a tracked directory
/// (some tracked file lives under it).
fn cited_doc_path_exists(cited: &str, tracked: &[String]) -> bool {
    let dir_prefix = format!("{cited}/");
    tracked
        .iter()
        .any(|path| path == cited || path.starts_with(&dir_prefix))
}

/// Path markers that must not appear in tracked files outside their own
/// directory.
///
/// SELF-TRIP GUARD: this scan runs over every tracked file, including this one
/// and the xtask tests. Each marker is therefore assembled by concatenation
/// rather than written as a single literal, so the scanner's own source does not
/// match it. Any future edit that spells one of these paths literally in code,
/// a test, or even a comment will fail the check against itself; the remedy
/// (concatenate the marker) is repeated in the error message emitted by
/// `run_repo_hygiene_check`.
fn forbidden_path_markers() -> [String; 3] {
    [
        format!("{}/{}/", "docs", "plans"),
        format!("{}_{}/", "release", "evidence"),
        format!("{}/{}/{}/", "docs", "catalog-metastore", "evidence"),
    ]
}

fn scans_forbidden_path_markers(path: &str) -> bool {
    let _ = path;
    true
}

fn is_allowed_forbidden_path_marker(path: &str, marker: &str) -> bool {
    let plans_marker = format!("{}/{}/", "docs", "plans");
    path.starts_with(&plans_marker) && marker == plans_marker
}

fn banned_term_tokens() -> [String; 7] {
    let ai_suffix: String = ['a', 'i'].into_iter().collect();
    let legacy_agent_token = ["super", "powers"].concat();
    [
        ["co", "dex"].concat(),
        ["cla", "ude"].concat(),
        ["g", "pt"].concat(),
        format!("open{ai_suffix}"),
        ["anth", "ropic"].concat(),
        legacy_agent_token.clone(),
        format!("/{legacy_agent_token}"),
    ]
}

fn scan_text_for_banned_terms(text: &str) -> Vec<String> {
    let mut hits = Vec::new();
    let lower = text.to_ascii_lowercase();
    for term in banned_term_tokens() {
        let contains = if term.starts_with('/') {
            lower.contains(&term)
        } else {
            contains_word_term(&lower, &term)
        };
        if contains {
            hits.push(term);
        }
    }

    if contains_standalone_ai(text) {
        let short_token: String = ['a', 'i'].into_iter().collect();
        hits.push(short_token);
    }

    hits
}

fn contains_word_term(lower_text: &str, term: &str) -> bool {
    if term.is_empty() {
        return false;
    }

    let text_bytes = lower_text.as_bytes();
    let mut start = 0usize;
    while let Some(found) = lower_text[start..].find(term) {
        let idx = start + found;
        let term_end = idx + term.len();

        let prev_is_word = idx > 0 && is_word_byte(text_bytes[idx - 1]);
        let next_is_word = term_end < text_bytes.len() && is_word_byte(text_bytes[term_end]);
        if !prev_is_word && !next_is_word {
            return true;
        }

        start = idx + 1;
    }

    false
}

fn contains_standalone_ai(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() < 2 {
        return false;
    }

    for idx in 0..(bytes.len() - 1) {
        if !bytes[idx].eq_ignore_ascii_case(&b'a') || !bytes[idx + 1].eq_ignore_ascii_case(&b'i') {
            continue;
        }

        let prev_is_word = idx > 0 && is_word_byte(bytes[idx - 1]);
        let next_is_word = idx + 2 < bytes.len() && is_word_byte(bytes[idx + 2]);
        if !prev_is_word && !next_is_word {
            return true;
        }
    }

    false
}

fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// References from the legacy `arco.v1` proto surface that must not reappear
/// after the breaking-release cut. Two scopes: `cross_scope` matches everywhere
/// in `proto/` and `crates/`; `proto_only` matches only inside `.proto` files
/// (these are common Rust identifier shapes that would false-positive on
/// disambiguating type aliases otherwise).
fn proto_denylist_cross_scope() -> [&'static str; 3] {
    ["arco.v1", "flow.proto", "payload_json"]
}

fn proto_denylist_proto_only() -> [&'static str; 2] {
    ["FlowRun", "FlowTask"]
}

/// Reports infrastructure-as-code files. The public tree is cloud-neutral:
/// Terraform, its variables, state and lock files, Cloud Build definitions and
/// anything under `infra/` live in the private operations repository.
fn is_tracked_infrastructure_file(path: &str) -> bool {
    if path == "infra" || path.starts_with("infra/") {
        return true;
    }
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    name.ends_with(".tf")
        || name.ends_with(".tfvars")
        || name.ends_with(".tfvars.example")
        || name.ends_with(".tfvars.json")
        || name.ends_with(".tfstate")
        || name.ends_with(".tfstate.backup")
        || name == ".terraform.lock.hcl"
        || (name.starts_with("cloudbuild") && (name.ends_with(".yaml") || name.ends_with(".yml")))
}

fn is_workflow_file(path: &str) -> bool {
    path.starts_with(".github/workflows/") && (path.ends_with(".yml") || path.ends_with(".yaml"))
}

/// Reports credentialed environment wiring in a public workflow: cloud OIDC
/// tokens, deployment environments, repository variables and secrets other
/// than the repository's own token. That wiring lives in the private
/// operations repository. Each allowance below is scoped to one workflow.
fn scan_workflow_credential_wiring(path: &str, text: &str) -> Vec<String> {
    let workflow = path.rsplit('/').next().unwrap_or(path);
    // Release SBOM attestations need an OIDC token from GitHub, not a cloud.
    let id_token_allowed = workflow == "release-sbom.yml";
    // The scheduled audit assigns its alert issue to a configured maintainer.
    let allowed_vars: &[&str] = if workflow == "security-audit.yml" {
        &["SECURITY_AUDIT_ASSIGNEE"]
    } else {
        &[]
    };

    let mut findings = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let number = index + 1;
        let code = strip_yaml_comment(line);
        let trimmed = code.trim_start();
        if trimmed.is_empty() {
            continue;
        }
        let compact = code.split_whitespace().collect::<Vec<_>>().join(" ");
        let dense: String = code.chars().filter(|c| !c.is_whitespace()).collect();

        if (compact.contains("id-token: write") && !id_token_allowed)
            || compact.contains("permissions: write-all")
        {
            findings.push(format!("{path}:{number}: requests id-token: write"));
        }
        if trimmed.starts_with("environment:") {
            findings.push(format!(
                "{path}:{number}: declares a deployment environment"
            ));
        }
        for name in context_references(code, "vars.") {
            if !allowed_vars.contains(&name.as_str()) {
                findings.push(format!(
                    "{path}:{number}: reads repository variable `vars.{name}`"
                ));
            }
        }
        for name in context_references(code, "secrets.") {
            if !name.eq_ignore_ascii_case("GITHUB_TOKEN") {
                findings.push(format!("{path}:{number}: reads secret `secrets.{name}`"));
            }
        }
        if dense.contains("secrets[") || dense.contains("toJSON(secrets)") {
            findings.push(format!("{path}:{number}: reads the secrets context"));
        }
        if let Some(value) = trimmed.strip_prefix("secrets:")
            && value.trim() == "inherit"
        {
            findings.push(format!(
                "{path}:{number}: passes secrets to another workflow"
            ));
        }
    }
    findings
}

/// Returns the identifiers that follow `prefix` (for example `vars.`) where the
/// prefix starts a context reference rather than the tail of a longer name.
fn context_references(code: &str, prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut search = 0;
    while let Some(offset) = code[search..].find(prefix) {
        let start = search + offset;
        let preceded_by_name = code[..start]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
        let rest = &code[start + prefix.len()..];
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if !preceded_by_name && !name.is_empty() {
            names.push(name);
        }
        search = start + prefix.len();
    }
    names
}

/// Drops a YAML comment: a `#` outside quotes that starts the line or follows
/// whitespace.
fn strip_yaml_comment(line: &str) -> &str {
    let mut quote: Option<char> = None;
    let mut previous: Option<char> = None;
    for (index, c) in line.char_indices() {
        match quote {
            Some(open) if c == open => quote = None,
            Some(_) => {}
            None if c == '\'' || c == '"' => quote = Some(c),
            None if c == '#' && previous.is_none_or(char::is_whitespace) => {
                return &line[..index];
            }
            None => {}
        }
        previous = Some(c);
    }
    line
}

fn scan_proto_denylist(path: &str, text: &str) -> Vec<String> {
    if !is_proto_denylist_path(path) {
        return Vec::new();
    }

    let mut hits = Vec::new();
    for term in proto_denylist_cross_scope() {
        if text.contains(term) {
            hits.push(term.to_string());
        }
    }

    if path.ends_with(".proto") {
        for term in proto_denylist_proto_only() {
            if text.contains(term) {
                hits.push(term.to_string());
            }
        }
    }

    hits
}

fn is_allowed_proto_denylist_hit(path: &str, hit: &str) -> bool {
    path == "crates/arco-proto/tests/golden_fixtures.rs" && hit == "arco.v1"
}

fn is_proto_denylist_path(path: &str) -> bool {
    if path == "tools/xtask/src/main.rs" {
        return false;
    }
    path.ends_with(".proto") || path.starts_with("crates/")
}

fn run_lint() -> Result<()> {
    println!("Validating workspace conventions...\n");

    // Check crate naming
    let crates = std::fs::read_dir("crates")?;
    for entry in crates {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("arco-") {
            anyhow::bail!("Crate '{name}' does not follow arco-* naming");
        }
    }

    println!("All conventions validated!");
    Ok(())
}

fn run_coverage() -> Result<()> {
    run_cmd("cargo", &["llvm-cov", "--workspace", "--html"])?;
    println!("\nCoverage report: target/llvm-cov/html/index.html");
    Ok(())
}

fn run_doctor() -> Result<()> {
    println!("Checking development environment...\n");

    let mut errors = Vec::new();
    let warnings: Vec<String> = Vec::new();

    // 1. Check Rust version
    print!("  Rust toolchain... ");
    match check_rust_version() {
        Ok(version) => println!("[ok] {version}"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("Rust: {e}"));
        }
    }

    // 2. Check cargo-deny
    print!("  cargo-deny...     ");
    match check_cargo_deny() {
        Ok(version) => println!("[ok] {version}"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("cargo-deny: {e}"));
        }
    }

    // 3. Check buf
    print!("  buf...            ");
    match check_buf() {
        Ok(version) => println!("[ok] {version}"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("buf: {e}"));
        }
    }

    // 4. Validate deny.toml
    print!("  deny.toml...      ");
    match validate_deny_toml() {
        Ok(()) => println!("[ok] valid"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("deny.toml: {e}"));
        }
    }

    // 5. Validate buf.yaml
    print!("  buf.yaml...       ");
    match validate_buf_yaml() {
        Ok(()) => println!("[ok] valid"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("buf.yaml: {e}"));
        }
    }

    // 6. Check rust-toolchain.toml
    print!("  rust-toolchain... ");
    match validate_rust_toolchain() {
        Ok(()) => println!("[ok] valid"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("rust-toolchain.toml: {e}"));
        }
    }

    println!();

    // Print warnings
    if !warnings.is_empty() {
        println!("Warnings:");
        for w in &warnings {
            println!("  - {w}");
        }
        println!();
    }

    // Print errors and fail if any
    if !errors.is_empty() {
        println!("Errors:");
        for e in &errors {
            println!("  - {e}");
        }
        println!();
        anyhow::bail!(
            "Doctor found {} error(s). Fix them before proceeding.",
            errors.len()
        );
    }

    println!("All checks passed! Environment is ready.");
    Ok(())
}

/// Expected ADRs that must exist and be indexed
const REQUIRED_ADRS: &[(&str, &str)] = &[
    (
        "adr-001-parquet-metadata.md",
        "Parquet-first metadata storage",
    ),
    ("adr-002-id-strategy.md", "ID strategy by entity type"),
    (
        "adr-003-manifest-domains.md",
        "Manifest domain names and contention",
    ),
    (
        "adr-004-event-envelope.md",
        "Event envelope format and evolution",
    ),
    ("adr-005-storage-layout.md", "Canonical storage layout"),
    (
        "adr-006-schema-evolution.md",
        "Parquet schema evolution policy",
    ),
];

fn run_adr_check() -> Result<()> {
    println!("Checking ADR conformance...\n");

    let adr_dir = Path::new("docs/adr");
    let readme_path = adr_dir.join("README.md");

    // Check ADR directory exists
    if !adr_dir.exists() {
        anyhow::bail!("ADR directory 'docs/adr/' does not exist");
    }

    // Check README exists
    if !readme_path.exists() {
        anyhow::bail!("ADR README 'docs/adr/README.md' does not exist");
    }

    let readme_content = std::fs::read_to_string(&readme_path)?;
    let mut errors = Vec::new();

    check_duplicate_adr_ids(adr_dir, &mut errors)?;

    // Check each required ADR
    for (filename, title) in REQUIRED_ADRS {
        let adr_path = adr_dir.join(filename);
        print!("  {filename}... ");

        // Check file exists
        if !adr_path.exists() {
            println!("[MISSING]");
            errors.push(format!("ADR file missing: {filename}"));
            continue;
        }

        // Check file is indexed in README
        if !readme_content.contains(filename) {
            println!("[NOT INDEXED]");
            errors.push(format!("ADR not indexed in README: {filename}"));
            continue;
        }

        // Check ADR format
        let content = std::fs::read_to_string(&adr_path)?;
        if let Err(e) = validate_adr_format(&content) {
            println!("[INVALID FORMAT]");
            errors.push(format!("{filename}: {e}"));
            continue;
        }

        println!("[ok] {title}");
    }

    println!();

    if !errors.is_empty() {
        println!("Errors:");
        for e in &errors {
            println!("  - {e}");
        }
        anyhow::bail!("ADR check found {} error(s)", errors.len());
    }

    println!("All ADRs present and indexed!");
    Ok(())
}

fn check_duplicate_adr_ids(adr_dir: &Path, errors: &mut Vec<String>) -> Result<()> {
    let mut by_id: HashMap<String, Vec<String>> = HashMap::new();

    for entry in std::fs::read_dir(adr_dir).context("read ADR directory")? {
        let entry = entry.context("read ADR directory entry")?;
        if !entry
            .file_type()
            .context("read ADR entry file type")?
            .is_file()
        {
            continue;
        }

        let file_name = entry.file_name().to_string_lossy().into_owned();
        let Some(adr_id) = adr_id_from_filename(&file_name) else {
            continue;
        };
        by_id.entry(adr_id).or_default().push(file_name);
    }

    let mut duplicate_ids: Vec<_> = by_id
        .into_iter()
        .filter_map(|(adr_id, mut files)| {
            if files.len() < 2 {
                return None;
            }
            files.sort();
            Some((adr_id, files))
        })
        .collect();
    duplicate_ids.sort_by(|a, b| a.0.cmp(&b.0));

    for (adr_id, files) in duplicate_ids {
        errors.push(format!("duplicate ADR ID {adr_id}: {}", files.join(", ")));
    }

    Ok(())
}

fn adr_id_from_filename(file_name: &str) -> Option<String> {
    let rest = file_name.strip_prefix("adr-")?;
    let id = rest.get(..3)?;
    if !id.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    if !rest.get(3..)?.starts_with('-') {
        return None;
    }
    if !file_name.ends_with(".md") {
        return None;
    }
    Some(id.to_string())
}

fn run_engine_boundary_check() -> Result<()> {
    println!("Validating engine boundaries...\n");

    let mut errors = Vec::new();

    for entry in std::fs::read_dir("crates").context("read crates directory")? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }

        let manifest_path = entry.path().join("Cargo.toml");
        if !manifest_path.exists() {
            continue;
        }

        let manifest = std::fs::read_to_string(&manifest_path)
            .with_context(|| format!("read {}", manifest_path.display()))?;
        let manifest_value: toml::Value = toml::from_str(&manifest)
            .with_context(|| format!("parse {}", manifest_path.display()))?;

        for (section, deps) in collect_dependency_tables(&manifest_value) {
            for dep_name in deps.keys() {
                if dep_name == "datafusion"
                    || dep_name.starts_with("datafusion-")
                    || dep_name == "duckdb"
                    || dep_name == "libduckdb-sys"
                {
                    errors.push(format!(
                        "{} [{}]: query-engine dependency {dep_name} belongs outside Arco",
                        manifest_path.display(),
                        section
                    ));
                }
            }
        }
    }

    for route in [
        "crates/arco-api/src/routes/query.rs",
        "crates/arco-api/src/routes/query_data.rs",
    ] {
        if Path::new(route).exists() {
            errors.push(format!("{route}: SQL execution route belongs outside Arco"));
        }
    }

    if !errors.is_empty() {
        println!("Engine boundary errors:");
        for err in &errors {
            println!("  - {err}");
        }
        anyhow::bail!(
            "engine-boundary-check failed with {} error(s)",
            errors.len()
        );
    }

    println!("Engine boundaries look good!");
    Ok(())
}

fn run_flow_boundary_check() -> Result<()> {
    println!("Validating API-to-flow contract boundaries...\n");

    let allowed_compactor_imports: HashMap<&str, &str> = HashMap::from([
        (
            "crates/arco-api/src/orchestration_compaction.rs",
            "API-owned append-and-compact composition still delegates to the flow compactor",
        ),
        (
            "crates/arco-api/src/routes/manifests.rs",
            "manifest route still reads compacted flow state while the contracts-only manifest projection is pending",
        ),
        (
            "crates/arco-api/src/routes/orchestration.rs",
            "legacy orchestration route still maps compacted flow rows to API responses",
        ),
        (
            "crates/arco-api/src/routes/tasks.rs",
            "worker callback routes still validate task tokens against compacted task rows",
        ),
    ]);

    let mut errors = Vec::new();
    let mut observed_allowed = HashSet::new();
    for entry in walkdir::WalkDir::new("crates/arco-api/src") {
        let entry = entry.context("walk crates/arco-api/src")?;
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("rs") {
            continue;
        }
        let path_string = normalize_path(path);
        let text =
            std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        for (line_index, line) in text.lines().enumerate() {
            if !line.contains("arco_flow::orchestration::compactor") {
                continue;
            }
            if allowed_compactor_imports.contains_key(path_string.as_str()) {
                observed_allowed.insert(path_string.clone());
                continue;
            }
            errors.push(format!(
                "{}:{}: direct imports from `arco_flow::orchestration::compactor` must go through a flow-owned contract/state service",
                path_string,
                line_index + 1
            ));
        }
    }

    for path in allowed_compactor_imports.keys() {
        if !observed_allowed.contains(*path) {
            errors.push(format!(
                "{path}: obsolete flow compactor boundary exception; remove it from `flow-boundary-check`"
            ));
        }
    }

    if !errors.is_empty() {
        println!("Flow boundary errors:");
        for err in &errors {
            println!("  - {err}");
        }
        println!("\nCurrent allowed exceptions:");
        for (path, reason) in &allowed_compactor_imports {
            println!("  - {path}: {reason}");
        }
        anyhow::bail!("flow-boundary-check failed with {} error(s)", errors.len());
    }

    println!(
        "Flow boundary check passed with {} documented compactor exception(s).",
        allowed_compactor_imports.len()
    );
    Ok(())
}

fn normalize_path(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn collect_dependency_tables(manifest: &toml::Value) -> Vec<(String, &toml::value::Table)> {
    let mut sections = Vec::new();
    let Some(root) = manifest.as_table() else {
        return sections;
    };

    for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(table) = root.get(key).and_then(toml::Value::as_table) {
            sections.push((key.to_string(), table));
        }
    }

    if let Some(targets) = root.get("target").and_then(toml::Value::as_table) {
        for (target_name, target_value) in targets {
            let Some(target_table) = target_value.as_table() else {
                continue;
            };

            for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(table) = target_table.get(key).and_then(toml::Value::as_table) {
                    sections.push((format!("target.{target_name}.{key}"), table));
                }
            }
        }
    }

    sections
}

fn run_parity_matrix_check() -> Result<()> {
    println!("Validating parity matrix evidence...\n");

    let matrix_path = "docs/parity/dagster-parity-matrix.md";
    let content = std::fs::read_to_string(matrix_path)
        .with_context(|| format!("Parity matrix not found: {matrix_path}"))?;

    let mut current_section: Option<String> = None;
    let mut header: Option<HashMap<String, usize>> = None;
    let mut in_table = false;
    let mut errors = Vec::new();

    for (idx, raw_line) in content.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.trim();

        if let Some(section) = line.strip_prefix("## ") {
            current_section = Some(section.trim().to_string());
            header = None;
            in_table = false;
            continue;
        }

        if line.starts_with('|') && line.contains("Capability") && line.contains("Status") {
            let headers = split_md_table_row(line);
            let header_map: HashMap<String, usize> = headers
                .into_iter()
                .enumerate()
                .map(|(i, h)| (h, i))
                .collect();

            let required_cols = [
                "Capability",
                "Status",
                "Evidence (Code)",
                "Evidence (Tests)",
                "Evidence (CI)",
            ];
            for col in required_cols {
                if !header_map.contains_key(col) {
                    errors.push(format!(
                        "{matrix_path}:{line_no}: missing required column '{col}' in table header"
                    ));
                }
            }

            header = Some(header_map);
            in_table = true;
            continue;
        }

        if !line.starts_with('|') {
            in_table = false;
            continue;
        }

        if !in_table {
            continue;
        }

        if line.starts_with("|---") || line.contains("|---|") {
            continue;
        }

        let Some(header) = header.as_ref() else {
            continue;
        };

        let row = split_md_table_row(line);

        let get = |name: &str| -> Option<&str> {
            header
                .get(name)
                .and_then(|idx| row.get(*idx))
                .map(String::as_str)
        };

        let status = get("Status").unwrap_or("").trim();
        if !status.starts_with("Implemented") {
            continue;
        }

        let capability = get("Capability").unwrap_or("<missing capability>").trim();
        let code = get("Evidence (Code)").unwrap_or("").trim();
        let tests = get("Evidence (Tests)").unwrap_or("").trim();
        let ci = get("Evidence (CI)").unwrap_or("").trim();

        let location = match current_section.as_deref() {
            Some(section) => format!("{matrix_path}:{line_no} [{section}] {capability}"),
            None => format!("{matrix_path}:{line_no} {capability}"),
        };

        if code.is_empty() {
            errors.push(format!("{location}: missing Evidence (Code)"));
        }
        if tests.is_empty() {
            errors.push(format!("{location}: missing Evidence (Tests)"));
        }
        if ci.is_empty() {
            errors.push(format!("{location}: missing Evidence (CI)"));
        }

        let legacy_plans_marker = format!("{}/{}/", "docs", "plans");
        for field in [code, tests, ci] {
            if field.contains(&legacy_plans_marker) {
                errors.push(format!(
                    "{location}: contains forbidden legacy planning reference in evidence"
                ));
            }
        }

        if !ci.contains(".github/workflows/ci.yml") {
            errors.push(format!(
                "{location}: Evidence (CI) must reference .github/workflows/ci.yml"
            ));
        }

        let tests_looks_real = tests.contains("pytest")
            || tests.contains("cargo test")
            || tests.contains("--test")
            || tests.contains("crates/")
            || tests.contains(".rs:")
            || tests.contains("test_")
            || tests.contains("parity_");
        if !tests_looks_real {
            errors.push(format!(
                "{location}: Evidence (Tests) must point at a CI-gated test (expected file path, 'cargo test', 'pytest', or a test identifier)"
            ));
        }

        let ci_looks_real = ci.contains("cargo ") || ci.contains("pytest");
        if !ci_looks_real {
            errors.push(format!(
                "{location}: Evidence (CI) must include the job command (expected 'cargo …' or 'pytest …')"
            ));
        }

        for evidence_field in [code, tests, ci] {
            for span in extract_backtick_spans(evidence_field) {
                if let Some(path) = normalize_repo_path(&span)
                    && !Path::new(&path).exists()
                {
                    errors.push(format!(
                        "{location}: evidence references missing path '{path}'"
                    ));
                }
            }
        }
    }

    if !errors.is_empty() {
        println!("Parity matrix evidence errors:");
        for err in &errors {
            println!("  - {err}");
        }
        anyhow::bail!("Parity matrix check failed with {} error(s)", errors.len());
    }

    println!("Parity matrix evidence looks good!");
    Ok(())
}

fn split_md_table_row(line: &str) -> Vec<String> {
    line.trim()
        .trim_start_matches('|')
        .trim_end_matches('|')
        .split('|')
        .map(|cell| cell.trim().to_string())
        .collect()
}

fn extract_backtick_spans(text: &str) -> Vec<String> {
    let mut spans = Vec::new();
    let mut in_ticks = false;
    let mut buf = String::new();

    for ch in text.chars() {
        if ch == '`' {
            if in_ticks {
                spans.push(buf.clone());
                buf.clear();
            }
            in_ticks = !in_ticks;
            continue;
        }

        if in_ticks {
            buf.push(ch);
        }
    }

    spans
}

fn normalize_repo_path(span: &str) -> Option<String> {
    let candidate = span.trim();

    let (prefix, rest) = candidate.split_once(':').unwrap_or((candidate, ""));
    let _ = rest;

    let path = prefix.trim();
    if path.is_empty() {
        return None;
    }

    let is_repo_path = path.starts_with("crates/")
        || path.starts_with("python/")
        || path.starts_with("docs/")
        || path.starts_with(".github/");

    if !is_repo_path {
        return None;
    }

    Some(path.to_string())
}

// ============================================================================
// Integrity Verification
// ============================================================================

/// Golden schema definition for validation
#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)] // Fields used for schema validation via deserialization
struct GoldenSchema {
    name: String,
    version: u32,
    fields: Vec<GoldenField>,
}

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)] // Fields used for schema validation via deserialization
struct GoldenField {
    name: String,
    data_type: String,
    nullable: bool,
}

/// Expected golden schema files
const GOLDEN_SCHEMAS: &[&str] = &["namespaces", "tables", "columns", "lineage_edges"];

type CheckResult = (Vec<String>, Vec<String>);

fn run_verify_integrity(
    verbose: bool,
    dry_run: bool,
    lock_strict: bool,
    tenant: Option<String>,
    workspace: Option<String>,
    bucket: Option<String>,
) -> Result<()> {
    println!("Verifying catalog integrity...\n");

    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    // 1. Verify golden schema files exist and are valid
    println!("=== Golden Schema Files ===\n");
    for name in GOLDEN_SCHEMAS {
        print!("  {name}.schema.json... ");
        match verify_golden_schema(name) {
            Ok(schema) => {
                if verbose {
                    println!(
                        "[ok] {} fields, version {}",
                        schema.fields.len(),
                        schema.version
                    );
                } else {
                    println!("[ok]");
                }
            }
            Err(e) => {
                println!("[FAIL]");
                errors.push(format!("Golden schema '{name}': {e}"));
            }
        }
    }

    // 2. Verify ADR-006 (schema evolution policy) exists
    println!("\n=== Schema Evolution Policy ===\n");
    print!("  ADR-006 exists... ");
    let adr_path = Path::new("docs/adr/adr-006-schema-evolution.md");
    if adr_path.exists() {
        println!("[ok]");
    } else {
        println!("[FAIL]");
        errors.push("ADR-006 (schema evolution policy) not found".to_string());
    }

    // 3. Verify schema contract tests exist
    println!("\n=== Schema Contract Tests ===\n");
    print!("  schema_contracts.rs exists... ");
    let test_path = Path::new("crates/arco-catalog/tests/schema_contracts.rs");
    if test_path.exists() {
        println!("[ok]");
    } else {
        println!("[FAIL]");
        errors.push("Schema contract tests not found".to_string());
    }

    // 4. Run schema compatibility tests
    println!("\n=== Schema Compatibility Tests ===\n");
    print!("  Running cargo test schema_backward_compatible... ");
    match run_schema_tests() {
        Ok(()) => println!("[ok]"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("Schema compatibility tests failed: {e}"));
        }
    }

    // 5. Verify PR template has invariant checklist
    println!("\n=== PR Template ===\n");
    print!("  Invariant checklist present... ");
    match verify_pr_template() {
        Ok(()) => println!("[ok]"),
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("PR template: {e}"));
        }
    }

    // 6. Verify CatalogPaths module exists (no hardcoded paths)
    println!("\n=== Path Canonicalization ===\n");
    print!("  CatalogPaths module exists... ");
    let paths_module = Path::new("crates/arco-core/src/catalog_paths.rs");
    if paths_module.exists() {
        println!("[ok]");
    } else {
        println!("[FAIL]");
        errors.push("CatalogPaths module not found".to_string());
    }

    if let (Some(tenant), Some(workspace)) = (tenant.as_deref(), workspace.as_deref()) {
        println!("\n=== Workspace Integrity ===\n");
        match run_workspace_integrity(tenant, workspace, bucket.as_deref(), verbose, lock_strict) {
            Ok((storage_errors, storage_warnings)) => {
                errors.extend(storage_errors);
                warnings.extend(storage_warnings);
            }
            Err(e) => errors.push(format!("Workspace integrity checks failed: {e}")),
        }
    } else {
        let message = if bucket.is_some() {
            "Storage integrity checks skipped: --bucket provided without --tenant/--workspace"
        } else {
            "Storage integrity checks skipped: provide --tenant and --workspace plus ARCO_STORAGE_BUCKET or --bucket"
        };
        warnings.push(message.to_string());
    }

    println!();

    // Print warnings
    if !warnings.is_empty() {
        println!("Warnings:");
        for w in &warnings {
            println!("  - {w}");
        }
        println!();
    }

    // Print errors
    if !errors.is_empty() {
        println!("Errors:");
        for e in &errors {
            println!("  - {e}");
        }
        println!();

        if dry_run {
            println!(
                "Dry run mode: {} error(s) found but not failing.",
                errors.len()
            );
            return Ok(());
        }

        anyhow::bail!(
            "Integrity verification failed with {} error(s).",
            errors.len()
        );
    }

    println!("All integrity checks passed!");
    Ok(())
}

fn run_workspace_integrity(
    tenant: &str,
    workspace: &str,
    bucket_override: Option<&str>,
    verbose: bool,
    lock_strict: bool,
) -> Result<CheckResult> {
    let bucket = resolve_bucket(bucket_override)?;
    println!("  Scope: tenant={tenant}, workspace={workspace}");
    println!("  Bucket: {bucket}");

    let backend = from_bucket(&bucket)
        .with_context(|| format!("Failed to configure storage backend for '{bucket}'"))?;
    let storage = ScopedStorage::new(backend, tenant, workspace)
        .context("Failed to create scoped storage")?;

    let runtime = Runtime::new().context("Failed to create tokio runtime")?;
    runtime.block_on(verify_workspace(storage, verbose, lock_strict))
}

fn resolve_bucket(bucket_override: Option<&str>) -> Result<String> {
    if let Some(bucket) = bucket_override {
        let trimmed = bucket.trim();
        if trimmed.is_empty() {
            anyhow::bail!("--bucket cannot be empty");
        }
        return Ok(trimmed.to_string());
    }

    if let Ok(bucket) = env::var("ARCO_STORAGE_BUCKET") {
        let trimmed = bucket.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }

    anyhow::bail!(
        "ARCO_STORAGE_BUCKET is required for storage integrity checks (or pass --bucket)"
    );
}

async fn verify_workspace(
    storage: ScopedStorage,
    verbose: bool,
    lock_strict: bool,
) -> Result<CheckResult> {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    print!("  Root manifest... ");
    let root = match read_json::<RootManifest>(&storage, CatalogPaths::ROOT_MANIFEST).await {
        Ok(root) => {
            println!("[ok]");
            root
        }
        Err(e) => {
            println!("[FAIL]");
            errors.push(format!("Root manifest: {e}"));
            return Ok((errors, warnings));
        }
    };

    check_root_paths(&root, &mut warnings);

    print!("  Domain manifests... ");
    let mut domain_errors = Vec::new();
    let catalog =
        match read_resolved_json::<CatalogDomainManifest>(&storage, &root.catalog_manifest_path)
            .await
        {
            Ok(manifest) => Some(manifest),
            Err(e) => {
                domain_errors.push(format!(
                    "Catalog manifest ({}): {e}",
                    root.catalog_manifest_path
                ));
                None
            }
        };
    let lineage =
        match read_resolved_json::<LineageManifest>(&storage, &root.lineage_manifest_path).await {
            Ok(manifest) => Some(manifest),
            Err(e) => {
                domain_errors.push(format!(
                    "Lineage manifest ({}): {e}",
                    root.lineage_manifest_path
                ));
                None
            }
        };
    let executions =
        match read_resolved_json::<ExecutionsManifest>(&storage, &root.executions_manifest_path)
            .await
        {
            Ok(manifest) => Some(manifest),
            Err(e) => {
                domain_errors.push(format!(
                    "Executions manifest ({}): {e}",
                    root.executions_manifest_path
                ));
                None
            }
        };
    let search =
        match read_resolved_json::<SearchManifest>(&storage, &root.search_manifest_path).await {
            Ok(manifest) => Some(manifest),
            Err(e) => {
                domain_errors.push(format!(
                    "Search manifest ({}): {e}",
                    root.search_manifest_path
                ));
                None
            }
        };

    if domain_errors.is_empty() {
        println!("[ok]");
    } else {
        println!("[FAIL]");
        errors.extend(domain_errors);
    }

    print!("  Catalog manifest history... ");
    if let Some((catalog_manifest_path, catalog)) = &catalog {
        let (history_errors, manifest_count) =
            verify_catalog_manifest_history(&storage, catalog_manifest_path, catalog).await;
        if history_errors.is_empty() {
            if verbose {
                println!("[ok] {manifest_count} manifests");
            } else {
                println!("[ok]");
            }
        } else {
            println!("[FAIL]");
            errors.extend(history_errors);
        }
    } else {
        println!("[SKIP]");
        warnings
            .push("Catalog manifest missing; skipping manifest history verification".to_string());
    }

    print!("  Catalog snapshot... ");
    if let Some((_, catalog)) = &catalog {
        let (snap_errors, snap_warnings) = verify_catalog_snapshot(&storage, catalog).await;
        if snap_errors.is_empty() {
            println!("[ok]");
        } else {
            println!("[FAIL]");
            errors.extend(snap_errors);
        }
        warnings.extend(snap_warnings);
    } else {
        println!("[SKIP]");
        warnings.push("Catalog manifest missing; skipping catalog snapshot checks".to_string());
    }

    print!("  Lineage snapshot... ");
    if let Some((_, lineage)) = &lineage {
        let (snap_errors, snap_warnings) = verify_lineage_snapshot(&storage, lineage).await;
        if snap_errors.is_empty() {
            println!("[ok]");
        } else {
            println!("[FAIL]");
            errors.extend(snap_errors);
        }
        warnings.extend(snap_warnings);
    } else {
        println!("[SKIP]");
        warnings.push("Lineage manifest missing; skipping lineage snapshot checks".to_string());
    }

    print!("  Executions state... ");
    if let Some((_, executions)) = &executions {
        let (exec_errors, exec_warnings) = verify_executions_state(&storage, executions).await;
        if exec_errors.is_empty() {
            println!("[ok]");
        } else {
            println!("[FAIL]");
            errors.extend(exec_errors);
        }
        warnings.extend(exec_warnings);
    } else {
        println!("[SKIP]");
        warnings.push("Executions manifest missing; skipping executions checks".to_string());
    }

    print!("  Search state... ");
    if let Some((_, search)) = &search {
        let (search_errors, search_warnings) = verify_search_state(search);
        if search_errors.is_empty() {
            println!("[ok]");
        } else {
            println!("[FAIL]");
            errors.extend(search_errors);
        }
        warnings.extend(search_warnings);
    } else {
        println!("[SKIP]");
        warnings.push("Search manifest missing; skipping search checks".to_string());
    }

    print!("  Lock records... ");
    let locks = verify_locks(&storage, verbose, lock_strict).await;
    if locks.errors.is_empty() {
        println!("[ok]");
    } else {
        println!("[FAIL]");
    }
    for message in locks.info {
        println!("    [info] {message}");
    }
    errors.extend(locks.errors);
    warnings.extend(locks.warnings);

    Ok((errors, warnings))
}

fn check_root_paths(root: &RootManifest, warnings: &mut Vec<String>) {
    let expected_catalog = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    if root.catalog_manifest_path != expected_catalog {
        warnings.push(format!(
            "Root manifest catalog path '{}' is not canonical (expected '{}')",
            root.catalog_manifest_path, expected_catalog
        ));
    }

    let expected_lineage = CatalogPaths::domain_manifest_pointer(CatalogDomain::Lineage);
    if root.lineage_manifest_path != expected_lineage {
        warnings.push(format!(
            "Root manifest lineage path '{}' is not canonical (expected '{}')",
            root.lineage_manifest_path, expected_lineage
        ));
    }

    let expected_executions = CatalogPaths::domain_manifest(CatalogDomain::Executions);
    if root.executions_manifest_path != expected_executions {
        warnings.push(format!(
            "Root manifest executions path '{}' is not canonical (expected '{}')",
            root.executions_manifest_path, expected_executions
        ));
    }

    let expected_search = CatalogPaths::domain_manifest_pointer(CatalogDomain::Search);
    if root.search_manifest_path != expected_search {
        warnings.push(format!(
            "Root manifest search path '{}' is not canonical (expected '{}')",
            root.search_manifest_path, expected_search
        ));
    }
}

async fn verify_catalog_snapshot(
    storage: &ScopedStorage,
    manifest: &CatalogDomainManifest,
) -> CheckResult {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    let expected_path =
        CatalogPaths::snapshot_dir(CatalogDomain::Catalog, manifest.snapshot_version);
    if manifest.snapshot_path != expected_path {
        errors.push(format!(
            "Catalog snapshot path '{}' does not match expected '{}'",
            manifest.snapshot_path, expected_path
        ));
    }

    match &manifest.snapshot {
        Some(snapshot) => {
            if snapshot.version != manifest.snapshot_version {
                errors.push(format!(
                    "Catalog snapshot version mismatch: manifest {}, snapshot {}",
                    manifest.snapshot_version, snapshot.version
                ));
            }
            if snapshot.path != manifest.snapshot_path {
                errors.push(format!(
                    "Catalog snapshot path mismatch: manifest '{}', snapshot '{}'",
                    manifest.snapshot_path, snapshot.path
                ));
            }
            let (file_errors, file_warnings) = verify_snapshot_files(storage, snapshot).await;
            errors.extend(file_errors);
            warnings.extend(file_warnings);
        }
        None => {
            if manifest.snapshot_version > 0 {
                errors.push(format!(
                    "Catalog snapshot metadata missing for version {}",
                    manifest.snapshot_version
                ));
            }
        }
    }

    (errors, warnings)
}

async fn verify_lineage_snapshot(
    storage: &ScopedStorage,
    manifest: &LineageManifest,
) -> CheckResult {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    let expected_path =
        CatalogPaths::snapshot_dir(CatalogDomain::Lineage, manifest.snapshot_version);
    if manifest.edges_path != expected_path {
        errors.push(format!(
            "Lineage snapshot path '{}' does not match expected '{}'",
            manifest.edges_path, expected_path
        ));
    }

    match &manifest.snapshot {
        Some(snapshot) => {
            if snapshot.version != manifest.snapshot_version {
                errors.push(format!(
                    "Lineage snapshot version mismatch: manifest {}, snapshot {}",
                    manifest.snapshot_version, snapshot.version
                ));
            }
            if snapshot.path != manifest.edges_path {
                errors.push(format!(
                    "Lineage snapshot path mismatch: manifest '{}', snapshot '{}'",
                    manifest.edges_path, snapshot.path
                ));
            }
            let (file_errors, file_warnings) = verify_snapshot_files(storage, snapshot).await;
            errors.extend(file_errors);
            warnings.extend(file_warnings);
        }
        None => {
            if manifest.snapshot_version > 0 {
                errors.push(format!(
                    "Lineage snapshot metadata missing for version {}",
                    manifest.snapshot_version
                ));
            }
        }
    }

    (errors, warnings)
}

async fn verify_executions_state(
    storage: &ScopedStorage,
    manifest: &ExecutionsManifest,
) -> CheckResult {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    let state_dir = CatalogPaths::state_dir(CatalogDomain::Executions);
    if !manifest.checkpoint_path.starts_with(&state_dir) {
        errors.push(format!(
            "Executions checkpoint path '{}' is not under '{}'",
            manifest.checkpoint_path, state_dir
        ));
    }

    let needs_checkpoint = manifest.watermark_version > 0 || manifest.snapshot_version > 0;
    if needs_checkpoint {
        match storage.head_raw(&manifest.checkpoint_path).await {
            Ok(Some(_)) => {}
            Ok(None) => errors.push(format!(
                "Executions checkpoint missing: {}",
                manifest.checkpoint_path
            )),
            Err(e) => errors.push(format!(
                "Failed to read executions checkpoint '{}': {e}",
                manifest.checkpoint_path
            )),
        }
    }

    match manifest.snapshot_path.as_deref() {
        Some(snapshot_path) => {
            if !snapshot_path.starts_with(&state_dir) {
                errors.push(format!(
                    "Executions snapshot path '{snapshot_path}' is not under '{state_dir}'"
                ));
            }
            if !snapshot_path.ends_with(".parquet") {
                errors.push(format!(
                    "Executions snapshot path '{snapshot_path}' does not end with .parquet"
                ));
            }
            match storage.head_raw(snapshot_path).await {
                Ok(Some(_)) => {}
                Ok(None) => errors.push(format!("Executions snapshot missing: {snapshot_path}")),
                Err(e) => errors.push(format!(
                    "Failed to read executions snapshot '{snapshot_path}': {e}"
                )),
            }
            if manifest.snapshot_version == 0 {
                warnings
                    .push("Executions snapshot_path set while snapshot_version is 0".to_string());
            }
        }
        None => {
            if manifest.snapshot_version > 0 {
                errors.push(format!(
                    "Executions snapshot_version is {} but snapshot_path is None",
                    manifest.snapshot_version
                ));
            }
        }
    }

    (errors, warnings)
}

fn verify_search_state(manifest: &SearchManifest) -> CheckResult {
    let mut errors = Vec::new();
    let warnings = Vec::new();

    let expected_path =
        CatalogPaths::snapshot_dir(CatalogDomain::Search, manifest.snapshot_version);
    if manifest.base_path != expected_path {
        errors.push(format!(
            "Search base_path '{}' does not match expected '{}'",
            manifest.base_path, expected_path
        ));
    }

    (errors, warnings)
}

async fn verify_snapshot_files(storage: &ScopedStorage, snapshot: &SnapshotInfo) -> CheckResult {
    let mut errors = Vec::new();
    let warnings = Vec::new();

    if snapshot.files.is_empty() {
        errors.push(format!("Snapshot '{}' has no files", snapshot.path));
        return (errors, warnings);
    }

    let mut seen: HashSet<String> = HashSet::new();
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;

    for file in &snapshot.files {
        if file.path.trim().is_empty() {
            errors.push(format!(
                "Snapshot '{}' has a file with empty path",
                snapshot.path
            ));
            continue;
        }

        if !seen.insert(file.path.clone()) {
            errors.push(format!(
                "Snapshot '{}' has duplicate file entry '{}'",
                snapshot.path, file.path
            ));
        }

        let full_path = join_snapshot_path(&snapshot.path, &file.path);
        let bytes = match storage.get_raw(&full_path).await {
            Ok(bytes) => bytes,
            Err(e) if is_not_found(&e) => {
                errors.push(format!("Snapshot file missing: {full_path}"));
                continue;
            }
            Err(e) => {
                errors.push(format!("Failed to read snapshot file '{full_path}': {e}"));
                continue;
            }
        };

        let actual_size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if actual_size != file.byte_size {
            errors.push(format!(
                "Snapshot file size mismatch for '{}': manifest {}, actual {}",
                full_path, file.byte_size, actual_size
            ));
        }

        let actual_checksum = sha256_hex(bytes.as_ref());
        if actual_checksum != file.checksum_sha256 {
            errors.push(format!(
                "Snapshot checksum mismatch for '{}': manifest {}, actual {}",
                full_path, file.checksum_sha256, actual_checksum
            ));
        }

        total_rows = total_rows.saturating_add(file.row_count);
        total_bytes = total_bytes.saturating_add(file.byte_size);
    }

    if snapshot.total_rows != total_rows {
        errors.push(format!(
            "Snapshot '{}' total_rows mismatch: manifest {}, sum {}",
            snapshot.path, snapshot.total_rows, total_rows
        ));
    }

    if snapshot.total_bytes != total_bytes {
        errors.push(format!(
            "Snapshot '{}' total_bytes mismatch: manifest {}, sum {}",
            snapshot.path, snapshot.total_bytes, total_bytes
        ));
    }

    (errors, warnings)
}

async fn verify_catalog_manifest_history(
    storage: &ScopedStorage,
    current_manifest_path: &str,
    current_manifest: &CatalogDomainManifest,
) -> (Vec<String>, usize) {
    let mut errors = Vec::new();
    let mut visited = HashSet::new();
    let mut manifest_path = current_manifest_path.to_string();
    let mut manifest = current_manifest.clone();
    let mut count = 1usize;

    visited.insert(manifest_path.clone());

    while let Some(previous_path) = manifest.previous_manifest_path.clone() {
        if !visited.insert(previous_path.clone()) {
            errors.push(format!(
                "Manifest history cycle detected at {previous_path}"
            ));
            break;
        }

        let bytes = match storage.get_raw(&previous_path).await {
            Ok(bytes) => bytes,
            Err(e) if is_not_found(&e) => {
                errors.push(format!("Previous manifest missing: {previous_path}"));
                break;
            }
            Err(e) => {
                errors.push(format!("Failed to read manifest '{previous_path}': {e}"));
                break;
            }
        };

        let previous: CatalogDomainManifest = match serde_json::from_slice(&bytes) {
            Ok(previous) => previous,
            Err(e) => {
                errors.push(format!(
                    "Invalid catalog manifest JSON at '{previous_path}': {e}"
                ));
                break;
            }
        };

        let previous_hash = sha256_prefixed(bytes.as_ref());
        if let Err(e) = manifest.validate_succession(&previous, &previous_hash) {
            errors.push(format!(
                "Manifest history mismatch for '{manifest_path}': {e}"
            ));
        }

        manifest_path = previous_path;
        manifest = previous;
        count += 1;
    }

    (errors, count)
}

#[derive(Default)]
struct LockCheck {
    errors: Vec<String>,
    warnings: Vec<String>,
    info: Vec<String>,
}

async fn verify_locks(storage: &ScopedStorage, verbose: bool, lock_strict: bool) -> LockCheck {
    let mut check = LockCheck::default();

    for domain in CatalogDomain::all() {
        let path = CatalogPaths::domain_lock(*domain);
        let bytes = match storage.get_raw(&path).await {
            Ok(bytes) => bytes,
            Err(e) if is_not_found(&e) => continue,
            Err(e) => {
                check
                    .errors
                    .push(format!("Failed to read lock '{path}': {e}"));
                continue;
            }
        };

        let info: LockInfo = match serde_json::from_slice(&bytes) {
            Ok(info) => info,
            Err(e) => {
                check
                    .errors
                    .push(format!("Invalid lock JSON at '{path}': {e}"));
                continue;
            }
        };

        if info.is_expired() {
            check.info.push(format!(
                "Lock '{}' expired {} ago. The next acquirer takes over and increments the fencing sequence.",
                path,
                format_duration(Utc::now() - info.expires_at)
            ));
        } else {
            let message = if verbose {
                format!(
                    "Lock '{}' held by {} (expires in {:?})",
                    path,
                    info.holder_id,
                    info.remaining_ttl()
                )
            } else {
                format!("Lock '{}' is active (held by {})", path, info.holder_id)
            };
            if lock_strict {
                check.errors.push(message);
            } else {
                check.warnings.push(message);
            }
        }
    }

    check
}

async fn read_json<T: DeserializeOwned>(storage: &ScopedStorage, path: &str) -> Result<T> {
    let bytes = storage
        .get_raw(path)
        .await
        .with_context(|| format!("Failed to read '{path}'"))?;
    serde_json::from_slice(&bytes).with_context(|| format!("Invalid JSON at '{path}'"))
}

async fn read_resolved_json<T: DeserializeOwned>(
    storage: &ScopedStorage,
    path: &str,
) -> Result<(String, T)> {
    let resolved_path = resolve_manifest_path(storage, path).await?;
    let value = read_json::<T>(storage, &resolved_path).await?;
    Ok((resolved_path, value))
}

async fn resolve_manifest_path(storage: &ScopedStorage, path: &str) -> Result<String> {
    if path.ends_with(".pointer.json") {
        let pointer = read_json::<DomainManifestPointer>(storage, path).await?;
        Ok(pointer.manifest_path)
    } else {
        Ok(path.to_string())
    }
}

fn join_snapshot_path(dir: &str, file: &str) -> String {
    let file = file.trim_start_matches('/');
    if dir.ends_with('/') {
        format!("{dir}{file}")
    } else {
        format!("{dir}/{file}")
    }
}

fn is_not_found(err: &CoreError) -> bool {
    matches!(
        err,
        CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }
    )
}

fn sha256_prefixed(bytes: &[u8]) -> String {
    let hash = Sha256::digest(bytes);
    format!("sha256:{}", hex::encode(hash))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let hash = Sha256::digest(bytes);
    hex::encode(hash)
}

/// Formats a chrono Duration as a human-readable string.
fn format_duration(d: chrono::Duration) -> String {
    let hours = d.num_hours();
    let minutes = d.num_minutes() % 60;

    if hours > 0 {
        format!("{hours}h {minutes}m")
    } else if minutes > 0 {
        format!("{minutes}m")
    } else {
        let seconds = d.num_seconds() % 60;
        format!("{seconds}s")
    }
}

fn verify_golden_schema(name: &str) -> Result<GoldenSchema> {
    let path = format!("crates/arco-catalog/tests/golden_schemas/{name}.schema.json");
    let content = std::fs::read_to_string(&path)
        .with_context(|| format!("Failed to read golden schema: {path}"))?;

    let schema: GoldenSchema = serde_json::from_str(&content)
        .with_context(|| format!("Failed to parse golden schema JSON: {path}"))?;

    // Validate schema has fields
    if schema.fields.is_empty() {
        anyhow::bail!("Schema has no fields");
    }

    Ok(schema)
}

fn run_schema_tests() -> Result<()> {
    let output = Command::new("cargo")
        .args([
            "test",
            "-p",
            "arco-catalog",
            "--test",
            "schema_contracts",
            "--",
            "--test-threads=1",
        ])
        .output()
        .context("Failed to run schema tests")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("{}", stderr.lines().take(10).collect::<Vec<_>>().join("\n"));
    }

    Ok(())
}

fn verify_pr_template() -> Result<()> {
    let path = ".github/pull_request_template.md";
    let content = std::fs::read_to_string(path).context("PR template not found")?;

    let required_sections = [
        "Invariant Checklist",
        "Architecture Invariants",
        "Two-tier consistency",
        "Schema evolution rules",
    ];

    for section in required_sections {
        if !content.contains(section) {
            anyhow::bail!("Missing section: {section}");
        }
    }

    Ok(())
}

fn validate_adr_format(content: &str) -> Result<()> {
    for section in ["## Status", "## Context", "## Decision", "## Consequences"] {
        if !content.contains(section) {
            anyhow::bail!("missing '{section}' section");
        }
    }

    let status = parse_adr_status(content).context("missing status value")?;
    let allowed = ["Proposed", "Accepted", "Deprecated", "Superseded"];
    if !allowed.contains(&status.as_str()) {
        anyhow::bail!(
            "invalid status '{status}' (expected one of: {})",
            allowed.join(", ")
        );
    }

    Ok(())
}

fn parse_adr_status(content: &str) -> Option<String> {
    let mut lines = content.lines();
    while let Some(line) = lines.next() {
        if line.trim() != "## Status" {
            continue;
        }

        for status_line in lines.by_ref() {
            let status_line = status_line.trim();
            if status_line.is_empty() {
                continue;
            }
            return Some(status_line.to_string());
        }
    }

    None
}

fn check_rust_version() -> Result<String> {
    let output = Command::new("rustc")
        .arg("--version")
        .output()
        .context("rustc not found")?;

    let version = String::from_utf8_lossy(&output.stdout);
    let version = version.trim();

    // Extract version number (e.g., "rustc 1.95.0 (..." -> "1.95.0")
    let parts: Vec<&str> = version.split_whitespace().collect();
    let rust_version = parts.get(1).unwrap_or(&"unknown");

    if !rust_version.starts_with(versions::RUST_CHANNEL) {
        anyhow::bail!(
            "expected Rust {}.x, found {}",
            versions::RUST_CHANNEL,
            rust_version
        );
    }

    Ok(rust_version.to_string())
}

fn check_cargo_deny() -> Result<String> {
    let output = Command::new("cargo")
        .args(["deny", "--version"])
        .output()
        .context("cargo-deny not installed. Run: cargo install cargo-deny")?;

    if !output.status.success() {
        anyhow::bail!("not installed. Run: cargo install cargo-deny");
    }

    let version = String::from_utf8_lossy(&output.stdout);
    let version = version.trim();

    let deny_version =
        parse_semver_from_output(version).context("failed to parse cargo-deny version")?;
    let min = semver::Version::parse(versions::CARGO_DENY_MIN)
        .context("invalid internal CARGO_DENY_MIN version")?;

    if deny_version < min {
        anyhow::bail!(
            "expected cargo-deny >= {min}, found {deny_version}. Install: cargo install cargo-deny --version {min}"
        );
    }

    Ok(deny_version.to_string())
}

fn check_buf() -> Result<String> {
    let output = Command::new("buf")
        .arg("--version")
        .output()
        .with_context(|| {
            format!(
                "buf not installed. Install buf {} to match CI",
                versions::BUF_VERSION
            )
        })?;

    if !output.status.success() {
        anyhow::bail!(
            "not installed. Install buf {} to match CI",
            versions::BUF_VERSION
        );
    }

    let raw = String::from_utf8_lossy(&output.stdout);
    let raw = raw.trim();

    let local = parse_semver_from_output(raw).context("failed to parse buf version")?;
    let expected =
        semver::Version::parse(versions::BUF_VERSION).context("invalid internal BUF_VERSION")?;

    if local != expected {
        anyhow::bail!(
            "version mismatch: local={local}, CI={expected}. Use the CI-pinned buf version for local release gates"
        );
    }

    Ok(local.to_string())
}

fn validate_deny_toml() -> Result<()> {
    let content = std::fs::read_to_string("deny.toml").context("deny.toml not found")?;

    // Parse as TOML to validate syntax
    let _: toml::Value = toml::from_str(&content).context("invalid TOML syntax")?;

    Ok(())
}

fn validate_buf_yaml() -> Result<()> {
    let content = std::fs::read_to_string("buf.yaml").context("buf.yaml not found")?;

    let doc: serde_yaml::Value = serde_yaml::from_str(&content).context("invalid YAML syntax")?;
    let version = doc
        .get("version")
        .and_then(serde_yaml::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("missing 'version' field"))?;

    if version != "v2" {
        anyhow::bail!("expected version: v2, found: {version}");
    }

    Ok(())
}

fn validate_rust_toolchain() -> Result<()> {
    let content =
        std::fs::read_to_string("rust-toolchain.toml").context("rust-toolchain.toml not found")?;

    // Parse and validate
    let toolchain: toml::Value = toml::from_str(&content).context("invalid TOML syntax")?;

    let channel = toolchain
        .get("toolchain")
        .and_then(|t| t.get("channel"))
        .and_then(|c| c.as_str())
        .ok_or_else(|| anyhow::anyhow!("missing toolchain.channel"))?;

    if !channel.starts_with(versions::RUST_CHANNEL) {
        anyhow::bail!(
            "channel mismatch: file={}, expected={}.*",
            channel,
            versions::RUST_CHANNEL
        );
    }

    Ok(())
}

fn parse_semver_from_output(output: &str) -> Result<semver::Version> {
    for token in output.split_whitespace() {
        let token = token.trim().trim_start_matches('v');
        if let Ok(v) = semver::Version::parse(token) {
            return Ok(v);
        }
    }

    anyhow::bail!("unable to parse semver from: {output}");
}

fn run_cmd(cmd: &str, args: &[&str]) -> Result<()> {
    println!("$ {} {}", cmd, args.join(" "));
    let status = Command::new(cmd)
        .args(args)
        .status()
        .with_context(|| format!("Failed to run: {} {}", cmd, args.join(" ")))?;

    if !status.success() {
        anyhow::bail!("Command failed: {} {}", cmd, args.join(" "));
    }
    Ok(())
}

fn run_cmd_with_env(cmd: &str, args: &[&str], env: &[(&str, &str)]) -> Result<()> {
    println!("$ {} {}", cmd, args.join(" "));
    let mut command = Command::new(cmd);
    command.args(args);
    for (k, v) in env {
        command.env(k, v);
    }

    let status = command
        .status()
        .with_context(|| format!("Failed to run: {} {}", cmd, args.join(" ")))?;

    if !status.success() {
        anyhow::bail!("Command failed: {} {}", cmd, args.join(" "));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn expired_lock_output_has_no_removal_advice() {
        let storage = ScopedStorage::new(
            std::sync::Arc::new(arco_core::MemoryBackend::new()),
            "tenant",
            "workspace",
        )
        .expect("scope storage");
        let path = CatalogPaths::domain_lock(CatalogDomain::Catalog);
        let record = LockInfo {
            holder_id: "previous-writer".into(),
            acquired_at: chrono::DateTime::UNIX_EPOCH,
            expires_at: chrono::DateTime::UNIX_EPOCH,
            sequence_number: 42,
            operation: None,
        };
        let result = storage
            .put_raw(
                &path,
                serde_json::to_vec(&record).expect("encode lock").into(),
                arco_core::WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed expired lock");
        assert!(matches!(result, arco_core::WriteResult::Success { .. }));

        for lock_strict in [false, true] {
            let LockCheck {
                errors,
                warnings,
                info,
            } = verify_locks(&storage, false, lock_strict).await;
            let output = [errors.as_slice(), warnings.as_slice(), info.as_slice()]
                .concat()
                .join("\n");
            assert!(output.contains(&path), "{output}");
            assert!(!output.contains("cleanup"), "{output}");
            assert!(!output.contains("delete"), "{output}");
            assert!(errors.is_empty(), "{errors:?}");
            assert!(warnings.is_empty(), "{warnings:?}");
            assert!(output.contains("expired"), "{output}");
            assert!(
                output.contains("The next acquirer takes over and increments the fencing sequence"),
                "{output}"
            );
        }
    }

    #[test]
    fn standalone_ai_detection_requires_word_boundaries() {
        let ai_upper: String = ['A', 'I'].into_iter().collect();
        let ai_lower: String = ['a', 'i'].into_iter().collect();

        assert!(contains_standalone_ai(&format!("{ai_upper} policy")));
        assert!(contains_standalone_ai(&format!("this is {ai_lower}.")));
        assert!(!contains_standalone_ai("said"));
        assert!(!contains_standalone_ai("rail"));
    }

    #[test]
    fn banned_term_scan_finds_vendor_tokens_case_insensitively() {
        let ai_title: String = ['A', 'I'].into_iter().collect();
        let ai_lower: String = ['a', 'i'].into_iter().collect();
        let vendor = format!("Open{ai_title}");
        let model = ["g", "Pt"].concat();
        let openai_lower = format!("open{ai_lower}");
        let gpt_lower = ["g", "pt"].concat();

        let hits = scan_text_for_banned_terms(&format!("{vendor} and {model} are forbidden."));
        assert!(hits.iter().any(|hit| hit.contains(&openai_lower)));
        assert!(hits.iter().any(|hit| hit.contains(&gpt_lower)));
    }

    #[test]
    fn banned_term_scan_avoids_substring_false_positives() {
        let tag_word = ["ta", "gp", "tr"].concat();
        let hits = scan_text_for_banned_terms(&format!("dependency name: {tag_word}"));
        assert!(hits.is_empty());
    }

    #[test]
    fn summary_link_parser_extracts_md_links() {
        let summary = "- [Intro](./intro.md)\n- [API](reference/api.md)\n";
        let links = extract_summary_links(summary);
        assert_eq!(
            links,
            vec!["./intro.md".to_string(), "reference/api.md".to_string()]
        );
    }

    #[test]
    fn forbidden_path_markers_include_removed_evidence_tree() {
        let markers = forbidden_path_markers();
        let catalog_evidence = format!("{}/{}/{}/", "docs", "catalog-metastore", "evidence");
        let plans = format!("{}/{}/", "docs", "plans");
        let release_evidence = format!("{}_{}/", "release", "evidence");
        assert!(
            markers.iter().any(|marker| marker == &catalog_evidence),
            "expected removed catalog evidence tree to be blocked"
        );
        assert!(
            markers.iter().any(|marker| marker == &plans),
            "expected removed planning tree to be blocked"
        );
        assert!(
            markers.iter().any(|marker| marker == &release_evidence),
            "expected removed release evidence tree to be blocked"
        );
    }

    #[test]
    fn forbidden_path_marker_scan_includes_plan_sources() {
        let plan_path = format!(
            "{}/{}/2026-05-08-catalog-product-surface-execution.md",
            "docs", "plans"
        );
        assert!(scans_forbidden_path_markers(&plan_path));
        assert!(scans_forbidden_path_markers(
            "docs/guide/src/reference/system-catalog.md"
        ));
    }

    #[test]
    fn forbidden_path_marker_exception_allows_only_plan_marker_in_plan_sources() {
        let plan_path = format!(
            "{}/{}/2026-05-08-catalog-product-surface-execution.md",
            "docs", "plans"
        );
        let plans_marker = format!("{}/{}/", "docs", "plans");
        let release_evidence_marker = format!("{}_{}/", "release", "evidence");
        let catalog_evidence_marker = format!("{}/{}/{}/", "docs", "catalog-metastore", "evidence");

        assert!(is_allowed_forbidden_path_marker(&plan_path, &plans_marker));
        assert!(!is_allowed_forbidden_path_marker(
            &plan_path,
            &release_evidence_marker
        ));
        assert!(!is_allowed_forbidden_path_marker(
            &plan_path,
            &catalog_evidence_marker
        ));
        assert!(!is_allowed_forbidden_path_marker(
            "docs/guide/src/reference/system-catalog.md",
            &plans_marker
        ));
    }

    /// The job shape `check_security_audit_jobs` accepts, reduced to the keys
    /// it reads. Each negative test below breaks exactly one rule.
    const SECURITY_AUDIT_FIXTURE: &str = r#"
on:
  schedule:
    - cron: "0 3 * * *"
  workflow_dispatch:
permissions:
  contents: read
jobs:
  cargo-deny-advisories:
    steps:
      - run: cargo deny check advisories --hide-inclusion-graph
  advisory-exceptions:
    outputs:
      upcoming_lapses: ${{ steps.lifecycle.outputs.upcoming_lapses }}
    steps:
      - id: lifecycle
        run: python3 .github/scripts/check_advisory_exceptions.py --check-expiry --warn-within-days 14
  cargo-deny-policy:
    steps:
      - run: cargo deny check bans licenses sources --hide-inclusion-graph
  python-audit:
    steps:
      - run: uv run --locked --extra dev --with "pip-audit==${PIP_AUDIT_VERSION}" pip-audit
  audit-status:
    name: Security Audit Status
    if: ${{ always() }}
    needs: [cargo-deny-advisories, advisory-exceptions, cargo-deny-policy, python-audit]
    permissions:
      contents: read
    steps:
      - run: echo summary
        env:
          AUDIT_RESULTS: >-
            cargo-deny-advisories=${{ needs.cargo-deny-advisories.result }}
            advisory-exceptions=${{ needs.advisory-exceptions.result }}
            cargo-deny-policy=${{ needs.cargo-deny-policy.result }}
            python-audit=${{ needs.python-audit.result }}
  audit-alert:
    name: Security Audit Alert
    if: ${{ !cancelled() && github.ref == 'refs/heads/main' && (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') }}
    needs: [cargo-deny-advisories, advisory-exceptions, cargo-deny-policy, python-audit]
    permissions:
      contents: read
      issues: write
    concurrency:
      group: security-audit-alert
      cancel-in-progress: false
    steps:
      - uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd # v6.0.2
        with:
          persist-credentials: false
      - run: python3 .github/scripts/security_audit_alert.py
        env:
          GH_TOKEN: ${{ github.token }}
          AUDIT_RESULTS: >-
            cargo-deny-advisories=${{ needs.cargo-deny-advisories.result }}
            advisory-exceptions=${{ needs.advisory-exceptions.result }}
            cargo-deny-policy=${{ needs.cargo-deny-policy.result }}
            python-audit=${{ needs.python-audit.result }}
          UPCOMING_LAPSES: ${{ needs.advisory-exceptions.outputs.upcoming_lapses }}
"#;

    const CI_EXCEPTION_LANES_FIXTURE: &str = r#"
jobs:
  release-tag-discipline:
    name: Release Tag Discipline
    steps:
      - run: bash tools/check-release-tag-discipline.sh --tag "${GITHUB_REF_NAME}"
      - name: Release carries no lapsed advisory exceptions
        if: ${{ !cancelled() }}
        run: python3 .github/scripts/check_advisory_exceptions.py --check-expiry
  deny-advisories:
    steps:
      - run: cargo deny check advisories
      - name: Advisory exceptions are tracked
        if: ${{ !cancelled() }}
        run: |
          python3 -m unittest discover --start-directory .github/scripts --pattern 'test_*.py'
          python3 .github/scripts/check_advisory_exceptions.py --warn-within-days 14
"#;

    fn security_audit_errors(workflow: &str) -> Vec<String> {
        let mut errors = Vec::new();
        check_security_audit_jobs(workflow, &mut errors);
        errors
    }

    fn exception_lane_errors(ci: &str) -> Vec<String> {
        let mut errors = Vec::new();
        check_advisory_exception_lanes(ci, &mut errors);
        errors
    }

    /// Apply one edit to a fixture, failing loudly if the edit no longer matches.
    fn mutate(fixture: &str, from: &str, to: &str) -> String {
        assert!(
            fixture.contains(from),
            "fixture no longer contains {from:?}"
        );
        fixture.replacen(from, to, 1)
    }

    fn assert_reported(errors: &[String], needle: &str) {
        assert!(
            errors.iter().any(|error| error.contains(needle)),
            "expected an error containing {needle:?}, got {errors:#?}"
        );
    }

    #[test]
    fn security_audit_fixture_satisfies_the_job_rules() {
        assert_eq!(
            security_audit_errors(SECURITY_AUDIT_FIXTURE),
            Vec::<String>::new()
        );
    }

    #[test]
    fn security_audit_check_jobs_must_stay_independent() {
        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "  cargo-deny-policy:\n    steps:",
            "  cargo-deny-policy:\n    needs: cargo-deny-advisories\n    steps:",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "check job `cargo-deny-policy` must not depend on another job",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "  cargo-deny-policy:\n    steps:\n      - run: cargo deny check bans licenses sources --hide-inclusion-graph\n",
            "",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "missing check job `cargo-deny-policy`",
        );
    }

    #[test]
    fn security_audit_rejects_write_permissions_outside_the_alert_job() {
        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "permissions:\n  contents: read\njobs:",
            "permissions:\n  contents: read\n  issues: write\njobs:",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "workflow-level permissions must be exactly contents: read",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "      contents: read\n    steps:\n      - run: echo summary",
            "      contents: read\n      issues: write\n    steps:\n      - run: echo summary",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "only `audit-alert` may hold a write permission; `audit-status`",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "  python-audit:\n    steps:",
            "  python-audit:\n    permissions: write-all\n    steps:",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "only `audit-alert` may hold a write permission; `python-audit`",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "      issues: write\n    concurrency:",
            "      issues: write\n      pull-requests: write\n    concurrency:",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "`audit-alert` permissions must be exactly contents: read, issues: write",
        );
    }

    #[test]
    fn security_audit_status_must_report_every_check() {
        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "if: ${{ always() }}",
            "if: ${{ success() }}",
        );
        assert_reported(&security_audit_errors(&workflow), "always()");

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "    needs: [cargo-deny-advisories, advisory-exceptions, cargo-deny-policy, python-audit]\n    permissions:\n      contents: read\n    steps:",
            "    needs: [cargo-deny-advisories, python-audit]\n    permissions:\n      contents: read\n    steps:",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "`audit-status` must need `advisory-exceptions`",
        );
    }

    #[test]
    fn security_audit_alert_must_stay_on_main_and_off_pull_requests() {
        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            " && github.ref == 'refs/heads/main'",
            "",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "github.ref == 'refs/heads/main'",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "    if: ${{ !cancelled() && github.ref == 'refs/heads/main' && (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') }}\n",
            "    if: !cancelled()\n",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "`audit-alert` must declare its guard as a ${{ ... }} expression",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "persist-credentials: false",
            "persist-credentials: true",
        );
        assert_reported(&security_audit_errors(&workflow), "persist-credentials");

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "    concurrency:\n      group: security-audit-alert\n      cancel-in-progress: false\n",
            "",
        );
        assert_reported(&security_audit_errors(&workflow), "concurrency");
    }

    #[test]
    fn security_audit_alert_interpolates_only_results_and_run_identity() {
        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "          GH_TOKEN: ${{ github.token }}\n",
            "          GH_TOKEN: ${{ github.token }}\n          HEAD: ${{ github.event.head_commit.message }}\n",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "interpolates `github.event.head_commit.message`",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "      - run: python3 .github/scripts/security_audit_alert.py\n",
            "      - run: python3 .github/scripts/security_audit_alert.py --title '${{ github.event.inputs.title }}'\n",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "`audit-alert` run scripts must not interpolate expressions",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "            python-audit=${{ needs.python-audit.result }}\n          UPCOMING_LAPSES:",
            "          UPCOMING_LAPSES:",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "`audit-alert` AUDIT_RESULTS must name `python-audit=${{ needs.python-audit.result }}`",
        );
    }

    #[test]
    fn security_audit_alert_receives_the_pre_lapse_warning_list() {
        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "          UPCOMING_LAPSES: ${{ needs.advisory-exceptions.outputs.upcoming_lapses }}\n",
            "",
        );
        assert_reported(&security_audit_errors(&workflow), "UPCOMING_LAPSES");

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "    outputs:\n      upcoming_lapses: ${{ steps.lifecycle.outputs.upcoming_lapses }}\n",
            "",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "`advisory-exceptions` must export `upcoming_lapses`",
        );

        let workflow = mutate(
            SECURITY_AUDIT_FIXTURE,
            "--check-expiry --warn-within-days 14",
            "--check-expiry",
        );
        assert_reported(
            &security_audit_errors(&workflow),
            "check_advisory_exceptions.py --check-expiry --warn-within-days",
        );
    }

    #[test]
    fn exception_lane_fixture_satisfies_the_lane_rules() {
        assert_eq!(
            exception_lane_errors(CI_EXCEPTION_LANES_FIXTURE),
            Vec::<String>::new()
        );
    }

    #[test]
    fn release_tags_must_fail_on_lapsed_exceptions() {
        let ci = mutate(
            CI_EXCEPTION_LANES_FIXTURE,
            "        run: python3 .github/scripts/check_advisory_exceptions.py --check-expiry\n",
            "        run: echo skipped\n",
        );
        assert_reported(
            &exception_lane_errors(&ci),
            "`release-tag-discipline` must run `python3 .github/scripts/check_advisory_exceptions.py --check-expiry`",
        );
    }

    #[test]
    fn pull_requests_warn_on_review_dates_and_never_fail_on_them() {
        let ci = mutate(
            CI_EXCEPTION_LANES_FIXTURE,
            "check_advisory_exceptions.py --warn-within-days 14",
            "check_advisory_exceptions.py --check-expiry --warn-within-days 14",
        );
        assert_reported(
            &exception_lane_errors(&ci),
            "`deny-advisories` must not fail pull requests on review dates",
        );

        let ci = mutate(
            CI_EXCEPTION_LANES_FIXTURE,
            "check_advisory_exceptions.py --warn-within-days 14",
            "check_advisory_exceptions.py",
        );
        assert_reported(&exception_lane_errors(&ci), "--warn-within-days");

        let ci = mutate(
            CI_EXCEPTION_LANES_FIXTURE,
            "      - name: Advisory exceptions are tracked\n        if: ${{ !cancelled() }}\n",
            "      - name: Advisory exceptions are tracked\n",
        );
        assert_reported(&exception_lane_errors(&ci), "${{ !cancelled() }}");
    }

    #[test]
    fn proto_denylist_allows_only_legacy_doc_golden_fixture() {
        assert!(is_allowed_proto_denylist_hit(
            "crates/arco-proto/tests/golden_fixtures.rs",
            "arco.v1"
        ));
        assert!(!is_allowed_proto_denylist_hit(
            "crates/arco-proto/tests/golden_fixtures.rs",
            "payload_json"
        ));
        assert!(!is_allowed_proto_denylist_hit(
            "crates/arco-catalog/src/lib.rs",
            "arco.v1"
        ));
    }
}
