//! Command contract of the managed Delta retirement report, without a storage provider.

use std::process::{Command, Output};

const EVENT: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

const SENTINEL: &str = "sentinel-9f2c";

fn run(args: &[&str]) -> std::io::Result<Output> {
    run_with(args, &[])
}

fn run_with(args: &[&str], environment: &[(&str, &str)]) -> std::io::Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_arco-api"))
        .arg("managed-delta-retirement-evidence")
        .args(args)
        .env_clear()
        .env("ARCO_ENVIRONMENT", "dev")
        .env("ARCO_API_PUBLIC", "false")
        .envs(environment.iter().copied())
        .output()
}

#[test]
fn help_states_that_success_is_not_eligibility() -> std::io::Result<()> {
    let help = run(&["--help"])?;
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    for expected in ["TENANT WORKSPACE DROP_EVENT_ID", "never eligibility"] {
        assert!(help.contains(expected), "{help}");
    }
    Ok(())
}

#[test]
fn refusals_exit_nonzero_with_empty_stdout() -> std::io::Result<()> {
    for (args, expected) in [
        (vec!["tenant", "workspace"], "usage:"),
        (vec!["tenant", "workspace", EVENT, "--delete"], "usage:"),
        (vec!["--tenant", "workspace", EVENT], "usage:"),
        (vec!["tenant", "workspace", "table-name"], "DROP_EVENT_ID"),
        (
            vec!["tenant", "workspace", "01arz3ndektsv4rrffq69g5fav"],
            "DROP_EVENT_ID",
        ),
        (vec!["tenant", "workspace", EVENT], "ARCO_STORAGE_BUCKET"),
    ] {
        let output = run(&args)?;
        assert!(!output.status.success(), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{args:?}: {error}");
    }
    Ok(())
}

#[test]
fn malformed_configuration_is_reported_without_its_value() -> std::io::Result<()> {
    let key_path = format!("/{SENTINEL}/key.pem");
    let bucket = format!("{SENTINEL}://catalog");
    let root = format!("s3://{SENTINEL}");
    let tenant = format!("{SENTINEL}/../other");
    let args = ["tenant", "workspace", EVENT];
    let scope = [tenant.as_str(), "workspace", EVENT];
    let storage = |bucket, root| {
        vec![
            ("ARCO_STORAGE_BUCKET", bucket),
            ("ARCO_MANAGED_DELTA_ROOT", root),
        ]
    };
    for (args, environment, stage) in [
        (
            &args,
            vec![("ARCO_ENVIRONMENT", SENTINEL)],
            "API environment configuration",
        ),
        (
            &args,
            vec![("ARCO_JWT_PUBLIC_KEY_PATH", key_path.as_str())],
            "API environment configuration",
        ),
        (&scope, vec![], "TENANT and WORKSPACE scope"),
        (
            &args,
            storage(bucket.as_str(), "s3://analytics/managed"),
            "ARCO_STORAGE_BUCKET",
        ),
        (
            &args,
            storage("s3://catalog", root.as_str()),
            "ARCO_MANAGED_DELTA_ROOT",
        ),
    ] {
        let output = run_with(args, &environment)?;
        assert!(!output.status.success(), "{stage}");
        assert!(output.stdout.is_empty(), "{stage}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(stage), "{stage}: {error}");
        assert!(error.contains("details withheld"), "{stage}: {error}");
        assert!(!error.contains(SENTINEL), "{stage}: {error}");
    }
    Ok(())
}
