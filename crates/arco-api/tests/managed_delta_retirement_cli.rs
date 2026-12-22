//! Command contract of the managed Delta retirement report, without a storage provider.

use std::process::{Command, Output};

const EVENT: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

fn run(args: &[&str]) -> std::io::Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_arco-api"))
        .arg("managed-delta-retirement-evidence")
        .args(args)
        .env_clear()
        .env("ARCO_ENVIRONMENT", "dev")
        .env("ARCO_API_PUBLIC", "false")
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
