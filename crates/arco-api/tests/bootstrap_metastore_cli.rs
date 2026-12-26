//! ADR-045 P3b CLI validation without contacting a storage provider.

use std::process::Command;

#[test]
fn bootstrap_help_and_invalid_requests_exit_before_storage() -> std::io::Result<()> {
    let binary = env!("CARGO_BIN_EXE_arco-api");
    let help = Command::new(binary)
        .args(["bootstrap-metastore", "--help"])
        .output()?;
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    for value in [
        "--config",
        "--principal",
        "--recover-orphaned-slot",
        "--accept-forward-only",
        "forward-only",
    ] {
        assert!(help.contains(value), "{help}");
    }
    for (args, expected) in [
        (
            vec!["tenant", "workspace", "op", "--recover"],
            "--principal is required",
        ),
        (
            vec![
                "tenant",
                "workspace",
                "op",
                "--principal",
                "admin",
                "--recover-orphaned-slot",
            ],
            "--accept-forward-only",
        ),
        (
            vec![
                "tenant",
                "workspace",
                "op",
                "--principal",
                "admin",
                "--recover",
                "--recover-orphaned-slot",
            ],
            "mutually exclusive",
        ),
        (
            vec![
                "tenant",
                "workspace",
                "op",
                "--principal",
                "admin",
                "--identity-manifest",
                "manifest",
            ],
            "both --identity-manifest",
        ),
        (
            vec!["tenant", "workspace", "op", "--principal", "admin"],
            "--issuer and --principal-claim",
        ),
        (
            vec![
                "tenant",
                "workspace",
                "op",
                "--principal",
                "admin",
                "--issuer",
                "https://fixture.invalid",
                "--principal-claim",
                "sub",
            ],
            "ARCO_STORAGE_BUCKET",
        ),
    ] {
        let output = Command::new(binary)
            .arg("bootstrap-metastore")
            .args(args)
            .env_remove("ARCO_STORAGE_BUCKET")
            .output()?;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{error}");
    }
    Ok(())
}
