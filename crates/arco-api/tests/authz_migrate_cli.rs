//! Binary boundary for offline ADR-045 planning.

use std::process::Command;

#[test]
fn authz_migrate_plan_dispatches_before_server_configuration_and_rejects_mutations()
-> std::io::Result<()> {
    let binary = env!("CARGO_BIN_EXE_arco-api");
    let help = Command::new(binary)
        .args(["authz-migrate", "--help"])
        .env_remove("ARCO_STORAGE_BUCKET")
        .output()?;
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("authz-migrate --plan"));
    let plan = Command::new(binary)
        .args([
            "authz-migrate",
            "--plan",
            "fixture",
            "ws",
            "--authority",
            "legacy",
        ])
        .env_remove("ARCO_STORAGE_BUCKET")
        .output()?;
    assert!(!plan.status.success());
    assert!(
        String::from_utf8_lossy(&plan.stderr).contains("planning requires ARCO_STORAGE_BUCKET")
    );
    assert!(plan.stdout.is_empty());
    for action in ["--apply", "--verify"] {
        let refused = Command::new(binary)
            .args([
                "authz-migrate",
                action,
                "fixture",
                "ws",
                "--authority",
                "legacy",
            ])
            .env_remove("ARCO_STORAGE_BUCKET")
            .output()?;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("only --plan is supported"));
    }
    Ok(())
}
