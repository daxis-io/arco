//! Binary dispatch before server configuration or provider access.

use std::process::Command;

#[test]
fn cutover_eligibility_requires_trusted_activation() -> std::io::Result<()> {
    let binary = env!("CARGO_BIN_EXE_arco-api");
    let run = |args: &[&str]| {
        Command::new(binary)
            .args(args)
            .env("ARCO_STORAGE_BUCKET", "invalid://no-provider")
            .env("ARCO_JWT_ISSUER", "private-issuer")
            .output()
    };
    let help = run(&["authz-readiness", "--help"])?;
    assert!(help.status.success());
    assert!(
        String::from_utf8_lossy(&help.stdout).contains("--cutover-eligibility TENANT WORKSPACE")
    );

    let refused = run(&["authz-readiness", "--cutover-eligibility", "fixture", "ws"])?;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    let err = String::from_utf8_lossy(&refused.stderr);
    assert!(err.contains("cutover_platform_activation_unproven"));
    assert!(!err.contains("private-issuer"));

    for args in [
        vec![
            "authz-readiness",
            "--cutover-eligibility",
            "fixture",
            "ws",
            "--metastore",
            "named",
        ],
        vec!["authz-readiness", "--eligible", "fixture", "ws"],
    ] {
        let invalid = run(&args)?;
        assert!(!invalid.status.success() && invalid.stdout.is_empty());
        assert!(String::from_utf8_lossy(&invalid.stderr).contains("usage:"));
    }
    let cutover = run(&["authz-cutover", "--activate-protocol"])?;
    assert!(!cutover.status.success() && cutover.stdout.is_empty());
    assert!(String::from_utf8_lossy(&cutover.stderr).contains("authz-cutover is unavailable"));
    Ok(())
}
