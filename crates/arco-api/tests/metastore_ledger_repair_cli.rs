//! Operator-visible CLI surface of ADR-045 P3a.
use std::process::Command;

#[test]
fn repair_help_and_unavailable_admin_commands_identify_their_phase() -> std::io::Result<()> {
    let binary = env!("CARGO_BIN_EXE_arco-api");
    let help = Command::new(binary)
        .args(["metastore-ledger-repair", "--help"])
        .output()?;
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    for expected in [
        "--metastore ID",
        "requires an active protocol record",
        "P3d cutover",
        "P3b bootstrap",
        "self-declared audit label",
    ] {
        assert!(help.contains(expected), "{help}");
    }
    let output = Command::new(binary)
        .args(["authz-cutover", "--activate-protocol"])
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("P3d cutover"));
    Ok(())
}
