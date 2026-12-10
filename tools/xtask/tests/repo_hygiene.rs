use std::fs;
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

// Built by concatenation so this test file does not trip the hygiene check's
// own forbidden-path-marker scan when it runs over the real repository.
fn plans_dir() -> String {
    format!("{}/{}", "docs", "plans")
}

fn spec_dir() -> String {
    format!("{}/{}", "docs", "spec")
}

#[test]
fn dangling_doc_references_are_rejected() {
    let workspace = TempDir::new().expect("create temporary workspace");
    let plans = plans_dir();
    let spec = spec_dir();

    write_minimal_hygiene_workspace(workspace.path());
    fs::write(
        workspace.path().join(&spec).join("present-contract.md"),
        "# Present Contract\n\nThis contract exists.\n",
    )
    .expect("write present spec contract");

    let landed_plan = format!(
        "# Landed Plan\n\n\
         Cited roadmap: `{plans}/2026-06-27-missing-roadmap.md` (absent).\n\n\
         Cited contract: [contract]({spec}/missing-contract.md) (absent).\n\n\
         Cited upstream copy: https://example.com/{plans}/ignored-remote-plan.md\n\n\
         Cited existing contract: `{spec}/present-contract.md`.\n"
    );
    fs::write(
        workspace
            .path()
            .join(&plans)
            .join("2026-07-05-landed-plan.md"),
        landed_plan,
    )
    .expect("write landed plan");

    let (success, output_text) = run_repo_hygiene_check_fatal(workspace.path());

    assert!(
        !success,
        "dangling doc references should fail repo-hygiene-check:\n{output_text}"
    );
    assert!(
        output_text.contains(&format!(
            "dangling doc reference '{plans}/2026-06-27-missing-roadmap.md'"
        )),
        "failure should list the missing plan citation:\n{output_text}"
    );
    assert!(
        output_text.contains(&format!(
            "dangling doc reference '{spec}/missing-contract.md'"
        )),
        "failure should list the missing spec citation:\n{output_text}"
    );
    assert!(
        !output_text.contains("ignored-remote-plan.md"),
        "URL citations must not be flagged:\n{output_text}"
    );
    assert!(
        !output_text.contains(&format!(
            "dangling doc reference '{spec}/present-contract.md'"
        )),
        "citations of existing files must not be flagged:\n{output_text}"
    );
}

#[test]
fn resolvable_doc_references_pass() {
    let workspace = TempDir::new().expect("create temporary workspace");
    let plans = plans_dir();
    let spec = spec_dir();

    write_minimal_hygiene_workspace(workspace.path());
    fs::write(
        workspace
            .path()
            .join(&plans)
            .join("2026-06-27-existing-roadmap.md"),
        "# Existing Roadmap\n",
    )
    .expect("write existing roadmap");
    fs::write(
        workspace.path().join(&spec).join("present-contract.md"),
        "# Present Contract\n",
    )
    .expect("write present spec contract");
    fs::create_dir_all(workspace.path().join(&spec).join("contracts"))
        .expect("create spec contracts directory");
    fs::write(
        workspace
            .path()
            .join(&spec)
            .join("contracts")
            .join("token-shapes.md"),
        "# Token Shapes\n",
    )
    .expect("write nested spec contract");

    let landed_plan = format!(
        "# Landed Plan\n\n\
         Cited roadmap: `{plans}/2026-06-27-existing-roadmap.md`.\n\n\
         Cited contract: [contract]({spec}/present-contract.md).\n\n\
         Cited contract directory: `{spec}/contracts`.\n"
    );
    fs::write(
        workspace
            .path()
            .join(&plans)
            .join("2026-07-05-landed-plan.md"),
        landed_plan,
    )
    .expect("write landed plan");

    let (success, output_text) = run_repo_hygiene_check(workspace.path());

    assert!(
        success,
        "resolvable doc references should pass repo-hygiene-check:\n{output_text}"
    );
}

#[test]
fn dangling_doc_references_warn_without_failing_by_default() {
    let workspace = TempDir::new().expect("create temporary workspace");
    let plans = plans_dir();

    write_minimal_hygiene_workspace(workspace.path());
    let landed_plan = format!(
        "# Landed Plan\n\n\
         Cited roadmap: `{plans}/2026-06-27-missing-roadmap.md` (absent).\n"
    );
    fs::write(
        workspace
            .path()
            .join(&plans)
            .join("2026-07-05-landed-plan.md"),
        landed_plan,
    )
    .expect("write landed plan");

    let (success, output_text) = run_repo_hygiene_check(workspace.path());

    assert!(
        success,
        "dangling doc references must be warn-only until the branches that add \
         the cited documents land:\n{output_text}"
    );
    assert!(
        output_text.contains(&format!(
            "dangling doc reference '{plans}/2026-06-27-missing-roadmap.md'"
        )),
        "the warning must still name every dangling citation:\n{output_text}"
    );
    assert!(
        output_text.contains("ARCO_HYGIENE_DANGLING_FATAL"),
        "the warning must document how to make the check fatal:\n{output_text}"
    );
}

#[test]
fn fenced_blocks_templates_and_deletion_records_are_not_citations() {
    let workspace = TempDir::new().expect("create temporary workspace");
    let plans = plans_dir();

    write_minimal_hygiene_workspace(workspace.path());
    let landed_plan = format!(
        "# Landed Plan\n\n\
         ## Integration baseline\n\n\
         ```text\n\
         HEAD: 0000000000000000000000000000000000000000\n\
         status: D {plans}/2026-06-27-fenced-deleted-plan.md\n\
         ```\n\n\
         - Root checkout observed before worktree creation: `[ahead 1, behind 2]`\n  \
         with tracked deletion\n  \
         `{plans}/2026-06-27-wrapped-deleted-plan.md`; root was\n  \
         not modified.\n\n\
         - Deletion on one line: with tracked deletion \
         `{plans}/2026-06-27-inline-deleted-plan.md`.\n\n\
         Child plans are named `{plans}/YYYY-MM-DD-<slice-name>.md`.\n"
    );
    fs::write(
        workspace
            .path()
            .join(&plans)
            .join("2026-07-15-landed-plan.md"),
        landed_plan,
    )
    .expect("write landed plan");

    let (success, output_text) = run_repo_hygiene_check_fatal(workspace.path());

    assert!(
        success,
        "fenced blocks, deletion records, and naming templates must not be \
         treated as citations:\n{output_text}"
    );
    for absent in [
        "fenced-deleted-plan.md",
        "wrapped-deleted-plan.md",
        "inline-deleted-plan.md",
        "YYYY-MM-DD",
    ] {
        assert!(
            !output_text.contains(absent),
            "'{absent}' must not be reported as a dangling reference:\n{output_text}"
        );
    }
}

#[test]
fn citations_after_a_fenced_block_are_still_checked() {
    let workspace = TempDir::new().expect("create temporary workspace");
    let plans = plans_dir();

    write_minimal_hygiene_workspace(workspace.path());
    let landed_plan = format!(
        "# Landed Plan\n\n\
         ```text\n\
         status: D {plans}/2026-06-27-fenced-deleted-plan.md\n\
         ```\n\n\
         Cited roadmap: `{plans}/2026-06-27-missing-roadmap.md`.\n"
    );
    fs::write(
        workspace
            .path()
            .join(&plans)
            .join("2026-07-15-landed-plan.md"),
        landed_plan,
    )
    .expect("write landed plan");

    let (success, output_text) = run_repo_hygiene_check_fatal(workspace.path());

    assert!(
        !success,
        "closing a fence must re-enable citation scanning:\n{output_text}"
    );
    assert!(
        output_text.contains("2026-06-27-missing-roadmap.md"),
        "the citation after the fence must still be flagged:\n{output_text}"
    );
    assert!(
        !output_text.contains("fenced-deleted-plan.md"),
        "the fenced deletion record must stay unflagged:\n{output_text}"
    );
}

#[test]
fn tracked_infrastructure_files_are_rejected() {
    let workspace = TempDir::new().expect("create temporary workspace");
    write_minimal_hygiene_workspace(workspace.path());

    let infrastructure = [
        "infra/README.md",
        "deploy/main.tf",
        "deploy/environments/prod.tfvars",
        "deploy/environments/dev.tfvars.example",
        "deploy/terraform.tfstate",
        "deploy/terraform.tfstate.backup",
        "deploy/.terraform.lock.hcl",
        "ci/cloudbuild.yaml",
        "cloudbuild-release.yml",
    ];
    for path in infrastructure {
        write_workspace_file(workspace.path(), path, "placeholder\n");
    }
    // Look-alikes that are not infrastructure code must stay allowed.
    for path in [
        "docs/infra-notes.md",
        "src/terraform_names.rs",
        "notes/cloudbuild.md",
    ] {
        write_workspace_file(workspace.path(), path, "placeholder\n");
    }

    let (success, output_text) = run_repo_hygiene_check(workspace.path());

    assert!(
        !success,
        "tracked infrastructure files must fail repo-hygiene-check:\n{output_text}"
    );
    for path in infrastructure {
        assert!(
            output_text.contains(&format!("{path}: tracked infrastructure file")),
            "failure should name {path}:\n{output_text}"
        );
    }
    for path in [
        "docs/infra-notes.md",
        "src/terraform_names.rs",
        "notes/cloudbuild.md",
    ] {
        assert!(
            !output_text.contains(&format!("{path}: tracked infrastructure file")),
            "{path} is not infrastructure code:\n{output_text}"
        );
    }
}

#[test]
fn credentialed_workflow_wiring_is_rejected() {
    let workspace = TempDir::new().expect("create temporary workspace");
    write_minimal_hygiene_workspace(workspace.path());
    write_workspace_file(
        workspace.path(),
        ".github/workflows/live.yml",
        "name: Live\n\
         on: workflow_dispatch\n\
         permissions:\n  \
           contents: read\n  \
           id-token: write\n\
         jobs:\n  \
           live:\n    \
             runs-on: ubuntu-24.04\n    \
             environment: production\n    \
             steps:\n      \
               - run: ./probe.sh\n        \
                 env:\n          \
                   BUCKET: ${{ vars.TEST_BUCKET }}\n          \
                   KEY: ${{ secrets.CLOUD_KEY }}\n          \
                   ALL: ${{ toJSON(secrets) }}\n          \
                   INDEXED: ${{ secrets['OTHER_KEY'] }}\n  \
           reuse:\n    \
             uses: ./.github/workflows/reusable.yml\n    \
             secrets: inherit\n",
    );
    write_workspace_file(
        workspace.path(),
        ".github/workflows/broad.yaml",
        "name: Broad\non: push\npermissions: write-all\njobs: {}\n",
    );

    let (success, output_text) = run_repo_hygiene_check(workspace.path());

    assert!(
        !success,
        "credentialed workflow wiring must fail repo-hygiene-check:\n{output_text}"
    );
    for expected in [
        ".github/workflows/live.yml:5: requests id-token: write",
        ".github/workflows/live.yml:9: declares a deployment environment",
        ".github/workflows/live.yml:13: reads repository variable `vars.TEST_BUCKET`",
        ".github/workflows/live.yml:14: reads secret `secrets.CLOUD_KEY`",
        ".github/workflows/live.yml:15: reads the secrets context",
        ".github/workflows/live.yml:16: reads the secrets context",
        ".github/workflows/live.yml:19: passes secrets to another workflow",
        ".github/workflows/broad.yaml:3: requests id-token: write",
    ] {
        assert!(
            output_text.contains(expected),
            "failure should report `{expected}`:\n{output_text}"
        );
    }
}

#[test]
fn allowlisted_workflow_credentials_pass() {
    let workspace = TempDir::new().expect("create temporary workspace");
    write_minimal_hygiene_workspace(workspace.path());
    write_workspace_file(
        workspace.path(),
        ".github/workflows/ci.yml",
        "name: CI\n\
         on: push\n\
         # The repository's own token is the one secret workflows may read.\n\
         jobs:\n  \
           build:\n    \
             runs-on: ubuntu-24.04\n    \
             steps:\n      \
               - run: gh api repos/example/example\n        \
                 env:\n          \
                   GH_TOKEN: ${{ github.token }}\n          \
                   GITHUB_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n",
    );
    write_workspace_file(
        workspace.path(),
        ".github/workflows/release-sbom.yml",
        "name: Release SBOM\n\
         on: push\n\
         permissions:\n  \
           contents: write\n  \
           attestations: write\n  \
           id-token: write\n\
         jobs: {}\n",
    );
    write_workspace_file(
        workspace.path(),
        ".github/workflows/security-audit.yml",
        "name: Security Audit\n\
         on: schedule\n\
         jobs:\n  \
           alert:\n    \
             runs-on: ubuntu-24.04\n    \
             steps:\n      \
               - run: python3 alert.py\n        \
                 env:\n          \
                   ASSIGNEE: ${{ vars.SECURITY_AUDIT_ASSIGNEE }}\n",
    );

    let (success, output_text) = run_repo_hygiene_check(workspace.path());

    assert!(
        success,
        "GITHUB_TOKEN, the release attestation id-token and the security-audit \
         assignee variable are allowlisted:\n{output_text}"
    );
}

#[test]
fn workflow_allowlist_is_scoped_to_its_workflow() {
    let workspace = TempDir::new().expect("create temporary workspace");
    write_minimal_hygiene_workspace(workspace.path());
    write_workspace_file(
        workspace.path(),
        ".github/workflows/other.yml",
        "name: Other\n\
         on: push\n\
         permissions:\n  \
           id-token: write\n\
         jobs:\n  \
           alert:\n    \
             runs-on: ubuntu-24.04\n    \
             steps:\n      \
               - run: python3 alert.py\n        \
                 env:\n          \
                   ASSIGNEE: ${{ vars.SECURITY_AUDIT_ASSIGNEE }}\n",
    );

    let (success, output_text) = run_repo_hygiene_check(workspace.path());

    assert!(
        !success,
        "allowlist entries must not apply outside their own workflow:\n{output_text}"
    );
    assert!(
        output_text.contains(".github/workflows/other.yml:4: requests id-token: write"),
        "the release attestation allowance is specific to release-sbom.yml:\n{output_text}"
    );
    assert!(
        output_text.contains(
            ".github/workflows/other.yml:11: reads repository variable `vars.SECURITY_AUDIT_ASSIGNEE`"
        ),
        "the assignee variable allowance is specific to security-audit.yml:\n{output_text}"
    );
}

fn write_workspace_file(workspace: &Path, relative: &str, contents: &str) {
    let path = workspace.join(relative);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent directory");
    }
    fs::write(&path, contents).expect("write workspace file");
}

/// Creates the minimum tracked layout the hygiene check expects: an mdBook
/// summary without links plus empty plan/spec directories.
fn write_minimal_hygiene_workspace(workspace: &Path) {
    fs::create_dir_all(workspace.join("docs/guide/src")).expect("create guide source directory");
    fs::write(workspace.join("docs/guide/src/SUMMARY.md"), "# Summary\n")
        .expect("write mdBook summary");
    fs::create_dir_all(workspace.join(plans_dir())).expect("create plans directory");
    fs::create_dir_all(workspace.join(spec_dir())).expect("create spec directory");
}

/// Runs the check in its shipped (warn-only) dangling-reference mode.
fn run_repo_hygiene_check(workspace: &Path) -> (bool, String) {
    run_hygiene(workspace, false)
}

/// Runs the check with `ARCO_HYGIENE_DANGLING_FATAL=1`, the mode that
/// `DANGLING_DOC_REFERENCES_FATAL` will make the default once the branches
/// carrying the cited design documents land.
fn run_repo_hygiene_check_fatal(workspace: &Path) -> (bool, String) {
    run_hygiene(workspace, true)
}

/// Tracks every workspace file with git (the hygiene check enumerates tracked
/// files with `git ls-files`) and runs `xtask repo-hygiene-check` there.
fn run_hygiene(workspace: &Path, dangling_fatal: bool) -> (bool, String) {
    for args in [["init", "--quiet"], ["add", "--all"]] {
        let status = Command::new("git")
            .args(args)
            .current_dir(workspace)
            .output()
            .expect("run git in temporary workspace");
        assert!(
            status.status.success(),
            "git {args:?} failed:\n{}",
            String::from_utf8_lossy(&status.stderr)
        );
    }

    let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
    command.arg("repo-hygiene-check").current_dir(workspace);
    if dangling_fatal {
        command.env("ARCO_HYGIENE_DANGLING_FATAL", "1");
    } else {
        command.env_remove("ARCO_HYGIENE_DANGLING_FATAL");
    }
    let output = command.output().expect("run xtask repo-hygiene-check");
    let output_text = format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.success(), output_text)
}
