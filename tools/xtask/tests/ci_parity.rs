use std::collections::BTreeMap;
use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use tempfile::TempDir;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

#[test]
fn doctor_uses_repo_root_buf_yaml() {
    let harness = ToolHarness::new().expect("create fake tool harness");

    let output = harness.run_xtask(["doctor"]);

    assert!(
        output.status.success(),
        "xtask doctor should succeed with repo-root buf.yaml:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn doctor_rejects_buf_version_that_differs_from_ci() {
    let harness = ToolHarness::new_with_buf_version("1.62.1").expect("create fake tool harness");

    let output = harness.run_xtask(["doctor"]);
    let output_text = command_output_text(&output);

    assert!(
        !output.status.success(),
        "xtask doctor should fail when local buf differs from CI:\n{output_text}"
    );
    assert!(
        output_text.contains("version mismatch"),
        "expected buf version mismatch to be reported:\n{output_text}"
    );
}

#[test]
fn ci_parity_command_is_registered_and_passes_static_checks() {
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg("ci-parity")
        .current_dir(repo_root())
        .output()
        .expect("run xtask ci-parity");
    let output_text = command_output_text(&output);

    assert!(
        output.status.success(),
        "xtask ci-parity should be a runnable static parity gate:\n{output_text}"
    );
}

#[test]
fn flow_boundary_check_is_registered_and_passes_current_allowlist() {
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg("flow-boundary-check")
        .current_dir(repo_root())
        .output()
        .expect("run xtask flow-boundary-check");
    let output_text = command_output_text(&output);

    assert!(
        output.status.success(),
        "xtask flow-boundary-check should pin API-to-flow contract boundary exceptions:\n{output_text}"
    );
}

#[test]
fn ci_runs_deterministic_user_acceptance_uat_after_merge() {
    let ci = workflow_yaml("ci.yml");

    let acceptance = workflow_job(&ci, "test-user-acceptance");
    assert_eq!(yaml_str(acceptance, "name"), "User Acceptance Tests");
    assert_eq!(
        yaml_str(acceptance, "if"),
        "github.event_name == 'push'",
        "CI should run deterministic local UAT on main and release pushes"
    );

    let runs: Vec<&str> = ci
        .get("jobs")
        .and_then(serde_yaml::Value::as_mapping)
        .expect("CI workflow should define jobs")
        .values()
        .flat_map(job_steps)
        .map(|step| step_run(step).trim())
        .filter(|run| run.contains("run_user_acceptance_pipeline_uat.sh"))
        .collect();
    assert_eq!(
        runs,
        ["scripts/run_user_acceptance_pipeline_uat.sh --deterministic"],
        "exactly one CI step should run the UAT, and run nothing else"
    );
    let (step, setup) = job_steps(acceptance)
        .split_last()
        .expect("the acceptance job should have steps");
    assert_eq!(
        step_run(step).trim(),
        runs[0],
        "the acceptance job should run the UAT after its setup"
    );

    // Pull requests exercise the API job's setup, but not the acceptance job's.
    let api = workflow_job(&ci, "test-api-flow");
    for key in ["runs-on", "env"] {
        assert_eq!(acceptance.get(key), api.get(key), "acceptance job `{key}`");
    }
    let api_setup: Vec<_> = job_steps(api)
        .iter()
        .take_while(|step| !step_run(step).contains("cargo test"))
        .collect();
    // Both jobs should use the event's default revision.
    let checkout = setup
        .first()
        .expect("the acceptance job should start with a checkout");
    let action = yaml_str(checkout, "uses");
    assert!(
        action.starts_with("actions/checkout@"),
        "the acceptance job should start with a checkout, not `{action}`"
    );
    assert!(
        checkout.get("with").is_none(),
        "the acceptance job should check out the whole pushed revision, without inputs"
    );
    assert!(
        checkout.get("if").is_none(),
        "the acceptance job must not skip its checkout"
    );
    assert_eq!(
        setup.iter().collect::<Vec<_>>(),
        api_setup,
        "the acceptance job should have the API job's checkout and setup steps, in order"
    );

    for value in [acceptance, step] {
        assert!(
            value.get("continue-on-error").is_none(),
            "a UAT failure must fail the acceptance job"
        );
    }
    assert!(
        step.get("if").is_none(),
        "the acceptance job must not skip its UAT step"
    );
}

#[test]
fn core_workspace_and_qualifications_run_independently() {
    let ci = workflow_yaml("ci.yml");
    let core = workflow_job(&ci, "test-core");
    let qualifications = workflow_job(&ci, "test-core-qualifications");
    for job in [core, qualifications] {
        assert!(job_needs(job).is_empty());
        assert!(job.get("if").is_none());
        assert!(job.get("continue-on-error").is_none());
    }
    let (workspace, setup) = job_steps(core).split_last().expect("core workspace suite");
    assert_eq!(
        step_run(workspace),
        concat!(
            "cargo test --workspace --all-features --exclude arco-flow --exclude arco-api ",
            r#"--config 'profile.test.package."sha2@0.10".opt-level=3'"#
        )
    );
    assert!(workspace.get("if").is_none());
    assert!(workspace.get("continue-on-error").is_none());
    let checkout = setup.first().expect("core checkout");
    assert!(yaml_str(checkout, "uses").starts_with("actions/checkout@"));
    assert!(
        checkout.get("with").is_none(),
        "use the default CI revision"
    );
    let cache = setup.last().expect("core dependency cache");
    assert!(yaml_str(cache, "uses").starts_with("Swatinem/rust-cache@"));
    let inputs = cache.get("with").expect("core cache inputs");
    assert_eq!(yaml_str(inputs, "shared-key"), "test-core");
    assert_eq!(yaml_str(inputs, "cache-workspace-crates"), "false");
    assert_eq!(
        yaml_str(inputs, "save-if"),
        "${{ github.job == 'test-core' && github.ref == 'refs/heads/main' }}"
    );
    assert_eq!(core.get("env"), qualifications.get("env"));
    let steps = job_steps(qualifications);
    assert!(
        steps.starts_with(setup),
        "use the same checkout and build setup"
    );
    for command in [
        "--test storage_allocation_io -- --nocapture",
        "--test control_cost_smoke --locked",
        "gate7_s3_loopback.py",
        "read_bytes_rejects",
        "arrow-data@54.3.1 --lib",
    ] {
        let step = step_running(qualifications, command)
            .unwrap_or_else(|| panic!("missing core qualification: {command}"));
        assert!(step.get("if").is_none());
        assert!(step.get("continue-on-error").is_none());
    }
    let upload = steps
        .iter()
        .find(|step| {
            step.get("with")
                .and_then(|inputs| inputs.get("name"))
                .and_then(serde_yaml::Value::as_str)
                == Some("authority8-gc-loopback")
        })
        .expect("retain GC rehearsal evidence");
    assert_eq!(yaml_str(upload, "if"), "always()");
    assert!(yaml_str(upload, "uses").starts_with("actions/upload-artifact@"));
}

#[test]
fn api_suites_and_head_qualifications_run_independently() {
    let ci = workflow_yaml("ci.yml");
    let api = workflow_job(&ci, "test-api-flow");
    let head = workflow_job(&ci, "test-api-head");
    for job in [api, head] {
        assert!(job_needs(job).is_empty());
        assert!(job.get("continue-on-error").is_none());
        let checkouts = job_steps(job).iter().filter(|step| {
            step.get("uses")
                .and_then(serde_yaml::Value::as_str)
                .is_some_and(|action| action.starts_with("actions/checkout@"))
        });
        assert_eq!(checkouts.count(), 1, "keep one revision per runner");
    }
    let checkout = job_steps(head).first().expect("head checkout");
    let inputs = checkout.get("with").expect("head checkout inputs");
    let revision = yaml_str(inputs, "ref");
    assert_eq!(
        yaml_str(checkout, "uses"),
        yaml_str(job_steps(api).first().expect("API checkout"), "uses")
    );
    assert_eq!(
        revision,
        "${{ github.event.pull_request.head.sha || github.sha }}"
    );
    assert_eq!(
        inputs
            .get("persist-credentials")
            .and_then(serde_yaml::Value::as_bool),
        Some(false)
    );
    assert!(step_running(api, "cargo test -p arco-api --all-features --tests").is_some());
    assert!(step_running(api, "cargo test -p arco-flow --features test-utils --tests").is_some());
    for command in [
        "mounted_s3_table_read_credentials_follow_the_bearer_scope",
        "catalog_sts_preflight",
        "worker_pull_terminal_restart_proof.py",
        "catalog_recovery_s3_wire.py",
        "--direct-base",
    ] {
        let step = step_running(head, command)
            .unwrap_or_else(|| panic!("missing head qualification: {command}"));
        assert_eq!(step_env(step, "SOURCE_HEAD"), revision);
    }
}

#[test]
fn ci_test_summary_requires_user_acceptance_on_push() {
    let ci = workflow_yaml("ci.yml");

    let summary = workflow_job(&ci, "test");
    assert_eq!(yaml_str(summary, "name"), "Test");
    assert_eq!(yaml_str(summary, "if"), "always()");
    assert_eq!(
        job_needs(summary),
        [
            "test-core",
            "test-core-qualifications",
            "test-api-flow",
            "test-api-head",
            "test-indexed-http",
            "test-user-acceptance"
        ]
    );
    let step = step_running(summary, "USER_ACCEPTANCE_RESULT")
        .expect("the summary should check the acceptance result");
    for value in [summary, step] {
        assert!(
            value.get("continue-on-error").is_none(),
            "a failed summary must fail the Test job"
        );
    }
    assert!(
        step.get("if").is_none(),
        "the Test job must not skip its summary step"
    );
    for (name, expression) in [
        ("CORE_RESULT", "${{ needs.test-core.result }}"),
        (
            "CORE_QUALIFICATIONS_RESULT",
            "${{ needs.test-core-qualifications.result }}",
        ),
        ("API_FLOW_RESULT", "${{ needs.test-api-flow.result }}"),
        ("API_HEAD_RESULT", "${{ needs.test-api-head.result }}"),
        (
            "INDEXED_HTTP_RESULT",
            "${{ needs.test-indexed-http.result }}",
        ),
        (
            "USER_ACCEPTANCE_RESULT",
            "${{ needs.test-user-acceptance.result }}",
        ),
        ("EVENT_NAME", "${{ github.event_name }}"),
    ] {
        assert_eq!(step_env(step, name), expression);
    }

    // Run the workflow's own script, so the test checks what CI decides.
    let passes = |event: &str, changed: &str, result: &str| {
        let mut command = Command::new("bash");
        command.args(["-e", "-c", step_run(step)]);
        for name in [
            "CORE_RESULT",
            "CORE_QUALIFICATIONS_RESULT",
            "API_FLOW_RESULT",
            "API_HEAD_RESULT",
            "INDEXED_HTTP_RESULT",
            "USER_ACCEPTANCE_RESULT",
        ] {
            command.env(name, if name == changed { result } else { "success" });
        }
        command
            .env("EVENT_NAME", event)
            .status()
            .expect("run the summary script")
            .success()
    };
    for event in ["push", "pull_request", "workflow_dispatch"] {
        for result in ["success", "failure", "cancelled", "skipped"] {
            let skip_allowed = event != "push" && result == "skipped";
            assert_eq!(
                passes(event, "USER_ACCEPTANCE_RESULT", result),
                result == "success" || skip_allowed,
                "acceptance result `{result}` on `{event}`"
            );
            for required in [
                "CORE_RESULT",
                "CORE_QUALIFICATIONS_RESULT",
                "API_FLOW_RESULT",
                "API_HEAD_RESULT",
                "INDEXED_HTTP_RESULT",
            ] {
                assert_eq!(
                    passes(event, required, result),
                    result == "success",
                    "{required} `{result}` on `{event}`"
                );
            }
        }
    }
}

#[test]
fn ci_runs_proto_contract_checks() {
    let harness = ToolHarness::new().expect("create fake tool harness");

    let output = harness.run_xtask(["ci"]);

    assert!(
        output.status.success(),
        "xtask ci should succeed with fake toolchain:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let log = harness.read_log().expect("read fake tool log");
    assert!(
        log.lines().any(|line| line == "buf lint proto/"),
        "xtask ci should run buf lint like CI does; log:\n{log}"
    );
    assert!(
        log.lines().any(|line| {
            line == "buf breaking proto --against proto-baselines/post-hard-cut-v1.binpb"
        }),
        "xtask ci should run the frozen baseline breaking check; log:\n{log}"
    );
}

#[test]
fn local_ci_clippy_matches_workflow_clippy() {
    let workflow_clippy = workflow_clippy_commands();
    let harness = ToolHarness::new().expect("create fake tool harness");

    let output = harness.run_xtask(["ci"]);

    assert!(
        output.status.success(),
        "xtask ci should succeed with fake toolchain:\n{}",
        command_output_text(&output)
    );
    let log = harness.read_log().expect("read fake tool log");
    let local_clippy: Vec<String> = log
        .lines()
        .filter(|line| line.starts_with("cargo clippy"))
        .map(str::to_owned)
        .collect();
    assert_eq!(
        local_clippy, workflow_clippy,
        "xtask ci should run exactly the clippy commands the CI workflow runs, so lints in \
         test targets fail locally before they fail in CI"
    );
}

#[test]
fn contributor_docs_show_workflow_clippy_command() {
    let workflow_clippy = workflow_clippy_commands();

    for doc in ["CONTRIBUTING.md", ".github/pull_request_template.md"] {
        let text = fs::read_to_string(repo_root().join(doc))
            .unwrap_or_else(|err| panic!("read {doc}: {err}"));
        for command in &workflow_clippy {
            assert!(
                text.contains(command.as_str()),
                "{doc} should show the CI clippy command `{command}`"
            );
        }
    }
}

#[test]
fn ci_allows_documented_hard_cut_baseline_refreshes() {
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");

    assert!(
        ci.contains("git diff --quiet FETCH_HEAD HEAD -- proto-baselines/post-hard-cut-v1.binpb"),
        "CI should identify PRs that refresh the frozen hard-cut proto baseline"
    );
    assert!(
        ci.contains("git diff --quiet FETCH_HEAD HEAD -- proto/STYLE.md"),
        "CI should require a hard-cut policy update when the proto baseline changes"
    );
    assert!(
        ci.contains(
            "The frozen baseline check above remains authoritative for this hard-cut window."
        ),
        "CI should keep the frozen baseline check authoritative during hard-cut refreshes"
    );
}

#[test]
fn cargo_deny_policy_denies_yanked_crates() {
    let deny_toml = fs::read_to_string(repo_root().join("deny.toml")).expect("read deny.toml");

    assert!(
        deny_toml.contains("yanked = \"deny\""),
        "cargo-deny advisories should fail on yanked crates"
    );
}

#[test]
fn advisory_exceptions_are_structurally_checked_and_expire_nightly() {
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let security_audit =
        fs::read_to_string(repo_root().join(".github/workflows/security-audit.yml"))
            .expect("read security audit workflow");

    assert!(
        ci.contains("python3 .github/scripts/check_advisory_exceptions.py"),
        "PR CI should reject advisory exceptions without lifecycle metadata"
    );
    assert!(
        security_audit.contains("check_advisory_exceptions.py --check-expiry"),
        "the scheduled audit should fail after an exception review date"
    );
}

#[test]
fn python_ci_uses_locked_uv_resolution() {
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let security_audit =
        fs::read_to_string(repo_root().join(".github/workflows/security-audit.yml"))
            .expect("read security audit workflow");

    for (name, workflow) in [("ci.yml", ci), ("security-audit.yml", security_audit)] {
        assert!(
            workflow.contains("uv sync --locked --extra dev"),
            "{name} should install project dependencies from uv.lock"
        );
        assert!(
            !workflow.contains("pip install -e \".[dev]\""),
            "{name} should not resolve project dependencies with unconstrained pip install"
        );
    }
}

/// Scheduled Security Audit jobs that each run exactly one check.
const SECURITY_AUDIT_CHECK_JOBS: [&str; 4] = [
    "cargo-deny-advisories",
    "advisory-exceptions",
    "cargo-deny-policy",
    "python-audit",
];

#[test]
fn scheduled_security_audit_runs_each_check_in_its_own_job() {
    let audit = workflow_yaml("security-audit.yml");

    for (id, command) in [
        ("cargo-deny-advisories", "cargo deny check advisories"),
        (
            "advisory-exceptions",
            "python3 .github/scripts/check_advisory_exceptions.py --check-expiry",
        ),
        (
            "cargo-deny-policy",
            "cargo deny check bans licenses sources",
        ),
        ("python-audit", "pip-audit"),
    ] {
        let check = workflow_job(&audit, id);
        assert!(
            job_needs(check).is_empty(),
            "check job `{id}` must not depend on another job: a failing dependency would skip it"
        );
        assert!(
            step_running(check, command).is_some(),
            "check job `{id}` should run `{command}`"
        );
    }

    let status = workflow_job(&audit, "audit-status");
    assert_eq!(yaml_str(status, "name"), "Security Audit Status");
    assert_eq!(yaml_str(status, "if"), "${{ always() }}");
    assert_eq!(
        job_permissions(status),
        permission_set(&[("contents", "read")]),
        "the consolidated status must stay read-only"
    );
    let status_needs = job_needs(status);
    let summary = step_running(status, "GITHUB_STEP_SUMMARY")
        .expect("the status job should publish a job summary");
    let summary_results = step_env(summary, "AUDIT_RESULTS");
    for id in SECURITY_AUDIT_CHECK_JOBS {
        assert!(
            status_needs.contains(&id),
            "Security Audit Status should report `{id}`"
        );
        assert!(
            summary_results.contains(&format!("{id}=${{{{ needs.{id}.result }}}}")),
            "Security Audit Status should name the `{id}` result:\n{summary_results}"
        );
    }
    assert!(
        step_run(summary).contains("::error title=Security Audit failed::"),
        "Security Audit Status should fail with one attributed error"
    );
}

#[test]
fn scheduled_security_audit_confines_issue_writes_to_the_alert_job() {
    let audit = workflow_yaml("security-audit.yml");

    assert_eq!(
        job_permissions(&audit),
        permission_set(&[("contents", "read")]),
        "the workflow-level token must stay read-only"
    );
    let jobs = audit
        .get("jobs")
        .and_then(serde_yaml::Value::as_mapping)
        .expect("security audit should define jobs");
    for (id, job) in jobs {
        let id = id.as_str().expect("job ids are strings");
        if id != "audit-alert" {
            assert!(
                !grants_write(job.get("permissions")),
                "only audit-alert may hold a write permission; `{id}` has {:?}",
                job.get("permissions")
            );
        }
    }

    let alert = workflow_job(&audit, "audit-alert");
    assert_eq!(yaml_str(alert, "name"), "Security Audit Alert");
    assert_eq!(
        job_permissions(alert),
        permission_set(&[("contents", "read"), ("issues", "write")]),
        "the alert job should hold exactly contents: read and issues: write"
    );
    let condition = yaml_str(alert, "if");
    for guard in [
        "!cancelled()",
        "github.ref == 'refs/heads/main'",
        "github.event_name == 'schedule'",
        "github.event_name == 'workflow_dispatch'",
    ] {
        assert!(
            condition.contains(guard),
            "the alert job should be guarded by `{guard}`: {condition}"
        );
    }
    assert!(
        condition.starts_with("${{ ") && condition.ends_with(" }}"),
        "guards must use the ${{{{ ... }}}} form; a bare leading `!` is a YAML tag: {condition}"
    );
    let alert_needs = job_needs(alert);
    for id in SECURITY_AUDIT_CHECK_JOBS {
        assert!(
            alert_needs.contains(&id),
            "Security Audit Alert should see the `{id}` result"
        );
    }
    let concurrency = alert
        .get("concurrency")
        .expect("the alert job should serialize issue updates");
    assert!(
        concurrency
            .get("group")
            .and_then(serde_yaml::Value::as_str)
            .is_some_and(|group| !group.is_empty()),
        "the alert concurrency group should be named"
    );
    assert_eq!(
        concurrency
            .get("cancel-in-progress")
            .and_then(serde_yaml::Value::as_bool),
        Some(false),
        "a newer run must not cancel an issue update in flight"
    );

    let checkout = job_steps(alert)
        .iter()
        .find(|step| {
            step.get("uses")
                .and_then(serde_yaml::Value::as_str)
                .is_some_and(|uses| uses.starts_with("actions/checkout@"))
        })
        .expect("the alert job checks out its script");
    assert_eq!(
        checkout
            .get("with")
            .and_then(|with| with.get("persist-credentials"))
            .and_then(serde_yaml::Value::as_bool),
        Some(false),
        "the alert job must not persist the issues-scoped token in .git"
    );

    let alert_step = step_running(alert, "python3 .github/scripts/security_audit_alert.py")
        .expect("the alert job should run the alert script");
    assert!(
        !step_run(alert_step).contains("${{"),
        "the alert script line must interpolate nothing"
    );
    let mut allowed = vec![
        "github.token".to_string(),
        "github.repository".to_string(),
        "github.run_id".to_string(),
        "inputs.exercise_alert".to_string(),
        "vars.SECURITY_AUDIT_ASSIGNEE".to_string(),
        "needs.advisory-exceptions.outputs.upcoming_lapses".to_string(),
    ];
    allowed.extend(
        SECURITY_AUDIT_CHECK_JOBS
            .iter()
            .map(|id| format!("needs.{id}.result")),
    );
    let env = alert_step
        .get("env")
        .and_then(serde_yaml::Value::as_mapping)
        .expect("the alert step passes its inputs through env");
    for (name, value) in env {
        let value = value.as_str().unwrap_or_default();
        for expression in workflow_expressions(value) {
            assert!(
                allowed.iter().any(|allowed| allowed == expression),
                "alert env {name:?} interpolates `{expression}`; only job results, the run \
                 identity and validated exception output may reach the issue"
            );
        }
    }
    let results = step_env(alert_step, "AUDIT_RESULTS");
    for id in SECURITY_AUDIT_CHECK_JOBS {
        assert!(
            results.contains(&format!("{id}=${{{{ needs.{id}.result }}}}")),
            "the alert should receive the `{id}` result:\n{results}"
        );
    }
}

#[test]
fn scheduled_security_audit_alerts_before_an_exception_lapses() {
    let audit = workflow_yaml("security-audit.yml");

    let exceptions = workflow_job(&audit, "advisory-exceptions");
    let lifecycle = step_running(
        exceptions,
        "check_advisory_exceptions.py --check-expiry --warn-within-days 14",
    )
    .expect("the nightly lifecycle check should warn 14 days ahead and fail on lapse");
    let step_id = yaml_str(lifecycle, "id");
    assert_eq!(
        exceptions
            .get("outputs")
            .and_then(|outputs| outputs.get("upcoming_lapses"))
            .and_then(serde_yaml::Value::as_str),
        Some(format!("${{{{ steps.{step_id}.outputs.upcoming_lapses }}}}").as_str()),
        "advisory-exceptions should export the exceptions inside the warning window"
    );

    let alert = workflow_job(&audit, "audit-alert");
    let alert_step = step_running(alert, "python3 .github/scripts/security_audit_alert.py")
        .expect("the alert job should run the alert script");
    assert_eq!(
        step_env(alert_step, "UPCOMING_LAPSES"),
        "${{ needs.advisory-exceptions.outputs.upcoming_lapses }}",
        "the alert should open the issue while an exception is inside the warning window"
    );
}

#[test]
fn scheduled_security_audit_can_exercise_the_alert_path() {
    let audit = workflow_yaml("security-audit.yml");

    let input = audit
        .get("on")
        .and_then(|on| on.get("workflow_dispatch"))
        .and_then(|dispatch| dispatch.get("inputs"))
        .and_then(|inputs| inputs.get("exercise_alert"))
        .expect("workflow_dispatch should offer exercise_alert");
    assert_eq!(yaml_str(input, "type"), "boolean");
    assert_eq!(
        input.get("default").and_then(serde_yaml::Value::as_bool),
        Some(false),
        "a dispatch should not exercise the alert unless asked"
    );

    let alert = workflow_job(&audit, "audit-alert");
    let alert_step = step_running(alert, "python3 .github/scripts/security_audit_alert.py")
        .expect("the alert job should run the alert script");
    assert_eq!(
        step_env(alert_step, "EXERCISE_ALERT"),
        "${{ inputs.exercise_alert }}"
    );
}

#[test]
fn release_tag_discipline_rejects_lapsed_advisory_exceptions() {
    let ci = workflow_yaml("ci.yml");

    let discipline = workflow_job(&ci, "release-tag-discipline");
    assert_eq!(
        yaml_str(discipline, "name"),
        "Release Tag Discipline",
        "release-sbom.yml waits for this job by name"
    );
    let step = step_running(
        discipline,
        "python3 .github/scripts/check_advisory_exceptions.py --check-expiry",
    )
    .expect("a release tag must not ship an advisory exception past its review-by date");
    assert_eq!(yaml_str(step, "if"), "${{ !cancelled() }}");
}

#[test]
fn pull_request_ci_warns_before_advisory_exceptions_lapse() {
    let ci = workflow_yaml("ci.yml");

    let deny = workflow_job(&ci, "deny-advisories");
    let step = step_running(
        deny,
        "python3 .github/scripts/check_advisory_exceptions.py --warn-within-days 14",
    )
    .expect("PR CI should warn 14 days before an exception lapses");
    assert_eq!(
        yaml_str(step, "if"),
        "${{ !cancelled() }}",
        "a failing advisories step must not hide the exception check"
    );
    let run = step_run(step);
    assert!(
        !run.contains("--check-expiry"),
        "PR CI warns about review dates and never fails on them"
    );
    assert!(
        run.contains("--pattern 'test_*.py'"),
        "PR CI should run every security script's unit tests"
    );
}

#[test]
fn dependabot_version_updates_are_rate_limited() {
    let dependabot = fs::read_to_string(repo_root().join(".github/dependabot.yml"))
        .expect("read dependabot config");
    let dependabot: serde_yaml::Value =
        serde_yaml::from_str(&dependabot).expect("parse dependabot config");

    let updates = dependabot
        .get("updates")
        .and_then(serde_yaml::Value::as_sequence)
        .expect("dependabot config should define updates");

    for update in updates {
        let ecosystem = yaml_str(update, "package-ecosystem");
        assert_ne!(
            ecosystem, "pip",
            "uv-managed Python projects should use Dependabot's uv ecosystem"
        );

        let schedule = update
            .get("schedule")
            .and_then(serde_yaml::Value::as_mapping)
            .unwrap_or_else(|| panic!("{ecosystem} update should define a schedule"));
        assert_eq!(
            map_str(schedule, "interval"),
            "monthly",
            "{ecosystem} version updates should run on the monthly maintenance train"
        );
        assert!(
            schedule.get(serde_yaml::Value::from("time")).is_some(),
            "{ecosystem} update should use an explicit run time"
        );
        assert_eq!(
            map_str(schedule, "timezone"),
            "America/Indiana/Indianapolis",
            "{ecosystem} update should use the maintainer timezone"
        );

        let open_limit = update
            .get("open-pull-requests-limit")
            .and_then(serde_yaml::Value::as_i64)
            .unwrap_or_else(|| panic!("{ecosystem} update should cap open PRs"));
        assert!(
            open_limit <= 2,
            "{ecosystem} update should keep the version-update queue small"
        );

        assert!(
            update.get("cooldown").is_some(),
            "{ecosystem} update should delay newly released versions"
        );
        assert_eq!(
            yaml_str(update, "rebase-strategy"),
            "disabled",
            "{ecosystem} update should not churn branches on base changes"
        );
    }
}

#[test]
fn release_sbom_waits_for_full_release_tag_ci_success() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release-sbom.yml"))
        .expect("read release SBOM workflow");

    assert!(
        workflow.contains(
            "if [ \"${run_conclusion}\" = \"success\" ] && [ \"${discipline_conclusion}\" = \"success\" ]; then"
        ),
        "release SBOM should require a fully successful release-tag CI run, not only tag discipline"
    );
    assert!(
        !workflow.contains("falling back to successful CI run conclusion"),
        "release SBOM should not bypass release-tag discipline"
    );
}

#[test]
fn workflows_pin_github_actions_to_commit_shas() {
    let mut floating_refs = Vec::new();
    let workflows_dir = repo_root().join(".github/workflows");

    for entry in fs::read_dir(&workflows_dir).expect("read workflows directory") {
        let entry = entry.expect("read workflow entry");
        let path = entry.path();
        let Some(extension) = path.extension().and_then(|extension| extension.to_str()) else {
            continue;
        };
        if extension != "yml" && extension != "yaml" {
            continue;
        }

        let workflow = fs::read_to_string(&path).expect("read workflow");
        for (line_number, line) in workflow.lines().enumerate() {
            let trimmed = line.trim();
            let Some(reference) = trimmed.strip_prefix("- uses: ").or_else(|| {
                trimmed
                    .strip_prefix("uses: ")
                    .filter(|_| !trimmed.starts_with("uses: ./"))
            }) else {
                continue;
            };
            if reference.starts_with("./") {
                continue;
            }
            let Some((_, revision)) = reference.split_once('@') else {
                continue;
            };
            let revision = revision
                .split_whitespace()
                .next()
                .expect("action reference should include a revision");
            if revision.len() != 40 || !revision.chars().all(|c| c.is_ascii_hexdigit()) {
                floating_refs.push(format!(
                    "{}:{} uses {}",
                    path.strip_prefix(repo_root()).unwrap_or(&path).display(),
                    line_number + 1,
                    reference
                ));
            }
        }
    }

    assert!(
        floating_refs.is_empty(),
        "workflow action references should be pinned to commit SHAs:\n{}",
        floating_refs.join("\n")
    );
}

struct ToolHarness {
    _tempdir: TempDir,
    bin_dir: PathBuf,
    log_path: PathBuf,
}

impl ToolHarness {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        Self::new_with_buf_version("1.70.0")
    }

    fn new_with_buf_version(buf_version: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let tempdir = TempDir::new()?;
        let bin_dir = tempdir.path().join("bin");
        fs::create_dir(&bin_dir)?;
        let log_path = tempdir.path().join("commands.log");
        fs::write(&log_path, b"")?;

        write_fake_tool(
            &bin_dir.join("cargo"),
            &format!(
                r#"#!/bin/sh
set -eu
printf '%s\n' "cargo $*" >> "{log}"
if [ "$#" -ge 2 ] && [ "$1" = "deny" ] && [ "$2" = "--version" ]; then
  printf 'cargo-deny 0.18.9\n'
fi
"#,
                log = log_path.display()
            ),
        )?;
        write_fake_tool(
            &bin_dir.join("rustc"),
            &format!(
                r#"#!/bin/sh
set -eu
printf '%s\n' "rustc $*" >> "{log}"
if [ "$#" -ge 1 ] && [ "$1" = "--version" ]; then
  printf 'rustc 1.95.0 (fake 2025-01-01)\n'
fi
"#,
                log = log_path.display()
            ),
        )?;
        write_fake_tool(
            &bin_dir.join("buf"),
            &format!(
                r#"#!/bin/sh
set -eu
printf '%s\n' "buf $*" >> "{log}"
if [ "$#" -ge 1 ] && [ "$1" = "--version" ]; then
  printf '{buf_version}\n'
fi
"#,
                log = log_path.display(),
                buf_version = buf_version
            ),
        )?;
        write_fake_tool(
            &bin_dir.join("git"),
            &format!(
                r#"#!/bin/sh
set -eu
printf '%s\n' "git $*" >> "{log}"
if [ "$#" -ge 1 ] && [ "$1" = "ls-files" ]; then
  printf 'buf.yaml\n'
  exit 0
fi
exit 1
"#,
                log = log_path.display()
            ),
        )?;

        Ok(Self {
            _tempdir: tempdir,
            bin_dir,
            log_path,
        })
    }

    fn run_xtask<I, S>(&self, args: I) -> std::process::Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
        for arg in args {
            command.arg(arg.as_ref());
        }
        command
            .current_dir(repo_root())
            .env("PATH", fake_path(&self.bin_dir).expect("build fake PATH"))
            .output()
            .expect("run xtask binary")
    }

    fn read_log(&self) -> Result<String, std::io::Error> {
        fs::read_to_string(&self.log_path)
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("xtask crate should live under repo root")
        .to_path_buf()
}

fn fake_path(bin_dir: &Path) -> Result<OsString, env::JoinPathsError> {
    let existing = env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![bin_dir.to_path_buf()];
    paths.extend(env::split_paths(&existing));
    env::join_paths(paths)
}

fn command_output_text(output: &std::process::Output) -> String {
    format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Every `cargo clippy` command line that a step of the CI workflow runs, in
/// workflow order.
fn workflow_clippy_commands() -> Vec<String> {
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let ci: serde_yaml::Value = serde_yaml::from_str(&ci).expect("parse CI workflow");
    let jobs = ci
        .get("jobs")
        .and_then(serde_yaml::Value::as_mapping)
        .expect("CI workflow should define jobs");

    let commands: Vec<String> = jobs
        .values()
        .filter_map(|job| job.get("steps").and_then(serde_yaml::Value::as_sequence))
        .flatten()
        .filter_map(|step| step.get("run").and_then(serde_yaml::Value::as_str))
        .flat_map(str::lines)
        .map(str::trim)
        .filter(|line| line.starts_with("cargo clippy"))
        .map(str::to_owned)
        .collect();
    assert!(
        !commands.is_empty(),
        "CI workflow should run cargo clippy; no step runs it"
    );
    commands
}

fn yaml_str<'a>(value: &'a serde_yaml::Value, key: &str) -> &'a str {
    value
        .get(key)
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_else(|| panic!("missing string key `{key}`"))
}

fn map_str<'a>(map: &'a serde_yaml::Mapping, key: &str) -> &'a str {
    map.get(serde_yaml::Value::from(key))
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_else(|| panic!("missing string key `{key}`"))
}

fn workflow_yaml(name: &str) -> serde_yaml::Value {
    let path = repo_root().join(".github/workflows").join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|err| panic!("read {name}: {err}"));
    serde_yaml::from_str(&text).unwrap_or_else(|err| panic!("parse {name}: {err}"))
}

fn workflow_job<'a>(workflow: &'a serde_yaml::Value, id: &str) -> &'a serde_yaml::Value {
    workflow
        .get("jobs")
        .and_then(|jobs| jobs.get(id))
        .unwrap_or_else(|| panic!("workflow should define job `{id}`"))
}

fn job_needs(job: &serde_yaml::Value) -> Vec<&str> {
    match job.get("needs") {
        Some(serde_yaml::Value::String(one)) => vec![one.as_str()],
        Some(serde_yaml::Value::Sequence(many)) => {
            many.iter().filter_map(serde_yaml::Value::as_str).collect()
        }
        _ => Vec::new(),
    }
}

fn job_steps(job: &serde_yaml::Value) -> &[serde_yaml::Value] {
    job.get("steps")
        .and_then(serde_yaml::Value::as_sequence)
        .map_or(&[], Vec::as_slice)
}

fn step_run(step: &serde_yaml::Value) -> &str {
    step.get("run")
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_default()
}

fn step_running<'a>(job: &'a serde_yaml::Value, command: &str) -> Option<&'a serde_yaml::Value> {
    job_steps(job)
        .iter()
        .find(|step| step_run(step).contains(command))
}

fn step_env<'a>(step: &'a serde_yaml::Value, name: &str) -> &'a str {
    step.get("env")
        .and_then(|env| env.get(name))
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_else(|| panic!("step should set env `{name}`"))
}

fn job_permissions(job: &serde_yaml::Value) -> Option<BTreeMap<String, String>> {
    job.get("permissions")?
        .as_mapping()?
        .iter()
        .map(|(scope, access)| Some((scope.as_str()?.to_string(), access.as_str()?.to_string())))
        .collect()
}

fn permission_set(entries: &[(&str, &str)]) -> Option<BTreeMap<String, String>> {
    Some(
        entries
            .iter()
            .map(|(scope, access)| ((*scope).to_string(), (*access).to_string()))
            .collect(),
    )
}

fn grants_write(permissions: Option<&serde_yaml::Value>) -> bool {
    match permissions {
        Some(serde_yaml::Value::String(all)) => all.contains("write"),
        Some(serde_yaml::Value::Mapping(scopes)) => scopes
            .values()
            .any(|access| access.as_str() != Some("read") && access.as_str() != Some("none")),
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

#[cfg(unix)]
fn write_fake_tool(path: &Path, contents: &str) -> Result<(), Box<dyn std::error::Error>> {
    fs::write(path, contents)?;
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms)?;
    Ok(())
}
