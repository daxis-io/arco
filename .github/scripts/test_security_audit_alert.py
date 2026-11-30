"""Decision-table tests for the scheduled Security Audit alert."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_advisory_exceptions  # noqa: E402
from security_audit_alert import (  # noqa: E402
    EXERCISE_TITLE,
    LABEL,
    TITLE,
    Close,
    Comment,
    Create,
    GhCli,
    GhError,
    Lapse,
    execute,
    main,
    parse_results,
    parse_upcoming,
    plan,
)

RUN_URL = "https://github.com/example/arco/actions/runs/123"
TODAY = dt.date(2026, 12, 15)
GREEN = {
    "cargo-deny-advisories": "success",
    "advisory-exceptions": "success",
    "cargo-deny-policy": "success",
    "python-audit": "success",
}
GREEN_TEXT = " ".join(f"{job}={result}" for job, result in GREEN.items())
EXPIRING = [Lapse("RUSTSEC-2026-0194", dt.date(2026, 12, 24))]


def results(**overrides: str) -> dict[str, str]:
    merged = dict(GREEN)
    for job, result in overrides.items():
        merged[job.replace("_", "-")] = result
    return merged


def decide(
    checks: dict[str, str],
    *,
    upcoming: list[Lapse] | None = None,
    open_issue: int | None = None,
    exercise: bool = False,
) -> list[Create | Comment | Close]:
    return plan(
        checks,
        upcoming=[] if upcoming is None else upcoming,
        open_issue=open_issue,
        exercise=exercise,
        run_url=RUN_URL,
        today=TODAY,
    )


class PlanTest(unittest.TestCase):
    def test_failure_opens_then_updates_single_issue(self) -> None:
        failing = results(cargo_deny_advisories="failure")
        [create] = decide(failing)
        self.assertIsInstance(create, Create)
        self.assertEqual(create.title, TITLE)
        self.assertTrue(create.assign)
        self.assertIn("| `cargo-deny-advisories` | **failure** |", create.body)
        for job in ("advisory-exceptions", "cargo-deny-policy", "python-audit"):
            self.assertIn(f"| `{job}` | success |", create.body)
        self.assertIn(f"Run: {RUN_URL}", create.body)

        self.assertEqual(decide(failing, open_issue=12), [Comment(12, create.body)])

    def test_recovery_closes_open_issue(self) -> None:
        [close] = decide(GREEN, open_issue=12)
        self.assertIsInstance(close, Close)
        self.assertEqual(close.issue, 12)
        self.assertIn(RUN_URL, close.body)

    def test_clean_run_without_open_issue_does_nothing(self) -> None:
        self.assertEqual(decide(GREEN), [])

    def test_exception_inside_warning_window_opens_issue_before_it_lapses(self) -> None:
        [create] = decide(GREEN, upcoming=EXPIRING)
        self.assertIsInstance(create, Create)
        self.assertEqual(create.title, TITLE)
        self.assertIn(
            "- `RUSTSEC-2026-0194`: review-by 2026-12-24, 9 days left", create.body
        )

        self.assertEqual(
            decide(GREEN, upcoming=EXPIRING, open_issue=12),
            [Comment(12, create.body)],
        )

    def test_issue_stays_open_until_no_exception_is_inside_the_window(self) -> None:
        [comment] = decide(GREEN, upcoming=EXPIRING, open_issue=12)
        self.assertIsInstance(comment, Comment)
        [close] = decide(GREEN, upcoming=[], open_issue=12)
        self.assertIsInstance(close, Close)

    def test_lapsed_and_due_exceptions_are_named_as_such(self) -> None:
        lapses = [
            Lapse("RUSTSEC-2026-0194", dt.date(2026, 12, 14)),
            Lapse("RUSTSEC-2026-0195", dt.date(2026, 12, 15)),
            Lapse("RUSTSEC-2026-0543", dt.date(2026, 12, 16)),
        ]
        [create] = decide(results(advisory_exceptions="failure"), upcoming=lapses)
        for line in (
            "- `RUSTSEC-2026-0194`: lapsed (review-by 2026-12-14)",
            "- `RUSTSEC-2026-0195`: review-by 2026-12-15, today",
            "- `RUSTSEC-2026-0543`: review-by 2026-12-16, 1 day left",
        ):
            self.assertIn(line, create.body)

    def test_every_non_success_result_counts_as_failing(self) -> None:
        for result in ("failure", "cancelled", "skipped"):
            with self.subTest(result=result):
                [create] = decide(results(python_audit=result))
                self.assertIsInstance(create, Create)
                self.assertIn(f"| `python-audit` | **{result}** |", create.body)

    def test_exercise_round_trips_an_exercise_issue(self) -> None:
        create, close = decide(GREEN, exercise=True)
        self.assertEqual(create.title, EXERCISE_TITLE)
        self.assertFalse(create.assign)
        self.assertIn(RUN_URL, create.body)
        self.assertIsInstance(close, Close)
        self.assertIsNone(close.issue)

    def test_exercise_leaves_the_real_decision_intact(self) -> None:
        failing = results(cargo_deny_policy="failure")
        actions = decide(failing, open_issue=12, exercise=True)
        self.assertEqual([type(action) for action in actions], [Comment, Create, Close])
        self.assertEqual(actions[0].issue, 12)
        self.assertEqual(actions[1].title, EXERCISE_TITLE)
        self.assertIsNone(actions[2].issue)

        actions = decide(GREEN, open_issue=12, exercise=True)
        self.assertEqual([type(action) for action in actions], [Close, Create, Close])
        self.assertEqual(actions[0].issue, 12)

    def test_status_body_carries_only_results_lapses_and_the_run_link(self) -> None:
        [create] = decide(results(cargo_deny_advisories="failure"), upcoming=EXPIRING)
        self.assertEqual(
            create.body,
            "The scheduled Security Audit needs attention.\n"
            "\n"
            "| Check | Result |\n"
            "| --- | --- |\n"
            "| `cargo-deny-advisories` | **failure** |\n"
            "| `advisory-exceptions` | success |\n"
            "| `cargo-deny-policy` | success |\n"
            "| `python-audit` | success |\n"
            "\n"
            "Advisory exceptions inside the warning window:\n"
            "\n"
            "- `RUSTSEC-2026-0194`: review-by 2026-12-24, 9 days left\n"
            "\n"
            f"Run: {RUN_URL}\n"
            "\n"
            "Fix each failing check, and remove or re-grant each listed exception, "
            "per `docs/runbooks/advisory-exceptions.md`. This issue closes "
            "automatically after a run in which every check succeeds and no "
            "exception is inside its warning window.\n",
        )


class ParseTest(unittest.TestCase):
    def test_parse_results_reads_job_result_pairs(self) -> None:
        self.assertEqual(
            parse_results(
                "cargo-deny-advisories=failure\n  advisory-exceptions=success "
                "cargo-deny-policy=cancelled python-audit=skipped"
            ),
            {
                "cargo-deny-advisories": "failure",
                "advisory-exceptions": "success",
                "cargo-deny-policy": "cancelled",
                "python-audit": "skipped",
            },
        )

    def test_parse_results_accepts_only_job_result_keywords(self) -> None:
        for text in (
            "",
            "cargo-deny-advisories",
            "cargo-deny-advisories=",
            "cargo-deny-advisories=neutral",
            "cargo-deny-advisories=Failure",
            "Cargo-Deny=success",
            "=success",
            "python-audit=success python-audit=failure",
            "python-audit=success;cargo-deny-policy=success",
            "python-audit=success **",
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                parse_results(text)

    def test_parse_upcoming_reads_the_checker_output(self) -> None:
        self.assertEqual(parse_upcoming(""), [])
        self.assertEqual(parse_upcoming("[]"), [])
        self.assertEqual(
            parse_upcoming('[{"id":"RUSTSEC-2026-0194","review_by":"2026-12-24"}]'),
            EXPIRING,
        )

    def test_parse_upcoming_rejects_unvalidated_text(self) -> None:
        for text in (
            "not json",
            "{}",
            "[1]",
            '[{"id":"RUSTSEC-2026-0194"}]',
            '[{"id":"RUSTSEC-2026-0194","review_by":"2026-12-24","note":"x"}]',
            '[{"id":"<b>RUSTSEC</b>","review_by":"2026-12-24"}]',
            '[{"id":"RUSTSEC 2026","review_by":"2026-12-24"}]',
            '[{"id":"RUSTSEC-2026-0194\\n- forged","review_by":"2026-12-24"}]',
            '[{"id":7,"review_by":"2026-12-24"}]',
            '[{"id":"RUSTSEC-2026-0194","review_by":"2026-13-01"}]',
            '[{"id":"RUSTSEC-2026-0194","review_by":"20261224"}]',
            '[{"id":"RUSTSEC-2026-0194","review_by":"soon"}]',
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                parse_upcoming(text)

    def test_checker_output_round_trips_into_the_alert(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            deny_toml = Path(tmp) / "deny.toml"
            deny_toml.write_text(
                "[advisories]\nignore = [\n"
                '    { id = "RUSTSEC-2026-0194", reason = "tracking #327, '
                'granted 2026-11-24, review-by 2026-12-24" },\n]\n',
                encoding="utf-8",
            )
            output = Path(tmp) / "github_output"
            with (
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                code = check_advisory_exceptions.main(
                    [
                        str(deny_toml),
                        "--check-expiry",
                        "--warn-within-days",
                        "14",
                        "--today",
                        "2026-12-15",
                    ],
                    environ={"GITHUB_OUTPUT": str(output)},
                )
            self.assertEqual(code, 0)
            line = output.read_text(encoding="utf-8").rstrip("\n")
        key, _, value = line.partition("=")
        self.assertEqual(key, "upcoming_lapses")
        self.assertEqual(parse_upcoming(value), EXPIRING)


class FakeGitHub:
    def __init__(self, *, fail_assign: bool = False) -> None:
        self.calls: list[tuple[object, ...]] = []
        self.next_number = 41
        self.fail_assign = fail_assign

    def find_open_issue(self) -> int | None:
        raise AssertionError("execute() must not look up issues")

    def ensure_label(self) -> None:
        self.calls.append(("label",))

    def create(self, title: str, body: str) -> int:
        self.calls.append(("create", title))
        number = self.next_number
        self.next_number += 1
        return number

    def comment(self, issue: int, body: str) -> None:
        self.calls.append(("comment", issue))

    def close(self, issue: int, body: str) -> None:
        self.calls.append(("close", issue))

    def assign(self, issue: int, login: str) -> None:
        if self.fail_assign:
            raise GhError("could not resolve user")
        self.calls.append(("assign", issue, login))


class ExecuteTest(unittest.TestCase):
    def test_exercise_close_targets_the_issue_it_opened(self) -> None:
        gh = FakeGitHub()
        execute(decide(GREEN, exercise=True), gh, assignee="octocat")
        self.assertEqual(
            gh.calls, [("label",), ("create", EXERCISE_TITLE), ("close", 41)]
        )

    def test_new_tracking_issue_is_labelled_then_assigned(self) -> None:
        gh = FakeGitHub()
        actions = decide(results(python_audit="failure"))
        outcomes = execute(actions, gh, assignee="octocat")
        self.assertEqual(
            gh.calls, [("label",), ("create", TITLE), ("assign", 41, "octocat")]
        )
        self.assertIn("opened #41", outcomes[0])

    def test_assignment_failure_does_not_lose_the_alert(self) -> None:
        gh = FakeGitHub(fail_assign=True)
        actions = decide(results(python_audit="failure"))
        outcomes = execute(actions, gh, assignee="octocat")
        self.assertEqual(gh.calls, [("label",), ("create", TITLE)])
        self.assertTrue(any("could not assign #41" in outcome for outcome in outcomes))

    def test_comment_and_close_need_no_label_write(self) -> None:
        gh = FakeGitHub()
        execute([Comment(12, "status"), Close(12, "recovered")], gh, assignee=None)
        self.assertEqual(gh.calls, [("comment", 12), ("close", 12)])

    def test_close_of_a_new_issue_needs_a_preceding_create(self) -> None:
        with self.assertRaises(ValueError):
            execute([Close(None, "done")], FakeGitHub(), assignee=None)


class FakeRunner:
    def __init__(self, *outputs: tuple[int, str, str]) -> None:
        self.outputs = list(outputs)
        self.argv: list[list[str]] = []
        self.inputs: list[str | None] = []

    def __call__(
        self, argv: list[str], **kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        self.argv.append(argv)
        self.inputs.append(kwargs.get("input"))  # type: ignore[arg-type]
        self.assert_safe(kwargs)
        returncode, stdout, stderr = self.outputs.pop(0)
        return subprocess.CompletedProcess(argv, returncode, stdout, stderr)

    @staticmethod
    def assert_safe(kwargs: dict[str, object]) -> None:
        if kwargs.get("shell"):
            raise AssertionError("gh must run without a shell")


def forbidden_runner(
    argv: list[str], **kwargs: object
) -> subprocess.CompletedProcess[str]:
    raise AssertionError(f"unexpected command {argv}")


class GhCliTest(unittest.TestCase):
    def test_open_issue_lookup_matches_the_exact_title(self) -> None:
        listing = [
            {"number": 9, "title": EXERCISE_TITLE},
            {"number": 7, "title": "Some other security-audit issue"},
            {"number": 15, "title": TITLE},
            {"number": 12, "title": TITLE},
        ]
        runner = FakeRunner((0, json.dumps(listing), ""))
        self.assertEqual(GhCli(runner).find_open_issue(), 12)
        self.assertEqual(
            runner.argv[0],
            [
                "gh", "issue", "list", "--label", LABEL, "--state", "open",
                "--json", "number,title", "--limit", "100",
            ],
        )

        self.assertIsNone(GhCli(FakeRunner((0, "[]", ""))).find_open_issue())

    def test_create_sends_the_body_on_stdin_and_reads_the_number(self) -> None:
        runner = FakeRunner((0, "https://github.com/example/arco/issues/41\n", ""))
        self.assertEqual(GhCli(runner).create(TITLE, "status body"), 41)
        self.assertEqual(
            runner.argv[0],
            [
                "gh", "issue", "create", "--title", TITLE,
                "--label", LABEL, "--body-file", "-",
            ],
        )
        self.assertEqual(runner.inputs[0], "status body")

    def test_gh_failure_or_unexpected_output_raises(self) -> None:
        with self.assertRaises(GhError):
            GhCli(FakeRunner((1, "", "HTTP 403"))).comment(12, "status")
        with self.assertRaises(GhError):
            GhCli(FakeRunner((0, "created\n", ""))).create(TITLE, "status")


class MainTest(unittest.TestCase):
    def run_main(
        self,
        argv: list[str],
        environ: dict[str, str],
        runner: object = forbidden_runner,
    ) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = main(argv, environ=environ, runner=runner)
        return code, stdout.getvalue(), stderr.getvalue()

    def environ(self, **overrides: str) -> dict[str, str]:
        base = {
            "AUDIT_RESULTS": GREEN_TEXT.replace(
                "python-audit=success", "python-audit=failure"
            ),
            "RUN_URL": RUN_URL,
            "UPCOMING_LAPSES": "",
            "EXERCISE_ALERT": "",
            "ASSIGNEE": "",
        }
        base.update(overrides)
        return base

    def test_dry_run_prints_commands_without_calling_gh(self) -> None:
        code, out, _ = self.run_main(["--dry-run"], self.environ())
        self.assertEqual(code, 0)
        self.assertIn(f"gh label create {LABEL} --force", out)
        self.assertIn(
            "gh issue create --title 'Scheduled Security Audit needs attention' "
            f"--label {LABEL} --body-file -",
            out,
        )
        self.assertIn("| `python-audit` | **failure** |", out)

    def test_dry_run_comments_on_a_given_open_issue(self) -> None:
        code, out, _ = self.run_main(
            ["--dry-run", "--open-issue", "12"], self.environ()
        )
        self.assertEqual(code, 0)
        self.assertIn("gh issue comment 12 --body-file -", out)
        self.assertNotIn("gh issue create", out)

    def test_malformed_environment_fails_before_any_gh_call(self) -> None:
        for overrides in (
            {"AUDIT_RESULTS": "python-audit=maybe"},
            {"AUDIT_RESULTS": ""},
            {"RUN_URL": ""},
            {"RUN_URL": "javascript:alert(1)"},
            {"RUN_URL": RUN_URL + " extra"},
            {"UPCOMING_LAPSES": "[{}]"},
            {"EXERCISE_ALERT": "yes"},
        ):
            with self.subTest(overrides=overrides):
                code, _, err = self.run_main([], self.environ(**overrides))
                self.assertEqual(code, 2)
                self.assertIn("security audit alert:", err)

    def test_invalid_assignee_is_ignored_rather_than_dropping_the_alert(self) -> None:
        code, out, err = self.run_main(
            ["--dry-run"], self.environ(ASSIGNEE="octo cat; rm -rf /")
        )
        self.assertEqual(code, 0)
        self.assertIn("gh issue create", out)
        self.assertNotIn("--add-assignee", out)
        self.assertIn("ignoring ASSIGNEE", err)

    def test_live_run_upserts_and_writes_the_step_summary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            summary = Path(tmp) / "summary.md"
            runner = FakeRunner(
                (0, "[]", ""),
                (0, "", ""),
                (0, "https://github.com/example/arco/issues/41\n", ""),
                (0, "", ""),
            )
            code, out, _ = self.run_main(
                [],
                self.environ(ASSIGNEE="octocat", GITHUB_STEP_SUMMARY=str(summary)),
                runner,
            )
            self.assertEqual(code, 0)
            self.assertEqual(
                [argv[1:3] for argv in runner.argv],
                [
                    ["issue", "list"],
                    ["label", "create"],
                    ["issue", "create"],
                    ["issue", "edit"],
                ],
            )
            self.assertIn("opened #41", out)
            text = summary.read_text(encoding="utf-8")
        self.assertIn("## Security Audit Alert", text)
        self.assertIn("opened #41", text)

    def test_live_run_reports_gh_failures(self) -> None:
        code, _, err = self.run_main(
            [], self.environ(), FakeRunner((1, "", "HTTP 401: Bad credentials"))
        )
        self.assertEqual(code, 1)
        self.assertIn("HTTP 401", err)


if __name__ == "__main__":
    unittest.main()
