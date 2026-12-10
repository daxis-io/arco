"""Regression tests for the deny.toml advisory-exception policy checker."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_advisory_exceptions import (  # noqa: E402
    DEFAULT_DENY_TOML,
    Lapse,
    check_exceptions,
    main,
    upcoming_lapses,
)

TODAY = dt.date(2026, 8, 2)

ANNOTATED = """
[advisories]
ignore = [
    { id = "RUSTSEC-2026-0194", reason = "blocked upstream; tracking #327; granted 2026-07-05; review-by 2026-09-30" },
]
"""

BARE_ID = """
[advisories]
ignore = ["RUSTSEC-2026-0194"]
"""

NO_TRACKING = """
[advisories]
ignore = [
    { id = "RUSTSEC-2026-0194", reason = "blocked upstream; granted 2026-07-05; review-by 2026-09-30" },
]
"""

LAPSED = """
[advisories]
ignore = [
    { id = "RUSTSEC-2026-0194", reason = "blocked upstream; tracking #327; granted 2026-02-01; review-by 2026-04-30" },
]
"""

OVERLONG = """
[advisories]
ignore = [
    { id = "RUSTSEC-2026-0194", reason = "blocked upstream; tracking #327; granted 2026-07-05; review-by 2026-10-31" },
]
"""

# Review-by 2026-12-24: inside a 14-day window from 2026-12-10 and lapsed from
# 2026-12-25, the same shape as the exceptions committed on 2026-11-24.
EXPIRING = """
[advisories]
ignore = [
    { id = "RUSTSEC-2026-0194", reason = "blocked upstream; tracking #327; granted 2026-11-24; review-by 2026-12-24" },
    { id = "RUSTSEC-2026-0543", reason = "no patched release; tracking #465; granted 2026-11-24; review-by 2027-02-20" },
]
"""

# A TOML string may hold a newline. Printed raw inside a GitHub annotation it
# would start a second workflow command.
INJECTED = """
[advisories]
ignore = [
    { id = "RUSTSEC-2026-0194\\n::warning::forged", reason = "granted 2026-11-24; review-by 2026-12-24" },
]
"""

EXPIRING_LAPSE = Lapse("RUSTSEC-2026-0194", dt.date(2026, 12, 24))


class CheckAdvisoryExceptionsTest(unittest.TestCase):
    def test_annotated_exception_passes(self) -> None:
        self.assertEqual(
            check_exceptions(ANNOTATED, today=TODAY, check_expiry=True), []
        )

    def test_bare_advisory_id_is_rejected(self) -> None:
        problems = check_exceptions(BARE_ID, today=TODAY, check_expiry=False)
        self.assertEqual(len(problems), 1)
        self.assertIn("bare id", problems[0])

    def test_missing_tracking_issue_is_rejected(self) -> None:
        problems = check_exceptions(NO_TRACKING, today=TODAY, check_expiry=False)
        self.assertEqual(len(problems), 1)
        self.assertIn("tracking #<number>", problems[0])

    def test_lapsed_review_date_fails_only_expiry_check(self) -> None:
        self.assertEqual(check_exceptions(LAPSED, today=TODAY, check_expiry=False), [])
        problems = check_exceptions(LAPSED, today=TODAY, check_expiry=True)
        self.assertEqual(len(problems), 1)
        self.assertIn("lapsed on 2026-04-30", problems[0])

    def test_exception_window_cannot_exceed_ninety_days(self) -> None:
        problems = check_exceptions(OVERLONG, today=TODAY, check_expiry=False)
        self.assertEqual(len(problems), 1)
        self.assertIn("exceeds 90 days", problems[0])

    def test_no_ignore_section_is_allowed(self) -> None:
        self.assertEqual(
            check_exceptions("[advisories]\n", today=TODAY, check_expiry=True), []
        )

    def test_committed_deny_toml_satisfies_policy(self) -> None:
        # Checked the day after the 2026-11-24 grants lapsed, so every committed
        # exception must have been re-granted with fresh evidence or removed.
        problems = check_exceptions(
            DEFAULT_DENY_TOML.read_text(encoding="utf-8"),
            today=dt.date(2026, 12, 25),
            check_expiry=True,
        )
        self.assertEqual(problems, [])


class UpcomingLapsesTest(unittest.TestCase):
    def test_exception_near_review_by_warns_without_failing(self) -> None:
        today = dt.date(2026, 12, 15)
        self.assertEqual(
            upcoming_lapses(EXPIRING, today=today, within_days=14), [EXPIRING_LAPSE]
        )
        for check_expiry in (False, True):
            self.assertEqual(
                check_exceptions(EXPIRING, today=today, check_expiry=check_expiry),
                [],
            )

    def test_warning_window_opens_exactly_n_days_before_review_by(self) -> None:
        self.assertEqual(
            upcoming_lapses(EXPIRING, today=dt.date(2026, 12, 9), within_days=14), []
        )
        self.assertEqual(
            upcoming_lapses(EXPIRING, today=dt.date(2026, 12, 10), within_days=14),
            [EXPIRING_LAPSE],
        )

    def test_lapsed_exception_stays_inside_the_window(self) -> None:
        self.assertEqual(
            upcoming_lapses(EXPIRING, today=dt.date(2026, 12, 25), within_days=14),
            [EXPIRING_LAPSE],
        )

    def test_entries_without_a_review_date_are_left_to_the_policy_check(self) -> None:
        for text in (BARE_ID, NO_TRACKING.replace("review-by", "review")):
            with self.subTest(text=text):
                self.assertEqual(
                    upcoming_lapses(text, today=TODAY, within_days=400), []
                )


class CommandLineTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.deny_toml = self.dir / "deny.toml"
        self.deny_toml.write_text(EXPIRING, encoding="utf-8")

    def run_main(
        self, *args: str, environ: dict[str, str] | None = None
    ) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = main(
                [str(self.deny_toml), *args],
                environ={} if environ is None else environ,
            )
        return code, stdout.getvalue(), stderr.getvalue()

    def test_today_override_reports_lapse(self) -> None:
        code, _, err = self.run_main("--check-expiry", "--today", "2026-12-25")
        self.assertEqual(code, 1)
        self.assertIn("RUSTSEC-2026-0194: exception lapsed on 2026-12-24", err)

        code, _, _ = self.run_main("--today", "2026-12-25")
        self.assertEqual(code, 0)

        code, _, _ = self.run_main("--check-expiry", "--today", "2026-12-24")
        self.assertEqual(code, 0)

    def test_pull_request_mode_warns_on_lapse_without_failing(self) -> None:
        code, out, err = self.run_main(
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-25",
            environ={"GITHUB_ACTIONS": "true"},
        )
        self.assertEqual(code, 0)
        self.assertIn(
            "::warning title=Advisory exception lapsed::"
            "RUSTSEC-2026-0194: exception lapsed on 2026-12-24.",
            out,
        )
        self.assertIn("warning: RUSTSEC-2026-0194: exception lapsed on 2026-12-24", err)
        self.assertNotIn("RUSTSEC-2026-0543", out + err)

    def test_exception_inside_the_window_warns_with_days_left(self) -> None:
        code, out, err = self.run_main(
            "--check-expiry",
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-15",
            environ={"GITHUB_ACTIONS": "true"},
        )
        self.assertEqual(code, 0)
        self.assertIn(
            "::warning title=Advisory exception expires soon::"
            "RUSTSEC-2026-0194: exception reaches its review-by date 2026-12-24 "
            "in 9 days.",
            out,
        )
        self.assertIn("warning: RUSTSEC-2026-0194", err)

    def test_review_by_today_is_still_a_warning(self) -> None:
        code, out, _ = self.run_main(
            "--check-expiry",
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-24",
            environ={"GITHUB_ACTIONS": "true"},
        )
        self.assertEqual(code, 0)
        self.assertIn(
            "RUSTSEC-2026-0194: exception reaches its review-by date 2026-12-24 today.",
            out,
        )

    def test_lapse_under_check_expiry_is_an_error_annotation_only(self) -> None:
        code, out, _ = self.run_main(
            "--check-expiry",
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-25",
            environ={"GITHUB_ACTIONS": "true"},
        )
        self.assertEqual(code, 1)
        self.assertIn(
            "::error title=Advisory exception policy violated::"
            "RUSTSEC-2026-0194: exception lapsed on 2026-12-24.",
            out,
        )
        self.assertNotIn("::warning", out)

    def test_annotations_are_emitted_only_on_github_actions(self) -> None:
        code, out, err = self.run_main(
            "--warn-within-days", "14", "--today", "2026-12-15"
        )
        self.assertEqual(code, 0)
        self.assertNotIn("::", out)
        self.assertIn("warning: RUSTSEC-2026-0194", err)

    def test_annotation_text_cannot_start_another_workflow_command(self) -> None:
        self.deny_toml.write_text(INJECTED, encoding="utf-8")
        code, out, err = self.run_main(
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-15",
            environ={"GITHUB_ACTIONS": "true"},
        )
        self.assertEqual(code, 1)
        lines = out.splitlines()
        self.assertTrue(lines)
        for line in lines:
            self.assertRegex(line, r"^::(warning|error) title=Advisory exception")
        self.assertIn("RUSTSEC-2026-0194%0A::warning::forged", out)
        # The runner also reads workflow commands from stderr.
        for line in err.splitlines():
            self.assertFalse(line.startswith("::"), line)
        self.assertIn("RUSTSEC-2026-0194\\n::warning::forged", err)

    def test_github_output_lists_exceptions_inside_the_window(self) -> None:
        output = self.dir / "github_output"
        code, _, _ = self.run_main(
            "--check-expiry",
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-15",
            environ={"GITHUB_OUTPUT": str(output)},
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            output.read_text(encoding="utf-8"),
            'upcoming_lapses=[{"id":"RUSTSEC-2026-0194","review_by":"2026-12-24"}]\n',
        )

    def test_github_output_is_written_when_the_check_fails(self) -> None:
        output = self.dir / "github_output"
        code, _, _ = self.run_main(
            "--check-expiry",
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-25",
            environ={"GITHUB_OUTPUT": str(output)},
        )
        self.assertEqual(code, 1)
        self.assertEqual(
            output.read_text(encoding="utf-8"),
            'upcoming_lapses=[{"id":"RUSTSEC-2026-0194","review_by":"2026-12-24"}]\n',
        )

    def test_github_output_is_empty_outside_the_window(self) -> None:
        output = self.dir / "github_output"
        code, _, _ = self.run_main(
            "--check-expiry",
            "--warn-within-days",
            "14",
            "--today",
            "2026-11-29",
            environ={"GITHUB_OUTPUT": str(output)},
        )
        self.assertEqual(code, 0)
        self.assertEqual(output.read_text(encoding="utf-8"), "upcoming_lapses=[]\n")

    def test_github_output_needs_a_warning_window(self) -> None:
        output = self.dir / "github_output"
        code, _, _ = self.run_main(
            "--check-expiry",
            "--today",
            "2026-12-15",
            environ={"GITHUB_OUTPUT": str(output)},
        )
        self.assertEqual(code, 0)
        self.assertFalse(output.exists())

    def test_github_output_never_carries_an_unvalidated_id(self) -> None:
        self.deny_toml.write_text(INJECTED, encoding="utf-8")
        output = self.dir / "github_output"
        self.run_main(
            "--warn-within-days",
            "14",
            "--today",
            "2026-12-15",
            environ={"GITHUB_OUTPUT": str(output)},
        )
        self.assertEqual(
            output.read_text(encoding="utf-8"),
            'upcoming_lapses=[{"id":"non-standard-id","review_by":"2026-12-24"}]\n',
        )

    def test_malformed_today_and_window_are_rejected(self) -> None:
        for args in (
            ("--today", "2026-13-01"),
            ("--today", "tomorrow"),
            ("--warn-within-days", "-1"),
            ("--warn-within-days", "two"),
        ):
            with self.subTest(args=args), self.assertRaises(SystemExit):
                self.run_main(*args)


if __name__ == "__main__":
    unittest.main()
