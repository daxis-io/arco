#!/usr/bin/env python3
"""Keep one tracking issue in step with the scheduled Security Audit.

The scheduled Security Audit (.github/workflows/security-audit.yml) runs each
check in its own job. Its Security Audit Alert job, the only job there with
`issues: write`, runs this script on the default branch after every scheduled
or dispatched run:

* a check that did not succeed, or an advisory exception inside its warning
  window, opens the issue labelled `security-audit`, or comments on it when it
  is already open, so a lapse is announced about two weeks before it happens;
* a run in which every check succeeded and no exception is inside the window
  closes that issue;
* EXERCISE_ALERT=true also opens and then closes an "[exercise]" issue, which
  proves the token, label and issue path without waiting for a real failure.

The issue text carries only GitHub job-result keywords, the run URL, and the
advisory ids and review-by dates that the advisory-exceptions job exported;
every input is validated before use. plan() is pure; main() executes its
actions with the gh CLI, or prints them with --dry-run.

Environment: AUDIT_RESULTS ("<job>=<result>" pairs separated by whitespace),
RUN_URL, UPCOMING_LAPSES (the advisory-exceptions job's `upcoming_lapses`
output), EXERCISE_ALERT, ASSIGNEE (optional login for new tracking issues), and
GH_TOKEN/GH_REPO, which gh reads.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import os
import re
import shlex
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Protocol

LABEL = "security-audit"
LABEL_COLOR = "B60205"
LABEL_DESCRIPTION = "Tracks the scheduled Security Audit"
TITLE = "Scheduled Security Audit needs attention"
EXERCISE_TITLE = f"[exercise] {TITLE}"
RUNBOOK = "docs/runbooks/advisory-exceptions.md"

JOB_RESULTS = frozenset({"success", "failure", "cancelled", "skipped"})
JOB_ID_RE = re.compile(r"[a-z][a-z0-9-]{0,63}")
ADVISORY_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
RUN_URL_RE = re.compile(r"https://[A-Za-z0-9.-]+(?:/[A-Za-z0-9._-]+)+")
LOGIN_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9]|-(?=[A-Za-z0-9])){0,38}")
ISSUE_URL_RE = re.compile(r"/issues/(\d+)\s*$")


@dataclasses.dataclass(frozen=True)
class Lapse:
    """An advisory exception inside its warning window."""

    advisory_id: str
    review_by: dt.date


@dataclasses.dataclass(frozen=True)
class Create:
    """Open an issue labelled LABEL; `assign` hands it to ASSIGNEE."""

    title: str
    body: str
    assign: bool = False


@dataclasses.dataclass(frozen=True)
class Comment:
    issue: int
    body: str


@dataclasses.dataclass(frozen=True)
class Close:
    """Close `issue` with a final comment.

    `issue=None` closes the issue that the preceding Create opened.
    """

    issue: int | None
    body: str


Action = Create | Comment | Close


def parse_results(text: str) -> dict[str, str]:
    """Parse whitespace-separated `job=result` pairs of GitHub job results."""
    results: dict[str, str] = {}
    for token in text.split():
        job, separator, result = token.partition("=")
        if not separator or not JOB_ID_RE.fullmatch(job) or result not in JOB_RESULTS:
            raise ValueError(f"malformed audit result {token!r}")
        if job in results:
            raise ValueError(f"duplicate audit result for {job}")
        results[job] = result
    if not results:
        raise ValueError("AUDIT_RESULTS names no job results")
    return results


def parse_upcoming(text: str) -> list[Lapse]:
    """Parse the advisory-exceptions job's `upcoming_lapses` output.

    An empty value (the job failed before writing it, or was skipped) means no
    list; a failing job is reported through its result instead.
    """
    if not text.strip():
        return []
    try:
        entries = json.loads(text)
    except json.JSONDecodeError as err:
        raise ValueError(f"UPCOMING_LAPSES is not JSON: {err}") from None
    if not isinstance(entries, list):
        raise ValueError("UPCOMING_LAPSES must be a JSON list")

    lapses: list[Lapse] = []
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"id", "review_by"}:
            raise ValueError(f"malformed upcoming lapse {entry!r}")
        advisory_id, review_by = entry["id"], entry["review_by"]
        if not (isinstance(advisory_id, str) and ADVISORY_ID_RE.fullmatch(advisory_id)):
            raise ValueError(f"malformed advisory id {advisory_id!r}")
        if not isinstance(review_by, str) or not ISO_DATE_RE.fullmatch(review_by):
            raise ValueError(f"malformed review-by date {review_by!r}")
        try:
            date = dt.date.fromisoformat(review_by)
        except ValueError:
            raise ValueError(f"malformed review-by date {review_by!r}") from None
        lapses.append(Lapse(advisory_id, date))
    return lapses


def _parse_run_url(text: str) -> str:
    if not RUN_URL_RE.fullmatch(text):
        raise ValueError(f"RUN_URL must be an https URL, got {text!r}")
    return text


def _parse_flag(name: str, text: str) -> bool:
    if text not in ("", "true", "false"):
        raise ValueError(f"{name} must be true or false, got {text!r}")
    return text == "true"


def _lapse_status(lapse: Lapse, *, today: dt.date) -> str:
    date = lapse.review_by.isoformat()
    days_left = (lapse.review_by - today).days
    if days_left < 0:
        return f"lapsed (review-by {date})"
    if days_left == 0:
        return f"review-by {date}, today"
    return f"review-by {date}, {days_left} day{'' if days_left == 1 else 's'} left"


def status_body(
    results: Mapping[str, str],
    *,
    upcoming: Sequence[Lapse],
    run_url: str,
    today: dt.date,
) -> str:
    """Render the issue body or comment for a run that needs attention."""
    lines = [
        "The scheduled Security Audit needs attention.",
        "",
        "| Check | Result |",
        "| --- | --- |",
    ]
    for job, result in results.items():
        shown = result if result == "success" else f"**{result}**"
        lines.append(f"| `{job}` | {shown} |")
    if upcoming:
        lines += ["", "Advisory exceptions inside the warning window:", ""]
        lines += [
            f"- `{lapse.advisory_id}`: {_lapse_status(lapse, today=today)}"
            for lapse in upcoming
        ]
    lines += [
        "",
        f"Run: {run_url}",
        "",
        "Fix each failing check, and remove or re-grant each listed exception, "
        f"per `{RUNBOOK}`. This issue closes automatically after a run in which "
        "every check succeeds and no exception is inside its warning window.",
    ]
    return "\n".join(lines) + "\n"


def recovery_body(run_url: str) -> str:
    return (
        "Every scheduled Security Audit check succeeded and no advisory exception "
        f"is inside its warning window.\n\nRun: {run_url}\n"
    )


def exercise_body(run_url: str) -> str:
    return (
        "Exercise of the Security Audit alert path, requested by a manual dispatch "
        "with `exercise_alert`. The same run closes this issue; nothing needs "
        f"doing.\n\nRun: {run_url}\n"
    )


EXERCISE_CLOSING = (
    "Exercise complete: the alert job opened, labelled and closed this issue."
)


def plan(
    results: Mapping[str, str],
    *,
    upcoming: Sequence[Lapse],
    open_issue: int | None,
    exercise: bool,
    run_url: str,
    today: dt.date,
) -> list[Action]:
    """Decide which issue actions one Security Audit run needs.

    `open_issue` is the open tracking issue, if any. A non-success result or a
    non-empty `upcoming` list needs attention: open the issue, or comment on
    the open one. Otherwise close the open issue, if there is one. `exercise`
    appends an [exercise] issue that is opened and closed in the same run.
    """
    actions: list[Action] = []
    needs_attention = bool(upcoming) or any(
        result != "success" for result in results.values()
    )
    if needs_attention:
        body = status_body(results, upcoming=upcoming, run_url=run_url, today=today)
        if open_issue is None:
            actions.append(Create(TITLE, body, assign=True))
        else:
            actions.append(Comment(open_issue, body))
    elif open_issue is not None:
        actions.append(Close(open_issue, recovery_body(run_url)))

    if exercise:
        actions.append(Create(EXERCISE_TITLE, exercise_body(run_url)))
        actions.append(Close(None, EXERCISE_CLOSING))
    return actions


class GhError(RuntimeError):
    """A gh command failed or printed something unexpected."""


class GitHub(Protocol):
    def find_open_issue(self) -> int | None: ...

    def ensure_label(self) -> None: ...

    def create(self, title: str, body: str) -> int: ...

    def comment(self, issue: int, body: str) -> None: ...

    def close(self, issue: int, body: str) -> None: ...

    def assign(self, issue: int, login: str) -> None: ...


Runner = Callable[..., "subprocess.CompletedProcess[str]"]


class GhCli:
    """Issue operations through gh; GH_TOKEN and GH_REPO select token and repo."""

    def __init__(self, runner: Runner = subprocess.run) -> None:
        self._runner = runner

    def _gh(self, *args: str, stdin: str | None = None) -> str:
        argv = ["gh", *args]
        completed = self._runner(
            argv, input=stdin, capture_output=True, text=True, check=False
        )
        if completed.returncode != 0:
            raise GhError(
                f"{shlex.join(argv)} exited {completed.returncode}: "
                f"{completed.stderr.strip()}"
            )
        return completed.stdout

    def find_open_issue(self) -> int | None:
        listing = json.loads(
            self._gh(
                "issue", "list", "--label", LABEL, "--state", "open",
                "--json", "number,title", "--limit", "100",
            )
        )
        numbers = [
            item["number"]
            for item in listing
            if item.get("title") == TITLE and isinstance(item.get("number"), int)
        ]
        return min(numbers, default=None)

    def ensure_label(self) -> None:
        self._gh(
            "label", "create", LABEL, "--force",
            "--color", LABEL_COLOR, "--description", LABEL_DESCRIPTION,
        )

    def create(self, title: str, body: str) -> int:
        url = self._gh(
            "issue", "create", "--title", title, "--label", LABEL, "--body-file", "-",
            stdin=body,
        )
        match = ISSUE_URL_RE.search(url)
        if match is None:
            raise GhError(f"gh issue create printed no issue URL: {url.strip()!r}")
        return int(match.group(1))

    def comment(self, issue: int, body: str) -> None:
        self._gh("issue", "comment", str(issue), "--body-file", "-", stdin=body)

    def close(self, issue: int, body: str) -> None:
        self._gh("issue", "close", str(issue), "--comment", body)

    def assign(self, issue: int, login: str) -> None:
        self._gh("issue", "edit", str(issue), "--add-assignee", login)


class DryRunGh:
    """Print the gh commands a live run would execute."""

    def __init__(self, open_issue: int | None) -> None:
        self._open_issue = open_issue

    @staticmethod
    def _show(argv: Sequence[str], stdin: str | None = None) -> None:
        print(f"$ {shlex.join(argv)}")
        if stdin is not None:
            for line in stdin.splitlines():
                print(f"  | {line}")

    @staticmethod
    def _ref(issue: int) -> str:
        return str(issue) if issue > 0 else "<new issue>"

    def find_open_issue(self) -> int | None:
        return self._open_issue

    def ensure_label(self) -> None:
        self._show(
            ["gh", "label", "create", LABEL, "--force", "--color", LABEL_COLOR,
             "--description", LABEL_DESCRIPTION]
        )

    def create(self, title: str, body: str) -> int:
        self._show(
            ["gh", "issue", "create", "--title", title, "--label", LABEL,
             "--body-file", "-"],
            body,
        )
        return 0

    def comment(self, issue: int, body: str) -> None:
        self._show(
            ["gh", "issue", "comment", self._ref(issue), "--body-file", "-"], body
        )

    def close(self, issue: int, body: str) -> None:
        self._show(["gh", "issue", "close", self._ref(issue), "--comment", body])

    def assign(self, issue: int, login: str) -> None:
        self._show(["gh", "issue", "edit", self._ref(issue), "--add-assignee", login])


def _issue_ref(issue: int) -> str:
    # A dry run cannot know the number of an issue it did not open.
    return f"#{issue}" if issue > 0 else "a new issue"


def execute(
    actions: Sequence[Action], gh: GitHub, *, assignee: str | None
) -> list[str]:
    """Apply `actions` in order and return one line per outcome."""
    outcomes: list[str] = []
    if any(isinstance(action, Create) for action in actions):
        gh.ensure_label()
    created: int | None = None
    for action in actions:
        if isinstance(action, Create):
            created = gh.create(action.title, action.body)
            outcomes.append(f"opened {_issue_ref(created)}: {action.title}")
            if action.assign and assignee:
                try:
                    gh.assign(created, assignee)
                except GhError as err:
                    outcomes.append(
                        f"could not assign {_issue_ref(created)} to {assignee}: {err}"
                    )
        elif isinstance(action, Comment):
            gh.comment(action.issue, action.body)
            outcomes.append(f"commented on {_issue_ref(action.issue)}")
        else:
            issue = created if action.issue is None else action.issue
            if issue is None:
                raise ValueError("closing a new issue needs a preceding Create")
            gh.close(issue, action.body)
            outcomes.append(f"closed {_issue_ref(issue)}")
    if not outcomes:
        outcomes.append(
            "nothing to do: every check succeeded, no exception is inside its "
            "warning window and no tracking issue is open"
        )
    return outcomes


def main(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    runner: Runner = subprocess.run,
) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the gh commands instead of running them",
    )
    parser.add_argument(
        "--open-issue",
        type=int,
        metavar="NUMBER",
        help="with --dry-run, treat this issue as the open tracking issue",
    )
    args = parser.parse_args(argv)
    env = os.environ if environ is None else environ

    try:
        results = parse_results(env.get("AUDIT_RESULTS", ""))
        upcoming = parse_upcoming(env.get("UPCOMING_LAPSES", ""))
        run_url = _parse_run_url(env.get("RUN_URL", ""))
        exercise = _parse_flag("EXERCISE_ALERT", env.get("EXERCISE_ALERT", ""))
    except ValueError as err:
        print(f"security audit alert: {err}", file=sys.stderr)
        return 2

    assignee: str | None = env.get("ASSIGNEE", "") or None
    if assignee is not None and not LOGIN_RE.fullmatch(assignee):
        print(
            f"security audit alert: ignoring ASSIGNEE {assignee!r}: not a GitHub login",
            file=sys.stderr,
        )
        assignee = None

    gh: GitHub = DryRunGh(args.open_issue) if args.dry_run else GhCli(runner)
    try:
        actions = plan(
            results,
            upcoming=upcoming,
            open_issue=gh.find_open_issue(),
            exercise=exercise,
            run_url=run_url,
            today=dt.date.today(),
        )
        outcomes = execute(actions, gh, assignee=assignee)
    except (GhError, ValueError) as err:
        print(f"security audit alert: {err}", file=sys.stderr)
        return 1

    for outcome in outcomes:
        print(outcome)
    summary_path = env.get("GITHUB_STEP_SUMMARY")
    if summary_path and not args.dry_run:
        with open(summary_path, "a", encoding="utf-8") as summary:
            summary.write("## Security Audit Alert\n\n")
            summary.writelines(f"- {outcome}\n" for outcome in outcomes)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
