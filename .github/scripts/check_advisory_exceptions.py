#!/usr/bin/env python3
"""Keep deny.toml advisory suppressions accountable.

cargo-deny reports success for advisories listed in [advisories].ignore. This
checker supplies the lifecycle metadata and expiry control that cargo-deny does
not provide natively. Each lane runs it differently:

* pull request CI requires a tracking issue, granted date and review-by date,
  and with --warn-within-days only warns about review dates: an exception
  inside the window, or already lapsed, never fails an unrelated change;
* Release Tag Discipline passes --check-expiry, so a release tag fails while
  any exception is past its review-by date;
* the scheduled Security Audit passes --check-expiry and --warn-within-days. It
  fails on a lapse, and its advisory-exceptions job exports the exceptions
  inside the window as the `upcoming_lapses` step output, which the Security
  Audit Alert job turns into a tracking issue before the lapse.

On GitHub Actions (GITHUB_ACTIONS=true) problems and warnings are also emitted
as workflow annotations. When GITHUB_OUTPUT is set and --warn-within-days is
given, the exceptions inside the window are appended to it as
`upcoming_lapses=<JSON list of {"id", "review_by"}>`. This script never changes
repository issues; see .github/scripts/security_audit_alert.py.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DENY_TOML = REPO_ROOT / "deny.toml"
RUNBOOK = "docs/runbooks/advisory-exceptions.md"
REMEDY = (
    "Re-check the upstream constraint, then drop the entry or re-grant it with "
    f"fresh evidence ({RUNBOOK})"
)

TRACKING_RE = re.compile(r"tracking #(\d+)")
GRANTED_RE = re.compile(r"granted (\d{4}-\d{2}-\d{2})")
REVIEW_BY_RE = re.compile(r"review-by (\d{4}-\d{2}-\d{2})")
# Advisory ids copied into the step output must be plain tokens such as
# RUSTSEC-2026-0194, GHSA-2f9f-gq7v-9h6m or CVE-2026-43868.
OUTPUT_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
UNSAFE_OUTPUT_ID = "non-standard-id"


class Lapse(NamedTuple):
    """An exception whose review-by date is inside the warning window."""

    advisory_id: str
    review_by: dt.date


def _parse_date(raw: str) -> dt.date | None:
    try:
        return dt.date.fromisoformat(raw)
    except ValueError:
        return None


def check_exceptions(
    deny_toml: str, *, today: dt.date, check_expiry: bool
) -> list[str]:
    """Return one problem per malformed or, when requested, expired exception."""
    config = tomllib.loads(deny_toml)
    ignored = config.get("advisories", {}).get("ignore", [])

    problems: list[str] = []
    for position, entry in enumerate(ignored):
        if not isinstance(entry, dict):
            problems.append(
                f"[advisories].ignore[{position}] ({entry!r}) is a bare id: use "
                f"{{ id = ..., reason = ... }} and document it per {RUNBOOK}"
            )
            continue

        advisory_id = entry.get("id", f"<entry {position}>")
        reason = entry.get("reason", "")
        tracking = TRACKING_RE.search(reason)
        granted = GRANTED_RE.search(reason)
        review_by = REVIEW_BY_RE.search(reason)

        if tracking is None:
            problems.append(
                f"{advisory_id}: reason must name the tracking issue as "
                "'tracking #<number>'"
            )
        granted_date = None if granted is None else _parse_date(granted.group(1))
        if granted_date is None:
            problems.append(
                f"{advisory_id}: reason must record 'granted <YYYY-MM-DD>'"
            )
        deadline = None if review_by is None else _parse_date(review_by.group(1))
        if deadline is None:
            problems.append(
                f"{advisory_id}: reason must record 'review-by <YYYY-MM-DD>'"
            )
            continue

        if granted_date is not None and deadline < granted_date:
            problems.append(
                f"{advisory_id}: review-by date must not precede the granted date"
            )
        elif granted_date is not None and (deadline - granted_date).days > 90:
            problems.append(
                f"{advisory_id}: exception window exceeds 90 days"
            )

        if check_expiry and deadline < today:
            problems.append(
                f"{advisory_id}: exception lapsed on {deadline.isoformat()}. {REMEDY}"
            )

    return problems


def upcoming_lapses(
    deny_toml: str, *, today: dt.date, within_days: int
) -> list[Lapse]:
    """Return exceptions whose review-by date is at most `within_days` away.

    Exceptions already past their review-by date stay in the list. Entries
    without a readable review-by date are left to check_exceptions().
    """
    config = tomllib.loads(deny_toml)
    ignored = config.get("advisories", {}).get("ignore", [])

    lapses: list[Lapse] = []
    for position, entry in enumerate(ignored):
        if not isinstance(entry, dict):
            continue
        review_by = REVIEW_BY_RE.search(entry.get("reason", ""))
        deadline = None if review_by is None else _parse_date(review_by.group(1))
        if deadline is not None and (deadline - today).days <= within_days:
            lapses.append(Lapse(entry.get("id", f"<entry {position}>"), deadline))
    return lapses


def _lapse_warning(lapse: Lapse, *, today: dt.date) -> tuple[str, str]:
    """Return the annotation title and message for one exception in the window."""
    date = lapse.review_by.isoformat()
    days_left = (lapse.review_by - today).days
    if days_left < 0:
        return (
            "Advisory exception lapsed",
            f"{lapse.advisory_id}: exception lapsed on {date}. {REMEDY}",
        )
    if days_left == 0:
        when = "today"
    else:
        when = f"in {days_left} day" + ("" if days_left == 1 else "s")
    return (
        "Advisory exception expires soon",
        f"{lapse.advisory_id}: exception reaches its review-by date {date} {when}. "
        f"{REMEDY}",
    )


def _one_line(text: str) -> str:
    """Show line breaks visibly: the runner reads workflow commands from stderr too."""
    return text.replace("\r", "\\r").replace("\n", "\\n")


def _escape_data(text: str) -> str:
    """Escape a workflow-command message so it stays on one command line."""
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _escape_property(text: str) -> str:
    return _escape_data(text).replace(":", "%3A").replace(",", "%2C")


def _annotation(level: str, title: str, message: str) -> str:
    return f"::{level} title={_escape_property(title)}::{_escape_data(message)}"


def _output_id(advisory_id: object) -> str:
    if isinstance(advisory_id, str) and OUTPUT_ID_RE.fullmatch(advisory_id):
        return advisory_id
    return UNSAFE_OUTPUT_ID


def _write_github_output(path: str, lapses: Sequence[Lapse]) -> None:
    entries = [
        {"id": _output_id(lapse.advisory_id), "review_by": lapse.review_by.isoformat()}
        for lapse in lapses
    ]
    payload = json.dumps(entries, separators=(",", ":"))
    with open(path, "a", encoding="utf-8") as output:
        output.write(f"upcoming_lapses={payload}\n")


def _iso_date(raw: str) -> dt.date:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {raw!r}")
    try:
        return dt.date.fromisoformat(raw)
    except ValueError as err:
        raise argparse.ArgumentTypeError(f"invalid date {raw!r}: {err}") from None


def _days(raw: str) -> int:
    try:
        days = int(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a day count, got {raw!r}") from None
    if days < 0:
        raise argparse.ArgumentTypeError("the warning window cannot be negative")
    return days


def main(
    argv: Sequence[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> int:
    env = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "deny_toml",
        nargs="?",
        type=Path,
        default=DEFAULT_DENY_TOML,
        help="path to deny.toml (default: repository root)",
    )
    parser.add_argument(
        "--check-expiry",
        action="store_true",
        help="also fail when an exception is past its review-by date",
    )
    parser.add_argument(
        "--warn-within-days",
        type=_days,
        metavar="N",
        help=(
            "warn about exceptions whose review-by date is at most N days away; "
            "without --check-expiry a lapsed exception also only warns"
        ),
    )
    parser.add_argument(
        "--today",
        type=_iso_date,
        metavar="YYYY-MM-DD",
        help="evaluate review dates as of this day instead of the current date",
    )
    args = parser.parse_args(argv)

    today = dt.date.today() if args.today is None else args.today
    text = args.deny_toml.read_text(encoding="utf-8")
    problems = check_exceptions(text, today=today, check_expiry=args.check_expiry)
    lapses = (
        []
        if args.warn_within_days is None
        else upcoming_lapses(text, today=today, within_days=args.warn_within_days)
    )
    annotate = env.get("GITHUB_ACTIONS") == "true"

    output_path = env.get("GITHUB_OUTPUT")
    if output_path and args.warn_within_days is not None:
        _write_github_output(output_path, lapses)

    for lapse in lapses:
        if args.check_expiry and lapse.review_by < today:
            continue  # reported below as a policy violation
        title, message = _lapse_warning(lapse, today=today)
        print(f"warning: {_one_line(message)}", file=sys.stderr)
        if annotate:
            print(_annotation("warning", title, message))

    if problems:
        print(f"{args.deny_toml}: advisory exception policy violated", file=sys.stderr)
        for problem in problems:
            print(f"  - {_one_line(problem)}", file=sys.stderr)
            if annotate:
                print(
                    _annotation("error", "Advisory exception policy violated", problem)
                )
        return 1

    status = (
        "tracked and unexpired"
        if args.check_expiry
        else "carry the required lifecycle metadata"
    )
    print(f"{args.deny_toml}: advisory exceptions {status}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
