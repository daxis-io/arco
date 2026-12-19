# Advisory Exception Runbook

## Status

Active from 2026-08-02.

## Policy

Entries in `[advisories].ignore` make `cargo deny check advisories` succeed while
the workspace still contains the vulnerability. Exceptions are therefore
granted, never permanent. Every entry must be a table whose `reason` records:

- `tracking #<issue>` for the removal work;
- `granted <YYYY-MM-DD>`;
- `review-by <YYYY-MM-DD>`;
- the Arco-specific reachability assessment; and
- the concrete dependency condition that permits removal.

An exception gets its own issue and review. It must not be hidden inside an
unrelated feature change. Three lanes run
`.github/scripts/check_advisory_exceptions.py`:

| Lane | Missing metadata | Within 14 days of review-by | Past review-by |
| --- | --- | --- | --- |
| Pull request CI (`Cargo Deny (Advisories)`) | fails | warns | warns |
| `Release Tag Discipline` on a `v*` tag | fails | not checked | fails |
| Scheduled `Security Audit` | fails | warns and alerts | fails and alerts |

Pull request CI never fails on a date, so an unrelated change is never forced
to carry a renewal; its exception check runs even when `cargo deny check
advisories` fails. A release tag cannot ship a lapsed suppression, because
Release SBOM publishes only after `Release Tag Discipline` succeeds.

### Scheduled audit and alert issue

The scheduled Security Audit runs cargo-deny advisories, the exception
lifecycle check, the cargo-deny bans/licenses/sources policy and the Python
dependency audit as separate jobs, so one failing check cannot hide another.
`Security Audit Status` is the read-only consolidated check and job summary.

`Security Audit Alert` is the only job in that workflow with a write
permission (`issues: write`). It runs on `main` after every scheduled or
manually dispatched run and keeps one issue, titled "Scheduled Security Audit
needs attention" and labelled `security-audit`, in step with the audit:

- it opens the issue, or comments on the open one, when any check did not
  succeed or any exception is within 14 days of its review-by date, so the
  issue opens about two weeks before a lapse rather than after it;
- it closes the issue after a run in which every check succeeds and no
  exception is inside that window;
- the issue text holds only the check results, the exception ids with their
  review-by dates, and the run link.

To prove the path, dispatch the Security Audit workflow on `main` with
`exercise_alert` enabled: that run also opens and immediately closes an
`[exercise]` issue. Set the repository variable `SECURITY_AUDIT_ASSIGNEE` to a
maintainer login to have new tracking issues assigned. GitHub disables
scheduled workflows in a public repository after 60 days without repository
activity, and the alert cannot fire while the workflow is disabled; re-enable
it from the Actions tab if that happens.

## Granting and reviewing

1. Prove that a lockfile-only upgrade cannot reach the patched dependency.
2. Record the upstream constraint and reachability assessment on the tracking
   issue.
3. Add a dated exception with a review window no longer than 90 days.
4. Run `python3 .github/scripts/check_advisory_exceptions.py --check-expiry`
   and `cargo deny check advisories`. Add `--today <YYYY-MM-DD>` to check the
   exceptions as of a planned release date, and `--warn-within-days 14` to see
   what the scheduled audit will report.
5. At review, repeat the upgrade probe. Remove the exception as soon as the
   patched dependency resolves; otherwise record fresh evidence before changing
   the review date.

## Retired quick-xml exception

RUSTSEC-2026-0194 and RUSTSEC-2026-0195 affect quick-xml before 0.41.0. Their
exceptions are gone, along with the test-only `[bans]` chain in `deny.toml`
and the `TEST_ONLY` entry in `.github/scripts/check_locked_bans.py`. The older
copies came only from the iceberg 0.8.0 REST client in
`arco-integration-tests`, through reqsign 0.16.5 (quick-xml 0.37.5) and opendal
0.55.0 (quick-xml 0.38.4). That client moved to iceberg 0.11, which depends on
neither, so the lock now holds quick-xml 0.42.0 only (object_store 0.14.3 requires it),
a release after 0.41.0, the release RustSec lists as patched for both.

Production storage paths reach that parser through the vendored object_store
0.14.3, which parses the XML that S3, R2, Azure, GCS and HTTP storage endpoints
return. Its per-element namespace cap bounds RUSTSEC-2026-0195. Its
duplicate-attribute check is much cheaper than before, but it is not resistant
to attribute names crafted to collide, so a hostile or compromised provider
can still make one start tag cost quadratic CPU. That residual RUSTSEC-2026-0194
risk stays open on #327. Storage endpoints and credentials are
operator-configured; API callers cannot submit raw XML to these parsers.
[Tracking issue #327](https://github.com/daxis-io/arco/issues/327)

To confirm that no quick-xml below 0.41 has come back, list every locked copy
with `grep -A1 'name = "quick-xml"' Cargo.lock`. Do not rely on cargo-deny
0.18.9, which does not see every copy.

While the exception was active, the lockfile-only probes of 2026-11-29
(`cargo update -p quick-xml@0.37.5 --precise 0.41.0 --dry-run`, and the same
for 0.38.4) were blocked by quick-xml `^0.37` in reqsign 0.16.5 and `^0.38` in
opendal 0.55.0, both through iceberg 0.8.0, the latest releases of their lines.
The next Iceberg client line, 0.9, required Rust 1.92, above the workspace's
toolchain at the time of those probes.

## Current Chrono maintenance exceptions

RustSec lists `chrono` and `chrono-tz` as unmaintained, with every version
affected and no patched versions. A re-check of rustsec/advisory-db at
`ab9242e9` on 2026-11-29 found both notices unchanged since they were assigned
on 2026-11-17: `informational = "unmaintained"` and `patched = []`. The lock
holds chrono 0.4.45 and chrono-tz 0.10.4, the newest releases on crates.io.
[Chrono notice](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) ·
[Chrono TZ notice](https://rustsec.org/advisories/RUSTSEC-2026-0555.html)

Reachability inventory on 2026-11-29:

- `chrono` is a direct dependency of 15 of the 19 workspace crates, with 1,015
  `chrono::` and `chrono_tz::` references in 213 Rust files under `crates/` and
  `tools/`. It carries RFC 3339 parsing, timestamp serialization and scheduled
  run evaluation. The cron 0.15 schedule parser takes and returns Chrono types,
  so the schedule path cannot leave Chrono without replacing or wrapping cron.
- `chrono-tz` is a direct dependency only of `arco-api`, which validates
  user-supplied schedule time zones in its manifest and orchestration routes,
  and `arco-flow`, whose schedule controller evaluates schedules in IANA time
  zones.
- Arrow, Parquet, object_store, gcp_auth and the Iceberg client depend on
  Chrono transitively, and Arrow reaches `chrono-tz` through the workspace's
  Arrow `chrono-tz` feature. `unmaintained = "workspace"` does not fail on
  transitive edges, so removal depends only on the direct workspace
  dependencies.

```text
git grep -l -E 'chrono(_tz)?::' -- 'crates/**.rs' 'tools/**.rs' | wc -l      # 213
git grep -o -h -E 'chrono(_tz)?::' -- 'crates/**.rs' 'tools/**.rs' | wc -l   # 1015
```

Future defects and IANA database staleness remain maintenance risks.

The 2026-11-24 grants ran through 2026-12-24. Replacing Chrono touches 15
crates and the schedule semantics, so it could not land before then. The
grants are renewed for 89 days, from 2026-11-29 through 2027-02-26, the last
weekday inside the 90-day limit. Remove each grant when the affected Arco paths
move to maintained dependencies or RustSec recognizes a maintained release for
the corresponding crate. RustSec names jiff and time as maintained
alternatives. Check timestamp serialization and schedule behavior across DST
when changing these dependencies.
[Tracking issue #465](https://github.com/daxis-io/arco/issues/465)
