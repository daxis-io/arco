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

## Current quick-xml exception

RUSTSEC-2026-0194 and RUSTSEC-2026-0195 affect quick-xml before 0.41.0.
Production storage paths resolve quick-xml 0.41.0, the release RustSec lists as
patched for both: the vendored object_store 0.11.2 requires it, so the XML that
S3, R2, Azure, GCS and HTTP storage endpoints return reaches only that parser.
Its per-element namespace cap bounds RUSTSEC-2026-0195. Its duplicate-attribute
check is much cheaper than before, but it is not resistant to attribute names
crafted to collide, so a hostile or compromised provider can still make one
start tag cost quadratic CPU. That residual RUSTSEC-2026-0194 risk stays open
on #327. Storage endpoints and credentials are operator-configured; API callers
cannot submit raw XML to these parsers.

The frozen lock still contains quick-xml 0.37.5 through reqsign 0.16.5 and
quick-xml 0.38.4 through opendal 0.55.0. Both come only from the iceberg 0.8.0
REST client, which `arco-integration-tests` runs against an in-process catalog
on a loopback listener. cargo-deny matches advisories against every locked
package, including test-only ones, so both exceptions stay active for those
copies. Two checks in the PR CI `Cargo Deny` job keep them test-only:

- The `[bans]` wrapper chain in `deny.toml` makes `cargo deny check bans` fail
  when a crate outside the chain depends directly on quick-xml <0.41, opendal,
  reqsign, iceberg or iceberg-catalog-rest. cargo-deny 0.18.9, the version CI
  installs, can leave out a dependency switched on through a weak dependency
  feature. It does not see reqsign's quick-xml edge and reports that wrapper
  as unused.
- `.github/scripts/check_locked_bans.py` applies the same chain to every edge
  in Cargo.lock, which records each dependency however it was switched on. It
  also fails when any workspace member other than `arco-integration-tests`
  reaches quick-xml <0.41.

The 2026-11-24 grant ran through 2026-12-24. Fresh evidence from 2026-11-29
supports a 60-day renewal from 2026-11-29 through 2027-01-28, granted while
the production copy was still reachable; it falls due after the year-end
holidays rather than during them. The remaining reachability is test-only.
[Tracking issue #327](https://github.com/daxis-io/arco/issues/327)

Both lockfile-only probes were re-run on 2026-11-29, after the object_store
requirement moved to 0.41.0.

```text
cargo update -p quick-xml@0.37.5 --precise 0.41.0 --dry-run
  blocked by quick-xml ^0.37 in reqsign 0.16.5 through iceberg 0.8.0
cargo update -p quick-xml@0.38.4 --precise 0.41.0 --dry-run
  blocked by quick-xml ^0.38 in opendal 0.55.0 through iceberg 0.8.0
```

The probes exit 101 without changing the lockfile. The crates.io index has no
newer release inside the locked ranges: reqsign 0.16.5, opendal 0.55.0 and
iceberg 0.8.0 are the latest of their lines, and every reqsign 0.16 release that
iceberg 0.8.0 accepts requires `^0.37`. The next Iceberg client line, 0.9,
requires Rust 1.92, above the workspace's toolchain at the time of those probes.

At review time, try upgrading each locked quick-xml line to 0.41 or later and
inspect the constraint Cargo reports. Retire this exception, the `[bans]`
chain and the `TEST_ONLY` entry in `check_locked_bans.py` when the Iceberg
client resolves a patched quick-xml line or leaves the workspace. Confirm that
no quick-xml <0.41 remains with `cargo tree -i` or the lock checker, not with
cargo-deny 0.18.9, which does not see every copy.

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
