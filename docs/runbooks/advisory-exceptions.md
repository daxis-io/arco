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
unrelated feature change. The normal CI gate rejects missing metadata. The
scheduled Security Audit additionally rejects expired review dates and exposes
the result through its read-only `Security Audit Status` check and job summary.

## Granting and reviewing

1. Prove that a lockfile-only upgrade cannot reach the patched dependency.
2. Record the upstream constraint and reachability assessment on the tracking
   issue.
3. Add a dated exception with a review window no longer than 90 days.
4. Run `python3 .github/scripts/check_advisory_exceptions.py --check-expiry`
   and `cargo deny check advisories`.
5. At review, repeat the upgrade probe. Remove the exception as soon as the
   patched dependency resolves; otherwise record fresh evidence before changing
   the review date.

## Current quick-xml exception

RUSTSEC-2026-0194 and RUSTSEC-2026-0195 affect quick-xml before 0.41.0. The
frozen lock contains two affected quick-xml lines with three dependents:

- quick-xml 0.37.5 through the vendored object_store 0.11.2, which requires
  `^0.37.0`. This copy is production-reachable: object_store backs the
  `arco-storage-s3`, `arco-storage-azure`, `arco-storage-gcs` and
  `arco-storage-object-store` adapters, which `arco-api`, `arco-compactor`,
  `arco-flow` and `arco-uc` reach through `arco-storage`.
- quick-xml 0.37.5 through reqsign 0.16.5, and quick-xml 0.38.4 through opendal
  0.55.0. Both come only from the iceberg 0.8.0 REST client in the unpublished
  `arco-integration-tests` crate, so they are test-only.

The object_store S3 (also used for R2), Azure and GCS clients all parse XML
responses from authenticated storage endpoints with quick-xml, so no supported
provider avoids the parser. Storage endpoints and credentials are
operator-configured; API callers cannot submit raw XML to these parsers. A
hostile or compromised provider can still return XML that consumes excessive
CPU or memory. Provider qualification does not remove that risk.

The 2026-11-24 grant ran through 2026-12-24. Fresh evidence from 2026-11-29
supports a 60-day renewal from 2026-11-29 through 2027-01-28. The window is
shorter than the Chrono grants because the production copy is still reachable,
and it falls due after the year-end holidays rather than during them. The
hostile-provider denial-of-service risk remains. [Tracking issue #327](https://github.com/daxis-io/arco/issues/327)

Both lockfile-only probes failed again on 2026-11-29 against the live crates.io
index, and the inverse dependency trees match the list above.

```text
cargo update -p quick-xml@0.37.5 --precise 0.41.0 --dry-run
  blocked by quick-xml ^0.37.0 in vendored object_store 0.11.2
cargo update -p quick-xml@0.38.4 --precise 0.41.0 --dry-run
  blocked by quick-xml ^0.38 in opendal 0.55.0 through iceberg 0.8.0
cargo tree -i quick-xml@0.37.5 --all-features --target all -e normal
  object_store 0.11.2 -> the four arco-storage adapters; reqsign 0.16.5 -> iceberg 0.8.0
cargo tree -i quick-xml@0.38.4 --all-features --target all -e normal
  opendal 0.55.0 -> iceberg 0.8.0 -> arco-integration-tests
```

Both update probes exit 101 without changing the lockfile. The crates.io index
has no newer release inside the locked ranges: object_store 0.11.2, reqsign
0.16.5, opendal 0.55.0 and iceberg 0.8.0 are the latest of their lines, and
every reqsign 0.16 release that iceberg 0.8.0 accepts requires `^0.37`.
object_store 0.14.1 and later require `^0.41.0`. The next Iceberg client line,
0.9, requires Rust 1.92, above the workspace's 1.88 toolchain. Upgrading or
backporting those dependency chains requires compatibility and security review.

A pending change,
`fix(deps): resolve patched quick-xml for the vendored object_store`, raises
the vendored object_store requirement to quick-xml 0.41. cargo-deny matches
advisories against every locked package, including test-only ones, so the
reqsign and opendal copies keep both advisories active after it lands. These
exceptions then narrow to test-only reachability: update this section and both
quick-xml reasons in `deny.toml` with that change.

At review time, try upgrading each locked quick-xml line to 0.41 or later and
inspect the constraint Cargo reports. Retire this exception when no locked
quick-xml is below 0.41: the object_store and opendal/Iceberg dependency chains
accept a patched line, or the Iceberg test client leaves the workspace.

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
