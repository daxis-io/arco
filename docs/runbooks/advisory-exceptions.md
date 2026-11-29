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
`Release Tag Discipline` runs the same check with `--check-expiry` on every `v*`
tag, and Release SBOM publishes only after that job succeeds, so a release tag
cannot ship a lapsed suppression.

Scheduled workflows run only on the default branch. On a maintenance line such
as `release/0.3`, pull request CI checks only the metadata, so the release tag
is where an expired review date fails. Re-grant or remove a lapsed exception on
the maintenance line before tagging from it.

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
  `arco-storage-object-store` adapters, which `arco-api`, `arco-compactor` and
  `arco-flow` reach through `arco-storage`.
- quick-xml 0.37.5 through reqsign 0.16.5, and quick-xml 0.38.4 through opendal
  0.55.0. Both come only from the iceberg 0.8.0 REST client in the unpublished
  `arco-integration-tests` crate, so they are test-only.

The object_store S3 (also used for R2), Azure and GCS clients all parse XML
responses from authenticated storage endpoints with quick-xml, so no supported
provider avoids the parser. Storage endpoints and credentials are
operator-configured; API callers cannot submit raw XML to these parsers. A
hostile or compromised provider can still return XML that consumes excessive
CPU or memory. Provider qualification does not remove that risk.

The grant shipped with 0.3.0 was re-granted on 2026-10-21 and lapsed on
2026-11-20. Fresh evidence from 2026-11-29 supports a 60-day renewal from
2026-11-29 through 2027-01-28. The window is shorter than the Chrono grants
because the production copy is still reachable, and it falls due after the
year-end holidays rather than during them. The hostile-provider
denial-of-service risk remains. [Tracking issue #327](https://github.com/daxis-io/arco/issues/327)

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

Raising the vendored object_store requirement to quick-xml 0.41 removes the
production-reachable copy. cargo-deny matches advisories against every locked
package, including test-only ones, so the reqsign and opendal copies keep both
advisories active after such a change. These exceptions then narrow to
test-only reachability: update this section and both quick-xml reasons in
`deny.toml` with that change.

At review time, try upgrading each locked quick-xml line to 0.41 or later and
inspect the constraint Cargo reports. Retire this exception when no locked
quick-xml is below 0.41: the object_store and opendal/Iceberg dependency chains
accept a patched line, or the Iceberg test client leaves the workspace.

## Current Chrono maintenance exceptions

RustSec lists `chrono` and `chrono-tz` as unmaintained, with every version
affected and no patched versions. RustSec assigned both notices on 2026-11-17,
after the v0.3.0 tag, so 0.3.0 carries no grant for them and its
`cargo deny check advisories` fails on both. A re-check of rustsec/advisory-db
at `ab9242e9` on 2026-11-29 found both notices unchanged since they were
assigned: `informational = "unmaintained"` and `patched = []`. The lock holds
chrono 0.4.45 and chrono-tz 0.10.4, the newest releases on crates.io.
[Chrono notice](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) ·
[Chrono TZ notice](https://rustsec.org/advisories/RUSTSEC-2026-0555.html)

Reachability inventory on 2026-11-29:

- `chrono` is a direct dependency of 15 of the 19 workspace crates, with 990
  `chrono::` and `chrono_tz::` references in 203 Rust files under `crates/` and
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
git grep -l -E 'chrono(_tz)?::' -- 'crates/**.rs' 'tools/**.rs' | wc -l      # 203
git grep -o -h -E 'chrono(_tz)?::' -- 'crates/**.rs' 'tools/**.rs' | wc -l   # 990
```

Future defects and IANA database staleness remain maintenance risks.

Replacing Chrono touches 15 crates and the schedule semantics, which a
maintenance release cannot carry. The grants run for 89 days, from 2026-11-29
through 2027-02-26, the last weekday inside the 90-day limit. Remove each grant
when the affected Arco paths move to maintained dependencies or RustSec
recognizes a maintained release for the corresponding crate. RustSec names jiff
and time as maintained alternatives to chrono. Check timestamp serialization
and schedule behavior across DST when changing these dependencies.
[Tracking issue #465](https://github.com/daxis-io/arco/issues/465)

## Vendored security backports

`vendor/thrift-0.17.1` and `vendor/arrow-data-54.3.1` are `[patch.crates-io]`
path packages, not exceptions. The thrift copy rejects oversized `read_bytes`
lengths (the allocation RUSTSEC-2026-0435 describes), and the Arrow copy
backports apache/arrow-rs a9455d4a for RUSTSEC-2026-0442. cargo-deny does not
match path packages against the advisory database, so a green cargo-deny run
does not prove either backport; `cargo audit` matches by name and version and
still lists both. CI runs each copy's tests in the
`Test vendored thrift protocol guards` and
`Test vendored Arrow run-end validation` steps. Remove a backport when the
dependency that pins it moves to a fixed registry release.

CI pins cargo-deny 0.18.9, which also rejects transitive `unsound` advisories.
cargo-deny 0.19 and later ignore them for transitive dependencies by default,
so compare a local run against CI with `unsound = "all"` in an evidence-only
copy of `deny.toml`.
