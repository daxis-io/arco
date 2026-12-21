# Cost of the per-operation enrolled storage check

Status: proposal for owner review. No code changes are proposed in this document.

## Why this exists

ADR-048 makes every storage operation under `serve-enrolled` revalidate the allocation, and says
the check "is not a latency optimization and has not been performance-qualified." Qualification
since then shows it is the largest known cost of an enrolled create, and an earlier campaign
traced a 30-second lease expiry to the repeated reads. This note lays out options that cut the
cost without weakening what the check guarantees. It does not choose between them; it recommends an
order and names what the owner must decide.

## What the check does today

`CheckedCatalogBackend::check` (`crates/arco-catalog/src/storage_allocation.rs`) runs before every
`get`, `put`, `delete`, `list`, `head` and `signed_url`:

1. Read the allocation record from the independent registry and compare it with the record
   captured at `open`.
2. Then, in parallel, read the local identity claim, read the first 32 bytes of the bootstrap
   marker and HEAD the root manifest. Compare the claim with the record, require the marker to be
   `"initialized"`, and require the root manifest to exist.

That is four requests per operation in two sequential stages. #631 already reduced it from eight
requests. Each check is fresh by design: no value survives from one operation to the next.

## What the check protects

From ADR-048 and the code, a per-operation check is what makes these true:

- A serving process stops on its next operation once the registry record changes (revocation).
- A removed or replaced catalog prefix is refused on the next operation instead of being
  re-bootstrapped (failure-matrix row "Remove the prefix while a process is already serving").
- A process cannot mutate the claim or bootstrap marker through the checked backend.

ADR-048 also states that a cached expectation alone is not a revocation or fencing mechanism, and
that changing generations requires draining or fencing every old replica externally. Any option
below must keep both statements true.

## Measured cost

- On one build and the legacy path, the first create of a round took about 11 s enrolled against
  3.4-4.7 s in plain mode, roughly 7 of 11 s. This is two separate trials on a laptop with a debug
  binary, not a paired measurement. Source: arco-ops
  `docs/reports/2026-12-20-catalog-architecture-comparison.md`.
- Enrolled serving has not been measured in the bucket's region or with a release build. The
  in-region run (arco-ops `2026-12-20-in-region-architecture-comparison.md`) was plain mode only,
  so the real production cost of the check is unknown.
- Request counts, from the existing deterministic test
  `namespace_trace_separates_guard_reads_from_catalog_operations`
  (`crates/arco-catalog/tests/storage_allocation_io.rs`, in-memory, run on main at
  `055dd4b7`): one namespace create makes 67 delegated storage operations unguarded. Guarded, the
  same create makes 335 backend calls: the 67 real ones plus 268 guard requests (4 per operation).
  Guard requests are 80% of backend traffic. A list makes 6 operations, 30 guarded calls.
- A latency model, not a measurement: if request latency dominated and each operation were serial,
  the guard adds two sequential round trips per operation (registry, then the parallel local
  reads) to the one the operation already costs, so a create goes from about 67 to about 201
  sequential round trips. That is the same order as the measured 11 s against 3.4-4.7 s. Option A
  would remove one of the two guard round trips, bringing it to about 134, roughly a third less.
  The model ignores parallelism inside the create and per-request cost differences; only an
  in-region enrolled run can confirm it.

## Options

| | Change | Requests per op | Sequential stages | Freshness | Risk |
| --- | --- | --- | --- | --- | --- |
| A | Start the registry read in the same `join` as the other three, then evaluate results in the existing order | 4 | 1 | unchanged: every operation | Reverses the registry-first ordering that #645 pins in a test: local reads would start before the registry has answered, including when it will refuse. Error precedence must stay identical. |
| B | Validate once per API request, plus a fresh check immediately before each operation that publishes authority | about 4 per request, plus per publish | n/a | per request and at publish | Needs a request scope in the storage layer. A request already running can keep reading for its own duration after revocation. |
| C | Cache the validated result for a short time | about 0 amortized | 1 | bounded staleness | Conflicts with ADR-048 unless an external drain bounds the window. Not recommended alone. |
| D | Check only the registry per operation; check claim, bootstrap and root at open and before publish | 1 | 1 | registry fresh, rest at publish | Loses next-operation detection of a removed prefix for reads. |

## Recommendation

1. **Counting is done.** The test above already records operations and requests, and its numbers
   are in "Measured cost". No new test is needed to start.
2. **A, if the owner accepts its ordering change.** A keeps every operation reading all four pieces
   of evidence, with the same error precedence, and removes one sequential stage. It is not a free
   optimization: #645 deliberately made the local reads start only after the registry read returns,
   and pins that in `local_validation_reads_overlap_after_registry_and_gate_every_operation`
   (`crates/arco-catalog/tests/storage_allocation_io.rs`, assertion "registry must finish first":
   zero data-bucket reads until the registry read completes). A reverses that property, so it needs
   the owner's agreement and a changed test, not only a faster implementation. Its gain is bounded
   by the share of the check that is latency rather than request count, which an in-region enrolled
   run would show.
3. **Then qualify B** only if A is not enough. B changes the freshness guarantee from per operation
   to per request and at publish, so it needs an ADR-048 amendment, not only a code change.

## Questions for the owner

- Is registry-first ordering a required property (for example, no data-bucket read while the
  registry is unavailable or refusing), or an implementation detail of #645? Option A depends on it.

- Is request-granularity revocation acceptable for reads, if every operation that publishes
  authority still validates fresh? Which operations count as publishing authority (head CAS,
  lock acquire, manifest and receipt writes)?
- Does a replica that was drained or fenced externally make the in-request window irrelevant in
  practice, or must the code bound it?
- Should B apply to `signed_url`, whose result outlives the check regardless?

## Out of scope

Changing the registry's availability dependency, caching across requests (C), and the
`control/v1` enrolled path, which does not exist yet: enrolled serving refuses `control/v1`.
