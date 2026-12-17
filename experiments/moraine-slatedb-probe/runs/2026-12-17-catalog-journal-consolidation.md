# Catalog journal pack consolidation provider retry

Date: 2026-12-17

This is the successful real-S3 retry of the consolidation follow-up. It tests
whether the object-store journal can continue beyond four selected packs when
maintenance consolidates the selected history every three pairs. It remains a
small sequential pilot, not production performance qualification and not a
SlateDB comparison.

## Identity and target

- Source commit: `e1c6f43670a8a882df9e72fb4fadf304e7ad1003`
- Actor SHA-256: `e3fd8cfa44b584423b909fa152e849a88ac35b6bec0bcabf9878eade4f97756f`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-20261217-journal-campaign-consolidation-e1c6f436-every3`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261217-catalog-journal-campaign-consolidation-every3`
- Temporary role: scoped to the fresh prefix; default regional S3 endpoint; 45-second actor bound

The campaign used separate journal and stock workspaces, eight sequential
create/rename pairs, idempotent replay, and exact journal reads before and
after each pack. It consolidated selected packs before pairs 3 and 6, then
continued packing through pair 8. Every actor ran in a fresh process.

## Result

| Arm | Foreground mutations | Latency p50 | Latency p95 | HTTP attempts | Final objects | Final object bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Journal and pack | 16 | 1,314 ms | 1,631 ms | 500 | 11 | 62,891 |
| Stock `control/v1` | 16 | 15,534 ms | 34,574 ms | 5,711 | 77 | 377,734 |

The journal trace contained 38 PUT, 202 HEAD, and 260 GET attempts. The stock
trace contained 95 PUT, 4,771 HEAD, and 845 GET attempts; its 29 HEAD 404
responses were expected probes in the stock path. All journal and stock PUTs
succeeded. No actor timed out.

The every-three-pairs schedule kept the journal below the prototype's
`MAX_SELECTED_PACKS = 4` bound and allowed all eight pairs to complete. The
consolidation calls themselves were not free: each performed a create-only
immutable-pack PUT and a conditional HEAD PUT, while selected-pack reads grew
with the number of entries consolidated.

The result supports a narrower claim: consolidation can preserve exact
revision reads and let this journal shape continue past the four-pack bound on
real S3. In this sequential fixture it also used fewer observed requests and
had lower foreground latency than stock. It does not establish p99,
sustained throughput, cost, or superiority of the Arco implementation. Final
object bytes include retained old immutable packs and are not transfer bytes;
GC and a fully drained maintenance cycle were not run.

## Scheduling evidence

Two prior attempts are retained and explain the schedule requirement:

- `.../20261217-catalog-journal-campaign-consolidation` failed before pair 1
  because the harness tried to consolidate with fewer than two selected packs.
- `.../20261217-catalog-journal-campaign-consolidation-rerun` reached pair 7,
  then hit typed `selected pack read path reached its bound` because
  consolidation only ran at pair 4.

The campaign trigger was corrected at source commit `e1c6f436`; the successful
run uses `--consolidate-every 3`.

## Open gates

Real-S3 lost-response and same-HEAD race tests, deletion/GC with retained
tokens, sustained offered load with background drain and p99, and the fair
on-demand SlateDB writer arm remain untested. No customer cutover or ADR-043
change follows from this pilot.
