# Catalog journal staging qualification

Date: 2026-12-15

This is a correctness qualification of the bounded journal and immutable-pack
prototype against a private AWS S3 prefix. It is not the matched stock-versus-
journal performance campaign.

## Source and target identity

- Source commit for the original canonical-endpoint arm: `f3cbdcb9aa2db5c774133d3d30bdcd3d0dcfd27e`
- Source commit for the bounded default-endpoint repeats: `0dfc4bc30573658bba93572c398ef66eb7569259`
- Actor SHA-256: `636bde6e6c1e83a78dfc41edb33c708881f7b12a28aa5905a2ce032860aa950a`
- Bucket: `arco-030-q-452456948477-20261024`
- Passed prefix: `conformance/s3/moraine-one-put-20261215-journal-f3cbdcb9-path`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261215-catalog-journal-staging-path`

The runner assumed a temporary role with access limited to the reserved prefix
and admitted the prefix empty before the first actor ran.

## Result

The canonical regional endpoint arm passed 10 fresh-process trials:

- initialized the journal;
- created `seed`, created `orders`, and renamed it to `orders_v2` while retaining
  the same table ID;
- replayed the original create receipt without a new write;
- read exact revision 3 before and after packing;
- read exact revision 2 after packing and observed `orders`, not `orders_v2`;
- ran the read-only cleanup-candidate planner and found no selected pack
  reclaimable.

The final provider listing contained exactly two objects: the selected
`journal/head.json` and one selected `journal/packs/*.json`. The pack changed
physical placement without changing either exact logical revision.

## Transport result

An initial arm used the default `S3StorageBackend::new` endpoint selection on
the fresh prefix
`conformance/s3/moraine-one-put-20261215-journal-f1b069c5`. Role issuance and
empty-prefix admission passed, but the first `journal-init` actor timed out
after 180 seconds without producing a journal object or command result. A
no-write AWS CLI probe with the same prefix-scoped role could list the prefix,
and a direct TLS probe reached the bucket's virtual-host endpoint. The failure
is retained as an intermittent transport event; the evidence does not identify
whether the delay was DNS, connection establishment, or an object-store retry.

The canonical regional endpoint arm passed with
`https://s3.us-east-2.amazonaws.com`, which is a diagnostic path-style
configuration. Two independent fresh-prefix repeats then passed using the
default endpoint configuration with no `AWS_ENDPOINT` override:

- `conformance/s3/moraine-one-put-20261215-journal-0dfc4bc3-default`
- `conformance/s3/moraine-one-put-20261215-journal-0dfc4bc3-repeat`

Each repeat completed all 10 trials with a 45-second per-actor bound. The
default production endpoint path is therefore not blocked by the initial
timeout. The staging runner now records a bounded actor timeout so a transient
provider/client stall cannot consume the old 180-second retry horizon without
leaving a precise failed-run artifact. No S3 adapter behavior change was made.

## Gates not covered

This run did not inject a lost S3 response, force a real same-HEAD race, delete
objects, or prove retained-token protection across provider versioning and GC.
The local loopback fault campaign covers the logical lost-ack, CAS-race, and
unselected-pack cases; provider fault and reclamation gates remain open. No
latency, throughput, request-count, byte-count, cost, or SlateDB comparison was
made here.
