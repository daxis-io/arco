# Catalog journal staging qualification

Date: 2026-12-15

This is a correctness qualification of the bounded journal and immutable-pack
prototype against a private AWS S3 prefix. It is not the matched stock-versus-
journal performance campaign.

## Source and target identity

- Source commit for the original canonical-endpoint arm: `f3cbdcb9aa2db5c774133d3d30bdcd3d0dcfd27e`
- Source commit for the bounded default-endpoint repeats: `0dfc4bc30573658bba93572c398ef66eb7569259`
- Source commit for the timeout receipt and acceptance gate: `a9b218f666079d186181104e15f102f51a6959d4`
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
after 180 seconds without a retained actor result. That run used the earlier
runner, which did not save a command-level timeout receipt or a post-timeout
listing. Its object outcome is therefore unresolved; it must not be described
as proof that no object was written. A later no-write AWS CLI probe observed an
empty prefix, but that observation was not part of the original actor receipt.
The failure is retained as an intermittent transport event; the evidence does
not identify whether the delay was DNS, connection establishment, or an
object-store retry.

The canonical regional endpoint arm passed with
`https://s3.us-east-2.amazonaws.com`, which is a diagnostic path-style
configuration. The acceptance threshold for closing this transport gate was
three independent fresh prefixes, each completing all 10 journal trials with
zero actor timeouts under a 45-second per-actor bound, using the default
endpoint configuration with no `AWS_ENDPOINT` override. Three runs passed:

- `conformance/s3/moraine-one-put-20261215-journal-a9b218f6-gate-a`
- `conformance/s3/moraine-one-put-20261215-journal-a9b218f6-gate-b`
- `conformance/s3/moraine-one-put-20261215-journal-a9b218f6-gate-c`

Each run's private evidence contains the source and actor identity, timeout
bound, per-command timing, and final selected state. A timed-out command now
also receives a structured receipt with output hashes and a post-timeout
scoped-prefix listing. The default endpoint passes this qualification gate;
this does not claim that rare provider stalls are impossible. No S3 adapter
behavior change was made.

## Gates not covered

This run did not inject a lost S3 response, force a real same-HEAD race, delete
objects, or prove retained-token protection across provider versioning and GC.
The local loopback fault campaign covers the logical lost-ack, CAS-race, and
unselected-pack cases; provider fault and reclamation gates remain open. No
latency, throughput, request-count, byte-count, cost, or SlateDB comparison was
made here.
