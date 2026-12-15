# Catalog journal staging qualification

Date: 2026-12-15

This is a correctness qualification of the bounded journal and immutable-pack
prototype against a private AWS S3 prefix. It is not the matched stock-versus-
journal performance campaign.

## Source and target identity

- Source commit: `f3cbdcb9aa2db5c774133d3d30bdcd3d0dcfd27e`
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

## Transport boundary

An earlier arm used the default `S3StorageBackend::new` endpoint selection on
the fresh prefix
`conformance/s3/moraine-one-put-20261215-journal-f1b069c5`. Role issuance and
empty-prefix admission passed, but the first `journal-init` actor timed out
after 180 seconds without producing a journal object or command result. A
no-write AWS CLI probe with the same prefix-scoped role could list the prefix,
and a direct TLS probe reached the bucket's virtual-host endpoint. The failure
is therefore retained as an unresolved Rust object-store transport/configuration
difference, not classified as an S3 authorization failure.

The passing arm supplied only the canonical regional endpoint
`https://s3.us-east-2.amazonaws.com`, which is a diagnostic path-style
configuration. It does not prove that the default production endpoint path is
qualified. Before promotion, resolve whether Arco's deployed S3 configuration
should explicitly use this canonical endpoint or whether the default client
path needs a bounded/fixed configuration, then rerun the arm with the actual
deployment configuration.

## Gates not covered

This run did not inject a lost S3 response, force a real same-HEAD race, delete
objects, or prove retained-token protection across provider versioning and GC.
The local loopback fault campaign covers the logical lost-ack, CAS-race, and
unselected-pack cases; provider fault and reclamation gates remain open. No
latency, throughput, request-count, byte-count, cost, or SlateDB comparison was
made here.
