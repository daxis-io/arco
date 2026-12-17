# Catalog journal real-S3 fault campaign

Date: 2026-12-17

This provider gate exercises an ambiguous acknowledgment and a forced
same-HEAD writer race against AWS S3. It is a correctness qualification for
the prototype's recovery behavior, not a performance result.

## Identity and target

- Source commit: `115b1a25584b200104d6e14f2e87d179f3ed38e0`
- Actor SHA-256: `bd0fa581556fd702421d9761301b121ef07245a51ec33245c176b8ef8c833161`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-20261217-journal-faults-115b1a25`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261217-catalog-journal-s3-faults-115b1a25`
- Temporary role: scoped to the fresh prefix; default regional S3 endpoint; 45-second actor bound

The actor records HTTP attempts without exposing credentials, request bodies,
or query strings. The lost-ack control exits immediately after the observer
has recorded a successful conditional HEAD PUT. The race control places two
fresh processes at the same conditional HEAD PUT with a local barrier, then
lets S3 choose the winner.

## Passed gates

### Lost acknowledgment

The actor exited with code 97 after one observed `PUT 200` for the journal
HEAD. A fresh process replayed the same request ID and returned `replayed`
with zero PUT attempts. The selected prefix contained one journal HEAD for
this workspace. This proves the prototype's receipt replay behavior after an
applied-but-unacknowledged HEAD publication on the real provider path.

### Same-HEAD race

Two fresh processes prepared different table creates from the same selected
HEAD. Exactly one applied at revision 2. The other exited with
`CasConflict("object journal HEAD changed during commit")` after S3 returned
`PUT 409`; AWS may return `412` for the equivalent conditional failure, so the
runner accepts and records both provider statuses. The winner replayed with
zero PUT attempts, and a fresh exact read at the winner's revision returned the
winner's table. The final race workspace contained one selected HEAD and no
second logical mutation.

## Boundaries

This campaign did not delete objects, exercise versioned-bucket historical
reclamation, retain an external token across GC, or run concurrent sustained
load. It also did not compare SlateDB. The real-S3 lost-ack and same-HEAD race
gates now pass; retention/GC, drained-work accounting under load, p99
behavior, and the fair on-demand SlateDB writer arm remain open. No customer
cutover or ADR-043 change follows from this run.

Two earlier fresh-prefix attempts are retained separately: one was blocked by
the sandbox STS path before admission, and one exposed the runner's overly
narrow `412` expectation before the successful retry. Neither is used as
provider result evidence.
