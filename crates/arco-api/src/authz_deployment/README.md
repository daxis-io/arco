# Synthetic activation hold vectors

The v4 reader follows the wire reviewed at arco-ops PR #98, commit
`d6797eae6f82c03fe2474759831c2ace8bfbee5c`. The producer's committed
vectors were checked offline against their committed SHA-256 manifest. In
that fixture the allocation IDs and workspace names sort in the same order,
and the target uses a bare bucket name. Those bytes stay with the producer.

The public pair derives from Arco's existing [synthetic v3 projection and
allocation](synthetic-v3.json). The pinned producer's `identity_sha256` and
`validate_record` checked the steady record. Its `canonical` emitted
[the steady bytes](synthetic-hold-steady-v3.json) and
[the wrapper](synthetic-hold-v4.json). Its `validate_activation_hold` checked the
wrapper with observed generations `42` and `900`. Both records went through
the pinned producer's GCS read code with in-memory HTTP responses. The canonical
nested bytes equal the standalone steady bytes. The Rust loopback tests verify
the same pair through the bounded GCS GET.

The identity projection's full canonical binding order is gamma, beta, alpha.
The steady array keeps its original order of alpha, beta, gamma. The target,
reviewed binding, ready allocation, and local claim all use the exact string
`gs://example-catalog`. The decimal base generation exceeds 64 bits and the
observed generations differ without establishing an order. The digest hashes
the ASCII bytes `Unsigned synthetic drain fixture.` followed by one LF. It
exercises byte binding only. The test observes a single snapshot and supplies
no drain authentication, live GCS qualification, or activation authority.
