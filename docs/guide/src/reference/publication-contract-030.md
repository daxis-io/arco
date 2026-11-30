# Verified publication contract

Arco 0.3.0 separates successful computation from readable publication. A
successful worker callback first records the completed attempt and its immutable
publication descriptor with `Pending` visibility. Arco then verifies the object
through storage scoped to the authenticated tenant and Workspace. A process
interruption during verification therefore cannot erase the completed
computation or require the worker to run it again.

The version 1 descriptor contains:

- `manifestId`, which must equal `sha256:<checksumSha256>`;
- a scope-relative `objectPath` and the storage adapter's opaque current
  `objectVersion`;
- the exact byte size and lowercase SHA-256 digest;
- `format: "parquet"`; and
- `schemaRef: <manifestId>#parquet-schema`.

The supported version 1 profile accepts objects up to 256 MiB. Verification has
a 30-second deadline, hashes bounded 8 MiB ranges, checks leading Parquet magic,
parses at most 16 MiB of footer metadata, requires a non-empty physical schema,
and confirms that object version and size remain stable before and after reads.
The opaque version identifies the current object observed through the adapter;
the contract does not promise historical provider-version reads.

Worker-supplied visibility, publication time, errors, and owner evidence are
claims. Arco clears them before recording the descriptor. Verification produces
a separate `Visible` or `Failed` event. Missing descriptors for tasks that
require readable output remain `Pending`; legacy tasks that do not require a
readable output retain their existing computation-only completion behavior.

An asset definition may declare `publishes_output=False` in the Python SDK
(`publishesOutput: false` in the manifest). The workspace-scoped manifest
deployer chooses this declaration. It defaults to true when absent. For manual
runs and reruns, the accepted plan freezes the declaration: a successful
computation-only task completes without a verified publication and releases its
dependents on computation success. Computation-only partitions update
`last_materialization_*` and appear materialized even though no verified data
version is created. A native publication destination conflicts with a
computation-only declaration and is rejected.

For runs bound to the verified-output dependency-release rule, which the API
binds for new manual runs and reruns once the compactor advertises it, an
upstream that requires a readable output releases its dependents only once
verification marks that output `Visible`. A completion replay that verifies the
output later releases them at that point. A definitive `Failed` verification
fails the upstream task, skips the dependents with an
`upstream_output_unverified` reason and fails the run, and it is final for the
attempt. A pending verification holds them, and no publication deadline exists
yet. Only a `Visible` output records `last_materialization_*` for its partition.
Runs accepted before this rule existed release dependencies on computation
success. The
[orchestration product contract](./orchestration-product-contract.md#dependency-release)
defines the rule.

Verification distinguishes a definitive verdict from an unavailable owner. An
invalid descriptor, a missing object, or a version, size, checksum, header,
schema or format mismatch records `Failed`. A storage read error or the 30-second
deadline records nothing: the output stays `Pending`, and the completion
callback returns a retryable server error so the worker replays the same
completion and the same immutable claim is verified again.

Scheduled, sensor, and backfill runs still require verified output, even for
assets that opt out, until automation runs are planned from the manifest.

A callback replay for the same successful attempt may finish publication
verification without rerunning computation. Once an attempt has a descriptor,
the replay must present the same immutable descriptor identity. A changed path,
version, checksum, size, format, or schema reference conflicts.

`GET /api/v1/tasks/{taskId}/publication` uses the same task-scoped bearer token
and returns a descriptor only when the current attempt is `Visible` and carries
owner-minted evidence. Physical Parquet schema presence and content identity are
verified. Logical schema expectations and engine compatibility remain consumer
responsibilities.

Generic orchestration and root transactions cannot submit publication descriptors
or visible-output facts. These facts belong to the task-scoped callback and
storage-owner verification path; caller-provided owner evidence is never authority.
Legacy protobuf events remain readable. Required-output computation with no
publication state remains pending in public run inspection.
