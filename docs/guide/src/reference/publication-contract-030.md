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

A callback replay for the same successful attempt may finish publication
verification without rerunning computation. Once an attempt has a descriptor,
the replay must present the same immutable descriptor identity. A changed path,
version, checksum, size, format, or schema reference conflicts.

## Uploading an output through Arco

A worker that holds no storage credentials can let Arco store its output.
`PUT /api/v1/tasks/{taskId}/output?attempt=<n>&attemptId=<id>` takes the bytes
of one Parquet file as the request body and is authenticated only by the
task-scoped bearer token:

- An upload is allowed exactly when the completion callback would accept
  and verify a descriptor for the attempt right now. That is one rule, shared
  by every check:
  - the task exists in the token's tenant and workspace (otherwise 404), and
    the token is for the current attempt (otherwise 401, which covers a
    superseded attempt);
  - `attempt` and `attemptId` name the current attempt (otherwise 409, as
    for completion);
  - and either the attempt is dispatched or running, or it already
    `SUCCEEDED` with no publication bound. The second case is late
    publication: the completion callback accepts and verifies a descriptor
    when that attempt replays its successful completion.
- Every other state is refused with the callbacks' answers:
  - a failed, cancelled or skipped task gets 409 `task_already_terminal`;
  - a succeeded attempt that already has a publication gets 409
    `publication_already_bound`;
  - a task in `RETRY_WAIT` gets 409 `attempt_already_completed`, as the
    started callback answers;
  - a task with no executing attempt gets 409 `attempt_not_active`.
- A cancellation request does not stop uploads while the attempt is still
  running, because its successful completion is still accepted.
- The rule is checked three times:
  1. before the body is read, so a refused upload never has its body read;
  2. on freshly loaded state immediately before the write, so an attempt that
     lost its authority while its body streamed writes nothing;
  3. after the write and metadata read, before the descriptor is returned.
  If the third check fails, the descriptor is withheld and the same refusal
  is returned.
- The object stored in that case is an orphan that can never be bound. No
  descriptor for it was handed out. The uploading attempt can no longer
  publish. The completion callback also refuses, with 409, any descriptor
  that names another attempt's key in this family, so no other attempt can
  bind it either, even with a descriptor rebuilt from the bytes. Collection
  of such orphans under `outputs/` is tracked in issue #532.
- Arco chooses the key from the current attempt:
  `outputs/{runId}/{taskKey}/attempt-{attempt}-{attemptId}/part-00000.parquet`
  under the workspace root. An identifier that is not plain path-safe text is
  encoded as `~<base64url>`. The worker cannot choose the key.
- The body must start and end with the Parquet magic bytes. A body over the
  API's `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES` cap gets 413 `payload_too_large`,
  before it is buffered in full. The error body carries the cap as
  `limitBytes`. The cap defaults to 4 MiB, which fits behind the narrowest
  common serverless front door. It can be raised to 256 MiB, the
  verification limit, but only as far as every proxy in front of the API
  accepts (see [Deploying Arco](../operations/deploying.md#request-size-limits)).
- Each API process serves at most `ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS`
  uploads at once (default 8). Further uploads get 503
  `upload_capacity_exhausted` with `Retry-After: 1`. Each upload holds about
  its body plus one 8 MiB comparison range, so plan for roughly
  `(cap + 8 MiB) x concurrent uploads` of memory per API process (96 MiB at
  the defaults). That is an approximate bound: buffer and storage-adapter
  allocations add to it.
- Arco writes the object create-only through its own storage adapter, reads
  the metadata back, and returns `201` with
  `{"created": true, "publication": <version-1 descriptor>}`. The descriptor
  carries the adapter's own `objectVersion`. Uploading identical bytes again
  for the same attempt returns `200` with `created: false` and the same
  descriptor. That descriptor carries the version observed while the
  existing object was compared, in bounded ranges. Different bytes return 409
  `output_conflict`. A storage read or write error, or an object that changes
  while it is compared, returns 500 without a descriptor.
- The worker sends `publication` unchanged in its successful completion
  callback. Verification is the same as for any other descriptor: nothing
  about an uploaded object is trusted until the owner verifier has checked
  it.

The dispatch envelope's optional `requiresVisibleOutput` field tells the
worker whether the attempt needs a publication. When it is `true`, a worker
that has no output to publish should report the attempt as failed rather than
succeed without a descriptor, which would leave the run `RUNNING`. Envelopes
from older control planes omit the field.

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
