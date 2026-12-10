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
runs, automation-created runs, and reruns, the accepted plan freezes the
declaration: a successful computation-only task completes without a verified
publication and releases its dependents on computation success. Computation-only
partitions update `last_materialization_*` and appear materialized even though no
verified data version is created. A native publication destination conflicts
with a computation-only declaration and is rejected.

For runs bound to the verified-output dependency-release rule, an upstream that
requires a readable output releases its dependents only once verification marks
that output `Visible`. Writers bind the rule for new manual runs, reruns and
automation-created runs once the shared fold-capability barrier is established.
A completion replay that verifies the output later releases them at that point.
A definitive `Failed` verification fails the upstream task, skips the dependents
with an `upstream_output_unverified` reason and fails the run, and it is final
for the attempt. A pending verification holds them, and no publication deadline
exists yet. Only a `Visible` output records `last_materialization_*` for its
partition. Runs accepted before this rule existed release dependencies on
computation success. The
[orchestration product contract](./orchestration-product-contract.md#dependency-release)
defines the rule.

Verification distinguishes a definitive verdict from an unavailable owner. An
invalid descriptor, a missing object, or a version, size, checksum, header,
schema or format mismatch records `Failed`. A storage read error or the 30-second
deadline records no verdict: the output stays `Pending`, and the completion
callback returns a retryable server error so the worker replays the same
completion and the same immutable claim is verified again. The scheduled sweeper
also retries pending claims at the successful attempt’s own task-output key
while the run is open. It checks up to four claims per activation and records
each verdict only if the same attempt and claim are still pending. A controller
restart resumes from the stored claim without another worker completion.

Arco binds a claim to its attempt before any owner I/O. A late publication is
a completion replay for an attempt that succeeded without a claim. It first
records a `Pending` visibility fact carrying the descriptor, then verifies it.
After a transient failure the claim stays bound and pending:
- a replay naming the same claim verifies it again;
- a replay naming a different claim is a 409 conflict;
- the task output upload route answers an identical re-upload with the bound
  claim and refuses different bytes with a 409.

Two callbacks for the same attempt can race to bind different claims. Each
handler confirms against current state, after its own binding is durable, that
its claim is the one bound before it verifies or acknowledges anything. The
losing claim gets a 409 with no verdict, so its worker never sees success for
an output that is not bound. Concurrent callbacks with the same claim both
succeed.

A callback replay for the same successful attempt may finish publication
verification without rerunning computation. Once an attempt has a descriptor,
the replay must present the same immutable descriptor identity. A changed path,
version, checksum, size, format, or schema reference conflicts.

For a run bound to the verified-output dependency-release rule, a definitive
`Failed` verdict is final, even if the stored object is repaired afterwards. The
verdict fails the task, so a replay of that attempt's completion returns 409
`task_already_terminal`. To recover, use rerun-from-failure, which runs the task
again and verifies the new attempt's output.

## Uploading an output through Arco

A worker that holds no storage credentials can let Arco store its output.
`PUT /api/v1/tasks/{taskId}/output?attempt=<n>&attemptId=<id>` takes the bytes
of one Parquet file as the request body and is authenticated only by the
task-scoped bearer token:

- The worker-pull pilot blocks this route with the legacy task callbacks.
- One rule decides every check. The task must exist in the token's tenant
  and workspace (otherwise 404), and the token must be for the current
  attempt (otherwise 401, which covers a superseded attempt). After that,
  the upload follows what the completion callback does with a successful
  completion carrying the attempt's own descriptor:

  | Task state | Upload | Completion with that descriptor |
  |---|---|---|
  | `attempt` or `attemptId` not current | 409 mismatch | 409 mismatch |
  | dispatched or running | allowed | accepted |
  | `SUCCEEDED`, no publication bound | allowed (late publication) | accepted on a replay of that completion |
  | `SUCCEEDED`, the same publication bound at this attempt's key | allowed (an identical re-upload returns the same immutable claim; owner evidence is not echoed) | accepted |
  | `SUCCEEDED`, a different publication bound | 409 `publication_already_bound` | 409 |
  | failed, cancelled or skipped | 409 `task_already_terminal` | 409 `task_already_terminal` |
  | `RETRY_WAIT` | 409 `attempt_already_completed` | recorded |
  | planned, blocked or ready | 409 `attempt_not_active` | recorded |

- The last two rows are a deliberate subset. In `RETRY_WAIT` the attempt has
  already reported its result: the started callback refuses it, and whether
  a second completion takes effect depends on the retry profile. A task that
  is not dispatched or running has no executing attempt. An upload for either
  could only race a retry, so it is refused.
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
  descriptor for it was handed out, and the uploading attempt can no longer
  publish. No other attempt can bind it either, even with a descriptor
  rebuilt from the bytes. The completion callback resolves each descriptor
  path as the object-store adapter does (`object_store::path::Path::from`
  from the locked object_store 0.11.2: empty segments dropped, `.` and `..`
  encoded, and control, non-ASCII and reserved characters percent-encoded).
  If the resolved path falls in the reserved shape
  `outputs/{run}/{task}/attempt-*/part-*.parquet` (fixed literals matched
  without regard to ASCII case), the raw path must be written canonically
  (otherwise 400) and must be exactly the completing attempt's own key
  (otherwise 409). Both checks run before any verification.
- Paths that do not resolve into that shape get no new check: the completion
  callback and the verifier behave exactly as before, so external workers'
  paths, including non-ASCII or `~` paths, are accepted as they were.

  Collection of orphaned uploads under `outputs/` is tracked in issue #532.
- Keys of that shape are reserved for this route. A worker that writes its
  own output to a key of that shape for some other attempt can no longer
  publish it.
- This binding covers only the reserved shape. General binding of every
  publication path to its attempt is deferred (A-2c), as is a canonical
  object-path type in `ScopedStorage`, which would affect catalog paths too.
  The resolution matches the locked object_store conversion. Provider
  behaviour beyond it, such as case-folding stores or filesystems that trim
  trailing spaces, is not established by in-memory tests. Matching the
  shape's literals without regard to case is a precaution for that.
- Arco chooses the key from the current attempt:
  `outputs/{runId}/{taskKey}/attempt-{attempt}-{attemptId}/part-00000.parquet`
  under the workspace root. The key is always canonical: an identifier that
  is not a canonical path segment, or that starts with `@`, is encoded as
  `@<base64url>`. The worker cannot choose the key.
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

## Reading an upstream input through Arco

A worker that holds no storage credentials reads each upstream input of its
task through Arco.
`GET /api/v1/tasks/{taskId}/inputs/{inputName}?attempt=<n>&attemptId=<id>`
returns the bytes of one Parquet file and is authenticated only by the
task-scoped bearer token:

- The task must exist in the token's tenant and workspace (otherwise 404),
  and the token must be for the current attempt (otherwise 401, which covers
  a superseded attempt). The attempt must then be current and executing,
  exactly as for an upload:

  | Task state | Input read |
  |---|---|
  | `attempt` or `attemptId` not current | 409 mismatch |
  | dispatched or running | allowed |
  | `RETRY_WAIT` | 409 `attempt_already_completed` |
  | succeeded, failed, cancelled or skipped | 409 `task_already_terminal` |
  | planned, blocked or ready | 409 `attempt_not_active` |

- The run's accepted, frozen plan binds every input name to an upstream task
  in the same run: one binding per planned dependency of the task on an asset
  task, named in version 1 by the upstream asset's canonical key
  (`namespace.name`). The dispatch envelope carries the same bindings in its
  optional `inputs` field: `{"version": 1, "bindings": [{"name", "assetKey",
  "taskKey"}]}`. Runs with an accepted plan always carry it, even with no
  bindings; envelopes from older control planes omit it. Names are matched
  exactly. A worker accepts an unknown binding version as opaque and only
  refuses it if the asset tries to read an input.
- Arco serves only the bound upstream task's owner-verified publication. In
  order:

  | Upstream | Answer |
  |---|---|
  | not bound, but the task's accepted declaration names it (the run did not select it) | 422 `input_not_in_run` |
  | not bound, and not declared | 404 `input_not_found` |
  | publishes no output (`publishes_output=False`) | 422 `input_not_published` |
  | not succeeded, or its publication is not `Visible` with owner evidence | 409 `input_not_visible`, with `Retry-After: 1` and the upstream task's `upstreamState` |
  | verified publication outside the server-minted key for the upstream attempt | 422 `input_not_servable`; publish via the task output upload route |
  | publication larger than `ARCO_FLOW_TASK_INPUT_MAX_BYTES` | 413 `payload_too_large` with `limitBytes`, before any byte is read |
  | otherwise | 200 with the bytes |

- Inputs outside the run are not served in this version: a task can read an
  upstream only if the same run includes it. `arco-flow run --rerun <run-id> --from-failure`
  omits previously successful upstreams. Assets that read them receive
  `422 input_not_in_run`. Start a fresh run with
  `arco-flow run <asset> --include-upstream` to read those inputs.
  Serving the latest verified
  materialization of an upstream that the run did not select is a planned
  follow-up.
- Before answering, Arco reads the object's metadata and requires the bound
  descriptor's `objectVersion` and `byteSize`. It reads the object in bounded
  ranges, requires the SHA-256 of all of it to equal `checksumSha256`, and
  requires the version and size to be unchanged afterwards. Only then does the
  response start, with `Content-Type: application/vnd.apache.parquet`,
  `Cache-Control: no-store`, and the checksum in
  `x-arco-input-checksum-sha256` so the worker can check the bytes end to
  end. A temporary storage failure is 503 `input_storage_unavailable` with
  `Retry-After: 1`. An object that no longer matches its verified descriptor
  is non-retryable 500 `input_integrity_mismatch`. Neither sends data or
  discloses backend diagnostics in the response.
- A verified publication is immutable, so the attempt is authorized once,
  on the state that resolved the binding. A read leaves nothing behind, so a
  read that races the attempt's supersession needs no later check.
- The input cap defaults to 4 MiB, sized like the upload cap for the response
  limits of serverless front doors, and can be raised to 256 MiB (see
  [Deploying Arco](../operations/deploying.md#request-size-limits)). Reads are
  buffered, and they share the upload route's per-process permits
  (`ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS`): at capacity a read gets
  503 `input_capacity_exhausted` with `Retry-After: 1`. A successful read
  holds its permit until the response bytes are released. The API does not
  enforce a per-response send deadline. A stalled client can retain a permit
  until the transport closes. Set a response write timeout on the front door
  that closes the stalled upstream connection or resets its stream.

How often a worker sees `input_not_visible` depends on when the run starts a
downstream task. Runs that keep the legacy dependency-release rule start a task
as soon as its upstream succeeded. Those are runs accepted before the rule
existed, and runs whose writer could not establish the fold-capability barrier.
They can start it in the short window between the upstream's recorded success
and the recorded verification of its output. The 409 protects them, and the
Python worker waits and retries it a bounded number of times. Runs bound to the
verified-output rule start a downstream task only once its upstream outputs are
verified, so they rarely see it.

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
