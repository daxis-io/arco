# Measure concurrent indexed requests on S3

The ignored `tenant_s3::indexed_tenant_s3` test mounts the indexed catalog
routes with tenant identity enabled. It signs real test JWTs, loads the
permission ledger, selects the tenant principal and publishes through the
S3 adapter. The signed subject differs from the principal ID. No listening
socket or external JWT service is needed.

## Isolation and build

Use two dedicated disposable versioned buckets in the same region, one
for data and one for the independent registry. Run only one suite on this
pair at a time. Each invocation generates a fresh UUID under
`conformance/s3/arco-indexed-tenant/` in both buckets. The process-wide
HTTP observer rejects requests outside this scope, unrecognized methods
and unconditional PUTs. The test leaves all objects in place. Arrange
retention separately on the fixture.

Build before providing any live credentials. Run the exact test alone in a
new process. For example, from the repository root on a host with jq installed,

```sh
cargo test --locked --release -p arco-api --features experimental-indexed-catalog \
  --test indexed_catalog_http --no-run --message-format=json > tenant-build.jsonl
actor=$(jq -er 'select(.reason == "compiler-artifact" and .target.name == "indexed_catalog_http" and .executable != null) | .executable' tenant-build.jsonl)
"$actor" --ignored --list | grep -Fx 'tenant_s3::indexed_tenant_s3: test'
```

Retain the source revision, Cargo.lock hash, binary hash, build profile,
region and full test output with the measurements.

## Versioned loopback fixture

With the repository MinIO service listening on loopback, create the second
bucket and enable versioning on both. These commands use only the repository's
public emulator configuration.

```sh
docker compose up --detach --wait --wait-timeout 180 minio-init
docker compose exec -T minio-init mc mb --ignore-existing emulator/arco-conformance-registry
docker compose exec -T minio-init mc version enable emulator/arco-conformance
docker compose exec -T minio-init mc version enable emulator/arco-conformance-registry
env -i PATH="$PATH" HOME="$HOME" AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true \
  AWS_ACCESS_KEY_ID=arco-emulator AWS_SECRET_ACCESS_KEY=arco-emulator-password \
  AWS_EC2_METADATA_DISABLED=true AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  AWS_CONFIG_FILE=/dev/null ARCO_INDEXED_TENANT_BENCH=loopback \
  "$actor" --ignored --exact tenant_s3::indexed_tenant_s3 --nocapture
```

## Regional qualification

Use an authorized benchmark runner with a direct connection to regional S3.
Supply a temporary session scoped to the fixture via the runner's environment.
Keep credentials out of command arguments, reports and shell history. The
session needs GET, HEAD, conditional PUT and prefix-scoped listing access,
including permission to distinguish missing objects from denied reads.

| Variable | Value |
| --- | --- |
| `ARCO_INDEXED_TENANT_BENCH` | `regional` |
| `ARCO_INDEXED_TENANT_DATA_BUCKET` | Dedicated general purpose data bucket name |
| `ARCO_INDEXED_TENANT_REGISTRY_BUCKET` | Distinct dedicated registry bucket name |
| `AWS_REGION` | Region of both buckets |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | Temporary fixture credentials |

Leave endpoint overrides unset. The client derives the regional S3 endpoint
from `AWS_REGION` and the observer checks that host. An explicit endpoint
changes signed-body verification and can add immutable object readbacks.

The test accepts plain bucket names with lowercase letters, digits and
hyphens. It rejects proxies and other AWS environment settings except
`AWS_EC2_METADATA_DISABLED`, `AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE`.

```sh
"$actor" --ignored --exact tenant_s3::indexed_tenant_s3 --nocapture
```

## Read the report

Each burst polls eight callers concurrently on one server in one process.
The test warms one catalog, reads it, replays its original create, then
creates eight distinct catalogs. It drops the router, opens new S3 clients
and an empty serving cache, and reads all eight catalogs concurrently. The
test checks the names and unique IDs and compares every readback against
the acknowledged response. It fails on any refused, uncertain or mismatched
result. Reads and replays must issue no PUTs or listings.

The JSON report separates setup and reopen costs. Each burst includes
wall time, per-call durations in microseconds, nearest-rank percentiles,
application outcomes, wire attempts, status codes and transport retries.
The GET count includes any listed prefixes, counted separately in `lists`.
A status of zero indicates a missing transport response. Conditional PUT
conflicts can occur even when every catalog request eventually succeeds.

At eight samples the p95 and p99 are both the maximum. Use this as a
bounded concurrency and restart diagnostic. It cannot establish sustained
throughput, a production tail-latency guarantee, or multi-process capacity.
The router runs in-process, so the timings exclude external HTTP ingress.
Loopback results cannot qualify regional S3.

## Compare direct and grouped publication

The ignored `tenant_s3::indexed_publication_s3` test uses the same binary,
fixture guards and fresh prefix per trial. Run each trial alone. With the
regional environment above, this example submits eight distinct creates
as one group. Repeat it for each mode.

```sh
"$actor" --ignored --list | grep -Fx 'tenant_s3::indexed_publication_s3: test'
ARCO_PUBLICATION_MODE=grouped ARCO_PUBLICATION_WIDTH=8 \
  "$actor" --ignored --exact tenant_s3::indexed_publication_s3 --nocapture
```

For loopback, put both `ARCO_PUBLICATION_*` assignments **inside** the
`env -i` command above and change the exact test name. Width is the total
number of creates per trial. Choose `1`, `2`, `4`, `8` or `16`.

| Mode | Publication pattern |
| --- | --- |
| `direct` | Start all single-command creates concurrently. |
| `serial` | Run the same single-command creates one at a time. |
| `grouped` | Submit one preassembled group. |
| `split` | Start two equal groups concurrently. Requires an even width of at least two. |

After one seed create, all writers share one catalog binding, S3 client
pair and permission source. Timings run from a common burst start to
completion at the catalog library boundary. Serial timings include waiting
for earlier creates. Every member of a group shares its completion time.
The write measurement excludes HTTP, JWT verification and queue formation.

After the burst, the test opens a fresh JWT router and new S3 clients.
It checks acknowledged catalogs by name with HTTP GETs, then replays
their creates with the original keys using the same router and clients.
Keep the report and exit status for each trial.
An exhausted contention budget causes a nonzero exit even when all
acknowledged writes survive reopening. Compare completions and storage
attempts together. These short bursts cannot establish sustained throughput
or the cost of routing between independent servers.

## Measure the optional create queue

Run the ignored transport test alone in a new process for each mode. It
uses the same guarded, disposable bucket pair described above. The example
uses the regional environment. For local MinIO place both assignments
inside the loopback `env -i` invocation and change the exact test name.

```sh
"$actor" --ignored --list | grep -Fx 'tenant_s3::sustained::indexed_sustained_s3: test'
ARCO_SUSTAINED_MODE=queued ARCO_SUSTAINED_SECONDS=10 \
  "$actor" --ignored --exact tenant_s3::sustained::indexed_sustained_s3 --nocapture
```

Choose a whole number of seconds from 2 to 60. Each trial uses one warm
seed and distinct catalog names and keys. The harness offers 25 requests
per second total, scheduling every 40 ms independently of responses.
It disables the fixture's HTTP rate limiter and caps the load generator at
64 outstanding requests. The normal server rate limit is unchanged.

| Mode | Delivery through the in-process JWT router |
| --- | --- |
| `direct` | One binding with concurrent independent writers |
| `queued` | One binding with one on-demand queue |
| `competing` | Round-robin across three independently opened bindings and queues on one allocation |

A separate test-only writer attempts packing with checkpoint support each
second, skipping missed ticks. It assumes a fresh allocation with no
reassignment. Wire counts include maintenance and drain. Setup, reopening
and verification are separate. A queue can produce multiple revisions
when the engine reaches a limit. CAS attempts also include conflicts and
upkeep, so they cannot be used as an exact group count.

Only successes before the fixed deadline count towards throughput.
Unsubmitted slots, refusals, outstanding requests at the deadline and
drain time are reported. Successful latency starts at the scheduled
arrival and includes queueing, retries and late successes. The last offer
has just 40 ms left in the window. This is a strict finite-window test.
The test exits nonzero if it misses the target, after checking visibility
and byte-identical receipt replay on a new router. Retain the JSON and
exit status on misses. The harness does not simulate network forwarding,
independent machines or regional latency on loopback.

### Run the sustained matrix and measure process memory

Build the release actor above on a clean checkout with Python 3.11 or later.
Set `CARGO_PROFILE_RELEASE_LTO=false` and
`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16` before building to match the
loopback workflow. After building, load the temporary environment for the two
reserved, versioned buckets described in **Regional qualification**. Reserve
the pair exclusively for the run and provide retention for both prefixes.

```sh
python3 tools/indexed-sustained.py regional "$actor" \
  "regional-$(git rev-parse --short HEAD)-$(date -u +%Y%m%dT%H%M%SZ)" --seconds 10
```

This runs direct, queued and competing modes separately at 25 creates/s.
Add `--pressure` to repeat queued and competing with three simultaneous
issuers at 25 creates/s each. They submit three independent requests per
40 ms tick through the same authenticated subject. In competing mode each
issuer consistently targets one of the three independent bindings. The
64-request limit remains shared. The actor accepts
`ARCO_SUSTAINED_ISSUERS` from 1 through 3 and defaults to 1.

For the local versioned fixture, use the same command with `loopback` and
a new output directory. The runner passes only the selected fixture settings
to each new actor process. Retain the manifest, full per-mode logs and
`results.jsonl`. Linux `load_peak_rss_kib` is the actor's resident high-water
mark through drain, including setup, caches, workers and load generation.
It excludes the restart scan and the MinIO process. The setup peak provides
context. Neither peak measures the live heap alone.

The default runner exits nonzero after measured misses and stops immediately
on invalid reports or failed verification. Diagnostic loopback CI uses
`--observe` to retain misses as warnings and records the original nonzero
actor status. CI success alone does not qualify a release. The regional
runner always enforces the requested rate.

### Measure earlier checkpoints with one queue

Append `--checkpoint-pairs 3` to the runner command. This adds twelve
fresh processes to the matrix. Each pair runs both arms at one rate,
with the order reversed for the other rate and alternated on the next
pair. Compare rows with matching positive `pair` and `rate`. Pair zero is
the original matrix. The default does not add paired trials.

Both arms call `pack_with_checkpoint` every second. Only the early arm
samples the current HEAD every 250 ms. When at least 12 of its 16 pack
slots are occupied, it runs `checkpoint` without packing. This method
reads a fresh selection and still uses a conditional HEAD write. One
maintenance task serializes all activity, with packing first on a tie.
The sample and checkpoint can select different versions. A conflict
consumes that attempt. There is no immediate retry.

Compare on-time completions, maintenance and busy refusals, success p99,
`indexed_head_gets` (GET requests for the HEAD object), conditional PUTs,
HTTP 412s and replay. The full logs include individual sampling and
operation times, outcomes, and the selected pack count before each early
checkpoint. `publication_refusals` records the exact pinned HEAD sequence,
occupied pack count, command slots and engine reason at tracked publication
backpressure. This test hook is enabled by the API dev-dependency only.
One rejected transaction can refuse several queued HTTP requests. A
request can also fail outside tracked publication. Count HTTP outcomes
from the observations, separately from these transaction diagnostics.
Neither arm changes production maintenance or writer policy.
