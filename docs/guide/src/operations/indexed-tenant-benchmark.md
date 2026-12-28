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
