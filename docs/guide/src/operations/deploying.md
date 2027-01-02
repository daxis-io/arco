# Deploying Arco

Arco is cloud-neutral. This repository ships the service binaries, a generic
container image definition and the contracts each component needs from its
environment; you deploy them on the infrastructure you choose. Infrastructure as
code is out of scope for this repository: networking, identities and access
policies, schedulers, secret stores, and provisioning or deployment scripts for a
particular cloud belong to the operator.

## Deployable binaries

| Binary | Package | Role |
|---|---|---|
| `arco-api` | `arco-api` | Public API, catalog writes, task callbacks, and the Unity Catalog and Iceberg facades |
| `arco-compactor` | `arco-compactor` | Tier-1 catalog compaction, including the API's synchronous compaction calls |
| `arco_flow_compactor` | `arco-flow` | Orchestration projection compaction and rebuild |
| `arco_flow_dispatcher` | `arco-flow` | Reads the dispatch outbox and delivers work to workers |
| `arco_flow_sweeper` | `arco-flow` | Anti-entropy redispatch of stuck orchestration tasks |
| `arco_flow_automation_reconciler` | `arco-flow` | Reconciles schedules, sensors, backfills, run requests, retries and heartbeats |
| `arco_flow_timer_ingest` | `arco-flow` | Receives timer callbacks and appends `TimerFired` facts; needed only with the Cloud Tasks transport, because the HTTP transport refuses timers |
| `arco_control_store_worker` | `arco-api` | Scheduled single-shot job: projection drain, layout maintenance and GC for the `control/v1` store |
| `arco_flow_worker` | `arco-api` | Optional reference HTTP worker used by the live pipeline smoke path |

The CLI (`arco`) and the maintenance tools (`cargo xtask`, the
`arco-state-store-qualification` binary) are not services.

## Container image

Release tags publish one multi-arch image, `ghcr.io/daxis-io/arco`
(`linux/amd64` and `linux/arm64`), signed and attested as described in
[Installation](../getting-started/installation.md#container-image). Deploy it
by the digest the release notes name. The `<release-tag>` tag names the same
index when the release publishes it, but registries do not lock tags, so the
digest is the reference to pin. The repository `Dockerfile` builds the same
image.

The image holds all nine service binaries above, each with every storage
provider compiled in: Amazon S3 and S3-compatible stores, Google Cloud Storage
and Azure Blob Storage. `arco-api` runs by default. To run another service,
name its binary as the container command, for example
`docker run IMAGE arco_flow_dispatcher` or, in Kubernetes,
`command: ["arco-compactor", "serve"]`.

- The runtime is distroless: no shell or package manager, user `65532`.
  `arco-api` needs no writable root filesystem; CI runs it read-only with
  every capability dropped.
- The image `HEALTHCHECK` runs `arco-api healthcheck` against
  `ARCO_HTTP_PORT`. Replace it for other services; `arco-compactor` has its own
  `healthcheck` subcommand. Kubernetes ignores image health checks, so use
  probes against `/health` and `/ready`.

To build a smaller image with only some services, pass a space-separated list
that includes `arco-api`:

```bash
docker build --build-arg ARCO_BINARIES="arco-api arco_control_store_worker" -t arco .
```

## Required configuration

Services read their runtime settings from environment variables. Enrolled catalog
serving additionally requires a retained allocation file: run the offline
`arco-api provision-catalog CONFIG` command under the provisioner role, then pin
`arco-api serve-enrolled CONFIG` and that file for every serving replica. Follow
[Catalog Storage Enrollment](../reference/catalog-storage-enrollment.md) for
independent registry storage, role separation, and the exclusive deployment fence.
Dropping that command selects legacy serving and must be prevented for enrolled
scopes. This first mode supports one legacy root with in-process compaction.

Shared environment settings include:

- Storage and scope: every service reads `ARCO_STORAGE_BUCKET`. Give it an
  explicit scheme (`s3://`, `gs://` or `az://`); a bare bucket name is treated
  as Google Cloud Storage for backward compatibility. The compactors and the
  flow services serve one tenant and workspace each, set by `ARCO_TENANT_ID`
  and `ARCO_WORKSPACE_ID`; the API takes its scope from each request.
- API posture and auth: `ARCO_ENVIRONMENT`, `ARCO_API_PUBLIC`, `ARCO_DEBUG`, the
  user JWT settings `ARCO_JWT_*`, and the task callback token settings
  `ARCO_TASK_TOKEN_*` (`ARCO_FLOW_TASK_TOKEN_*` on the dispatcher and sweeper).
- Compaction wiring: `ARCO_COMPACTOR_URL` (optional; without it the API compacts
  Tier-1 locally), `ARCO_ORCH_COMPACTOR_URL` and `ARCO_FLOW_COMPACTOR_URL`.
- Worker delivery: `ARCO_FLOW_DISPATCH_TARGET_URL`,
  `ARCO_FLOW_CALLBACK_BASE_URL` and `ARCO_FLOW_WORKER_TRANSPORT`. The default
  transport is `cloud_tasks` (Google Cloud Tasks, with `ARCO_GCP_PROJECT_ID` and
  `ARCO_GCP_LOCATION`). `http` delivers through an operator-owned HTTP ingress
  (`ARCO_FLOW_HTTP_INGRESS_URL` and `ARCO_FLOW_HTTP_INGRESS_TOKEN`) and needs
  no cloud queue.
- Control-store worker: see `docs/runbooks/control-store-worker.md`, including
  the rule that `ARCO_CONTROL_STORE_MAINTENANCE_BINDING` never changes for a
  live root.

[Configuration](../reference/configuration.md) names the canonical source of
each service's settings, and `docs/runbooks/split-services-topology.md` lists
the per-service variables and health endpoints.

## Object storage requirements

Arco keeps its authority state in object storage, so the store must provide:

- create-if-absent: a write that succeeds only when no object exists at the key;
- compare-and-swap: a write that succeeds only when the object's current
  version token (an ETag or generation) matches the caller's;
- read-after-write consistency: a GET or HEAD after a successful write
  observes that write;
- bounded listing in lexicographic key order from an exclusive start key, for
  catalog reconciliation and the control store's maintenance and GC.

The S3, GCS and Azure adapters map conditional writes to their providers'
native conditional requests. The GCS adapter and the S3 adapter provide ordered
bounded listing, except on S3 directory buckets (names ending in `--x-s3`),
whose listings are not ordered. The Azure adapter refuses ordered listing as
unsupported, so components that page through keys cannot run on Azure yet.
[Running the live provider suites](live-provider-suites.md) shows how to check a
provider or bucket against these requirements before you deploy.

## Storage identities

Give each component its own identity and grant it only the storage operations
it performs, scoped by key prefix under the tenant and workspace root. Writes
under `control/` belong to the API identity alone, and the control-store worker
runs as that same identity; `arco_core::storage_keys::CONTROL_STATE_OBJECT_PREFIX`
is the prefix to condition that grant on. The per-component storage access
contract (see reference/storage-access-contract.md once it lands) lists the key
families, operations and conditional-write requirements for each component.

## Internal service authentication

- Both compactors refuse to start without enforced internal authentication.
  Configure `ARCO_INTERNAL_AUTH_ISSUER`, `ARCO_INTERNAL_AUTH_AUDIENCE` and at
  least one allowed principal (`ARCO_INTERNAL_AUTH_ALLOWED_SUBS` or
  `ARCO_INTERNAL_AUTH_ALLOWED_EMAILS`); enforcement is on once configured, and
  `ARCO_INTERNAL_AUTH_ENFORCE=false` is rejected. Their mutation routes (for
  example `/compact`, `/internal/sync-compact`, `/internal/reconcile` and the
  orchestration compactor's `/export`, `/restore` and `/legacy/salvage-rebuild`) then
  require an OIDC bearer token
  signed by the keys at `ARCO_INTERNAL_AUTH_JWKS_URL`. That URL defaults to
  Google's public JWKS endpoint; point it at your identity provider's keys.
- The API authenticates to the catalog compactor with
  `ARCO_COMPACTOR_AUTH_MODE`: `static_bearer` sends
  `ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN`, `gcp_id_token` fetches ID tokens
  from the Google Cloud metadata server, and `none` sends nothing, which only
  suits a deployment without a remote compactor.
- Services that call a remote orchestration compactor (`ARCO_ORCH_COMPACTOR_URL`
  or `ARCO_FLOW_COMPACTOR_URL`) send the token given as URL userinfo
  (`https://bearer:<token>@<host>/`). Without one they fetch a metadata-server
  ID token only for `*.run.app` hosts and otherwise send no token.
- Workers authenticate task callbacks with the task tokens minted by the
  dispatcher; the API verifies them with the same secret, issuer and audience
  (`ARCO_TASK_TOKEN_*` on the API, `ARCO_FLOW_TASK_TOKEN_*` on the dispatcher
  and sweeper).
- Keep the compactors and the internal routes on a private network, and keep
  `/metrics` internal (see `docs/runbooks/metrics-access.md`).

## Request size limits

Workers upload task outputs through the API
(`PUT /api/v1/tasks/{taskId}/output`), so the largest output a task can
publish is bounded twice: by `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES` (default 4 MiB,
at most 256 MiB), and by every proxy, gateway or serverless ingress in front
of the API. Common front doors document these request-body limits at the time
of writing:

| Front door | Request body limit |
|---|---|
| Synchronous serverless function invocation | About 6 MB. A binary body is often base64-encoded into the invocation event, which grows it by a third. |
| Managed REST API gateway | 10 MB, even when its backend allows more. |
| Serverless container ingress over HTTP/1 | 32 MiB. End-to-end HTTP/2 may lift this; other components can still impose limits. |
| Serverless function host | 220,200,960 bytes by default, and it can be configured lower. |

The 4 MiB default fits behind all of them: base64-encoded, it is about
5.6 MB. Raise the cap only as far as your narrowest front door accepts. A body
that a proxy rejects never reaches Arco, and the proxy's 413 usually lacks
Arco's `limitBytes`; the Python worker still reports it as an oversized
output. Outputs larger than your front doors allow need a direct upload that
bypasses the API. That is planned, not available.

Workers also read their upstream inputs through the API
(`GET /api/v1/tasks/{taskId}/inputs/{inputName}`), so the largest input a task
can read is bounded by `ARCO_FLOW_TASK_INPUT_MAX_BYTES` (default 4 MiB, at most
256 MiB) and by the response limits of the same front doors. A synchronous
serverless function invocation returns about 6 MB, and may base64-encode a
binary body; the 4 MiB default fits. Raise the input cap only as far as your
narrowest front door returns. Reading the stored object directly, without the
API, is planned, not available.

Uploads and input reads are buffered in the API process and share one pool of
permits. Each process serves at most
`ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS` of them at once (default 8) and
answers further ones with 503 and `Retry-After`, which the Python worker
retries. Each transfer holds the buffered file and may hold one extra 8 MiB
range during verification or comparison. A read holds its permit until the
response bytes are released. Plan for roughly
`(max(ARCO_FLOW_TASK_OUTPUT_MAX_BYTES, ARCO_FLOW_TASK_INPUT_MAX_BYTES) + 8 MiB) x
ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS` of memory per API process:
(4 MiB + 8 MiB) x 8 = 96 MiB at the defaults. This is an approximate bound;
request buffers and storage-adapter allocations add to it.

Task logs use a separate pool controlled by
`ARCO_FLOW_TASK_LOG_MAX_CONCURRENT_UPLOADS` (default 2, range 1 to 32).
Log saturation returns 503 with `Retry-After` without using an output
permit. Budget roughly 6 MiB per log permit for the bounded streaming
buffer and framed log copy, plus transport and storage-adapter overhead.
Add this to the output estimate: about 108 MiB per API process at the
defaults, before overhead. The log request cap is 2 MiB plus four bytes
of framing.

## Flow compactor reconciliation

With periodic repair automation disabled (the service default), an operator
or an existing host activation can invoke `POST /internal/reconcile` for the
compactor's configured tenant and workspace. Use the compactor's private
service origin as `ARCO_FLOW_COMPACTOR_ORIGIN` and set `ARCO_INTERNAL_ID_TOKEN` to
an ID token from the configured issuer, with the compactor's audience and an
allowlisted principal.

```sh
curl --fail-with-body --silent --show-error \
  --header "Authorization: Bearer ${ARCO_INTERNAL_ID_TOKEN:?set the compactor ID token}" \
  --header 'Content-Type: application/json' \
  --data '{"repair":false}' \
  "${ARCO_FLOW_COMPACTOR_ORIGIN:?set the private compactor origin}/internal/reconcile"
```

The response reports orphan manifests, base directories and L0 directories.
An explicit `{"repair":true,"repairScope":"full"}` request runs the existing
repair pass and returns its result. Each request completes its check or repair
before responding.

Only the periodic loop updates `arco_flow_orch_repair_backlog_count` and
`arco_flow_orch_repair_backlog_age_seconds`. Each check, including on-demand
calls, adds its full orphan count to `arco_flow_orch_reconciler_orphans_total`.

Keep an explicit `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=dry_run` on hosts
that rely on periodic diagnostics, or `enforce` on hosts that rely on the
existing periodic repair attempts. Before switching such a host to
`disabled`, verify the activation can reach the private route with the right
identity and cover any periodic diagnostics the deployment relies on.
Neither resident nor on-demand repair deletes an orphan. Both count orphans as
deferred, and the orphans stay in storage.
`docs/runbooks/control-plane-repair-and-dark-launch.md` lists the two conditions
before deletion may return.

## Monitoring

`monitoring/` holds the Prometheus alert rules, their `promtool` drills, a
Grafana dashboard and an OpenTelemetry Collector config that forwards metrics to
any OTLP backend. Each alert's `runbook_url` points at a runbook under
`docs/runbooks/`.
