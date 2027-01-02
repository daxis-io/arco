# Quick Start

Run Arco's Iceberg REST catalog on your machine and query a table with
PyIceberg in three commands.

> **LOCAL ONLY.** This stack is for trying Arco on one machine. It is not a
> production deployment, and its one user administers the whole catalog. See
> [What the quickstart is not](#what-the-quickstart-is-not).

## Run it

You need Docker with Compose v2 and about 10 GB of free disk, plus about
3 GB for the Spark and Trino images.

```bash
git clone https://github.com/daxis-io/arco.git && cd arco/examples/quickstart
docker compose up --detach --wait
docker compose run --rm pyiceberg
```

The first `up` compiles `arco-api` from your checkout with the repository
`Dockerfile`, which takes several minutes; later runs reuse the image. The last
command:

1. creates the namespace `quickstart` and the table `quickstart.events`;
2. appends three rows and scans them back;
3. adds a `note` column;
4. appends two more rows and prints all five.

Run it again to start over with a fresh table. To stop the stack and delete
its data and keys, run `docker compose --profile '*' down --volumes`.

## What runs

| Service | Role |
|---|---|
| `s3` | S3-compatible object store: the pinned MinIO fork from the repository's emulator CI. It is not published to the host. |
| `s3-init` | Creates the `arco-quickstart` bucket, then exits. |
| `arco-secrets` | Generates the token signing key and the task-token key on first start, then exits. |
| `arco-admin` | Makes `quickstart-user` the first catalog administrator with `arco-api grant-first-admin`, then exits. |
| `arco-api` | The Arco API with the Iceberg REST catalog and its write flags on, at `http://127.0.0.1:8181/iceberg`. It runs as a non-root user on a read-only root filesystem. |
| `arco-token` | Mints a one-hour token for the engines before each engine run (profiles `pyiceberg`, `spark`, `trino`). |
| `pyiceberg`, `spark`, `trino` | Query engines, each under its own Compose profile. |

Engine versions are pinned: PyIceberg 0.12.0, Spark 3.5.9 with Iceberg
1.12.0, and Trino 484.

## Authentication

The quickstart uses Arco's production authentication path. `arco-api` runs
with `ARCO_DEBUG=false` and accepts only bearer JWTs; it ignores the debug
`X-Tenant-Id` and `X-Workspace-Id` headers.

Tenant and workspace IDs in JWT claims and development headers must be
nonempty and contain only lowercase ASCII letters, digits, hyphens, or
underscores. The API rejects uppercase letters.

- On first start, `arco-secrets` writes a random HS256 key into the
  `arco-secrets` volume. Only the `arco-api` user can read it, through
  `ARCO_JWT_SECRET_FILE`. No secret is committed to the repository.
- `arco-token` signs a token for user `quickstart-user` in tenant `local` and
  workspace `quickstart`, valid for one hour, and writes it to the `arco-token`
  volume, which the engines mount read-only.
- Arco serves no token endpoint, so the engines must not refresh the token.
  Spark sets `token-refresh-enabled=false` and Trino sets
  `iceberg.rest-catalog.oauth2.token-refresh-enabled=false`. PyIceberg, given
  only a `token`, never asks for a new one.

To call the API yourself, mint a token and read it back:

```bash
docker compose run --rm arco-token
TOKEN="$(docker compose run --rm --no-deps -T --entrypoint cat pyiceberg /run/arco-token/arco.jwt)"
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8181/iceberg/v1/arco/namespaces
```

## More engines

Spark creates and evolves its own table, `quickstart.spark_events`:

```bash
docker compose run --rm spark
```

Trino works on the table the PyIceberg run wrote. Run `pyiceberg` first, then:

```bash
docker compose --profile trino up --detach --wait trino
docker compose run --rm trino-smoke
docker compose exec trino trino --catalog arco --schema quickstart
```

The `trino-smoke` script appends rows, adds a column and checks the results.
The last command opens an interactive Trino shell.

The engine configuration files under `examples/quickstart` show the client
settings each engine needs. CI runs these steps on every pull request that
touches Arco's code or the quickstart; see
[Iceberg engine compatibility](https://github.com/daxis-io/arco/blob/main/docs/iceberg-engine-compatibility.md).

## What the quickstart is not

- **Not for production.** One process, plaintext HTTP, a key generated on
  your machine, and a local S3 emulator with fixed, public credentials. For a
  deployment, see [Deploying Arco](../operations/deploying.md).
- **One administrator.** Arco authorizes every catalog change and table read
  against stored grants. The quickstart grants `MANAGE` on the whole metastore
  to `quickstart-user` and nothing to anyone else.
- **Explicit table locations.** Arco gives new Iceberg tables a
  storage-relative default location that engines cannot write to, so the
  examples pass an `s3://` location inside the workspace prefix. Staged
  creates are unsupported, which rules out Trino `CREATE TABLE` and
  `CREATE TABLE AS SELECT` in any engine.

## The first administrator

A new deployment has no grants, so every catalog change is refused until an
operator names the first administrator. The `arco-admin` service runs the
offline command that does this, with `arco-api`'s storage settings:

```bash
arco-api grant-first-admin local quickstart quickstart-compose --principal quickstart-user
```

See [Offline metastore bootstrap](../reference/catalog-authorization-operations.md)
for when to use it and when to use `bootstrap-metastore`.

## Run a Flow DAG locally

The Flow dogfood stack is separate from the Iceberg Compose stack. From the
repository root, run:

```bash
uv run scripts/flow_dogfood_stack.py --run-dag
```

This starts a Moto S3 emulator, the orchestration compactor, `arco-api`, the
Flow automation reconciler, sweeper and dispatcher, a local operator HTTP
ingress, the Python SDK worker and a resident local driver. It deploys and
runs an example two-step DAG with no external cron. The driver is
**local only, not zero-idle and not a durable wake**. It polls the controllers
while it runs. Production wake-up belongs to the stage 2 and 3 activation
design (durable wake obligations, managed delivery and an independent repair
sweep). See the [local dogfood runbook](https://github.com/daxis-io/arco/blob/main/docs/runbooks/local-dogfood.md)
for prerequisites and options.

## Contributing to Arco

To build from source and run the repository gates, see
[Installation](installation.md#build-from-source).
