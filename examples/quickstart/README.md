# Arco quickstart (LOCAL ONLY)

Arco's Iceberg REST catalog, an S3-compatible emulator and query engines in
one Compose project. From a fresh clone:

```bash
git clone https://github.com/daxis-io/arco.git && cd arco/examples/quickstart
docker compose up --detach --wait
docker compose run --rm pyiceberg
```

This is for trying Arco on one machine. It is not a production deployment,
and Arco has no object authorization yet. Authentication uses bearer JWTs
signed with a key generated on first start; no secret is committed here.

| Path | Contents |
|---|---|
| `compose.yaml` | The stack: `s3`, `s3-init`, `arco-secrets`, `arco-api`, `arco-token`, and the `pyiceberg`, `spark` and `trino` profiles |
| `auth/` | Generates the local signing keys and mints the engines' one-hour token |
| `pyiceberg/` | PyIceberg 0.12.0 image and smoke script, the default first query |
| `spark/` | Spark 3.5.9 with Iceberg 1.12.0, image and smoke script |
| `trino/` | Trino 484 catalog, launcher and smoke SQL |

The [Quick Start guide](../../docs/guide/src/getting-started/quickstart.md)
explains each service, the authentication setup, the other engines and the
current limits. The `Engine Quickstart` workflow
(`.github/workflows/engine-quickstart.yml`) runs every engine here on pull
requests.

To remove the quickstart containers, data and keys, run
`docker compose --profile '*' down --volumes`.
