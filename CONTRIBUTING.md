# Contributing to Arco

Thanks for contributing. Arco is an Apache-2.0 project that values clear proposals, reproducible verification, and respectful review.

## Ground Rules

- Follow the [Code of Conduct](CODE_OF_CONDUCT.md).
- Keep changes scoped and reviewable.
- Add or update tests for behavior changes.
- Update documentation when public behavior or interfaces change.
- Sign commits with DCO: `git commit -s`.

## Development Setup

### Prerequisites

- Rust 1.95+
- `protoc`
- `mdbook` (for docs)

### Bootstrap

```bash
git clone https://github.com/daxis-io/arco.git
cd arco
cargo check --workspace --all-features
```

### Editor checks and the shared Cargo target

Point rust-analyzer checks in all Git worktrees to the main checkout's
`target/` directory so each new worktree can reuse compiled dependencies that
match its toolchain and features. Run this from any worktree to get the shared
path. The command requires Git 2.31 or later.

```bash
echo "$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/target"
```

Set `CARGO_TARGET_DIR` to that path in `rust-analyzer.cargo.extraEnv` in each
worktree's workspace settings. For VS Code this is `.vscode/settings.json`,
which Git ignores here; in other editors, keep the absolute path out of
committed config because it is specific to your machine. Do not put it in
user-level settings: that would send every Rust project you open to Arco's
target directory.

This affects only rust-analyzer. Cargo commands in a terminal still use each
worktree's own `target/` unless you set `CARGO_TARGET_DIR` or `--target-dir`.
Keep the dedicated paths in qualification scripts and fixed-path workflows.
Running `cargo clean` in the main checkout clears the shared cache for every
worktree.
Concurrent Cargo runs from different worktrees serialize on Cargo's
build-directory lock when sharing a target. This is expected.

## Contribution Workflow

1. Open an issue or discussion for non-trivial changes.
2. Create a branch from `main`.
3. Implement changes with tests.
4. Run local verification:
   ```bash
   cargo fmt --check
   cargo clippy --workspace --all-targets --all-features -- -D warnings
   cargo clippy --locked -p arco-api --features experimental-indexed-catalog --test indexed_catalog_http -- -D warnings
   cargo xtask adr-check
   cargo xtask parity-matrix-check
   cargo check --workspace --all-features
   cargo test --workspace --all-features --exclude arco-flow --exclude arco-api
   ```
5. Build docs:
   ```bash
   cd docs/guide && mdbook build
   ```
6. Open a pull request with summary, motivation, risk, and verification notes.

## Running storage integration tests locally

The S3, Azure, and GCS adapters have opt-in (`#[ignore]`) conformance tests.
They run against a real bucket when credentials are supplied, or against the
local emulators in the root `docker-compose.yml`, which the `Storage Emulators`
CI workflow also uses. You need Docker with Compose v2. The emulator settings
below are fixed public values, not secrets. Not every emulator implements
every semantic Arco relies on; see the
[storage emulator fidelity reference](docs/guide/src/reference/storage-emulator-fidelity.md)
before you add a test to an emulator lane.

Run the test commands in a clean environment. Inherited provider variables
take precedence over the emulator settings below:

- `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`, and SAS or token
  variables replace Azurite's development account.
- `GOOGLE_APPLICATION_CREDENTIALS` is parsed once the GCS opt-in is set, and
  breaks the fake-gcs-server command if it points at a real credential file.
- `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`, and other `AWS_*` values mix into
  the S3 client configuration.

The commands below therefore start from `env -i`, which keeps only `HOME`
and `PATH`.

Keeping `HOME` matters for GCS. The GCS client reads
`$HOME/.config/gcloud/application_default_credentials.json` whenever that file
exists, even for the emulator, and a malformed file there fails the
fake-gcs-server command. `CLOUDSDK_CONFIG` does not redirect it. The GCS
command therefore runs with a temporary `HOME` and passes the cargo and rustup
locations through explicitly.

S3 (MinIO-compatible server):

```bash
docker compose up -d --wait minio-init
env -i HOME="$HOME" PATH="$PATH" \
  ARCO_TEST_S3_BUCKET=arco-conformance \
  AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true AWS_REGION=us-east-1 \
  AWS_ACCESS_KEY_ID=arco-emulator AWS_SECRET_ACCESS_KEY=arco-emulator-password \
  cargo test -p arco-storage-s3 --test live_conformance \
    s3_backend_satisfies_storage_conformance -- --ignored --exact --nocapture
```

Azure Blob Storage (Azurite):

```bash
docker compose up -d --wait azurite-init
env -i HOME="$HOME" PATH="$PATH" \
  ARCO_TEST_AZURE_CONTAINER=arco-conformance AZURE_STORAGE_USE_EMULATOR=true \
  cargo test -p arco-storage-azure --test live_conformance \
    azure_backend_satisfies_storage_conformance -- --ignored --exact --nocapture
```

Azurite keeps its data in memory. If Azurite restarts, `azurite-init`
reports unhealthy because the container is gone; run `docker compose down -v`
and start the lane again.

GCS (fake-gcs-server). It cannot run the conditional-write suite through the
adapter, so this lane runs the read-path subset and checks the known gaps.
The GCS adapter reads `GOOGLE_*` variables only with
`ARCO_GCS_USE_ENV_CONFIG=true`. It accepts the emulator key's
`disable_oauth` only because `gcs_base_url` names a host outside
`googleapis.com`.

```bash
docker compose up -d --wait fake-gcs
env -i PATH="$PATH" HOME="$(mktemp -d)" \
  CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
  ARCO_TEST_GCS_BUCKET=arco-conformance ARCO_GCS_USE_ENV_CONFIG=true \
  GOOGLE_SERVICE_ACCOUNT_KEY='{"gcs_base_url":"http://localhost:4443","disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}' \
  cargo test -p arco-storage-gcs --test fake_gcs_emulator -- --ignored --nocapture
```

Stop the emulators and discard their data with `docker compose down -v`.

To run the same suites against real cloud storage, use a dedicated, disposable
bucket or container and point the standard provider environment at it
(`AWS_*` or `AZURE_STORAGE_*`) instead of the emulator values. For GCS, run
`gcs_backend_satisfies_storage_conformance` in `--test live_conformance`. By
default the GCS adapter uses the upstream default credential discovery: the
gcloud user credentials file, then instance metadata. To use a service-account
key or `GOOGLE_APPLICATION_CREDENTIALS` instead, also set
`ARCO_GCS_USE_ENV_CONFIG=true`. Only real-provider runs count as provider
qualification.

## Pull Request Expectations

- CI must pass before merge.
- API, schema, or contract changes must include migration notes.
- Architectural changes should reference an ADR in `docs/adr/`.
- Keep PRs focused; split unrelated work.

## Commit Conventions

Use conventional commits where practical:

```text
feat(scope): short summary
fix(scope): short summary
docs(scope): short summary
```

## Documentation Standards

- `docs/guide/` is the canonical user documentation surface.
- ADRs in `docs/adr/` are canonical for architecture decisions.
- Do not treat transient local artifacts as normative references.

## Security Reports

Do not open public issues for suspected vulnerabilities. Follow [SECURITY.md](SECURITY.md).

## Getting Help

- Usage and design questions: [COMMUNITY.md](COMMUNITY.md)
- Support channels: [SUPPORT.md](SUPPORT.md)
