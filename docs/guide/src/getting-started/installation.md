# Installation

## Container image

Release tags publish one container image, `ghcr.io/daxis-io/arco`, for
`linux/amd64` and `linux/arm64`. Images start with the first release tag cut
after the image workflow landed; `v0.3.0` and earlier have none. The image
tag is the release tag, for example `ghcr.io/daxis-io/arco:v0.4.0`.

The image holds every Arco service binary. `arco-api` runs by default; to run
another service, name its binary as the command:

```bash
IMAGE=ghcr.io/daxis-io/arco:<release-tag>
docker pull "$IMAGE"
docker run --rm "$IMAGE" arco-compactor --help
```

The runtime is distroless: it has no shell or package manager and runs as the
unprivileged user `65532`. `arco-api` needs no writable root filesystem, so it
runs with `--read-only --cap-drop ALL --security-opt no-new-privileges`. Its
`HEALTHCHECK` runs `arco-api healthcheck`; replace it when the container runs
another service (`arco-compactor` has its own `healthcheck` subcommand).

`arco-api` refuses to start until it is configured. Without
`ARCO_ENVIRONMENT` it exits with `ARCO_ENVIRONMENT is required`. Outside the
debug dev posture it also needs a storage bucket and JWT settings. See
[Deploying Arco](../operations/deploying.md) for the required settings, and
the [Quick Start](quickstart.md) for a local stack built from this image's
Dockerfile.

### Verify the signature and attestations

The release workflow signs the image index and each platform image keyless
with Sigstore, through GitHub's OIDC identity for the workflow. No signing key
exists. It also publishes a build provenance attestation and, for each
platform image, an SPDX SBOM attestation.

Verify the signature with [cosign](https://docs.sigstore.dev/cosign/system_config/installation/):

```bash
cosign verify "$IMAGE" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/daxis-io/arco/\.github/workflows/release-sbom\.yml@refs/(tags/v[0-9].*|heads/main)$'
```

The identity names the release workflow. It runs from the tag on a tag push,
or from `main` when a maintainer reruns a release by hand.

Verify the build provenance with the [GitHub CLI](https://cli.github.com/):

```bash
gh attestation verify "oci://$IMAGE" \
  --repo daxis-io/arco \
  --signer-workflow daxis-io/arco/.github/workflows/release-sbom.yml
```

The SBOM attestations belong to the platform images. Each release lists their
digests in `arco-image-<release-tag>.digests.txt`:

```bash
gh attestation verify "oci://ghcr.io/daxis-io/arco@<platform-digest>" \
  --repo daxis-io/arco \
  --predicate-type https://spdx.dev/Document/v2.3
```

Each GitHub release also carries the image SBOMs for both platforms in SPDX
2.3 and CycloneDX 1.6 JSON, with a SHA-256 manifest. The source SBOMs sit
beside them. The SBOMs list the distroless OS packages and the Rust crates
compiled into the binaries.

## Build from source

### Prerequisites

- Rust `1.88` or newer
- `protoc` (Protocol Buffers compiler)
- Buf `1.70.0`
- `mdbook` (for documentation builds)

### Clone and Build

```bash
git clone https://github.com/daxis-io/arco.git
cd arco
cargo check --workspace --all-features
```

To build the container image yourself, run `docker build -t arco .` from the
repository root. Set `--build-arg ARCO_BINARIES="arco-api arco-compactor"` to
build only some services; the list must include `arco-api`.

### Optional Tooling

```bash
cargo install cargo-deny
cargo install cargo-nextest
cargo install cargo-llvm-cov
```

### Validate Environment

```bash
cargo xtask doctor
cargo xtask adr-check
cargo xtask parity-matrix-check
cd docs/guide && mdbook build
```

If these commands pass, your local environment is ready for development and documentation changes.

### Run the Tests and Gates

```bash
cargo test --workspace --all-features --exclude arco-flow --exclude arco-api
cargo xtask repo-hygiene-check
```

The OpenAPI contract is tracked at `crates/arco-api/openapi.json`; use it as
the canonical REST contract snapshot in review and CI.

### Run the Local Pipeline UAT

```bash
bash scripts/run_local_pipeline_uat.sh
```

This no-cloud UAT writes sample Parquet data, registers and reads catalog
metadata, stages and commits a Delta table log, deploys a manifest, dispatches
a task, completes the callback, and verifies the final run and task state. It
uses no cloud services and executes no SQL; SQL execution belongs in a
client-supplied engine.

To run the same UAT inside a Linux container, as an unprivileged user, with a
running Docker daemon:

```bash
bash scripts/run_local_pipeline_uat_container.sh
```
