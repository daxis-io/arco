# Installation

## Container image

Release tags publish one container image, `ghcr.io/daxis-io/arco`, for
`linux/amd64` and `linux/arm64`. Images start with the first release tag cut
after the image workflow landed; `v0.3.0` and earlier have none.

Deploy the image by the digest the release names, not by its tag. Each GitHub
release lists the digests in its notes and in its
`arco-image-<release-tag>.digests.txt` asset. A digest names exactly the
content the release signed.

The `ghcr.io/daxis-io/arco:<release-tag>` tag is a convenience, not a
guarantee:

- The release workflow refuses to move a version tag that already exists, and
  only one run per tag publishes at a time.
- GHCR does not lock tags. Anyone with push access to the package can re-point
  one later, and another registry writer could do so between the workflow's
  check and its push.

So resolve the release to its digest, verify that, and deploy that.

```bash
RELEASE=v0.4.0  # replace with the release you are installing
gh release download "$RELEASE" --repo daxis-io/arco --pattern "arco-image-$RELEASE.digests.txt"
IMAGE="$(awk '$1 == "index" {print $2}' "arco-image-$RELEASE.digests.txt")"
echo "$IMAGE"  # ghcr.io/daxis-io/arco@sha256:...
docker pull "$IMAGE"
```

The image holds every Arco service binary. `arco-api` runs by default; to run
another service, name its binary as the command:

```bash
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

Verify the image before you deploy it. The release workflow,
`release-sbom.yml`, publishes only from `daxis-io/arco`, never a fork, and only
for one of two events: a push of a `v*` tag, or a maintainer re-run dispatched
from `main`. It also first verifies the tag's signature. Each check below
expects that identity.

**Signature.** The workflow signs the image index keyless with Sigstore,
through GitHub's OIDC identity for the workflow. It also signs each platform
image and its BuildKit attestation manifest. No signing key exists. Verify the
signature with [cosign](https://docs.sigstore.dev/cosign/system_config/installation/):

```bash
cosign verify "$IMAGE" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/daxis-io/arco/\.github/workflows/release-sbom\.yml@refs/(tags/v[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?|heads/main)$'
```

The expression admits exactly the two identities the workflow can sign with:
`release-sbom.yml` at a release tag (a tag push), or at `refs/heads/main` (a
manual re-run).

**Build provenance.** Two provenance records cover each image, and they prove
different things.

- **BuildKit provenance** (SLSA, `mode=max`) is written by the builder for
  each platform image. It records the source revision, the Dockerfile, the
  build arguments and the base image digests. It sits in the index beside the
  image, and the signature covers it. Before publishing, the release checks
  that each image's provenance revision and its
  `org.opencontainers.image.revision` label are the signed tag's commit. To
  read it:

  ```bash
  docker buildx imagetools inspect "$IMAGE" --format '{{json .Provenance}}'
  ```

- **GitHub's build provenance attestation** records which workflow run
  published the image: the repository, workflow file, trigger ref and run.
  Its source commit is the run's commit. On a tag push that is the release
  commit; on a manual re-run it is `main`'s commit at the time. Take the
  release commit from the BuildKit provenance or the release notes. To verify
  it:

  ```bash
  gh attestation verify "oci://$IMAGE" \
    --repo daxis-io/arco \
    --signer-workflow daxis-io/arco/.github/workflows/release-sbom.yml
  ```

**SBOMs.** Each platform image has an SPDX SBOM attestation. The digests file
lists each platform image on its `linux/amd64` or `linux/arm64` line:

```bash
PLATFORM_IMAGE="$(awk '$1 == "linux/amd64" {print $2}' "arco-image-$RELEASE.digests.txt")"
gh attestation verify "oci://$PLATFORM_IMAGE" \
  --repo daxis-io/arco \
  --predicate-type https://spdx.dev/Document/v2.3
```

Each GitHub release also carries the image SBOMs for both platforms in SPDX
2.3 and CycloneDX 1.6 JSON, with a SHA-256 manifest. The source SBOMs sit
beside them. The SBOMs list the distroless OS packages and the Rust crates
compiled into the binaries.

## Build from source

### Prerequisites

- Rust `1.95` or newer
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
