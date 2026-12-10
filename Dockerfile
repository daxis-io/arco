# syntax=docker/dockerfile:1.28.0@sha256:bb22d9815c728170f72750f4e5b0d672e06176142e1d602c7e66c050100b7e5b

# Arco service image.
#
# One image carries the Arco service binaries. `arco-api` runs by default;
# select another service by naming its binary as the command, for example
# `docker run IMAGE arco-compactor serve`. The runtime stage is distroless: it
# has no shell or package manager, runs as the unprivileged user 65532, and
# needs no writable root filesystem.
#
# Every base image is pinned by digest. The builder tag must name the toolchain
# in rust-toolchain.toml; the Container Image workflow checks this.
#
# Build arguments:
#   ARCO_BINARIES  Space-separated service binaries to build. Defaults to all
#                  nine services; it must include arco-api, which serves the
#                  default command and the health check.
#   ARCO_VERSION   Version recorded in the OCI labels.
#   ARCO_REVISION  Source revision recorded in the OCI labels.

ARG RUST_IMAGE=rust:1.95.0-slim-bookworm@sha256:d7482085ff5b415f84dba5647ae71606650bdef00db7aeb69f4b3d170c3e4082
ARG RUNTIME_IMAGE=gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f

FROM ${RUST_IMAGE} AS builder

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    clang \
    cmake \
    libprotobuf-dev \
    pkg-config \
    protobuf-compiler \
  && rm -rf /var/lib/apt/lists/*

# cargo-auditable embeds each binary's resolved dependency list, so image SBOM
# scanners report the Rust crates as well as the OS packages.
ARG CARGO_AUDITABLE_VERSION=0.7.7
RUN cargo install --locked --version "${CARGO_AUDITABLE_VERSION}" cargo-auditable

WORKDIR /workspace

# Only the sources the build reads, so documentation changes do not invalidate
# the compile layer.
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY proto proto
COPY vendor vendor
COPY tools/xtask tools/xtask

ARG ARCO_BINARIES="arco-api arco_control_store_worker arco_flow_worker arco-compactor arco_flow_compactor arco_flow_dispatcher arco_flow_sweeper arco_flow_automation_reconciler arco_flow_timer_ingest"
ENV CARGO_INCREMENTAL=0 \
    CARGO_TERM_COLOR=never

# Every storage provider is compiled in, so one image serves S3-compatible,
# Google Cloud Storage and Azure Blob buckets.
RUN set -eu; \
  case " ${ARCO_BINARIES} " in \
    *" arco-api "*) ;; \
    *) echo "ARCO_BINARIES must include arco-api" >&2; exit 1 ;; \
  esac; \
  packages=""; features=""; bin_args=""; \
  for bin in ${ARCO_BINARIES}; do \
    case "${bin}" in \
      arco-api|arco_control_store_worker|arco_flow_worker) \
        package=arco-api; package_features="arco-api/full" ;; \
      arco-compactor) \
        package=arco-compactor; package_features="arco-compactor/aws arco-compactor/gcp arco-compactor/azure" ;; \
      arco_flow_compactor|arco_flow_dispatcher|arco_flow_sweeper|arco_flow_automation_reconciler|arco_flow_timer_ingest) \
        package=arco-flow; package_features="arco-flow/full" ;; \
      *) echo "unknown Arco service binary: ${bin}" >&2; exit 1 ;; \
    esac; \
    case " ${packages} " in \
      *" ${package} "*) ;; \
      *) packages="${packages} ${package}"; features="${features} ${package_features}" ;; \
    esac; \
    bin_args="${bin_args} --bin ${bin}"; \
  done; \
  package_args=""; \
  for package in ${packages}; do package_args="${package_args} -p ${package}"; done; \
  feature_list="$(echo ${features} | tr ' ' ',')"; \
  cargo auditable build --release --locked ${package_args} --features "${feature_list}" ${bin_args}; \
  mkdir -p /out/bin; \
  for bin in ${ARCO_BINARIES}; do install -m 0555 "target/release/${bin}" /out/bin/; done; \
  rm -rf target

FROM ${RUNTIME_IMAGE}

ARG ARCO_VERSION=dev
ARG ARCO_REVISION=unknown

LABEL org.opencontainers.image.title="arco" \
      org.opencontainers.image.description="Arco catalog and orchestration services; runs arco-api by default" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.source="https://github.com/daxis-io/arco" \
      org.opencontainers.image.url="https://github.com/daxis-io/arco" \
      org.opencontainers.image.documentation="https://github.com/daxis-io/arco/blob/main/docs/guide/src/getting-started/installation.md" \
      org.opencontainers.image.version="${ARCO_VERSION}" \
      org.opencontainers.image.revision="${ARCO_REVISION}"

COPY --from=builder /out/bin/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/arco/

USER 65532:65532
ENV RUST_LOG=info

# HTTP and gRPC listeners of arco-api (ARCO_HTTP_PORT, ARCO_GRPC_PORT).
EXPOSE 8080 9090

# Probes the local /health endpoint on ARCO_HTTP_PORT. Override it when the
# container runs a service other than arco-api.
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
  CMD ["/usr/local/bin/arco-api", "healthcheck"]

CMD ["/usr/local/bin/arco-api"]
