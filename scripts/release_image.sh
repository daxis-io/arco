#!/usr/bin/env bash
#
# Registry steps of the container image release in
# .github/workflows/release-sbom.yml. The Container Image workflow runs the
# same commands against a local registry on every pull request, so this code is
# tested before a release tag uses it.
#
#   release_image.sh platform-digest REPO DIGEST ARCH
#       Print the digest of the linux/ARCH image manifest DIGEST names: DIGEST
#       itself for an image manifest, or its single linux/ARCH entry for an
#       index. A build with BuildKit attestations pushes an index that holds
#       the image and its attestation manifest.
#
#   release_image.sh verify-revision REPO DIGEST ARCH COMMIT
#       Fail unless the linux/ARCH image under DIGEST was built from COMMIT:
#       its org.opencontainers.image.revision label and the source revision in
#       its BuildKit provenance must both be COMMIT.
#
#   release_image.sh publish-index REPO TAG SOURCE_DIGEST...
#       Point REPO:TAG at one index listing every manifest of the sources, and
#       print that index's digest. An existing TAG is never moved. If it
#       already lists exactly those manifests (a rerun of the same publish) its
#       digest is printed; otherwise the command fails.
#
# Needs docker buildx and jq. REPO has no tag or digest, for example
# ghcr.io/daxis-io/arco.

set -euo pipefail

die() {
  echo "release_image.sh: $*" >&2
  exit 1
}

require_digest() {
  [[ "$1" =~ ^sha256:[0-9a-f]{64}$ ]] || die "not a sha256 digest: '$1'"
}

require_commit() {
  [[ "$1" =~ ^[0-9a-f]{40}$ ]] || die "not a full commit SHA: '$1'"
}

require_repo() {
  [[ "$1" =~ ^[a-z0-9.-]+(:[0-9]+)?(/[a-z0-9._-]+)+$ ]] || die "not a repository name: '$1'"
}

require_arch() {
  [[ "$1" =~ ^(amd64|arm64)$ ]] || die "unsupported architecture: '$1'"
}

raw_manifest() {
  docker buildx imagetools inspect --raw "$1"
}

ref_digest() {
  docker buildx imagetools inspect --format '{{json .Manifest}}' "$1" | jq -er '.digest'
}

# Digests of the manifests DIGEST lists, or DIGEST itself for an image manifest.
manifest_set() {
  local repo="$1" digest="$2" raw
  raw="$(raw_manifest "${repo}@${digest}")"
  if jq -e 'has("manifests")' <<<"${raw}" >/dev/null; then
    jq -r '.manifests[].digest' <<<"${raw}"
  else
    printf '%s\n' "${digest}"
  fi
}

platform_digest() {
  local repo="$1" digest="$2" arch="$3" raw
  require_repo "${repo}"
  require_digest "${digest}"
  require_arch "${arch}"
  raw="$(raw_manifest "${repo}@${digest}")"
  if jq -e 'has("manifests")' <<<"${raw}" >/dev/null; then
    jq -er --arg arch "${arch}" '
      [.manifests[] | select(.platform.os == "linux" and .platform.architecture == $arch)]
      | if length == 1 then .[0].digest
        else error("expected one linux/\($arch) manifest, found \(length)") end' <<<"${raw}"
  else
    printf '%s\n' "${digest}"
  fi
}

verify_revision() {
  local repo="$1" digest="$2" arch="$3" commit="$4" image_digest label provenance revisions
  require_commit "${commit}"
  image_digest="$(platform_digest "${repo}" "${digest}" "${arch}")"

  label="$(docker buildx imagetools inspect --format '{{json .Image}}' "${repo}@${image_digest}" |
    jq -r '.config.Labels["org.opencontainers.image.revision"] // empty')"
  [[ "${label}" == "${commit}" ]] ||
    die "${repo}@${image_digest} has revision label '${label}', want ${commit}"

  provenance="$(docker buildx imagetools inspect --format '{{json .Provenance}}' "${repo}@${digest}")"
  revisions="$(jq -r '[.. | objects | select(has("vcs")) | .vcs.revision? // empty] | unique | join(" ")' <<<"${provenance}")"
  [[ "${revisions}" == "${commit}" ]] || {
    echo "provenance of ${repo}@${digest}:" >&2
    jq . <<<"${provenance}" >&2 || printf '%s\n' "${provenance}" >&2
    die "BuildKit provenance names source revision(s) '${revisions}', want exactly ${commit}"
  }
  echo "linux/${arch} image ${image_digest} was built from ${commit} (revision label and BuildKit provenance)" >&2
}

publish_index() {
  local repo="$1" tag="$2" expected existing out status=0 digest created
  shift 2
  require_repo "${repo}"
  [[ "${tag}" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die "not a tag: '${tag}'"
  (($# > 0)) || die "publish-index needs at least one source digest"

  local source sources=()
  for source in "$@"; do
    require_digest "${source}"
    sources+=("${repo}@${source}")
  done
  expected="$(for source in "$@"; do manifest_set "${repo}" "${source}"; done | sort -u)"

  out="$(raw_manifest "${repo}:${tag}" 2>&1)" || status=$?
  if ((status == 0)); then
    existing="$(jq -r '.manifests[]?.digest' <<<"${out}" | sort -u)"
    digest="$(ref_digest "${repo}:${tag}")"
    if [[ -n "${existing}" && "${existing}" == "${expected}" ]]; then
      echo "${repo}:${tag} already points to ${digest} with the same manifests; leaving it in place" >&2
      printf '%s\n' "${digest}"
      return
    fi
    die "${repo}:${tag} already points to ${digest}, which lists other manifests; release tags are never moved"
  fi
  shopt -s nocasematch
  [[ "${out}" =~ (not[[:space:]]found|manifest[[:space:]_]unknown) ]] ||
    die "cannot tell whether ${repo}:${tag} exists: ${out}"
  shopt -u nocasematch

  docker buildx imagetools create --tag "${repo}:${tag}" "${sources[@]}" >&2
  digest="$(ref_digest "${repo}:${tag}")"
  require_digest "${digest}"
  created="$(manifest_set "${repo}" "${digest}" | sort -u)"
  [[ "${created}" == "${expected}" ]] ||
    die "${repo}:${tag} (${digest}) lists '${created//$'\n'/ }', want '${expected//$'\n'/ }'"
  echo "${repo}:${tag} now points to ${digest}" >&2
  printf '%s\n' "${digest}"
}

command="${1:-}"
shift || true
case "${command}" in
  platform-digest)
    (($# == 3)) || die "usage: platform-digest REPO DIGEST ARCH"
    platform_digest "$@"
    ;;
  verify-revision)
    (($# == 4)) || die "usage: verify-revision REPO DIGEST ARCH COMMIT"
    verify_revision "$@"
    ;;
  publish-index)
    (($# >= 3)) || die "usage: publish-index REPO TAG SOURCE_DIGEST..."
    publish_index "$@"
    ;;
  *)
    die "usage: release_image.sh {platform-digest|verify-revision|publish-index} ..."
    ;;
esac
