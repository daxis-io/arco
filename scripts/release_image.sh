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
#       print that index's digest. The tag is resolved to a digest once, and
#       everything after that, including the printed digest, works from that
#       digest, never from the tag again. So the printed digest is always one
#       this command checked, even if another writer moves the tag meanwhile.
#       An existing TAG is not moved. If it already names an index listing
#       exactly those manifests (a rerun of the same publish), that index's
#       digest is printed; otherwise the command fails.
#
# Needs docker buildx and jq. REPO has no tag or digest, for example
# ghcr.io/daxis-io/arco.
#
# Test hook: RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE=DIGEST makes
# publish-index re-point the tag at DIGEST right after each time it resolves
# the tag, as a concurrent writer could. It is honoured only for a localhost
# registry and fails the command anywhere else.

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

# Resolve REF (REPO:TAG) to a digest, exactly once. Print the digest, or
# nothing when the tag does not exist; fail on any other error.
resolve_tag() {
  local ref="$1" out errors status=0 digest
  errors="$(mktemp)"
  out="$(docker buildx imagetools inspect --format '{{json .Manifest}}' "${ref}" 2>"${errors}")" || status=$?
  if ((status != 0)); then
    out="$(cat "${errors}")"
    rm -f "${errors}"
    shopt -s nocasematch
    if [[ "${out}" =~ (not[[:space:]]found|manifest[[:space:]_]unknown) ]]; then
      shopt -u nocasematch
      return 0
    fi
    shopt -u nocasematch
    die "cannot tell whether ${ref} exists: ${out}"
  fi
  rm -f "${errors}"
  digest="$(jq -er '.digest' <<<"${out}")" || die "cannot read the digest of ${ref}: ${out}"
  require_digest "${digest}"
  retag_after_resolve_for_test "${ref}"
  printf '%s\n' "${digest}"
}

require_test_hook_scope() {
  [[ -n "${RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE:-}" ]] || return 0
  [[ "$1" =~ ^(localhost|127\.0\.0\.1)(:[0-9]+)?/ ]] ||
    die "RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE is honoured only for a localhost registry, not $1"
}

retag_after_resolve_for_test() {
  local ref="$1" target="${RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE:-}"
  [[ -n "${target}" ]] || return 0
  require_test_hook_scope "${ref}"
  require_digest "${target}"
  echo "test hook: re-pointing ${ref} at ${target} after resolving it" >&2
  docker buildx imagetools create --tag "${ref}" "${ref%:*}@${target}" >&2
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
  local repo="$1" tag="$2" expected listed digest
  shift 2
  require_repo "${repo}"
  [[ "${tag}" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die "not a tag: '${tag}'"
  (($# > 0)) || die "publish-index needs at least one source digest"
  require_test_hook_scope "${repo}"

  local source sources=()
  for source in "$@"; do
    require_digest "${source}"
    sources+=("${repo}@${source}")
  done
  expected="$(for source in "$@"; do manifest_set "${repo}" "${source}"; done | sort -u)"

  # From here on, only the digest the tag resolved to is inspected or printed.
  digest="$(resolve_tag "${repo}:${tag}")"
  if [[ -n "${digest}" ]]; then
    listed="$(manifest_set "${repo}" "${digest}" | sort -u)"
    if [[ "${listed}" == "${expected}" ]]; then
      echo "${repo}:${tag} already names ${digest}, which lists the same manifests; leaving it in place" >&2
      printf '%s\n' "${digest}"
      return
    fi
    die "${repo}:${tag} already names ${digest}, which lists other manifests; refusing to move a release tag"
  fi

  docker buildx imagetools create --tag "${repo}:${tag}" "${sources[@]}" >&2
  digest="$(resolve_tag "${repo}:${tag}")"
  [[ -n "${digest}" ]] || die "${repo}:${tag} does not exist right after it was created"
  listed="$(manifest_set "${repo}" "${digest}" | sort -u)"
  [[ "${listed}" == "${expected}" ]] ||
    die "${repo}:${tag} now names ${digest}, which lists '${listed//$'\n'/ }', not '${expected//$'\n'/ }'"
  echo "${repo}:${tag} now names ${digest}" >&2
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
