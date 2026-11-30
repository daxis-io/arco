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
#       Publish one index that lists every manifest of the source indexes (the
#       per-platform build outputs) under REPO:TAG, and print its digest: the
#       value the release signs.
#
#       The index bytes are built here, deterministically (sorted keys, the
#       sources' descriptors in argument order, copied verbatim), and the
#       digest is the sha256 of exactly those bytes. Nothing is ever taken
#       from the tag. The index is pushed by that digest and fetched back by
#       digest, byte for byte. Only then is it pushed under TAG, and TAG is
#       read once more: if it does not name that digest, another writer
#       interfered and the command fails.
#
#       An existing TAG is not moved. It is read once; if its bytes hash to
#       the same digest (a re-run of the same publish), that digest is
#       printed. Otherwise the command fails, even if the other index lists
#       the same child manifests: byte identity covers every descriptor's
#       digest, media type, size, platform and annotations, and the index's
#       own media type.
#
#       The registry is reached over its HTTP API with curl. Credentials for a
#       registry that needs them come from REGISTRY_USERNAME and
#       REGISTRY_PASSWORD.
#
# Needs docker buildx (platform-digest, verify-revision), curl, jq and
# sha256sum. REPO has no tag or digest, for example ghcr.io/daxis-io/arco.
#
# Test hooks, honoured only for a localhost registry (anywhere else the
# command fails before any registry call). Each re-points the tag at DIGEST,
# byte for byte, as a concurrent writer could:
#   RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE=DIGEST  right after each read of
#       the tag;
#   RELEASE_IMAGE_TEST_RETAG_AFTER_PUSH=DIGEST     right after publish-index
#       pushes the tag and before it checks it.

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

readonly INDEX_MEDIA_TYPE="application/vnd.oci.image.index.v1+json"
readonly MANIFEST_ACCEPT="application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"

WORK_DIR=""
cleanup() {
  [[ -z "${WORK_DIR}" ]] || rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

sha256_file() {
  printf 'sha256:%s\n' "$(sha256sum "$1" | cut -d' ' -f1)"
}

is_localhost_repo() {
  [[ "$1" =~ ^(localhost|127\.0\.0\.1)(:[0-9]+)?/ ]]
}

# Sets REGISTRY_BASE and REGISTRY_NAME for REPO and, when the registry asks
# for a bearer token, writes its Authorization header to REGISTRY_AUTH_FILE.
registry_setup() {
  local repo="$1" host challenge realm service token
  local credentials=()
  host="${repo%%/*}"
  REGISTRY_NAME="${repo#*/}"
  if is_localhost_repo "${repo}"; then
    REGISTRY_BASE="http://${host}"
  else
    REGISTRY_BASE="https://${host}"
  fi
  REGISTRY_AUTH_FILE="${WORK_DIR}/auth-header"
  : >"${REGISTRY_AUTH_FILE}"
  challenge="$(curl -sS -o /dev/null -D - "${REGISTRY_BASE}/v2/" | tr -d '\r' |
    sed -n 's/^[Ww][Ww][Ww]-[Aa][Uu][Tt][Hh][Ee][Nn][Tt][Ii][Cc][Aa][Tt][Ee]: *//p')" ||
    die "cannot reach ${REGISTRY_BASE}"
  [[ "${challenge}" == Bearer* ]] || return 0
  realm="$(sed -n 's/.*realm="\([^"]*\)".*/\1/p' <<<"${challenge}")"
  service="$(sed -n 's/.*service="\([^"]*\)".*/\1/p' <<<"${challenge}")"
  [[ -n "${realm}" ]] || die "cannot read the token realm from ${REGISTRY_BASE}: ${challenge}"
  if [[ -n "${REGISTRY_USERNAME:-}" ]]; then
    credentials=(--user "${REGISTRY_USERNAME}:${REGISTRY_PASSWORD:-}")
  fi
  token="$(curl -fsS --get ${credentials[@]+"${credentials[@]}"} \
    --data-urlencode "service=${service}" \
    --data-urlencode "scope=repository:${REGISTRY_NAME}:pull,push" \
    "${realm}" | jq -er '.token // .access_token')" ||
    die "cannot get a registry token for ${repo}"
  printf 'Authorization: Bearer %s\n' "${token}" >"${REGISTRY_AUTH_FILE}"
}

# GET the manifest REFERENCE (a tag or a digest) into FILE. Print the sha256
# of the bytes received; exit 3 when it does not exist.
fetch_manifest() {
  local reference="$1" file="$2" status
  status="$(curl -sS -o "${file}" -w '%{http_code}' -H @"${REGISTRY_AUTH_FILE}" \
    -H "Accept: ${MANIFEST_ACCEPT}" \
    "${REGISTRY_BASE}/v2/${REGISTRY_NAME}/manifests/${reference}")" ||
    die "cannot reach ${REGISTRY_BASE} for ${REGISTRY_NAME}:${reference}"
  case "${status}" in
    200) sha256_file "${file}" ;;
    404) return 3 ;;
    *) die "GET ${REGISTRY_NAME} manifest ${reference}: HTTP ${status}: $(head -c 500 "${file}")" ;;
  esac
}

# PUT FILE as manifest REFERENCE (a tag or a digest) with MEDIA_TYPE.
put_manifest() {
  local reference="$1" file="$2" media_type="$3" status headers="${WORK_DIR}/put-headers" body="${WORK_DIR}/put-body"
  status="$(curl -sS -X PUT -o "${body}" -D "${headers}" -w '%{http_code}' -H @"${REGISTRY_AUTH_FILE}" \
    -H "Content-Type: ${media_type}" --data-binary @"${file}" \
    "${REGISTRY_BASE}/v2/${REGISTRY_NAME}/manifests/${reference}")" ||
    die "cannot reach ${REGISTRY_BASE} to push ${REGISTRY_NAME}:${reference}"
  [[ "${status}" == 201 ]] ||
    die "PUT ${REGISTRY_NAME} manifest ${reference}: HTTP ${status}: $(head -c 500 "${body}")"
}

# Test hooks; see the header. require_test_hook_scope runs before any
# registry call.
require_test_hook_scope() {
  [[ -n "${RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE:-}${RELEASE_IMAGE_TEST_RETAG_AFTER_PUSH:-}" ]] || return 0
  is_localhost_repo "$1" ||
    die "RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE and RELEASE_IMAGE_TEST_RETAG_AFTER_PUSH are honoured only for a localhost registry, not $1"
}

retag_for_test() {
  local tag="$1" target="$2" file="${WORK_DIR}/hook-target.json" actual media_type
  [[ -n "${target}" ]] || return 0
  require_digest "${target}"
  actual="$(fetch_manifest "${target}" "${file}")" || die "test hook: ${target} does not exist"
  [[ "${actual}" == "${target}" ]] || die "test hook: ${target} fetched as ${actual}"
  media_type="$(jq -r '.mediaType' "${file}")"
  echo "test hook: re-pointing ${REGISTRY_NAME}:${tag} at ${target}" >&2
  put_manifest "${tag}" "${file}" "${media_type}"
}

# Print the index the release publishes for the source indexes, as compact
# JSON with sorted keys: the sources' manifest descriptors, copied verbatim,
# in argument order. The same sources always give the same bytes.
build_index() {
  local source file actual media_type descriptors="${WORK_DIR}/descriptors.jsonl"
  : >"${descriptors}"
  for source in "$@"; do
    file="${WORK_DIR}/source.json"
    actual="$(fetch_manifest "${source}" "${file}")" || die "source ${source} does not exist in ${REGISTRY_NAME}"
    [[ "${actual}" == "${source}" ]] || die "source ${source} fetched as ${actual}"
    media_type="$(jq -r '.mediaType // empty' "${file}")"
    [[ "${media_type}" == "${INDEX_MEDIA_TYPE}" ]] ||
      die "source ${source} is ${media_type:-untyped}, not an OCI index (build with BuildKit attestations)"
    jq -c '.manifests[]' "${file}" >>"${descriptors}"
  done
  jq -cSjs --arg media_type "${INDEX_MEDIA_TYPE}" \
    '{schemaVersion: 2, mediaType: $media_type, manifests: .}' "${descriptors}"
}

# One line per descriptor (digest, media type, size, platform, annotations),
# for explaining a mismatch.
describe_index() {
  jq -r '"index \(.mediaType)", (.manifests[] | "  \(.digest) \(.mediaType) \(.size) \(.platform // {} | [.os, .architecture, .variant] | map(select(. != null)) | join("/")) \(.annotations // {} | tojson)")' "$1"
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
  local repo="$1" tag="$2" source expected_file expected existing_file existing fetched_file fetched
  shift 2
  require_repo "${repo}"
  [[ "${tag}" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die "not a tag: '${tag}'"
  (($# > 0)) || die "publish-index needs at least one source digest"
  for source in "$@"; do
    require_digest "${source}"
  done
  require_test_hook_scope "${repo}"

  WORK_DIR="$(mktemp -d)"
  registry_setup "${repo}"

  # The index this run publishes, and its digest, from its exact bytes.
  expected_file="${WORK_DIR}/index.json"
  build_index "$@" >"${expected_file}"
  expected="$(sha256_file "${expected_file}")"
  echo "index for ${repo}:${tag} is ${expected}:" >&2
  describe_index "${expected_file}" >&2

  # Read the tag once. An existing tag is reused only when its bytes are
  # exactly this index; it is never moved.
  existing_file="${WORK_DIR}/existing.json"
  if existing="$(fetch_manifest "${tag}" "${existing_file}")"; then
    retag_for_test "${tag}" "${RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE:-}"
    if [[ "${existing}" == "${expected}" ]] && cmp -s "${existing_file}" "${expected_file}"; then
      echo "${repo}:${tag} already names ${expected}, byte for byte; leaving it in place" >&2
      printf '%s\n' "${expected}"
      return
    fi
    echo "${repo}:${tag} names ${existing}:" >&2
    describe_index "${existing_file}" >&2 || true
    die "${repo}:${tag} already names ${existing}, not ${expected}; refusing to move a release tag"
  else
    (($? == 3)) || exit 1
  fi

  # Push by digest, and confirm the registry holds exactly these bytes.
  put_manifest "${expected}" "${expected_file}" "${INDEX_MEDIA_TYPE}"
  fetched_file="${WORK_DIR}/fetched.json"
  fetched="$(fetch_manifest "${expected}" "${fetched_file}")" || die "${repo}@${expected} is missing after its push"
  if [[ "${fetched}" != "${expected}" ]] || ! cmp -s "${fetched_file}" "${expected_file}"; then
    die "${repo}@${expected} came back as ${fetched}, not the bytes pushed"
  fi

  # Then the tag, and check it names this index; never re-derive the digest.
  put_manifest "${tag}" "${expected_file}" "${INDEX_MEDIA_TYPE}"
  retag_for_test "${tag}" "${RELEASE_IMAGE_TEST_RETAG_AFTER_PUSH:-}"
  fetched="$(fetch_manifest "${tag}" "${fetched_file}")" || die "${repo}:${tag} is missing right after its push"
  retag_for_test "${tag}" "${RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE:-}"
  [[ "${fetched}" == "${expected}" ]] ||
    die "${repo}:${tag} names ${fetched} right after it was pushed as ${expected}; another writer interfered"
  echo "${repo}:${tag} now names ${expected}" >&2
  printf '%s\n' "${expected}"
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
