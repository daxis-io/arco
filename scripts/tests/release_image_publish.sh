#!/usr/bin/env bash
#
# Scenario tests for `scripts/release_image.sh publish-index` against a
# localhost registry. The Container Image workflow runs them on real BuildKit
# build outputs in a registry:3 service.
#
# Usage: release_image_publish.sh REPO BUILD_DIGEST OTHER_DIGEST REBUILD_DIGEST
#
#   REPO            localhost registry repository, for example localhost:5000/arco
#   BUILD_DIGEST    a per-platform build output (an OCI index)
#   OTHER_DIGEST    a different build of the same platform
#   REBUILD_DIGEST  a rebuild of BUILD with the same inputs (same image, new
#                   attestation)
#
# The digest publish-index prints is what the release signs, so every
# scenario checks that it is either exactly the index computed from the
# sources or nothing at all, with a non-zero exit.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly RELEASE_IMAGE="${SCRIPT_DIR}/../release_image.sh"
readonly ACCEPT="application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json"

(($# == 4)) || { echo "usage: $0 REPO BUILD_DIGEST OTHER_DIGEST REBUILD_DIGEST" >&2; exit 2; }
readonly REPO="$1" BUILD="$2" OTHER="$3" REBUILD="$4"
[[ "${REPO}" =~ ^(localhost|127\.0\.0\.1)(:[0-9]+)?/ ]] || { echo "REPO must be a localhost registry" >&2; exit 2; }
readonly BASE="http://${REPO%%/*}" NAME="${REPO#*/}"
readonly RUN="${RELEASE_IMAGE_TEST_RUN:-$$}"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

ok() {
  echo "ok: $*"
}

get() {
  curl -fsS -H "Accept: ${ACCEPT}" "${BASE}/v2/${NAME}/manifests/$1"
}

digest_of() {
  printf 'sha256:%s\n' "$(get "$1" | sha256sum | cut -d' ' -f1)"
}

put_index() {
  curl -fsS -X PUT -H "Content-Type: application/vnd.oci.image.index.v1+json" \
    --data-binary @- "${BASE}/v2/${NAME}/manifests/$1" >/dev/null
}

publish() {
  bash "${RELEASE_IMAGE}" publish-index "${REPO}" "$@"
}

# expect_refusal TAG SOURCE [VAR=VALUE...]: publish must fail and print nothing.
expect_refusal() {
  local tag="$1" source="$2" status=0 printed
  shift 2
  printed="$(env "$@" bash "${RELEASE_IMAGE}" publish-index "${REPO}" "${tag}" "${source}")" || status=$?
  ((status != 0)) || fail "publish-index ${tag} succeeded and printed '${printed}'"
  [[ -z "${printed}" ]] || fail "publish-index ${tag} failed but printed '${printed}'"
}

tag() {
  printf 'v0.0.0-%s-%s' "$1" "${RUN}"
}

# 1. Create, idempotent re-run, refusal to move.
t="$(tag release)"
index="$(publish "${t}" "${BUILD}")"
[[ "$(digest_of "${index}")" == "${index}" ]] || fail "the printed digest is not the digest of the pushed bytes"
[[ "$(digest_of "${t}")" == "${index}" ]] || fail "${t} does not name the printed digest"
[[ "$(publish "${t}" "${BUILD}")" == "${index}" ]] || fail "a re-run did not reuse ${index}"
expect_refusal "${t}" "${OTHER}"
[[ "$(digest_of "${t}")" == "${index}" ]] || fail "a refused publish moved ${t}"
ok "create ${index}, re-run reused it, a different index was refused"

other_index="$(publish "$(tag other)" "${OTHER}")"
[[ "${other_index}" != "${index}" ]] || fail "different sources gave the same index"

# 2. Reuse while another writer moves the tag right after the script reads it:
# the script prints the index it checked.
t="$(tag race-reuse)"
[[ "$(publish "${t}" "${BUILD}")" == "${index}" ]] || fail "the same sources gave another index"
printed="$(RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE="${other_index}" publish "${t}" "${BUILD}")"
[[ "${printed}" == "${index}" ]] || fail "reuse printed ${printed}, not the checked ${index}"
[[ "$(digest_of "${t}")" == "${other_index}" ]] || fail "the test hook did not move ${t}"
ok "reuse printed the checked ${index} although ${t} moved to ${other_index}"

# 3. The tag names another index when read, then moves to the right one: fail.
t="$(tag race-refuse)"
publish "${t}" "${OTHER}" >/dev/null
expect_refusal "${t}" "${BUILD}" RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE="${index}"
ok "a tag read as another index was refused even after it moved to the right one"

# 4. Create, then the tag moves after the script's post-push check.
t="$(tag race-create)"
printed="$(RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE="${other_index}" publish "${t}" "${BUILD}")"
[[ "${printed}" == "${index}" ]] || fail "create printed ${printed}, not the computed ${index}"
[[ "$(digest_of "${t}")" == "${other_index}" ]] || fail "the test hook did not move ${t}"
ok "create printed the computed ${index} although ${t} moved after the check"

# 5. Create, and the tag moves between the push and the post-push check: fail,
# print nothing, and leave the other writer's tag alone.
t="$(tag race-push)"
expect_refusal "${t}" "${BUILD}" RELEASE_IMAGE_TEST_RETAG_AFTER_PUSH="${other_index}"
[[ "$(digest_of "${t}")" == "${other_index}" ]] || fail "the script re-pointed ${t} after the other writer"
ok "a tag moved between push and check failed closed with nothing to sign"

# 6. Same children, swapped platform mappings: not the same index.
t="$(tag swapped)"
get "${index}" | jq -cSj '
  .manifests[0].platform as $first | .manifests[1].platform as $second
  | .manifests[0].platform = $second | .manifests[1].platform = $first' | put_index "${t}"
swapped="$(digest_of "${t}")"
[[ "${swapped}" != "${index}" ]] || fail "the swapped index has the computed digest"
[[ "$(get "${swapped}" | jq -c '[.manifests[].digest] | sort')" == "$(get "${index}" | jq -c '[.manifests[].digest] | sort')" ]] ||
  fail "the swapped index lists other children"
expect_refusal "${t}" "${BUILD}"
[[ "$(digest_of "${t}")" == "${swapped}" ]] || fail "a refused publish moved ${t}"
ok "an index with the same children but swapped platforms (${swapped}) was refused"

# 7. A rebuild of an already-published tag fails closed.
t="$(tag rebuild)"
[[ "$(publish "${t}" "${BUILD}")" == "${index}" ]] || fail "the same sources gave another index"
expect_refusal "${t}" "${REBUILD}"
[[ "$(digest_of "${t}")" == "${index}" ]] || fail "a refused rebuild moved ${t}"
ok "a rebuild of the published tag was refused; ${t} still names ${index}"

# 8. The test hooks are refused outside localhost, before any registry call.
for hook in RELEASE_IMAGE_TEST_RETAG_AFTER_RESOLVE RELEASE_IMAGE_TEST_RETAG_AFTER_PUSH; do
  status=0
  message="$(env "${hook}=${index}" bash "${RELEASE_IMAGE}" publish-index ghcr.io/daxis-io/arco v0.0.0-never "${BUILD}" 2>&1)" || status=$?
  if ((status == 0)) || [[ "${message}" != *"honoured only for a localhost registry"* ]]; then
    fail "${hook} was not refused for ghcr.io: ${message}"
  fi
done
ok "both test hooks are refused for ghcr.io"

echo "publish-index scenarios passed"
