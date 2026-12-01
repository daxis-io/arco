#!/usr/bin/env bash
#
# Smoke-test a locally built Arco service image without pushing it.
#
# Usage: scripts/container_image_smoke.sh IMAGE
#
# Checks that the image:
#   - is configured to run as the unprivileged user 65532, and its arco-api
#     process really runs with that uid;
#   - ships no shell or package manager, and carries the license files;
#   - contains the expected service binaries (EXPECTED_BINARIES, default all
#     nine), and a non-default one can be selected as the command;
#   - starts on a read-only root filesystem with every capability dropped,
#     becomes healthy through its own HEALTHCHECK, and `arco-api healthcheck`
#     exits 0 (and exits non-zero against a closed port);
#   - refuses to start without its required settings (fail-closed startup).
#
# Needs a Docker daemon. Runs no network-facing workload: the server smoke uses
# the dev posture with in-memory storage, and every negative case runs with
# networking disabled.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
readonly SCRIPT_DIR ROOT_DIR
readonly IMAGE="${1:?usage: $0 IMAGE}"
readonly EXPECTED_BINARIES="${EXPECTED_BINARIES:-arco-api arco_control_store_worker arco_flow_worker arco-compactor arco_flow_compactor arco_flow_dispatcher arco_flow_sweeper arco_flow_automation_reconciler arco_flow_timer_ingest}"
readonly RUN_NAME="arco-image-smoke-$$"
readonly CREATE_NAME="arco-image-files-$$"

workdir="$(mktemp -d)"
cleanup() {
  docker rm -f "${RUN_NAME}" "${CREATE_NAME}" >/dev/null 2>&1 || true
  rm -rf "${workdir}"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  if docker container inspect "${RUN_NAME}" >/dev/null 2>&1; then
    echo "--- ${RUN_NAME} logs ---" >&2
    docker logs "${RUN_NAME}" >&2 || true
  fi
  exit 1
}

pass() {
  echo "ok: $*"
}

inspect_image() {
  docker image inspect --format "$1" "${IMAGE}"
}

# --- Image configuration ----------------------------------------------------

user="$(inspect_image '{{.Config.User}}')"
[[ "${user}" == "65532:65532" ]] || fail "image user is '${user}', want 65532:65532"
pass "image user is ${user}"

cmd="$(inspect_image '{{json .Config.Cmd}}')"
[[ "${cmd}" == '["/usr/local/bin/arco-api"]' ]] || fail "image command is ${cmd}, want arco-api"
entrypoint="$(inspect_image '{{json .Config.Entrypoint}}')"
[[ "${entrypoint}" == "null" || "${entrypoint}" == "[]" ]] ||
  fail "image entrypoint is ${entrypoint}; services are selected by command"
pass "default command is arco-api and no entrypoint is set"

healthcheck="$(inspect_image '{{json .Config.Healthcheck.Test}}')"
[[ "${healthcheck}" == '["CMD","/usr/local/bin/arco-api","healthcheck"]' ]] ||
  fail "image HEALTHCHECK is ${healthcheck}, want arco-api healthcheck"
pass "HEALTHCHECK runs arco-api healthcheck"

for label in \
  'org.opencontainers.image.licenses=Apache-2.0' \
  'org.opencontainers.image.source=https://github.com/daxis-io/arco' \
  'org.opencontainers.image.title=arco'; do
  key="${label%%=*}"
  want="${label#*=}"
  got="$(inspect_image "{{index .Config.Labels \"${key}\"}}")"
  [[ "${got}" == "${want}" ]] || fail "label ${key} is '${got}', want '${want}'"
done
pass "OCI labels carry title, source and license"

# --- Filesystem contents ----------------------------------------------------

docker create --name "${CREATE_NAME}" "${IMAGE}" >/dev/null
docker export "${CREATE_NAME}" | tar -tf - | sed 's#^\./##; s#/$##' >"${workdir}/files.txt"

if grep -E '^(usr/)?s?bin/(sh|bash|dash|ash|busybox|apt|apt-get|dpkg|rpm|yum|microdnf|apk)$' \
  "${workdir}/files.txt" >"${workdir}/forbidden.txt"; then
  fail "image ships a shell or package manager: $(tr '\n' ' ' <"${workdir}/forbidden.txt")"
fi
pass "no shell or package manager in the image"

for bin in ${EXPECTED_BINARIES}; do
  grep -Fxq "usr/local/bin/${bin}" "${workdir}/files.txt" || fail "missing service binary ${bin}"
done
pass "service binaries present: ${EXPECTED_BINARIES}"

for doc in LICENSE NOTICE; do
  docker cp "${CREATE_NAME}:/usr/share/doc/arco/${doc}" "${workdir}/${doc}"
  cmp -s "${workdir}/${doc}" "${ROOT_DIR}/${doc}" || fail "/usr/share/doc/arco/${doc} differs from the repository ${doc}"
done
pass "LICENSE and NOTICE included"

if [[ " ${EXPECTED_BINARIES} " == *" arco-compactor "* ]]; then
  docker run --rm --network none "${IMAGE}" arco-compactor --help >"${workdir}/compactor-help.txt" 2>&1 ||
    fail "selecting arco-compactor as the command failed: $(cat "${workdir}/compactor-help.txt")"
  grep -q 'healthcheck' "${workdir}/compactor-help.txt" || fail "arco-compactor --help output is unexpected"
  pass "another service is selectable by command (arco-compactor --help)"
fi

# --- Fail-closed startup ----------------------------------------------------

# expect_refusal NAME PATTERN [docker run args...]
expect_refusal() {
  local name="$1" pattern="$2"
  shift 2
  local status=0
  timeout 120 docker run --rm --network none --read-only --cap-drop ALL \
    --security-opt no-new-privileges "$@" "${IMAGE}" >"${workdir}/${name}.log" 2>&1 || status=$?
  if [[ "${status}" -eq 0 ]]; then
    fail "${name}: arco-api started and exited 0; want a refusal"
  fi
  if [[ "${status}" -eq 124 ]]; then
    fail "${name}: arco-api kept running; want a refusal"
  fi
  grep -Eq "${pattern}" "${workdir}/${name}.log" ||
    fail "${name}: exit ${status} without '${pattern}': $(cat "${workdir}/${name}.log")"
  pass "${name}: refused to start (exit ${status}, matched '${pattern}')"
}

expect_refusal no-settings 'ARCO_ENVIRONMENT is required'
expect_refusal no-posture 'ARCO_API_PUBLIC is required' \
  -e ARCO_ENVIRONMENT=prod
expect_refusal no-bucket 'ARCO_STORAGE_BUCKET is required' \
  -e ARCO_ENVIRONMENT=prod -e ARCO_API_PUBLIC=false
expect_refusal no-jwt 'jwt\.hs256_secret or jwt\.rs256_public_key_pem is required' \
  -e ARCO_ENVIRONMENT=prod -e ARCO_API_PUBLIC=false \
  -e ARCO_STORAGE_BUCKET=s3://arco-smoke -e AWS_REGION=us-east-1 \
  -e AWS_EC2_METADATA_DISABLED=true
expect_refusal debug-outside-dev 'debug mode requires posture=dev' \
  -e ARCO_ENVIRONMENT=prod -e ARCO_API_PUBLIC=false -e ARCO_DEBUG=true

# --- Running server ---------------------------------------------------------

# Dev posture with debug and in-memory storage: the smallest configuration the
# server accepts, so the health check is exercised without object storage.
docker run --detach --name "${RUN_NAME}" \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -e ARCO_ENVIRONMENT=dev -e ARCO_API_PUBLIC=false -e ARCO_DEBUG=true \
  "${IMAGE}" >/dev/null

health="starting"
for _ in $(seq 1 60); do
  state="$(docker inspect --format '{{.State.Status}}' "${RUN_NAME}")"
  [[ "${state}" == "running" ]] || fail "container is ${state}"
  health="$(docker inspect --format '{{.State.Health.Status}}' "${RUN_NAME}")"
  [[ "${health}" == "healthy" ]] && break
  sleep 2
done
[[ "${health}" == "healthy" ]] || fail "image HEALTHCHECK reported '${health}' after 120s"
pass "image HEALTHCHECK reports healthy on a read-only root filesystem"

docker exec "${RUN_NAME}" /usr/local/bin/arco-api healthcheck || fail "arco-api healthcheck exited $?"
pass "arco-api healthcheck exits 0"

status=0
docker exec "${RUN_NAME}" /usr/local/bin/arco-api healthcheck --port 1 --timeout-secs 2 >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 1 ]] || fail "arco-api healthcheck against a closed port exited ${status}, want 1"
pass "arco-api healthcheck exits 1 against a closed port"

pid="$(docker inspect --format '{{.State.Pid}}' "${RUN_NAME}")"
uids="$(awk '/^Uid:/ {print $2, $3, $4, $5}' "/proc/${pid}/status")"
gids="$(awk '/^Gid:/ {print $2, $3, $4, $5}' "/proc/${pid}/status")"
[[ "${uids}" == "65532 65532 65532 65532" ]] || fail "arco-api runs with uids '${uids}', want 65532"
[[ "${gids}" == "65532 65532 65532 65532" ]] || fail "arco-api runs with gids '${gids}', want 65532"
pass "arco-api process runs as uid/gid 65532"

echo "container image smoke passed: ${IMAGE}"
