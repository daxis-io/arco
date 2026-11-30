#!/usr/bin/env bash
#
# Runs Arco's cataloged pipeline user-acceptance suite.
#
# Usage:
#   ./scripts/run_user_acceptance_pipeline_uat.sh [--deterministic] [--with-hygiene] [--dry-run]
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIR
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
readonly ROOT_DIR

RUN_HYGIENE=false
DRY_RUN=false

usage() {
  cat <<EOF
Usage: $0 [OPTIONS]

Options:
  --deterministic    Run CI-safe deterministic UAT tests (the default).
  --with-hygiene     Also run focused local shell smoke, clippy, fmt, and diff checks.
  --dry-run          Print commands without executing them.
  -h, --help         Show this help message.

The deterministic suite needs no cloud credentials or deployed environment.
Acceptance runs against a deployed environment are operator tooling outside
this repository.
EOF
}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

run_cmd() {
  if [[ "${DRY_RUN}" == true ]]; then
    printf '%q ' "$@"
    printf '\n'
  else
    "$@"
  fi
}

run_deterministic() {
  run_cmd cargo test -p arco-api test_parse_partition_selector
  run_cmd cargo test -p arco-flow --test orchestration_rebuild_dr rebuild_orders_replay_by_event_id_when_event_timestamps_are_skewed
  run_cmd cargo test -p arco-api test_trigger_run_reemits_when_reservation_exists
  run_cmd cargo test -p arco-flow test_handle_task_completed_failure
  run_cmd cargo test -p arco-integration-tests --test local_pipeline_uat
  run_cmd cargo test -p arco-integration-tests --test orchestration_external_worker_e2e
}

run_hygiene() {
  run_cmd bash tools/test_user_acceptance_uat_runner.sh
  run_cmd bash tools/test_actionlint_runner.sh
  run_cmd cargo clippy -p arco-integration-tests --test local_pipeline_uat -- -D warnings
  run_cmd cargo clippy -p arco-api -- -D warnings
  run_cmd cargo fmt --check
  run_cmd git diff --check
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
  --deterministic)
    # The deterministic suite always runs; the flag keeps CI invocations explicit.
    ;;
  --with-hygiene)
    RUN_HYGIENE=true
    ;;
  --dry-run)
    DRY_RUN=true
    ;;
  -h | --help)
    usage
    exit 0
    ;;
  *)
    die "unknown option: $1"
    ;;
  esac
  shift
done

cd "${ROOT_DIR}"

run_deterministic
if [[ "${RUN_HYGIENE}" == true ]]; then
  run_hygiene
fi
