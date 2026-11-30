#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "${REPO_ROOT}"

RUNNER="scripts/run_user_acceptance_pipeline_uat.sh"
CI_WORKFLOW=".github/workflows/ci.yml"

if [[ ! -f "${RUNNER}" ]]; then
  echo "missing ${RUNNER}" >&2
  exit 1
fi

help_output="$(bash "${RUNNER}" --help)"
for option in --deterministic --with-hygiene --dry-run; do
  if ! grep -Fq -- "${option}" <<<"${help_output}"; then
    echo "${RUNNER} help must document ${option}" >&2
    exit 1
  fi
done

# The live durable and deployed modes left this repository: the runner must
# neither offer nor accept them.
for removed in --live-durable --live-deployed --all --status --status-output \
  --preflight-only --require-live-deployed-ready; do
  if grep -Fq -- "${removed}" <<<"${help_output}"; then
    echo "${RUNNER} help must not offer the removed ${removed} mode" >&2
    exit 1
  fi
  if bash "${RUNNER}" "${removed}" --dry-run >/dev/null 2>&1; then
    echo "${RUNNER} must reject the removed ${removed} mode" >&2
    exit 1
  fi
done
for cloud_cli in gcloud gsutil; do
  if grep -Fq "${cloud_cli}" "${RUNNER}"; then
    echo "${RUNNER} must not call ${cloud_cli}" >&2
    exit 1
  fi
done

if ! grep -Fq "scripts/run_user_acceptance_pipeline_uat.sh --deterministic" "${CI_WORKFLOW}"; then
  echo "CI workflow must run deterministic user acceptance pipeline UAT" >&2
  exit 1
fi

deterministic_output="$(bash "${RUNNER}" --deterministic --dry-run)"
grep -Fq "cargo test -p arco-integration-tests --test local_pipeline_uat" <<<"${deterministic_output}"
if grep -Fq "system_tables_api" <<<"${deterministic_output}"; then
  echo "deterministic UAT must not invoke the removed SQL system-table target" >&2
  exit 1
fi
if grep -Fq "cargo clippy" <<<"${deterministic_output}"; then
  echo "deterministic dry-run should not include clippy; use --with-hygiene" >&2
  exit 1
fi
if grep -Fq "cargo fmt" <<<"${deterministic_output}"; then
  echo "deterministic dry-run should not include rustfmt; use --with-hygiene" >&2
  exit 1
fi
if grep -Fq "git diff --check" <<<"${deterministic_output}"; then
  echo "deterministic dry-run should not include git diff checks; use --with-hygiene" >&2
  exit 1
fi

default_output="$(bash "${RUNNER}" --dry-run)"
if [[ "${default_output}" != "${deterministic_output}" ]]; then
  echo "${RUNNER} should run the deterministic suite when no mode is given" >&2
  exit 1
fi

hygiene_output="$(bash "${RUNNER}" --deterministic --with-hygiene --dry-run)"
grep -Fq "cargo test -p arco-integration-tests --test local_pipeline_uat" <<<"${hygiene_output}"
grep -Fq "cargo clippy -p arco-integration-tests --test local_pipeline_uat -- -D warnings" <<<"${hygiene_output}"
grep -Fq "bash tools/test_user_acceptance_uat_runner.sh" <<<"${hygiene_output}"
grep -Fq "bash tools/test_actionlint_runner.sh" <<<"${hygiene_output}"
grep -Fq "cargo fmt --check" <<<"${hygiene_output}"
grep -Fq "git diff --check" <<<"${hygiene_output}"

echo "User acceptance UAT runner dry-run checks passed."
