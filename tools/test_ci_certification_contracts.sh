#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "${repo_root}"

ci_workflow=".github/workflows/ci.yml"

require_literal() {
  local path="$1"
  local literal="$2"
  local message="$3"
  if ! grep -Fq "${literal}" "${path}"; then
    echo "${message}" >&2
    exit 1
  fi
}

require_literal "${ci_workflow}" 'pytest tests/unit -v' \
  "Python CI must run the unit test tree"
require_literal "${ci_workflow}" 'pytest tests/integration/test_cli_api.py -v' \
  "Python CI must run the CLI API integration tests"
require_literal "${ci_workflow}" 'pytest tests/integration/test_e2e.py -v' \
  "Python CI must run the hermetic e2e integration tests"

release_process="RELEASE.md"
require_literal "${release_process}" 'check_advisory_exceptions.py --check-expiry' \
  "RELEASE.md must require a Security Audit with unexpired advisory exceptions before tagging"
require_literal "${release_process}" 'started on the same UTC day as the tag push' \
  "RELEASE.md must require a Security Audit run started on the day the tag is pushed"
require_literal "${release_process}" '.github/workflows/independent-integration-profile.yml' \
  "RELEASE.md must require the packaged integration profile before tagging"
require_literal "${release_process}" 'live campaign on the exact commit to be tagged' \
  "RELEASE.md must require a live campaign on the exact tagged commit before a release claims a live provider profile"

require_literal "${ci_workflow}" 'python3 .github/scripts/check_locked_bans.py' \
  "PR CI must apply the deny.toml bans to every Cargo.lock edge"

require_literal "${ci_workflow}" 'bash tools/test_ci_certification_contracts.sh' \
  "normal CI must guard the provider-certification workflow contracts"

echo "CI certification workflow contracts passed"
