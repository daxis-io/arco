#!/usr/bin/env bash
# Starts Trino with the short-lived quickstart token (LOCAL ONLY). The catalog
# file reads it from the environment. The exec line is the Trino 484 image's
# own command.
set -euo pipefail
ARCO_TOKEN="$(tr -d '[:space:]' <"${ARCO_TOKEN_FILE:?ARCO_TOKEN_FILE is required}")"
export ARCO_TOKEN
exec /usr/lib/trino/bin/launcher run --etc-dir /etc/trino
