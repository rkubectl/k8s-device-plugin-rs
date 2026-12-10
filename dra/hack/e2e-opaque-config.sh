#!/bin/sh
# The fixture backend applies the claim profile to the selected subrequest.
set -eu
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
DRA_E2E_FIXTURE="$SCRIPT_DIR/e2e-opaque-config.yaml" \
DRA_E2E_CONSUMER=dra-example-opaque-config-consumer \
DRA_E2E_CLAIM_NAME=dra-example-opaque-config \
DRA_E2E_EXPECT_REQUEST=widget/configured \
"$SCRIPT_DIR/e2e-smoke.sh"
printf 'Opaque claim configuration selected the interactive widget CDI profile\n'
