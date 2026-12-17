#!/usr/bin/env bash
# Remove EVERYTHING the labs keep (datasets, bucket, budget, leftover scratch). Lists only, unless you pass --yes.
#   bash scripts/teardown_all.sh          # what would be deleted
#   bash scripts/teardown_all.sh --yes    # delete it
set -euo pipefail
. "$(dirname "$0")/lib.sh"
cd "$REPO"
hide_project
py scripts/teardown_all.py "$@"
