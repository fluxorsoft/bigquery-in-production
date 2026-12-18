#!/usr/bin/env bash
# Chapter 16, live check after proofreading: Google's own smart tuning example, to see whether any base-table query
# is rewritten to a materialized view in this project. Free (a few MiB of queries). Deletes its dataset at the end.
# Run from the repo root: bash labs/ch16/verify_smart_tuning.sh 2>&1 | tee my-ch16-smart.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch16
L="py labs/ch16/verify_smart_tuning.py"
at_exit "say '2. clean up'; $L teardown"
date -u '+recorded %Y-%m-%d %H:%M UTC'
say "1. the smart tuning example of the materialized-views-use page"
$L run
