#!/usr/bin/env bash
# Chapter 14, live checks after proofreading: reusable column aliases switched on and back off; the Python UDF's own
# charges (external_service_costs in JOBS, the build and execution rows in the billing export). Needs chapter 3.
# Free (a few MiB of queries, pennies of Python UDF). The option is set back to NULL and the scratch dataset deleted.
# Run from the repo root: bash labs/ch14/verify_live.sh 2>&1 | tee my-ch14-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch14
L="py labs/ch14/verify_live.py"
at_exit "say '4. clean up'; $L teardown"
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. reusable column aliases: off, on, back to NULL"
$L aliases

say "2. the Python UDF again: what JOBS says it cost"
$L udf

say "3. the billing export: Python UDF build and execution rows"
$L billing
