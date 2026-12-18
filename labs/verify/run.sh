#!/usr/bin/env bash
# Live checks the proofreaders asked for, one module per chapter: bash labs/verify/run.sh <module> <step> [<step> ...]
# for example: bash labs/verify/run.sh ch19_money month metric 2>&1 | tee labs/verify/ch19_money.out.txt
# Each module's docstring says what it makes, what it costs and what it deletes. Run from the repo root.
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
M="$1"; shift
export BQP_LAB="verify-${M%%_*}" BQP_LAB_START=$(date +%s) PYTHONUNBUFFERED=1
# VERIFY_CLEANUP=1: run the module's cleanup step at the end, also after a failed step
[ "${VERIFY_CLEANUP:-0}" = 1 ] && at_exit "say '$M cleanup'; py labs/verify/$M.py cleanup; date -u '+ended %Y-%m-%d %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'
for s in "$@"; do say "$M $s"; py "labs/verify/$M.py" "$s"; done
[ "${VERIFY_CLEANUP:-0}" = 1 ] || date -u '+ended %Y-%m-%d %H:%M:%S UTC'
