#!/usr/bin/env bash
# Chapter 7, live check after proofreading: is CHANGES with a NULL (or current) end refused straight after the
# writes? Step 3's change-history table again, read at once and over the next eleven minutes. Needs chapters 3 and 5.
# Free (a few MiB of queries). Deletes its scratch dataset at the end, also when a step fails.
# Run from the repo root: bash labs/ch07/verify_live.sh 2>&1 | tee my-ch07-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch07
L="py labs/ch07/verify_live.py"
at_exit "say '2. clean up'; $L teardown"
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. a change-history table, written, then CHANGES with a NULL end at once and for eleven minutes"
$L changes
