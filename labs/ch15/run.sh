#!/usr/bin/env bash
# Chapter 15, reading a query plan: a real query's stages read from the job, the stage that hurts, one change
# measured; skew made on purpose; a join that explodes and its fix; a window over everything; what the
# history-based optimiser reports; a short query run without a job. Needs chapters 3 and 5. Free. Creates nothing.
# Run from the repo root: bash labs/ch15/run.sh 2>&1 | tee my-ch15.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch15 BQP_LAB_START=$(date +%s)
L="py labs/ch15/query_plans.py"

say "1. measure, find the stage that hurts, change one thing"
$L plan

say "2. skew: one partition holds most of the rows"
$L skew

say "3. a join that explodes, and the same answer without it"
$L explode

say "4. a window over everything: one worker"
$L global_order

say "5. history-based optimisations: what the job reports"
$L history_based

say "6. short queries: with and without a job"
$L short_query

say "7. what this lab ran and billed"
$L jobs
