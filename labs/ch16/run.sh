#!/usr/bin/env bash
# Chapter 16, pre-computed and accelerated: a week of dock readings; an incremental materialized view of hourly
# availability (smart tuning, new rows, refresh, max_staleness, a non-incremental definition); a search index over
# 2 million app log lines; BI Engine (1 GiB in EU for a few minutes, preferred tables only); the result cache.
# Needs chapter 3. Free, plus about USD 0.005 of BI Engine. The scratch dataset is deleted and BI Engine set back
# to 0 at the end, also when a step fails.
# Run from the repo root: bash labs/ch16/run.sh 2>&1 | tee my-ch16.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch16 BQP_LAB_START=$(date +%s)
L="py labs/ch16/accelerated.py"
at_exit "say '9. clean up, then list what is left'; $L teardown"

say "1. a scratch dataset and a week of dock readings every 5 minutes"
$L dataset

say "2. an incremental materialized view: hourly dock availability"
$L mv

say "3. new readings arrive; a manual refresh"
$L new_rows

say "4. max_staleness, and a definition that cannot be incremental"
$L staleness

say "5. a search index over the app's logs"
$L search

say "6. BI Engine: 1 GiB in EU for about 5 minutes, preferred tables only"
$L bi_engine

say "7. the result cache"
$L cache

say "8. what this lab ran and billed"
$L jobs
