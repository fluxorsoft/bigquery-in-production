#!/usr/bin/env bash
# Chapter 16, live checks after proofreading: why smart tuning left the base-table query alone (dry run, JOBS, the
# view with and without PARTITION BY); SEARCH as an account that cannot read the table; the result cache straight
# after BI Engine is set to 0, with biEngineStatistics. Needs chapter 3. Free, plus about USD 0.005 of BI Engine
# (1 GiB in EU for about 5 minutes, preferred tables only). Deletes its dataset and service account and sets BI
# Engine back to 0 at the end, also when a step fails.
# Run from the repo root: bash labs/ch16/verify_live.sh 2>&1 | tee my-ch16-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch16 BQP_LAB_START=$(date +%s)
A="py labs/ch16/accelerated.py"
V="py labs/ch16/verify_live.py"
at_exit "say '7. clean up, then list what is left'; $V teardown"
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. a scratch dataset and a week of dock readings (accelerated.py dataset)"
$A dataset

say "2. smart tuning: dry run, three runs, JOBS; the view with and without PARTITION BY"
$V mv_check

say "3. the app logs and their search index (accelerated.py search)"
$A search

say "4. SEARCH as an account that cannot read app_logs, then with Data Viewer on the table"
$V search_sa

say "5. BI Engine as recorded (accelerated.py bi_engine)"
$A bi_engine

say "6. the result cache straight after BI Engine is set to 0, with biEngineStatistics"
$V cache_bi
