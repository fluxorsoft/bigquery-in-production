#!/usr/bin/env bash
# Chapter 15, live checks after proofreading: ten more runs of busiest_pairs.sql (does a history-based optimisation
# ever show?), and whether queries run without a job appear in INFORMATION_SCHEMA.JOBS_BY_USER. Needs chapter 3.
# Free (about 3.3 GiB of queries inside the free tier; USD 0.02 if it were used up). Creates nothing.
# Run from the repo root: bash labs/ch15/verify_live.sh 2>&1 | tee my-ch15-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch15
L="py labs/ch15/verify_live.py"
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. busiest_pairs.sql ten more times, cache off: optimizationDetails"
$L hbo

say "2. queries without a job: are they in JOBS_BY_USER?"
$L jobless
