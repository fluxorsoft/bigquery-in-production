#!/usr/bin/env bash
# Chapter 19, watching the money: the month so far from INFORMATION_SCHEMA.JOBS (by lab label, by user, the biggest
# queries), slots by the hour, labels on jobs and scripts, the three brakes (dry run, maximum bytes billed, the custom
# quota), storage from the region-level view, the budget, the billing export, a Cloud Monitoring alert policy on bytes
# billed, and Northlight's monthly bill line by line. Needs chapters 3 and 18 (18 turns the storage view on).
# Free. Deleted at the end, also after a failure: the alert policy and the storage view test account.
# Run from the repo root: bash labs/ch19/run.sh 2>&1 | tee my-ch19.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch19 BQP_LAB_START=$(date +%s)
L="py labs/ch19/money.py"
at_exit "say '13. clean up: the alert policy and the test account (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. the month so far, every job in the project in EU"
$L month

say "2. cost attribution by the label every lab sets"
$L by_label

say "3. who spends it"
$L by_user

say "4. the five biggest queries this month"
$L top_queries

say "5. slots by the hour, last 24 hours"
$L timeline

say "6. labels on a job and on every statement of a script"
$L labels

say "7. the brakes: dry run, maximum bytes billed, the custom quota"
$L guards

say "8. storage from the region-level view"
$L storage

say "9. the budget"
$L budget

say "10. the real bill: the billing export, this book's lines"
$L billing_export

say "11. an alert on bytes billed (Cloud Monitoring)"
$L alert

say "12. Northlight's monthly bill, line by line"
$L bill
$L jobs
