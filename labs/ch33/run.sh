#!/usr/bin/env bash
# Chapter 33, Northlight end to end: one generated e-bike trip followed through what the earlier labs built and kept
# (the base datasets and the raw bucket): the trip, its dock and zone, the payment file and its row, the dock status
# stream and the empty-dock rule, the vans' job, the council's zone-level view, the morning numbers. Then a bad day
# (a runaway query refused by its guard, a broken nightly MERGE found in JOBS and fixed, a dropped table brought back
# by time travel) and the day-two runbook checks with the month's bill. Needs chapters 3, 5 and 6.
# Free or pennies: a few small queries. Deleted at the end, also after a failure: the scratch dataset nl_scratch_ch33.
# Run from the repo root: bash labs/ch33/run.sh 2>&1 | tee my-ch33.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch33 BQP_LAB_START=$(date +%s)
L="py labs/ch33/endtoend.py"
at_exit "say '10. clean up: the scratch dataset (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. one trip: a pay-as-you-go e-bike at 8 am on the last generated day"
$L pick_trip

say "2. the payment: the partner's nightly file in the raw bucket, and its row"
$L payment

say "3. the dock: the status stream and the empty-dock rule"
$L dock_and_alert

say "4. the van: the rebalancing jobs to that dock"
$L van

say "5. the council: what the clean room would let it see of that morning"
$L council

say "6. the morning numbers for the trip's zone"
$L morning

say "7. a bad day: a runaway query, a broken nightly run, a dropped table"
$L bad_day

say "8. the day-two runbook and the month's bill"
$L runbook

say "9. what this lab ran and billed"
$L jobs
