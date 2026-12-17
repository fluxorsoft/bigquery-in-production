#!/usr/bin/env bash
# Chapter 8, migrating a warehouse: Northlight's old Teradata reports translated by the BigQuery Migration Service
# (batch, through the bucket; and the interactive API), the translations run on the real history, the traps
# (NULLs, case, integer division, rounding, time zones), and the move of the history validated against its source.
# Needs chapter 3. Everything it creates is deleted at the end.
# Run from the repo root: bash labs/ch08/run.sh 2>&1 | tee my-ch08.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch08 BQP_LAB_START=$(date +%s)
L="py labs/ch08/migration.py"
at_exit "say '8. clean up'; $L cleanup"

say "1. batch SQL translation: four Teradata files through the bucket"
$L translate_batch

say "2. what came out"
$L show_translated

say "3. the interactive translation API"
$L translate_interactive

say "4. the translations run on the real history (the monthly table and procedure in a scratch dataset)"
$L run_translated

say "5. the traps: NULLs, case, integer division, rounding, time zones"
$L traps

say "6. validating the move: source against copy"
$L validate

say "7. what this lab ran and billed"
$L jobs
