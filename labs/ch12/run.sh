#!/usr/bin/env bash
# Chapter 12, modelling Northlight: the 2022 trips of the real history as a star schema, one big table and a nested
# model; the same question measured on each; trip length with ST_DISTANCE; a type 2 slowly changing dimension for
# docks; fares valid for a date range. Needs chapters 3 and 5. Free. The scratch dataset is deleted at the end.
# Run from the repo root: bash labs/ch12/run.sh 2>&1 | tee my-ch12.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch12 BQP_LAB_START=$(date +%s)
L="py labs/ch12/modelling.py"
at_exit "say '7. clean up'; $L teardown"

say "1. a scratch dataset"
$L dataset

say "2. three models of the same 2022 trips: star, one big table, nested"
$L build

say "3. the same question on each model"
$L compare

say "4. trip length from the docks' points"
$L geography

say "5. docks that move and grow (type 2), fares that change (a date range)"
$L scd

say "6. what this lab ran and billed"
$L jobs
