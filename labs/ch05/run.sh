#!/usr/bin/env bash
# Chapter 5, batch loading: Northlight's generated files written to the europe-west4 raw zone, then load jobs:
# every file format, detected and explicit schemas, append and truncate (and a nightly load that is safe to
# repeat), bad rows, nested JSON, hive-style paths, GEOGRAPHY from text, the Data Transfer Service, and checks
# against the generator's manifest. Needs chapter 3. The loaded tables STAY; the scratch dataset is deleted.
# Run from the repo root: bash labs/ch05/run.sh 2>&1 | tee my-ch05.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch05 BQP_LAB_START=$(date +%s)
L="py labs/ch05/batch_loading.py"
at_exit "say '13. clean up the scratch dataset'; $L cleanup"

say "1. generate 14 days of Northlight data from the seed and upload it to the raw zone"
$L generate

say "2. a scratch dataset for the experiments"
$L scratch

say "3. one night of payments in five formats: what each load makes of it"
$L formats

say "4. the payment partner's nightly files: explicit schema, truncate, append, a rerun"
$L payments

say "5. bad rows"
$L bad_rows

say "6. memberships: nested JSON, one snapshot a day"
$L memberships

say "7. Northlight's trips (Parquet) next to the real history"
$L trips

say "8. zones as polygons, vehicles, vans, weather, vans' jobs, feedback"
$L reference

say "9. check every table against the generator's manifest"
$L checks

say "10. the Data Transfer Service: the weather files as a transfer config, and what it needs to run"
$L transfer

say "11. the real history: materialised once in chapter 3"
$L ctas_history

say "12. what this lab ran and billed"
$L jobs
