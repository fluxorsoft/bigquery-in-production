#!/usr/bin/env bash
# Chapter 11, tables, types and nested data: a dataset with a default expiry; Northlight's docks with GEOGRAPHY,
# RANGE, STRUCT and JSON; a view; primary and foreign keys that are not enforced; GPS points flat and nested; docks
# as points and zones as polygons. Needs chapters 3 and 5. Free. The scratch dataset is deleted at the end.
# Run from the repo root: bash labs/ch11/run.sh 2>&1 | tee my-ch11.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch11 BQP_LAB_START=$(date +%s)
L="py labs/ch11/types_nested.py"
at_exit "say '8. clean up'; $L teardown"

say "1. a dataset: location, storage billing, a default table expiry, labels"
$L dataset

say "2. Northlight's docks: one table, most of BigQuery's types"
$L docks

say "3. a view"
$L view

say "4. primary and foreign keys: declared, not enforced"
$L keys

say "5. GPS points: flat, then one row per ride with its points inside"
$L nested

say "6. docks as points, zones as polygons"
$L geography

say "7. what this lab ran and billed"
$L jobs
