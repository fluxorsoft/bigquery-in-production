#!/usr/bin/env bash
# Chapter 14, modern GoogleSQL: pipe syntax next to classic SQL, reusing a column alias, window functions (a bike's
# previous trip) and QUALIFY, SQL, JavaScript and Python UDFs, a table-valued function, a procedure with MERGE called
# from a script, multi-statement transactions. Needs chapters 3 and 5. Free (the Python UDF runs on three rows).
# The scratch dataset is deleted at the end.
# Run from the repo root: bash labs/ch14/run.sh 2>&1 | tee my-ch14.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch14 BQP_LAB_START=$(date +%s)
L="py labs/ch14/modern_sql.py"
at_exit "say '8. clean up'; $L teardown"

say "1. a scratch dataset and each dock's zone"
$L dataset

say "2. pipe syntax next to classic SQL; reusing a column alias"
$L pipe

say "3. window functions: a bike's previous trip; QUALIFY"
$L windows

say "4. functions: SQL, table-valued, JavaScript, Python; a procedure"
$L routines

say "5. a script: a loop, a procedure call, an error caught (run twice)"
$L script

say "6. multi-statement transactions"
$L transactions

say "7. what this lab ran and billed"
$L jobs
