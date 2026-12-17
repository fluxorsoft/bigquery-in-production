#!/usr/bin/env bash
# Chapter 4, under the hood: columnar storage and compression, what each column costs to read, why SELECT * costs
# what it costs (LIMIT does not help), a real execution graph, slots, and the result cache. All on the real history.
# Needs chapter 3. Run from the repo root: bash labs/ch04/run.sh 2>&1 | tee my-ch04.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch04 BQP_LAB_START=$(date +%s)
L="py labs/ch04/under_the_hood.py"

say "1. stored in columns, compressed: logical and physical bytes"
$L storage

say "2. what each column costs to read (dry runs: free)"
$L columns

say "3. SELECT *, LIMIT, fewer columns, a partition, a cluster"
$L select_star

say "4. the same question on the public table and on our copy"
$L public_vs_ours

say "5. a real query's execution graph and the slots it used"
$L plan

say "6. the result cache"
$L cache

say "7. what this lab billed"
$L jobs
