#!/usr/bin/env bash
# Chapter 13, partitioning and clustering: 2021 from the real history in three layouts, pruning measured (bytes
# before and after, dry run against the bill), filters that keep or lose pruning, require_partition_filter,
# ingestion-time and integer-range partitions, the partition limits, and when clustering beats partitioning.
# Needs chapters 3 and 5. Free. The scratch dataset is deleted at the end.
# Run from the repo root: bash labs/ch13/run.sh 2>&1 | tee my-ch13.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch13 BQP_LAB_START=$(date +%s)
L="py labs/ch13/partitions.py"
at_exit "say '8. clean up'; $L teardown"

say "1. a scratch dataset"
$L dataset

say "2. 2021 three times: no layout, partitioned by day, partitioned by day and clustered by zone and dock"
$L build

say "3. pruning: the same question on each layout, and the same filter written four ways"
$L pruning

say "4. require_partition_filter"
$L require_filter

say "5. ingestion-time and integer-range partitions; the limits"
$L other_partitions

say "6. when clustering beats partitioning"
$L cluster_vs_partition

say "7. what this lab ran and billed"
$L jobs
