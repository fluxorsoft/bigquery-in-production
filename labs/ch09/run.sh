#!/usr/bin/env bash
# Chapter 9, external tables and querying in place: the real history's Parquet files in the europe-west4 raw zone
# read as an external table and as a BigLake table (connection in EU), with and without metadata caching, and as
# small per-day files; the same two questions on native, external and BigLake (three runs each, median); a late
# file and the cache; who needs the bucket (an analyst account) and row access policies; an object table over the
# damage photos; a Delta Lake table; a federated query to a small Cloud SQL for PostgreSQL.
# Needs chapters 3 and 5. Free tier, plus about USD 0.01 of Cloud SQL (about 25 minutes of db-f1-micro).
# Everything the lab makes is deleted at the end, also when a step fails.
# Run from the repo root: bash labs/ch09/run.sh 2>&1 | tee my-ch09.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch09 BQP_LAB_START=$(date +%s)
L="py labs/ch09/query_in_place.py"
at_exit "say '12. tear down, then list what is left'; $L teardown; $L listing"

say "1. a scratch dataset; a small Cloud SQL for PostgreSQL starts in the background (for step 10)"
$L dataset
$L sql_start

say "2. a Cloud resource connection in EU, allowed to read the raw bucket; one in europe-west4 for the trap"
$L connections

say "3. the 106 Parquet files as an external table and as BigLake tables"
$L tables

say "4. the same history as small files: one export of the partitioned table"
$L small_files

say "5. the same two questions on native, external and BigLake tables"
$L measure

say "6. a late file: what the external table and the cached BigLake table see"
$L freshness

say "7. who needs the bucket: an analyst account with BigQuery access only; row access policies"
$L governance

say "8. an object table over the damage photos"
$L object_table

say "9. a Delta Lake table written by Python, read through BigLake"
$L delta

say "10. a federated query: BigQuery's trips joined with PostgreSQL's memberships"
$L federated

say "11. what this lab ran and billed"
$L jobs
