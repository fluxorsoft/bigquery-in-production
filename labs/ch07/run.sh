#!/usr/bin/env bash
# Chapter 7, change data capture. Part 1 (free): upserts and deletes through the Storage Write API into a table with
# a primary key and max_staleness (_CHANGE_TYPE), what CDC refuses, APPENDS and CHANGES. Part 2 (paid, short): a
# small Cloud SQL for PostgreSQL with Northlight's memberships and rentals, replicated by Datastream to an EU dataset;
# inserts, updates and deletes timed from PostgreSQL to BigQuery.
# Needs chapters 3 and 5. PAID: Cloud SQL db-f1-micro and one Datastream stream for under an hour (under USD 0.10).
# Everything the lab makes is deleted at the end, also when a step fails.
# Run from the repo root: bash labs/ch07/run.sh 2>&1 | tee my-ch07.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch07 BQP_LAB_START=$(date +%s)
L="py labs/ch07/cdc.py"
at_exit "say '12. tear down, then list what is left'; $L teardown; $L listing; $L cost; $L done"

say "1. Part 1: the Storage Write API as a CDC writer (UPSERT and DELETE in _CHANGE_TYPE)"
$L write_api_cdc

say "2. what CDC writes and CDC tables refuse"
$L refusals

say "3. a table with change history: APPENDS now, CHANGES at the end"
$L history_table

say "4. Part 2: the APIs for Cloud SQL and Datastream"
$L apis_on

say "5. the smallest Cloud SQL for PostgreSQL, logical decoding on"
$L cloud_sql

say "6. Northlight's operational tables, a replication user, a publication and a slot"
$L seed

say "7. Datastream: two connection profiles and a stream to the EU dataset"
$L datastream

say "8. the backfill arrives: tables, keys, max_staleness, the metadata column"
$L backfill

say "9. inserts, updates and deletes in PostgreSQL: how long until BigQuery sees them?"
$L changes_live

say "10. back to part 1: CHANGES on the change-history table"
$L changes

say "11. what this lab ran"
$L jobs
