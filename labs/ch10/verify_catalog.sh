#!/usr/bin/env bash
# Chapter 10, live checks after proofreading, part (b): a second catalog without a primary location (which endpoint
# lists it?), and the Spark table created with 'gcp.biglake.bigquery-dml.enabled' = 'true' (does BigQuery's INSERT
# get in?). Needs chapters 3 and 5. PAID: one small serverless Spark batch (about USD 0.015). Everything is deleted
# at the end, also when a step fails.
# Run from the repo root: bash labs/ch10/verify_catalog.sh 2>&1 | tee my-ch10-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch10 BQP_LAB_START=$(date +%s)
L="py labs/ch10/open_tables.py"
V="py labs/ch10/verify_catalog.py"
at_exit "say '8. tear down, then list what is left'; $V cleanup_second; $L teardown; $L listing"
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. the APIs for the Lakehouse runtime catalog and serverless Spark"
$L apis_on

say "2. the scratch bucket and the catalog with primary location EU (as recorded)"
$L bucket_and_catalog

say "3. a second catalog over the same bucket, no primary location: which endpoints list it?"
$V second_catalog

say "4. network and service account (as recorded)"
$L network
$L service_account

say "5. the Spark batch, its table created with gcp.biglake.bigquery-dml.enabled = true"
$V spark_dml

say "6. BigQuery reads, and tries to INSERT"
$L bigquery_reads

say "7. what this run billed"
$L jobs
