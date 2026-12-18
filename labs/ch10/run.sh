#!/usr/bin/env bash
# Chapter 10, open tables: (a) the real history as a BigQuery managed Iceberg table in the europe-west4 raw-zone
# bucket, from an EU dataset (DML, time travel, what it refuses, EXPORT TABLE METADATA); (b) a Lakehouse runtime
# catalog (Iceberg REST) with primary location EU over a europe-west4 scratch bucket, written by one serverless Spark
# batch (the fleet's telemetry) and read by BigQuery as project.catalog.namespace.table.
# Needs chapters 3 and 5. PAID: one small serverless Spark batch (estimate under USD 0.20).
# Everything the lab makes is deleted at the end, also when a step fails.
# Run from the repo root: bash labs/ch10/run.sh 2>&1 | tee my-ch10.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch10 BQP_LAB_START=$(date +%s)
L="py labs/ch10/open_tables.py"
at_exit "say '10. tear down, then list what is left'; $L teardown; $L listing"

say "1. a Cloud resource connection in EU, allowed to write under one prefix of the raw-zone bucket"
$L connection

say "2. (a) the real history as a BigQuery managed Iceberg table"
$L iceberg_table

say "3. (b) the APIs for the Lakehouse runtime catalog and serverless Spark"
$L apis_on

say "4. a scratch bucket in europe-west4 and a Lakehouse runtime catalog with primary location EU"
$L bucket_and_catalog

say "5. a subnet for Spark: Private Google Access, no public IPs"
$L network

say "6. a service account for the Spark batch, with the least it needs"
$L service_account

say "7. one serverless Spark batch writes the fleet's telemetry through the Iceberg REST catalog"
$L spark

say "8. BigQuery reads what Spark wrote"
$L bigquery_reads

say "9. what this lab ran and billed"
$L jobs
