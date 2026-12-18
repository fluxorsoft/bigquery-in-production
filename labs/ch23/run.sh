#!/usr/bin/env bash
# Chapter 23, Spark and BigQuery: one serverless Spark batch (Managed Service for Apache Spark, formerly Dataproc,
# in europe-west4) reads the whole real trip history through the Spark BigQuery connector (Storage Read API) and
# writes one row per bike back to BigQuery (Storage Write API); the same answer in SQL; then a Spark stored
# procedure in BigQuery (a Spark connection in EU) works out battery health from the vehicles' telemetry.
# Needs chapters 3 and 6. Paid, short: one small batch and one procedure call (pennies).
# Made and deleted here: network, subnet and firewall rule nl-ch23-*, bucket <project>-nl-ch23, service account
# nl-ch23-spark and its grants, the Spark connection and its grants, the scratch dataset nl_scratch_ch23.
# Run from the repo root: bash labs/ch23/run.sh 2>&1 | tee my-ch23.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch23 BQP_LAB_START=$(date +%s)
L="py labs/ch23/spark.py"
at_exit "say '7. clean up (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. a network for serverless Spark: subnet with Private Google Access, internal firewall rule"
$L network

say "2. scratch dataset, lab bucket, a service account with the least it needs"
$L setup

say "3. the batch: the whole history through the connector, one row per bike back to BigQuery"
$L batch

say "4. the same aggregation in SQL"
$L same_in_sql

say "5. a Spark stored procedure: battery health from telemetry"
$L procedure

say "6. what this lab ran and billed"
$L jobs
