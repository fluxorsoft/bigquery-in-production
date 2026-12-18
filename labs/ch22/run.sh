#!/usr/bin/env bash
# Chapter 22, Apache Beam and Dataflow: one Python Beam streaming job on Dataflow. Dock status for every dock every
# 5 s goes to Pub/Sub; the pipeline adds each dock's zone, writes every reading to BigQuery through the Storage
# Write API, and writes a 1-minute window per zone. Throughput, latency and cost measured; then the job is drained.
# Needs chapter 3, the Beam environment (requirements-beam.txt: python -m venv .venv-beam) and Java 11+ (JAVA_HOME).
# PAID: one e2-standard-2 Dataflow worker with Streaming Engine for about 30 minutes (estimate under USD 0.30).
# Everything the lab makes is deleted at the end, also when a step fails.
# Run from the repo root: bash labs/ch22/run.sh 2>&1 | tee my-ch22.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch22 BQP_LAB_START=$(date +%s)
[ -n "${BQP_JAVA_HOME:-}" ] && export JAVA_HOME="$BQP_JAVA_HOME"
if [ -x "$REPO/.venv-beam/Scripts/python.exe" ]; then BEAM="$REPO/.venv-beam/Scripts/python.exe"; else BEAM="$REPO/.venv-beam/bin/python"; fi
L="py labs/ch22/dataflow_lab.py"
at_exit "say '10. tear down, then list what is left'; $L teardown; $L listing"

say "1. the Dataflow API"
$L apis_on

say "2. a dataset with two tables, a topic and subscription, a scratch bucket, the zone lookup"
$L setup

say "3. a subnet for the worker: Private Google Access, no public IP"
$L network

say "4. a service account for the worker, with the least it needs"
$L service_account

say "5. the Beam pipeline, submitted to Dataflow"
LOG="${TEMP:-/tmp}/nl-ch22-launch-$BQP_LAB_START.log"
"$BEAM" -W ignore labs/ch22/dataflow_lab.py launch > "$LOG" 2>&1 || { tail -40 "$LOG"; exit 1; }
grep -vE "^(WARNING|INFO|DEBUG)|^\s*$" "$LOG" || true; rm -f "$LOG"

say "6. dock status into Pub/Sub, every dock every 5 s, while the job runs"
$L publish

say "7. throughput and latency, from the rows themselves"
$L measure

say "8. drain the job: finish what is in flight, then stop"
$L drain

say "9. what it cost"
$L cost
