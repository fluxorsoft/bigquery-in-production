#!/usr/bin/env bash
# Chapter 17, editions, slots and reservations: three heavy queries on the real history on demand (billed by bytes),
# then the same three in an Enterprise reservation (baseline 0, autoscaling to 50 slots) assigned to the project for
# QUERY jobs (billed by the slots the autoscaler holds). Slot use from INFORMATION_SCHEMA.JOBS, the autoscaler read
# every 2 s, the cost both ways. Needs chapter 3. PAID: the reservation lives for about 10 minutes (under USD 0.30).
# The assignment and the reservation are deleted at the end, also when a step fails.
# Run from the repo root: bash labs/ch17/run.sh 2>&1 | tee my-ch17.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch17 BQP_LAB_START=$(date +%s)
L="py labs/ch17/reservations.py"
at_exit "say '9. tear down (again, in case a step failed): the assignment, then the reservation'; $L teardown"

say "1. the two pricing models (EU list prices)"
$L prices

say "2. the workload on demand: three heavy queries on 83 million real trips"
$L on_demand

say "3. an Enterprise reservation, baseline 0, autoscale to 50 slots, assigned to the project for QUERY"
$L reserve

say "4. the same workload in the reservation, the autoscaler read every 2 s"
$L reserved

say "5. side by side from INFORMATION_SCHEMA.JOBS, and the bill both ways"
$L compare

say "6. remove the assignment and the reservation: back on demand?"
$L teardown
$L after

say "7. the reservation as BigQuery recorded it: RESERVATIONS_TIMELINE, second by second"
$L timeline

say "8. what this lab ran"
$L jobs
