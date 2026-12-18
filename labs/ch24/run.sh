#!/usr/bin/env bash
# Chapter 24, real-time analytics: Northlight's empty-dock alert as a BigQuery continuous query. An Enterprise
# reservation in EU with baseline 0 and autoscaling to 50 slots, assigned for CONTINUOUS jobs; the chapter 6
# generator writes dock status every 5 s through the Storage Write API; the continuous query (run as a service
# account) sends every dock about to run empty to Pub/Sub; a subscriber measures row-to-alert latency.
# Needs chapters 3 and 6. Paid, short: autoscaled Enterprise slots for about 15 to 20 minutes (about USD 1).
# Made and deleted here: the reservation and its assignment, the topic and subscription, the service account
# nl-ch24-cq and its grants, the scratch dataset nl_scratch_ch24. The clean-up runs after a failure too.
# Run from the repo root: bash labs/ch24/run.sh 2>&1 | tee my-ch24.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch24 BQP_LAB_START=$(date +%s)
L="py labs/ch24/cq.py"
at_exit "say '6. clean up: query, assignment, reservation, topic, account, dataset (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. the table, the topic and subscription, a service account with the least it needs"
$L setup

say "2. an Enterprise reservation, baseline 0, autoscale 50, assigned for CONTINUOUS jobs"
$L reservation

say "3. live: the continuous query, dock status every 5 s, alerts arriving"
$L live

say "4. what the continuous query used"
$L after

say "5. what this lab ran and billed"
$L jobs
