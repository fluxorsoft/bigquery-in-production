#!/usr/bin/env bash
# Chapter 5, the Data Transfer Service run for real: the weather files of the raw zone loaded by a Cloud Storage
# transfer that runs as its own service account (Job User on the project, WRITER on one scratch dataset, Object
# Viewer on the bucket), started by hand twice. Needs chapter 5's files. Free (loads are free).
# Everything it makes is deleted at the end, also when a step fails.
# Run from the repo root: bash labs/ch05/run_transfer.sh 2>&1 | tee my-ch05-transfer.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch05 BQP_LAB_START=$(date +%s)
L="py labs/ch05/transfer_sa.py"
at_exit "say '4. tear down, then list what is left'; $L teardown; $L listing"

say "1. a scratch dataset and a service account for the transfer, with the least it needs"
$L setup

say "2. a Cloud Storage transfer config that runs as the service account; five manual runs"
$L transfer

say "3. what the transfer loaded"
$L check
