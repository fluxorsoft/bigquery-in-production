#!/usr/bin/env bash
# Chapter 29, resilience and recovery: a recovery drill on a copy of the real history (the table dropped, then
# brought back with time travel and from a nightly snapshot, each timed and checked), a dropped dataset brought back
# with UNDROP SCHEMA, a copy from EU to europe-west4, and cross-region dataset replication (a replica in
# europe-west4, read there, promoted). Needs chapter 3. Free apart from pennies of replica storage and replication
# for minutes. Deleted at the end, also after a failure: the replica and every nl_scratch_ch29* dataset, except the
# undropped nl_scratch_ch29_dropped: BigQuery refuses to delete an undropped dataset for 7 days (its tables are
# deleted; delete the empty dataset a week later).
# Run from the repo root: bash labs/ch29/run.sh 2>&1 | tee my-ch29.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch29 BQP_LAB_START=$(date +%s)
L="py labs/ch29/resilience.py"
at_exit "say '7. clean up: the replica, then the scratch datasets (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. a copy of the real history to practise on, its fingerprint and a nightly snapshot"
$L setup

say "2. the drill: the trips table is dropped; two ways back, timed and checked"
$L drill

say "3. a whole dataset dropped and undropped"
$L undrop

say "4. a copy across locations: EU to europe-west4"
$L cross_location

say "5. cross-region replication: a replica, a read there, a promotion"
$L replicate

say "6. what this lab ran and billed"
$L jobs
