#!/usr/bin/env bash
# Chapter 6, streaming in: dock status every 5 seconds through the Storage Write API default stream; exactly-once
# with a committed stream and offsets; a pending stream committed as a batch; vehicle positions through a Pub/Sub
# BigQuery subscription with no code; the legacy streaming API and its buffer. Needs chapter 3.
# The two landing tables STAY; the topic, subscription, grant and scratch dataset are deleted.
# Run from the repo root: bash labs/ch06/run.sh 2>&1 | tee my-ch06.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch06 BQP_LAB_START=$(date +%s)
L="py labs/ch06/streaming.py"
at_exit "say '8. clean up the scratch dataset'; $L cleanup"

say "1. the landing tables for streams (and a scratch table)"
$L tables

say "2. dock status, live: the Storage Write API default stream"
$L default_stream

say "3. exactly once: a committed stream with offsets"
$L committed_stream

say "4. all or nothing: a pending stream committed as a batch"
$L pending_stream

say "5. vehicle positions: a Pub/Sub BigQuery subscription, no code"
$L pubsub

say "6. the legacy streaming API, and why not"
$L legacy

say "7. what this lab ran and billed"
$L jobs
