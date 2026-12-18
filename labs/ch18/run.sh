#!/usr/bin/env bash
# Chapter 18, storage cost and the data lifecycle: logical against physical billing on the real history (tables.get),
# long-term storage, what the storage views allow (and a service account test of the refused region-level view),
# a billing model switched and switched back, the view turned on, time travel and its window, partition and table expiry, a snapshot of
# the whole history and a clone. Needs chapters 3 and 5. Free (queries inside the free tier, scratch storage for
# minutes). Deleted at the end, also after a failure: the scratch datasets, the service account and its grants.
# Run from the repo root: bash labs/ch18/run.sh 2>&1 | tee my-ch18.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch18 BQP_LAB_START=$(date +%s)
L="py labs/ch18/storage.py"
at_exit "say '12. clean up: scratch datasets, service account, grants (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. the two storage billing models (EU list prices)"
$L prices

say "2. Northlight's tables under each model, from tables.get"
$L billing_models

say "3. a dataset's billing model switched, then switched back"
$L switch_model

say "4. where the storage numbers can be read"
$L views

say "5. the region-level storage view as a service account with Metadata Viewer on the project"
$L views_as_sa

say "6. turn the region-level storage view on, as the error says, and read it"
$L enable_view

say "7. time travel: change a table, read it as it was, restore it, and the window's edges"
$L time_travel

say "8. expiry: partitions after 90 days, a table after an hour, a dataset default"
$L expiry

say "9. a snapshot of the whole real history and a clone of the June table"
$L snapshots

say "10. the same sizes once the physical bytes arrive (physical and time travel bytes arrive late)"
$L wait_sizes

say "11. what this lab ran and billed"
$L jobs
