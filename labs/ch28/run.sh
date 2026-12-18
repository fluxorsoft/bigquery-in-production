#!/usr/bin/env bash
# Chapter 28, sharing and clean rooms. Part 1, BigQuery sharing in EU: an exchange, a listing of trips by zone and
# day (2022, from the real history) and a subscription, so the council reads a linked dataset with no copy. Part 2,
# a data clean room in europe-west4: a zone-level table copied from EU, a view with an aggregation threshold
# (50 distinct bikes), the clean room, its listing, a subscription, what the council can and cannot ask, and a query
# template. The council's side is simulated in the same project. Needs chapters 3 and 5. Free.
# Deleted at the end, also after a failure: subscriptions, listings, the exchange, the clean room, five datasets.
# Run from the repo root: bash labs/ch28/run.sh 2>&1 | tee my-ch28.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch28 BQP_LAB_START=$(date +%s)
L="py labs/ch28/sharing.py"
at_exit "say '9. clean up: subscriptions, listings, exchanges, datasets (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. what Northlight shares: trips by zone and day, 2022"
$L share_setup

say "2. an exchange in EU, a listing, the council's subscription"
$L exchange

say "3. the council's linked dataset: no copy, read only, always current"
$L linked

say "4. the clean room's data: a zone-level table copied from EU to europe-west4, and a view with a threshold"
$L zone_table

say "5. the clean room in europe-west4, its listing, the council's subscription"
$L clean_room

say "6. what the council can ask through the clean room"
$L council_queries

say "7. a query template"
$L query_template

say "8. what this lab ran and billed"
$L jobs
