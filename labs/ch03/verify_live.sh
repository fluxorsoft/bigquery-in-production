#!/usr/bin/env bash
# Chapter 3, live check after proofreading: the chapter's one `bq` command, run in Cloud Shell (where `bq` comes
# with the Google Cloud CLI). Starts your Cloud Shell if needed and connects with gcloud's SSH key; the command is a
# dry run, so it is free and creates nothing.
# Run from the repo root: bash labs/ch03/verify_live.sh 2>&1 | tee my-ch03-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. Cloud Shell: start it and find its address"
# --dry-run prints the ssh command gcloud would run; take the user@host and port from it and use OpenSSH directly
line=$(gcloud cloud-shell ssh --authorize-session --dry-run 2>/dev/null | tail -1)
target=$(echo "$line" | grep -oE '[A-Za-z0-9._-]+@[0-9.]+')
port=$(echo "$line" | grep -oE '(-p|-P) [0-9]+' | awk '{print $2}')
echo "Cloud Shell is up (port ${port:-?})"
KH="${TEMP:-/tmp}/nl-ch03-known-hosts"

say "2. bq --location=EU query --use_legacy_sql=false --dry_run 'SELECT * FROM ...cycle_hire', in Cloud Shell"
ssh -p "${port:-6000}" -i ~/.ssh/google_compute_engine -o StrictHostKeyChecking=no -o UserKnownHostsFile="$KH" \
  -o BatchMode=yes -o LogLevel=ERROR "$target" \
  'export PYTHONWARNINGS=ignore CLOUDSDK_CORE_PROJECT='"$BQP_PROJECT"'; bq version 2>/dev/null | head -1
   bq --location=EU query --use_legacy_sql=false --dry_run \
     '"'"'SELECT * FROM `bigquery-public-data.london_bicycles.cycle_hire`'"'"'
   echo "exit status $?"'
rm -f "$KH"
