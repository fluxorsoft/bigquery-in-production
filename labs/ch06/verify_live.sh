#!/usr/bin/env bash
# Chapter 6, live check after proofreading: the default-stream step from the laptop and from inside Google Cloud
# (Cloud Shell), into a scratch table, twice each; append round trips compared. Needs chapter 3. Free (the Storage
# Write API is free to 2 TiB a month; Cloud Shell is free). Copies northlight/ and labs/ch06 to a temporary folder in
# Cloud Shell and installs two client libraries there in a venv, both removed at the end with the scratch dataset.
# Run from the repo root: bash labs/ch06/verify_live.sh 2>&1 | tee my-ch06-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch06
L="py labs/ch06/verify_live.py"
KH="${TEMP:-/tmp}/nl-ch06-known-hosts"
line=$(gcloud cloud-shell ssh --authorize-session --dry-run 2>/dev/null | tail -1)
target=$(echo "$line" | grep -oE '[A-Za-z0-9._-]+@[0-9.]+')
port=$(echo "$line" | grep -oE '(-p|-P) [0-9]+' | awk '{print $2}')
cs() { ssh -p "${port:-6000}" -i ~/.ssh/google_compute_engine -o StrictHostKeyChecking=no -o UserKnownHostsFile="$KH" \
         -o BatchMode=yes -o LogLevel=ERROR "$target" "$@"; }
at_exit "say '5. clean up'; cs 'rm -rf ~/nl-ch06-verify' && echo 'Cloud Shell folder removed'; rm -f '$KH'; $L teardown"
date -u '+recorded %Y-%m-%d %H:%M UTC'

say "1. a scratch table"
$L table

say "2. from the laptop, twice"
$L stream laptop; sleep 5; $L stream laptop

say "3. Cloud Shell: copy the code, a venv with the two client libraries"
tar czf - northlight/*.py labs/ch06/streaming.py labs/ch06/verify_live.py | cs 'mkdir -p ~/nl-ch06-verify && cd ~/nl-ch06-verify && tar xzf - && python3 -m venv .venv && .venv/bin/pip -q install google-cloud-bigquery==3.47.2 google-cloud-bigquery-storage==2.44.0 requests 2>&1 | tail -2; .venv/bin/python --version'

say "4. from Cloud Shell, twice"
for i in 1 2; do
  cs "cd ~/nl-ch06-verify && BQP_PROJECT=$BQP_PROJECT BQP_LAB=ch06 PYTHONPATH=. .venv/bin/python -W ignore labs/ch06/verify_live.py stream 'Cloud Shell'"
  sleep 5
done
