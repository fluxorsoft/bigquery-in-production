#!/usr/bin/env bash
# Chapters 1 and 5, live check after proofreading: the public dataset's own description and labels (is there any
# licence text in the metadata?). Free, creates nothing.
# Run from the repo root: bash labs/ch05/verify_live.sh 2>&1 | tee my-ch05-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
date -u '+recorded %Y-%m-%d %H:%M UTC'
say "1. bigquery-public-data.london_bicycles: dataset and table metadata"
py labs/ch05/verify_live.py
