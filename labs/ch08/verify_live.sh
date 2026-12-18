#!/usr/bin/env bash
# Chapter 8, live check after proofreading: an interactive translation job (SQL as a string literal, the answer in
# the workflow response), and translateQuery again with its whole error. Free (the Migration API has no charge);
# the workflow is deleted at once.
# Run from the repo root: bash labs/ch08/verify_live.sh 2>&1 | tee my-ch08-verify.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
date -u '+recorded %Y-%m-%d %H:%M UTC'
say "1. an interactive translation job, then translateQuery"
py labs/ch08/verify_live.py
