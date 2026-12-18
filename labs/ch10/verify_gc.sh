#!/usr/bin/env bash
# Chapter 10, live check after proofreading: orphan files of a refused first INSERT, and whether background garbage
# collection removes them. Day 0: bash labs/ch10/verify_gc.sh start; then once a day: bash labs/ch10/verify_gc.sh list;
# after day 8: bash labs/ch10/verify_gc.sh finish. Append each run to the record:
#   bash labs/ch10/verify_gc.sh list 2>&1 | tee -a labs/ch10/verify_gc.out.txt
# (insert: retry only the INSERT, if start stopped after the CREATE TABLE.)
# Cost: the INSERT (4.35 GiB, free tier) and about 3 GiB in europe-west4 Standard for eight days (about USD 0.02).
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch10
say "verify_gc.py ${1:-list}"
py labs/ch10/verify_gc.py "${1:-list}"
