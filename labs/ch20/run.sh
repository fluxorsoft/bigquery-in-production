#!/usr/bin/env bash
# Chapter 20, ELT with Dataform and dbt side by side: the same Northlight staging and marts (elt/dataform and
# elt/dbt: trips per zone per hour, bike utilisation, dock balance) built twice. Dataform: a repository in
# europe-west4 (no git remote; the lab writes the files into a workspace), compiled with your project as the default
# database, run as its own service account against EU. dbt Core: from a local virtual environment with your gcloud
# token (make it once: python -m venv .venv-dbt && .venv-dbt/Scripts/pip install dbt-core dbt-bigquery).
# Then a parity check row for row, one incremental day in both, and what each tool records. Needs chapters 3 and 5.
# Free (Dataform and dbt Core cost nothing; their queries sit in the free tier). Deleted at the end, also after a
# failure: the repository, the runner account and its grants, the three scratch datasets.
# Run from the repo root: bash labs/ch20/run.sh 2>&1 | tee my-ch20.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch20 BQP_LAB_START=$(date +%s)
L="py labs/ch20/elt.py"
at_exit "say '9. clean up: repository, runner account, grants, datasets (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. Dataform's runner account and its grants, the datasets, the repository in europe-west4 with the files"
$L setup

say "2. Dataform: compile and run everything (up to 2026-12-13)"
$L dataform_build

say "3. dbt Core: build everything (up to 2026-12-13)"
$L dbt_build

say "4. parity: the same tables, row for row?"
$L parity

say "5. one more day: incremental runs of both"
$L incremental

say "6. parity again"
$L parity_again

say "7. what each tool records"
$L what_each_records

say "8. what this lab ran and billed"
$L jobs
