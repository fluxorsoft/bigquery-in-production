#!/usr/bin/env bash
# Chapter 3, your first project: where the data lives, Northlight's datasets and bucket, cost guards set on day
# one, the real London history copied once (CTAS) and exported to the raw zone, then the Python client and
# BigQuery DataFrames. What this lab creates STAYS for the rest of the book (see the README).
# Run from the repo root: bash labs/ch03/run.sh 2>&1 | tee my-ch03.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch03 BQP_LAB_START=$(date +%s)
L="py labs/ch03/first_project.py"

say "1. tools: gcloud and the Python client libraries"
gcloud version 2>/dev/null | head -1
py -c "import google.cloud.bigquery as b, bigframes, google.cloud.storage as s; print('google-cloud-bigquery', b.__version__, '| bigframes', bigframes.__version__, '| google-cloud-storage', s.__version__)"

say "2. where the public London data lives, and a job in the wrong location"
$L location

say "3. Northlight's datasets: EU multi-region, physical storage billing"
$L datasets

say "4. the raw-zone bucket in europe-west4"
$L bucket

say "5. cost guards: a dry run, and maximum bytes billed"
$L guards

say "6. cost guards: the project's custom quota on query bytes per day"
$L quotas

say "7. cost guards: a budget alert on the project"
$L budget

say "8. the real history, copied once into Northlight's own tables (CTAS)"
$L history

say "9. the same history exported once as Parquet into the raw zone (EU to europe-west4)"
$L export

say "10. the Python client and BigQuery DataFrames"
$L python_and_dataframes

say "11. what this lab ran and billed"
$L jobs
