#!/usr/bin/env bash
# Chapter 21, scheduling and orchestration: one runner account, three ways to run Northlight's nightly work. A
# scheduled query (BigQuery Data Transfer Service) in EU; a Dataform release and workflow configuration (Dataform's
# own scheduler); Workflows in europe-west4 started by Cloud Scheduler at 05:00 London time, which compiles and runs
# the Dataform project of chapter 20 and then builds the morning rebalancing plan. Each is run once now, read back
# and deleted. Turns the Workflows API on for the run (BQP_ENABLE_WORKFLOWS=1) and off again if it turned it on.
# Needs chapters 3, 5 and the elt/dataform project (chapter 20). Free (Workflows and Cloud Scheduler free tiers;
# queries in the BigQuery free tier). Deleted at the end, also after a failure: the scheduled query, the release and
# workflow configurations, the repository, the workflow, the scheduler job, the runner account and its grants, the
# scratch datasets.
# Run from the repo root: bash labs/ch21/run.sh 2>&1 | tee my-ch21.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch21 BQP_LAB_START=$(date +%s)
L="py labs/ch21/orchestrate.py"
API_OFF=""
if [ "${BQP_ENABLE_WORKFLOWS:-1}" = 1 ] && ! gcloud services list --enabled --project "$BQP_PROJECT" \
     --format='value(config.name)' | grep -qx workflows.googleapis.com; then
  gcloud services enable workflows.googleapis.com --project "$BQP_PROJECT" && echo "Workflows API turned on"
  API_OFF="gcloud services disable workflows.googleapis.com --project $BQP_PROJECT --quiet --force && echo 'Workflows API turned off again'"
fi
at_exit "say '8. clean up: everything the lab made (and the listing that proves it)'; $L cleanup; ${API_OFF:-true}; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. the runner account, its grants, the datasets and a Dataform repository with elt/dataform"
$L setup

say "2. a scheduled query: every day at 04:30 UTC, run once now"
$L scheduled_query

say "3. Dataform's own scheduler: a release configuration and a workflow configuration"
$L dataform_schedule

say "4. Workflows: the nightly run as a workflow in europe-west4"
$L workflow

say "5. Cloud Scheduler starts the workflow at 05:00 London time; forced to run now"
$L scheduler

say "6. what the run used"
$L steps_billed

say "7. not run here: BigQuery pipelines and scheduled notebooks (console), Managed Service for Apache Airflow (cost)"
echo "  see docs/lab-notes.md, chapter 21"
