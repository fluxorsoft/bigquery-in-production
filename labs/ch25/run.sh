#!/usr/bin/env bash
# Chapter 25, identity and access: three service accounts stand in for the fares team, the operations team and the
# council's analyst. Job User alone, a dataset role, a table role, an authorised view, an authorised dataset, an
# authorised routine, then an IAM deny policy, each tried as the team before and after the grant. The lab signs in
# as each account by impersonation (you get Token Creator on the three accounts for the run).
# Needs chapters 3 and 5. Free. Deleted at the end, also after a failure: the two scratch datasets, the three
# accounts, every grant and the deny policy.
# Run from the repo root: bash labs/ch25/run.sh 2>&1 | tee my-ch25.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch25 BQP_LAB_START=$(date +%s)
L="py labs/ch25/access.py"
at_exit "say '11. clean up: deny policy, datasets, accounts, grants (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. two scratch datasets (core and share), three team accounts with Job User"
$L setup

say "2. Job User alone: run jobs, read nothing"
$L job_user_only

say "3. a dataset role: ops reads the dataset core"
$L dataset_role

say "4. a table role: fares reads one table"
$L table_role

say "5. an authorised view: the council reads zones and hours, not core"
$L authorised_view

say "6. an authorised dataset: every view in share may read core"
$L authorised_dataset

say "7. an authorised routine: a table function the council calls"
$L authorised_routine

say "8. the access lists as they stand"
$L show_acl

say "9. an IAM deny policy: ops may not read table data"
$L deny

say "10. what this lab ran, by principal"
$L jobs
