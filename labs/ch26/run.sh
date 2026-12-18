#!/usr/bin/env bash
# Chapter 26, row and column security: three service accounts (fares team, operations team, a zone manager). Row
# access policies (the zone manager sees two zones), policy tags on the payment columns and the rider id, the
# Fine-Grained Reader role, dynamic data masking (SHA-256 and default values), and the encryption functions for
# pseudonyms. The lab signs in as each account by impersonation. Turns the Data Catalog API on for the policy tags
# (BQP_ENABLE_DATACATALOG=1) and off again at the end if it turned it on.
# Needs chapters 3 and 5. Free on on-demand. Deleted at the end, also after a failure: the scratch dataset, the
# taxonomy and its data policies, the accounts and every grant.
# Run from the repo root: bash labs/ch26/run.sh 2>&1 | tee my-ch26.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch26 BQP_LAB_START=$(date +%s)
L="py labs/ch26/security.py"
API_OFF=""
if [ "${BQP_ENABLE_DATACATALOG:-1}" = 1 ] && ! gcloud services list --enabled --project "$BQP_PROJECT" \
     --format='value(config.name)' | grep -qx datacatalog.googleapis.com; then
  gcloud services enable datacatalog.googleapis.com --project "$BQP_PROJECT" && echo "Data Catalog API turned on for the policy tags"
  API_OFF="gcloud services disable datacatalog.googleapis.com --project $BQP_PROJECT --quiet && echo 'Data Catalog API turned off again'"
fi
at_exit "say '9. clean up: dataset, taxonomy, data policies, accounts, grants (and the listing that proves it)'; $L cleanup; ${API_OFF:-true}; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. trips and payments in a scratch dataset; three accounts with Job User and READER"
$L setup

say "2. row access policies: the zone manager's two zones"
$L row_policies

say "3. a taxonomy with two policy tags (fine-grained access control on)"
$L taxonomy

say "4. the payment columns and the rider id tagged: who can still read them?"
$L tag_columns

say "5. Fine-Grained Reader on payment_detail for the fares team"
$L fine_grained_reader

say "6. dynamic data masking for operations: SHA-256 for riders, default values for payments"
$L masking

say "7. the encryption functions: a pseudonym that joins, ciphertext that does not"
$L encryption

say "8. what this lab ran, by principal"
$L jobs
