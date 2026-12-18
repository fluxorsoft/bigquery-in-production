#!/usr/bin/env bash
# Chapter 27, data quality, lineage and the catalog: two data quality scans (Knowledge Catalog, formerly Dataplex
# Universal Catalog) on dock status and the real history, with rules that pass and one that fails on purpose; a data
# profile scan of the stations; a CTAS chain read back through the Data Lineage API; a catalog search.
# Needs chapters 3, 5 and 6. Paid, short: Dataplex premium processing for three small scans (pennies).
# Everything it creates is deleted at the end: the scans, the scratch dataset and the table grants.
# Run from the repo root: bash labs/ch27/run.sh 2>&1 | tee my-ch27.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch27 BQP_LAB_START=$(date +%s)
L="py labs/ch27/quality.py"
at_exit "say '9. clean up: scans, grants, scratch dataset (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. the scans read the tables as the Knowledge Catalog service agent: table-level grants"
$L grants

say "2. two data quality scans and one profile scan, created in europe-west4 (inside EU)"
$L create_scans

say "3. a CTAS chain for lineage (runs while the scans are new)"
$L lineage_chain

say "4. run the data quality scans and read the results"
$L run_quality

say "5. run the data profile scan"
$L run_profile

say "6. lineage: upstream of the last table, through the Data Lineage API"
$L lineage

say "7. the catalog: search for a table by name"
$L catalog_search

say "8. what this lab ran and billed"
$L jobs
