#!/usr/bin/env bash
# Chapter 30, BigQuery ML in one chapter: tomorrow's demand per zone from the real history. Eight weeks of hourly
# trips for 30 zones, then 48 hours forecast with an ARIMA_PLUS model (CREATE MODEL, ML.ARIMA_EVALUATE, ML.FORECAST,
# ML.EVALUATE) and with AI.FORECAST (TimesFM, nothing to train), both scored against what really happened; the 8 am
# answer compared; anomalies with ML.DETECT_ANOMALIES and AI.DETECT_ANOMALIES. Needs chapters 3 and 5.
# Free or pennies (CREATE MODEL bytes count against the BigQuery ML free tier). Deleted at the end, also after a
# failure: the scratch dataset with its tables and the model.
# Run from the repo root: bash labs/ch30/run.sh 2>&1 | tee my-ch30.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch30 BQP_LAB_START=$(date +%s)
L="py labs/ch30/forecast.py"
at_exit "say '7. clean up: the scratch dataset (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. the series: trips per zone per hour, eight weeks and two held-out days"
$L series

say "2. ARIMA_PLUS: train one model per zone, forecast 48 hours, evaluate"
$L arima

say "3. AI.FORECAST with TimesFM: the same 48 hours, nothing to train"
$L timesfm

say "4. both against what really happened, and the 8 am answer"
$L compare

say "5. anomalies"
$L anomalies

say "6. what this lab ran and billed"
$L jobs
