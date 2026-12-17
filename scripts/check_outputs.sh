#!/usr/bin/env bash
# Before a commit: no file may carry the project id or number, the organisation, the billing account, this
# machine's name, a home path, an email address (only example.com is allowed) or a Python Traceback.
# Usage: bash scripts/check_outputs.sh   (exit 1 if anything is found)
. "$(dirname "$0")/lib.sh"
cd "$REPO"
pattern="$BQP_PROJECT|$(hostname)|/Users/|\\\\Users\\\\|/home/|Traceback"
[ -n "${BQP_PROJECT_NUMBER:-}" ] && pattern="$pattern|$BQP_PROJECT_NUMBER"
[ -n "${BQP_ORG:-}" ] && pattern="$pattern|$BQP_ORG"
[ -n "${BQP_BILLING_ACCOUNT:-}" ] && pattern="$pattern|$BQP_BILLING_ACCOUNT"
files=$(git ls-files -co --exclude-standard | grep -vE '^scripts/(check_outputs|lib)\.sh$')
bad=0
echo "$files" | xargs grep -nIiE "$pattern" 2>/dev/null && bad=1
# email addresses other than example.com placeholders
echo "$files" | xargs grep -nIoE "[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}" 2>/dev/null \
  | grep -viE "@example\.com$" && bad=1
[ $bad = 1 ] && { echo "FOUND: clean the lines above before committing." >&2; exit 1; }
echo "clean: $(echo "$files" | wc -l) files checked"
