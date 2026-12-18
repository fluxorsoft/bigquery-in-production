#!/usr/bin/env bash
# Chapter 31, generative AI and vector search in SQL: 300 rows of rider feedback through AI.GENERATE (structured
# output), a remote model and ML.GENERATE_TEXT, AI.CLASSIFY, AI.IF with AI.SCORE, AI.AGG; embeddings with
# ML.GENERATE_EMBEDDING and AI.EMBED, VECTOR_SEARCH and a vector index; six damage photos read as ObjectRef values.
# Gemini and the embedding model are called through one Cloud resource connection in EU.
# Needs chapters 3 and 5. Paid, short: model calls on a few hundred rows (pennies).
# Deleted at the end: the scratch dataset (tables, models, index), the connection and its two grants.
# Kept: the six synthetic photos in the raw bucket (northlight/photos/), part of the raw zone for chapters 9 and 31.
# Run from the repo root: bash labs/ch31/run.sh 2>&1 | tee my-ch31.txt
set -euo pipefail
. "$(dirname "$0")/../../scripts/lib.sh"
cd "$REPO"
hide_project
export BQP_LAB=ch31 BQP_LAB_START=$(date +%s)
L="py labs/ch31/genai.py"
at_exit "say '12. clean up: dataset, connection, grants (and the listing that proves it)'; $L cleanup; date -u '+ended %H:%M:%S UTC'"
date -u '+started %Y-%m-%d %H:%M:%S UTC'

say "1. 300 feedback rows, a connection in EU, two grants for its service account"
$L setup

say "2. damage photos in the raw bucket (synthetic, drawn by the lab)"
$L photos

say "3. AI.GENERATE with an output schema: topic, sentiment, vehicle id"
$L ai_generate

say "4. the older form: a remote model and ML.GENERATE_TEXT"
$L ml_generate_text

say "5. AI.CLASSIFY into fixed topics, against AI.GENERATE's answers"
$L ai_classify

say "6. AI.IF as a filter, AI.SCORE to rank"
$L ai_if_score

say "7. AI.AGG: one summary per channel"
$L ai_agg

say "8. embeddings and VECTOR_SEARCH"
$L embeddings

say "9. a vector index on 300 rows"
$L vector_index

say "10. photos as ObjectRef values: is the brake cable cut?"
$L photo_check

say "11. what this lab ran and billed"
$L jobs
