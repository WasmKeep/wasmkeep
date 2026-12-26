#!/usr/bin/env bash
# In a CI job, before its tests: they write what each needed and did not find to
# $RUNNER_TEMP/skips/<name>.tsv, which the job keeps as an artifact
# (scripts/check-skips.py reads those of all jobs).
#
# Usage: scripts/skips-here.sh <name>
set -euo pipefail
file=$RUNNER_TEMP/skips/${1:?a name of this job alone}.tsv
mkdir -p "$(dirname "$file")"
: > "$file"
echo "WASMKEEP_SKIPS=$file" >> "$GITHUB_ENV"
