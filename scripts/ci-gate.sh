#!/usr/bin/env bash
# Whether CI passed on a commit to be released: the one rule of
# scripts/release.sh tag, release.yml and publish.yml (docs/about/releasing.md,
# "What CI must pass").
#
#   scripts/ci-gate.sh SHA VERSION (--branch NAME | --line X.Y) [--tries N] [--pause SECONDS]
#
# Only the CI runs (ci.yml) for a commit on the given branches count, of
# any event: --branch NAME is that branch alone, --line X.Y is main and the
# release branches of that minor version (release/X.Y, release/X.Y.*).
# Each job's latest attempt counts. The commit passed when
#
#   1. one of its runs has a job "full suite" that concluded success; or
#   2. it is a release-only commit (`release_bump.py release-only SHA
#      VERSION`: one parent, and a diff from it that is the version bump to
#      VERSION and nothing else, checked by path and by content), its
#      parent has a run on those branches whose "full suite" concluded
#      success, and one run of the commit itself has every job of LIGHT
#      below concluded success (not skipped): the checks that read what a
#      release commit changes (versions, lockfiles, changelog, docs).
#      The parent's full suite tested the same code but for the versions.
#      A full suite of the commit's own that concluded anything but
#      success (a failure, a cancellation, a skip) turns rule 2 off, and
#      rule 2 waits while a run of the commit cannot be read. A job name
#      that two jobs of a run share counts as neither passed nor running.
#      A pull request's or merge queue entry's run never counts.
#
# While a run that could still decide is queued or in progress, it waits
# (--pause seconds between looks, 60 by default; at most --tries looks, 0
# for no limit, the default); once none is, it fails. A commit that is not
# release-only, or whose check cannot run (the parent not fetched, say),
# gets rule 1 alone. Needs gh (GH_REPO set), jq, git, python3 3.11+, and
# SHA and its parent in the repository this script is in. Exits 0 when the
# commit passed, 1 when it did not, 2 on a usage error.
set -euo pipefail
cd "$(dirname "$0")/.."

# The jobs of ci.yml a release-only commit must pass itself, by name
# (scripts/test_release.py checks that ci.yml has each).
LIGHT=(
  "rustfmt"
  "clippy"
  "script tests"
  "benchmark publication paths"
  "docs site"
  "dependency licenses"
  "cargo-deny (advisories, licenses, sources)"
  "MSRV"
  "examples"
)

fail() { printf 'ci-gate.sh: %s\n' "$*" >&2; exit 1; }
usage() { sed -n '6p' "$0" | sed 's/^# *//' >&2; exit 2; }

[ $# -ge 2 ] || usage
sha=$1 version=$2
shift 2
branch="" line="" tries=0 pause=60
while [ $# -gt 0 ]; do
  case "$1" in
    --branch) [ $# -ge 2 ] || usage; branch=$2; shift 2 ;;
    --line) [ $# -ge 2 ] || usage; line=$2; shift 2 ;;
    --tries) [ $# -ge 2 ] || usage; tries=$2; shift 2 ;;
    --pause) [ $# -ge 2 ] || usage; pause=$2; shift 2 ;;
    *) usage ;;
  esac
done
[[ $sha =~ ^[0-9a-f]{40}$ ]] || usage
if [ -n "$branch" ] && [ -n "$line" ]; then usage; fi
if [ -z "$branch" ] && [ -z "$line" ]; then usage; fi
[ -z "$line" ] || [[ $line =~ ^[0-9]+\.[0-9]+$ ]] || usage
[[ $tries =~ ^[0-9]+$ && $pause =~ ^[0-9]+$ ]] || usage
[ -n "${GH_REPO:-}" ] || usage

# The runs of ci.yml for a commit on the branches that count, one line
# "id status" each.
# A pull request's or a merge queue entry's run never counts, whatever its
# branch is called.
runs_of() {
  gh run list --workflow ci.yml --commit "$1" --limit 100 --json databaseId,status,headBranch,event \
    | jq -r --arg b "$branch" --arg line "$line" '.[]
        | select(.event != "pull_request" and .event != "pull_request_target" and .event != "merge_group")
        | select(if $b != "" then .headBranch == $b
                 else .headBranch == "main" or .headBranch == "release/\($line)"
                      or (.headBranch | test("^release/\($line | gsub("\\."; "\\."))\\.[0-9]+$")) end)
        | "\(.databaseId) \(.status)"'
}

# A run's jobs (latest attempts), one line "conclusion<TAB>name" each.
jobs_of() {
  gh api "repos/$GH_REPO/actions/runs/$1/jobs?per_page=100" --paginate \
    --jq '.jobs[] | "\(.conclusion // "none")\t\(.name)"'
}

# The conclusion of the one job named $2 in the job lines $1: "none" while
# it has none (not run yet, or running), "duplicate" when two jobs have the
# name (neither counts).
conclusion() {
  awk -F'\t' -v name="$2" '$2 == name { n++; c = $1 }
    END { print (n > 1 ? "duplicate" : (c == "" ? "none" : c)) }' <<<"$1"
}

# Rule 2 applies to a release-only commit only.
parent=""
if out=$(python3 -I scripts/release_bump.py release-only "$sha" "$version" 2>&1); then
  parent=$out
  [[ $parent =~ ^[0-9a-f]{40}$ ]] || fail "release_bump.py release-only printed '$parent', not a commit id"
  echo "$sha is a release-only commit: its parent $parent's full suite counts, with the commit's own light jobs"
else
  echo "$sha needs a full suite of its own:"
  sed 's/^/    /' <<<"$out"
fi

try=0 empty=0
while :; do
  try=$((try + 1))
  # unread: a run of the commit whose jobs could not be read this look,
  # which could hold a full suite that failed; rule 2 waits for it.
  waiting=0 light_ok="" parent_ok="" listed=0 unread=0
  if runs=$(runs_of "$sha"); then
    while read -r id status; do
      [ -n "$id" ] || continue
      listed=$((listed + 1))
      if ! jobs=$(jobs_of "$id"); then
        echo "    run $id: its jobs could not be read; looking again"
        waiting=$((waiting + 1))
        unread=$((unread + 1))
        continue
      fi
      full=$(conclusion "$jobs" "full suite")
      echo "    run $id: $status, full suite: $full"
      if [ "$full" = success ]; then
        echo "CI passed on $sha: full suite in run $id"
        exit 0
      fi
      # A full suite of the commit's own that did not pass says something
      # its parent's cannot: rule 2 is off from then on.
      if [ -n "$parent" ] && [ "$full" != none ]; then
        echo "    run $id: the commit's own full suite concluded $full: its parent's no longer counts"
        parent=""
      fi
      if [ -n "$parent" ] && [ -z "$light_ok" ]; then
        missing=()
        for name in "${LIGHT[@]}"; do
          [ "$(conclusion "$jobs" "$name")" = success ] || missing+=("$name")
        done
        if [ "${#missing[@]}" -eq 0 ]; then
          light_ok=$id
        else
          echo "    run $id: light jobs not passed yet: $(IFS=,; echo "${missing[*]}")"
        fi
      fi
      [ "$status" = completed ] || waiting=$((waiting + 1))
    done <<<"$runs"
  else
    echo "    the CI runs for $sha could not be listed; looking again"
    waiting=$((waiting + 1))
    unread=$((unread + 1))
    listed=-1
  fi
  if [ -n "$parent" ]; then
    if pruns=$(runs_of "$parent"); then
      while read -r id status; do
        [ -n "$id" ] || continue
        if ! jobs=$(jobs_of "$id"); then
          waiting=$((waiting + 1))
          continue
        fi
        full=$(conclusion "$jobs" "full suite")
        echo "    parent run $id: $status, full suite: $full"
        if [ "$full" = success ]; then
          parent_ok=$id
          break
        fi
        [ "$status" = completed ] || waiting=$((waiting + 1))
      done <<<"$pruns"
    else
      waiting=$((waiting + 1))
    fi
    if [ -n "$light_ok" ] && [ -n "$parent_ok" ] && [ "$unread" -eq 0 ]; then
      echo "CI passed on $sha: a release-only commit, its light jobs in run $light_ok, its parent $parent's full suite in run $parent_ok"
      exit 0
    fi
  fi
  if [ "$listed" -eq 0 ]; then
    # A run is listed a few seconds after its push: three looks.
    empty=$((empty + 1))
    [ "$empty" -lt 3 ] || fail "no CI run for $sha on ${branch:-main or release/$line}: CI runs on a push to main and release/**"
  elif [ "$waiting" -eq 0 ]; then
    fail "no CI run for $sha has a full suite that passed, and none is running: fix forward or re-run the failed jobs, then run this again"
  fi
  if [ "$tries" -gt 0 ] && [ "$try" -ge "$tries" ]; then
    fail "CI on $sha is still running after $try looks: run this again once it has passed"
  fi
  sleep "$pause"
done
