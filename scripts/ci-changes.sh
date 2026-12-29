#!/usr/bin/env bash
# Says whether a CI run must run the code jobs: prints "code=true" or
# "code=false", then "advisories=run" or "advisories=skip", then "sdks=run" or
# "sdks=skip" (.github/workflows/ci.yml, job "changes").
#
#   scripts/ci-changes.sh <event> <base branch> [<base commit>]
#                                                   in the checkout CI made
#
# code=false only for a pull request, or a merge queue entry, whose every
# changed path is on the list below: documentation, benchmark result files
# and the kill test's two pages, the two release workflows and the CodeQL workflow with its configuration,
# which no code job reads. The "docs site" and "benchmark publication paths"
# jobs check those and always run. A pull request's change is its merge
# commit against the first parent; a merge queue entry's (`merge_group`,
# with the entry's base commit as the third argument) is HEAD against
# that base commit, so the entries queued ahead of it count too.
# Everything else answers code=true: another event, a pull request or entry
# into another branch than main (its base may hold code main never
# tested), a pull request checkout that is not a merge commit, an entry
# whose base commit is missing or no ancestor of HEAD, a diff that fails
# or is empty, and any path not on the list. A README
# beside code counts only if the base already has it: a new one may sit
# in a directory a build globs over or regenerates.
#
# A file read by a test or a build is code even under docs/: add it next to
# docs/reference/api.md.
#
# advisories=skip only for the same kind of pull request or entry (into
# main, a diff that worked and is not empty) whose changed paths
# hold no Cargo.lock and no deny.toml, at any depth: the cargo-deny job then
# leaves out its advisories check, which reads the advisory database and
# the lockfiles alone. Anything else, a doubt included, answers run.
#
# sdks=skip only for the same kind of pull request or entry, whose changed
# paths hold no SDK (sdks/, but for a README the base has), no shared vector
# file, no WIT and none of what the job "SDK unit tests" is made of: it then
# does not run. The Rust SDK's own tests are in the test shards.
set -uo pipefail

code=true
advisories=run
sdks=run
classify() {
  local from
  case "${1:-}" in
    pull_request)
      [ "${2:-}" = main ] || { echo "base '${2:-}' is not main: everything runs" >&2; return; }
      # A pull request is checked out as its merge into the base: the first
      # parent is the base, the second the change.
      git rev-parse -q --verify 'HEAD^2' >/dev/null \
        || { echo 'HEAD is not a merge commit: everything runs' >&2; return; }
      from='HEAD^1'
      ;;
    merge_group)
      [ "${2:-}" = main ] || { echo "base '${2:-}' is not main: everything runs" >&2; return; }
      # A merge queue entry is the pull request squashed on top of main and
      # of the entries ahead of it: compared with main at the entry's base,
      # the commit main has tested, so the entries ahead of it count too.
      [[ ${3:-} =~ ^[0-9a-f]{40}$ ]] || { echo "base commit '${3:-}' is no commit id: everything runs" >&2; return; }
      git rev-parse -q --verify "$3^{commit}" >/dev/null \
        || { echo "base commit $3 is not fetched: everything runs" >&2; return; }
      git merge-base --is-ancestor "$3" HEAD \
        || { echo "base commit $3 is not an ancestor of HEAD: everything runs" >&2; return; }
      from=$3
      ;;
    *) echo "event '${1:-}': everything runs" >&2; return ;;
  esac
  local files f
  # --no-renames: a file moved onto the list still shows the path it left.
  # quotePath: a path git has to quote matches nothing below, so it is code.
  files=$(git -c core.quotePath=true diff --no-renames --name-only "$from" HEAD) \
    || { echo 'git diff failed: everything runs' >&2; return; }
  [ -n "$files" ] || { echo 'no changed path: everything runs' >&2; return; }
  code=false
  advisories=skip
  sdks=skip
  while IFS= read -r f; do
    # Loose on purpose: a quoted path that holds either name runs them too.
    case "$f" in
      *Cargo.lock*|*deny.toml*) echo "advisories: $f" >&2; advisories=run ;;
    esac
    case "$f" in
      docs/reference/api.md) ;;   # compared with the WIT by a Rust test
      README.md|ROADMAP.md|CHANGELOG.md|CONTRIBUTING.md|CLAUDE.md) continue ;;
      docs/*.md|docs/book.toml) continue ;;
      bench/results/*) continue ;;
      # The pages of the kill test: only the job on publication paths reads them,
      # and it always runs.
      bench/kill/PLAN.md|bench/kill/README.md) continue ;;
      # The release workflows run on a tag or a published release only: no
      # job here executes them. ci.yml and the others stay code.
      .github/workflows/release.yml|.github/workflows/publish.yml) continue ;;
      # CodeQL runs on main, weekly and by hand, never on a pull request:
      # no job here reads its workflow or its configuration.
      .github/workflows/codeql.yml|.github/codeql/*) continue ;;
      deploy/*/README.md|sdks/*/README.md|examples/*/README.md)
        git cat-file -e "$from:$f" 2>/dev/null && continue ;;
    esac
    echo "code: $f" >&2
    code=true
    case "$f" in
      *sdks/*|*vectors*|*crates/wasmkeep-wit/wit/*|*scripts/requirements/*|.github/workflows/ci.yml|scripts/ci-changes.sh)
        echo "sdks: $f" >&2; sdks=run ;;
    esac
  done <<<"$files"
}
classify "$@"
echo "code=$code"
echo "advisories=$advisories"
echo "sdks=$sdks"
