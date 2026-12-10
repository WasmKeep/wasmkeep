#!/usr/bin/env bash
# Says whether a CI run must run the code jobs: prints "code=true" or
# "code=false", then "advisories=run" or "advisories=skip"
# (.github/workflows/ci.yml, job "changes").
#
#   scripts/ci-changes.sh <event> <base branch>      in the checkout CI made
#
# code=false only for a pull request whose every changed path is on the
# list below: documentation, benchmark result files, the two release
# workflows and the CodeQL workflow with its configuration, which no code
# job reads. The "docs site" and "benchmark publication paths" jobs check those
# and always run. Everything else answers code=true: another event, a
# pull request into another branch than main (its base may hold code main
# never tested), a checkout that is not a pull request's merge commit, a
# diff that fails or is empty, and any path not on the list. A README
# beside code counts only if the base already has it: a new one may sit
# in a directory a build globs over or regenerates.
#
# A file read by a test or a build is code even under docs/: add it next to
# docs/reference/api.md.
#
# advisories=skip only for the same kind of pull request (into main, a
# merge commit, a diff that worked and is not empty) whose changed paths
# hold no Cargo.lock and no deny.toml, at any depth: the cargo-deny job then
# leaves out its advisories check, which reads the advisory database and
# the lockfiles alone. Anything else, a doubt included, answers run.
set -uo pipefail

code=true
advisories=run
classify() {
  [ "${1:-}" = pull_request ] || { echo "event '${1:-}': everything runs" >&2; return; }
  [ "${2:-}" = main ] || { echo "base '${2:-}' is not main: everything runs" >&2; return; }
  # A pull request is checked out as its merge into the base: the first
  # parent is the base, the second the change.
  git rev-parse -q --verify 'HEAD^2' >/dev/null \
    || { echo 'HEAD is not a merge commit: everything runs' >&2; return; }
  local files f
  # --no-renames: a file moved onto the list still shows the path it left.
  # quotePath: a path git has to quote matches nothing below, so it is code.
  files=$(git -c core.quotePath=true diff --no-renames --name-only 'HEAD^1' HEAD) \
    || { echo 'git diff failed: everything runs' >&2; return; }
  [ -n "$files" ] || { echo 'no changed path: everything runs' >&2; return; }
  code=false
  advisories=skip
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
      # The release workflows run on a tag or a published release only: no
      # job here executes them. ci.yml and the others stay code.
      .github/workflows/release.yml|.github/workflows/publish.yml) continue ;;
      # CodeQL runs on main, weekly and by hand, never on a pull request:
      # no job here reads its workflow or its configuration.
      .github/workflows/codeql.yml|.github/codeql/*) continue ;;
      deploy/*/README.md|sdks/*/README.md|examples/*/README.md)
        git cat-file -e "HEAD^1:$f" 2>/dev/null && continue ;;
    esac
    echo "code: $f" >&2
    code=true
  done <<<"$files"
}
classify "$@"
echo "code=$code"
echo "advisories=$advisories"
