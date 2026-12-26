#!/usr/bin/env bash
# Builds, ahead of the test run, the guests that the tests build at run time
# (build_guest in crates/wasmkeep-server/tests/support/guests.rs, and
# support/prebuilt.rs beside it), and copies each component to
# <out dir>/<name>.wasm. CI runs it before `cargo nextest run`, with
# WASMKEEP_TEST_GUESTS naming that directory: the tests then read the component
# instead of running cargo.
#
#   scripts/build-test-guests.sh <out dir> [<name> ...]
#   scripts/build-test-guests.sh <out dir> --for <path> ...
#
# With names, only those guests are built (bench/run.sh builds the benches'
# own this way); with --for, only those that these test files or folders name.
# scripts/test-guests.py makes the list. A name that is not in it is an error.
#
# Why: each guest is a Cargo workspace of its own, built in release with LTO.
# A test that finds its guest cold builds it inside its own time limit, and
# the jobs, workflows and sharded-kv tests build three or four each, one after the
# other. In a shard, those binaries run together at the end, each test's
# cargo competing with the others for four vCPUs: one guest took 31 to 55 s
# there (about 25 s in the unsharded run), and the third was still
# compiling when the test was ended at two minutes.
#
# The command is build_guest's (`-j` aside), with the same environment
# (RUSTFLAGS included). Here the guests share one target directory
# (CARGO_TARGET_DIR, default target/test-guests-build), so the dependencies
# they have in common are compiled once.
#
set -euo pipefail
cd "$(dirname "$0")/.."

out=${1:?usage: scripts/build-test-guests.sh <out dir> [<name> ... | --for <path> ...]}
shift
mkdir -p "$out"
out=$(cd "$out" && pwd)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$PWD/target/test-guests-build}

# "<dir> <name>", one per line.
if [ "${1:-}" = --for ]; then
  shift
  [ $# -gt 0 ] || { echo "--for needs a path" >&2; exit 2; }
  pairs=$(python3 -I scripts/test-guests.py "$@")
  set --
else
  pairs=$(python3 -I scripts/test-guests.py)
fi

if [ $# -gt 0 ]; then
  for want in "$@"; do
    awk -v n="$want" '$2 == n { found = 1 } END { exit !found }' <<<"$pairs" \
      || { echo "no guest named $want" >&2; exit 1; }
  done
  pairs=$(awk 'NR == FNR { want[$1] = 1; next } $2 in want' <(printf '%s\n' "$@") <(printf '%s\n' "$pairs"))
fi

count=0
start=$SECONDS
while read -r dir name; do
  path=$dir
  artifact=$(
    cd "$path" && cargo build --release --locked --target wasm32-wasip2 \
      --message-format=json-render-diagnostics \
      | jq -r --arg name "$name" \
        'select(.reason == "compiler-artifact" and .target.name == $name)
         | .filenames[] | select(endswith(".wasm"))' \
      | tail -n 1
  )
  [ -n "$artifact" ] || { echo "cargo reported no component for $path ($name)" >&2; exit 1; }
  cp "$artifact" "$out/$name.wasm"
  count=$((count + 1))
  echo "built $name ($path) at $((SECONDS - start)) s"
done <<<"$pairs"
echo "$count guests in $out, in $((SECONDS - start)) s"
