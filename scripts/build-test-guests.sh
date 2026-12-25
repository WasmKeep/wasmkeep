#!/usr/bin/env bash
# Builds, ahead of the test run, every guest the server tests build at run
# time (build_guest in crates/wasmkeep-server/tests/support/guests.rs), and
# copies each component to <out dir>/<name>.wasm. CI's Linux test shards run
# it before `cargo nextest run`, with WASMKEEP_TEST_GUESTS naming that
# directory: build_guest then reads the component instead of running cargo.
#
#   scripts/build-test-guests.sh <out dir> [<name> ...]
#
# With names, only those guests are built (bench/run.sh builds the benches'
# own this way); a name not in the list below is an error.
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
# The list: every `build_guest("<dir>", "<name>")` written out in the server
# crate (its tests and its benches), the guests the jobs, workflows and
# sharded-kv tests name through format!, and the workflow bench's guest, named
# in a table, all listed below. bench/run.sh runs this script too, so no
# benchmark builds a guest while it is being timed. A guest that is in neither still builds the first
# time a test asks for it, as before.
set -euo pipefail
cd "$(dirname "$0")/.."

out=${1:?usage: scripts/build-test-guests.sh <out dir> [<name> ...]}
shift
mkdir -p "$out"
out=$(cd "$out" && pwd)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$PWD/target/test-guests-build}

server=crates/wasmkeep-server
# "<dir relative to the server crate> <name>", one per line.
pairs=$(
  {
    # A call may span lines.
    find "$server/src" "$server/tests" "$server/benches" -name '*.rs' -exec cat {} + | python3 -c '
import re, sys
for d, n in re.findall(r"build_guest\(\s*\"([^\"]+)\",\s*\"([^\"]+)\"", sys.stdin.read()):
    print(d, n)'
    # Named through format! in tests/jobs.rs, workflows.rs and sharded_kv.rs.
    for class in kv queue app; do echo "../../examples/jobs/$class jobs_$class"; done
    for class in orders ledger app; do echo "../../examples/workflows/$class workflows_$class"; done
    for class in kv directory operator app; do echo "../../examples/sharded-kv/$class sharded_kv_$class"; done
    # Named in a table in benches/workflow.rs.
    echo "tests/guests/wf-bench wf_bench"
  } | sort -u
)

# One component per name: two guests under one name would overwrite each other.
dupes=$(awk '{print $2}' <<<"$pairs" | sort | uniq -d)
[ -z "$dupes" ] || { echo "guests with the same name: $dupes" >&2; exit 1; }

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
  path=$server/$dir
  [ -f "$path/Cargo.toml" ] || { echo "no guest at $path ($name)" >&2; exit 1; }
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
