#!/usr/bin/env bash
# Builds, ahead of the test run, the guests that the slowest server tests
# build at run time (crates/wasmkeep-server/tests/support/guests.rs). CI's
# Linux test shards run it before `cargo nextest run`.
#
# Each guest is a Cargo workspace of its own, built in release with LTO into
# its own target directory. A test that finds it cold builds it inside its
# own time limit: the jobs, workflows and sharded-kv tests build three each,
# one after the other. In a shard, those binaries run together at the end,
# each test's cargo competing with the others for four vCPUs; one guest took
# 31 to 55 s there (about 25 s in the unsharded run), and the third was
# still compiling when the test was ended at two minutes. Built here, the
# test's cargo only checks that the guest is fresh.
#
# The command is the one guests.rs runs (`-j` aside, which leaves the build
# the same), with the same environment (RUSTFLAGS included): anything else
# and the test's cargo builds the guest again. Two guests are built at a
# time, each with the default number of jobs, so one guest's single-threaded
# LTO step overlaps the other's compiling.
#
# The list is the guests of the tests that ran past a minute at the end of
# the shards (jobs, workflows, sharded_kv, room_cluster, room_edge,
# typed_client), and the test actor that most server tests share. Another
# guest still builds the first time a test asks for it.
set -euo pipefail
cd "$(dirname "$0")/.."

guests=(
  examples/jobs/kv
  examples/jobs/queue
  examples/jobs/app
  examples/workflows/orders
  examples/workflows/ledger
  examples/workflows/app
  examples/sharded-kv/kv
  examples/sharded-kv/directory
  examples/sharded-kv/app
  crates/wasmkeep-server/tests/guests/room-scaling
  crates/wasmkeep-server/tests/guests/room-scaling-front
  crates/wasmkeep-server/tests/guests/test-actor
  crates/wasmkeep-sdk/tests/room-edge-guest
  crates/wasmkeep-sdk/tests/client-guest
)

for dir in "${guests[@]}"; do
  [ -f "$dir/Cargo.toml" ] || { echo "no guest at $dir (scripts/build-test-guests.sh)" >&2; exit 1; }
done

# shellcheck disable=SC2016 # "$1" expands in the shell xargs starts
printf '%s\0' "${guests[@]}" | xargs -0 -P 2 -I{} sh -c \
  'cd "$1" && cargo build --release --locked --target wasm32-wasip2 --quiet && echo "built $1"' sh {}
