#!/usr/bin/env bash
# Long random histories of a sharded map and its restores, on the Rust SDK's
# model (crates/wasmkeep-sdk/src/shard/model_incarnation.rs, model_several.rs):
# far more than the suite runs, from a first seed of your choice. Nightly CI
# gives each night a range that no night before it had.
#
#   scripts/shard-histories.sh [FIRST_SEED]
#
# Four processes, about 45 minutes in all on a hosted runner. A failure names
# its seed. To run that seed alone, with the test named beside it:
#
#   WASMKEEP_SHARD_FROM=SEED WASMKEEP_SHARD_SEEDS=1 \
#     cargo nextest run -p wasmkeep-sdk --all-features TEST
#
# WASMKEEP_HISTORIES_PERCENT runs less, or more (default 100), and
# WASMKEEP_HISTORIES_MINUTES bounds each process (default 75).
set -euo pipefail
cd "$(dirname "$0")/.."

first=${1:-0}
percent=${WASMKEEP_HISTORIES_PERCENT:-100}
minutes=${WASMKEEP_HISTORIES_MINUTES:-75}
for n in "$first" "$percent" "$minutes"; do
  [[ $n =~ ^(0|[1-9][0-9]{0,11})$ ]] || { echo "not a number: $n" >&2; exit 2; }
done

# The test binary itself: nextest ends any test after two minutes.
binary=$(cargo nextest list -p wasmkeep-sdk --lib --all-features --release --locked \
  --message-format json |
  python3 -I -c 'import json, sys
print(json.load(sys.stdin)["rust-suites"]["wasmkeep-sdk"]["binary-path"])')
logs=$(mktemp -d)
trap 'rm -rf "$logs"' EXIT

# part NAME FROM SEEDS TEST: one test over a range of seeds, into its log.
part() {
  local name=$1 from=$2 seeds=$(($3 * percent / 100)) test=$4
  ((seeds > 0)) || seeds=1
  local range="seeds $from to $((from + seeds - 1))"
  echo "$name: $range"
  local log="$logs/$name" code=0
  WASMKEEP_SHARD_FROM=$from WASMKEEP_SHARD_SEEDS=$seeds timeout "${minutes}m" \
    "$binary" --exact "shard::model::restored_sources::$test" --nocapture >"$log" 2>&1 ||
    code=$?
  # A test renamed runs nothing, and passes.
  if ((code == 0)) && grep -q '^test result: ok. 1 passed' "$log"; then
    echo "$name: passed, $range"
    return 0
  fi
  local why="failed"
  ((code != 0)) || why="ran no test (renamed?)"
  ((code != 124)) || why="did not end in $minutes minutes"
  local seed
  seed=$(grep -a -m1 -oE '^the history is seed [0-9]+' "$log" | grep -oE 'seed [0-9]+$' || true)
  {
    echo "::error title=shard histories::$name $why${seed:+ at $seed}, $range, $test"
    # The panic says what, and of which seed; the history follows it.
    grep -a -m1 -A60 'panicked at' "$log" | cut -c1-2000 || tail -n 20 "$log" | cut -c1-2000
  } >&2
  return 1
}

no_hold=restores_with_no_hold_cost_no_row_and_end
advice=the_advice_followed_to_the_letter_ends
several=several::several_actors_put_back_under_one_hold_lose_nothing

# 100,000 histories with no hold (6 kinds of each seed), the advice followed
# from 10,010 moments (7 kinds), and 5,000 restores of several actors.
echo "shard histories from seed $first ($(git rev-parse --short HEAD))"
pids=()
for n in 0 1 2; do
  part "no-hold-$n" $((first + n * 5567)) 5567 "$no_hold" &
  pids+=($!)
done
{
  code=0
  part advice "$first" 1430 "$advice" || code=1
  part several "$first" 5000 "$several" || code=1
  exit "$code"
} &
pids+=($!)

failed=0
for pid in "${pids[@]}"; do
  wait "$pid" || failed=1
done
if ((failed)); then
  echo "shard histories: FAILED. Again: scripts/shard-histories.sh $first" >&2
fi
exit "$failed"
