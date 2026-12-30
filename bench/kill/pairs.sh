#!/usr/bin/env bash
# The cell "a node and its witness" (PLAN.md), on one of the three machines, with the
# nodes already running under node.py (with --data): the rounds of pairs.py, then the
# end that every cell has.
#
#   pairs.sh RUN_DIR FIRST ROUNDS
#
# From the environment: as run.sh, and for rounds `hung` KILL_RELAY, the control port of
# uploads.py on each machine. pairs_check.py judges the rounds.
set -uo pipefail
run=$1 first=$2 rounds=$3
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$run/logs" "$run/read"
cd "$run" || exit 2
say() { echo "$(date -u +%FT%TZ) $*" | tee -a run.log; }
ctl() { curl -fsS -m 70 -X POST "http://$1:$KILL_CTL/$2"; }
t=(); for x in "$KILL_A" "$KILL_B" "$KILL_C"; do t+=(--target "$x:$KILL_HTTP"); done

. "$here/end.sh"
say "start: rounds $first and on: $rounds"
"$KILL_BIN" --version >> run.log; sha256sum "$KILL_BIN" >> run.log
ruled
python3 -I "$here/pairs.py" --out "$PWD" --node "a=$KILL_A" --node "b=$KILL_B" --node "c=$KILL_C" --http "$KILL_HTTP" --ctl "$KILL_CTL" \
  --metrics "$KILL_METRICS" --binary "$KILL_BIN" --bucket "$KILL_BUCKET" ${KILL_RELAY:+--relay "$KILL_RELAY"} --first "$first" --rounds "$rounds" >> pairs.log 2>&1
code=$?
[ $code = 0 ] || { say "pairs.py ended with $code"; echo "pairs.py ended with $code: $(tail -1 pairs.log)" > stopped; }
# Each round wrote to every one of its actors after its ending: no last writes here.
ending
say "done: pairs_check.py for the rounds; every actor read: $(find read/bucket2 read/nodes -name '*.error' | wc -l) could not be"
