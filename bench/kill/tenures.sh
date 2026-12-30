#!/usr/bin/env bash
# One cell of tenures.py (PLAN.md), on one of the three machines, with the nodes
# already running under node.py: the load with its deaths, stops and starts, then
# every read.
#
#   tenures.sh RUN_DIR SECONDS EVERY "900 kill a" "1860 kill b" ...
#
# From the environment: as run.sh.
set -uo pipefail
run=$1 secs=$2 every=$3; shift 3
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$run/logs" "$run/read"
cd "$run" || exit 2
say() { echo "$(date -u +%FT%TZ) $*" | tee -a run.log; }
ctl() { curl -fsS -m 70 -X POST "http://$1:$KILL_CTL/$2"; }
t=(); for x in "$KILL_A" "$KILL_B" "$KILL_C"; do t+=(--target "$x:$KILL_HTTP"); done
do=(); for x in "$@"; do do+=(--do "$x"); done

. "$here/end.sh"
say "start: $secs s: $*"
"$KILL_BIN" --version >> run.log; sha256sum "$KILL_BIN" >> run.log
ruled
python3 -I "$here/tenures.py" --out "$PWD" --node "a=$KILL_A" --node "b=$KILL_B" --node "c=$KILL_C" --http "$KILL_HTTP" --ctl "$KILL_CTL" \
  --metrics "$KILL_METRICS" --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --seconds "$secs" --every "$every" "${do[@]}" > tenures.log 2>&1
code=$?
[ $code = 0 ] || { say "tenures.py ended with $code"; echo "tenures.py ended with $code: $(tail -1 tenures.log)" > stopped; }
ending ledger=24 ledgerb=24 hledger=24 hledgerb=24 ledgerh=48
say "done: tenures_check.py needs events-[abc].jsonl and node-[abc].log here"
