#!/usr/bin/env bash
# The cell of two apps that begin with this version (PLAN.md), on one of the three
# machines, with the nodes already running under node.py: apps.py does all of it.
#
#   apps.sh RUN_DIR SECONDS EVERY KILLS
#
# From the environment: as run.sh, and KILL_KEY, the secrets key file of `kill/sealed`.
set -uo pipefail
run=$1 secs=$2 every=$3 kills=$4
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$run/logs" "$run/read"
cd "$run" || exit 2
say() { echo "$(date -u +%FT%TZ) $*" | tee -a run.log; }

. "$here/end.sh"
say "start: $secs s, a kill every $every s"
"$KILL_BIN" --version >> run.log; sha256sum "$KILL_BIN" >> run.log
ruled
python3 -I "$here/apps.py" --out "$PWD" --node "a=$KILL_A" --node "b=$KILL_B" --node "c=$KILL_C" --http "$KILL_HTTP" --ctl "$KILL_CTL" \
  --metrics "$KILL_METRICS" --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --key "$KILL_KEY" --seconds "$secs" --every "$every" --kills "$kills" > apps.log 2>&1
code=$?
kill "$rule"
[ $code = 0 ] || { say "apps.py ended with $code"; echo "apps.py ended with $code: $(tail -1 apps.log)" > stopped; }
say "done: apps_check.py needs events-[abc].jsonl and node-[abc].log here"
