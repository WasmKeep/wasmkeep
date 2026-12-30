#!/usr/bin/env bash
# One kill test (bench/kill/README.md), on one of the three machines, with the
# nodes already running under node.py: the soak harness with its kills, the
# extra load beside it, then every read and the verdict.
#
#   run.sh RUN_DIR SECONDS KILL_EVERY KILLS_WANTED
#
# From the environment: KILL_A, KILL_B, KILL_C (each node's address), KILL_HTTP,
# KILL_METRICS and KILL_CTL (their ports: public, metrics, node.py's), KILL_BIN
# (the wasmkeep under test), KILL_BUCKET (s3://BUCKET/PREFIX), KILL_TOOLS (a
# directory with ledgerload and soak, the compiled harness) and AWS_*.
# KILL_UPGRADE is the version of KILL_BIN when the nodes began with an earlier one
# (node.py --later): upgrade.sh finalizes it once each node has been killed once.
# KILL_TAMPER names a command run in the middle of the run, to prove that the
# checks can fail.
set -uo pipefail
run=$1 secs=$2 every=$3 wanted=$4
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$run/logs" "$run/soak" "$run/read"
cd "$run" || exit 2
targets="$KILL_A:$KILL_HTTP $KILL_B:$KILL_HTTP $KILL_C:$KILL_HTTP"
say() { echo "$(date -u +%FT%TZ) $*" | tee -a run.log; }
ctl() { curl -fsS -m 70 -X POST "http://$1:$KILL_CTL/$2"; }
t=() h=()
for x in $targets; do t+=(--target "$x"); h+=(--target "http://$x"); done

. "$here/end.sh"
say "start: $secs s, a kill every $every s"
"$KILL_BIN" --version >> run.log; sha256sum "$KILL_BIN" "$KILL_TOOLS/ledgerload" "$KILL_TOOLS/soak" >> run.log
python3 -I "$here/collect.py" owners --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --every 30 --out owners.jsonl & owners=$!
ruled
load=()
for c in ledger ledgerb ledgerh; do
  host=t; [ $c = ledgerh ] && host=held
  "$KILL_TOOLS/ledgerload" run "${h[@]}" --host $host --path actor/$c --actors 10 --rate 0.5 \
    --duration "$secs" --give-up-secs 120 --gen g --log logs/$c.log & load+=($!)
  python3 -I "$here/extra.py" tokens "${t[@]}" --host $host --class $c --actors 4 --rate 3 \
    --duration "$secs" --log logs/tokens-$c.log & load+=($!)
done
# Actors that are only read after their first writes: a node that has one and dies wrote nothing of it.
for c in ledger ledgerh; do
  host=t; [ $c = ledgerh ] && host=held
  python3 -I "$here/extra.py" reads "${t[@]}" --host $host --class $c --actors 6 --rate 0.2 \
    --duration "$secs" --log logs/reads-$c.log & load+=($!)
done
python3 -I "$here/extra.py" rooms "${t[@]}" --host t --rooms 4 --clients 3 --rate 1 \
  --duration "$secs" --log logs/rooms.log & load+=($!)
[ -z "${KILL_UPGRADE:-}" ] || { bash "$here/upgrade.sh" "$KILL_UPGRADE" $((every * 6)) > upgrade.log 2>&1 & load+=($!); }
[ -z "${KILL_TAMPER:-}" ] || { bash -c "$KILL_TAMPER" > tamper.log 2>&1 & load+=($!); }

export WASMKEEP_SOAK_SECS=$secs WASMKEEP_SOAK_KILL_EVERY=$every WASMKEEP_SOAK_DIR=$run/soak
export WASMKEEP_SOAK_NODES="a=$KILL_A:$KILL_HTTP,b=$KILL_B:$KILL_HTTP,c=$KILL_C:$KILL_HTTP"
export WASMKEEP_SOAK_METRICS="a=$KILL_A:$KILL_METRICS,b=$KILL_B:$KILL_METRICS,c=$KILL_C:$KILL_METRICS"
address="case {id} in a) n=$KILL_A;; b) n=$KILL_B;; c) n=$KILL_C;; esac"
export WASMKEEP_SOAK_KILL="$address; curl -fsS -m 70 -X POST http://\$n:$KILL_CTL/kill"
export WASMKEEP_SOAK_START="$address; curl -fsS -m 70 -X POST http://\$n:$KILL_CTL/start"
# The time to be writable again is reported, not judged (the gates).
export WASMKEEP_SOAK_FAILOVER_P99_SECS=${WASMKEEP_SOAK_FAILOVER_P99_SECS:-120}
"$KILL_TOOLS/soak" --exact three_nodes_against_a_real_bucket --nocapture > soak.log 2>&1
echo "soak-exit=$?" >> soak.log
say "harness ended: $(tail -1 soak.log)"
bad=0
for p in "${load[@]}"; do wait "$p" || bad=1; done
kill "$owners"
[ $bad = 0 ] || { say "a load generator failed"; echo "a load generator failed" > stopped; }

ending ledger=10 ledgerb=10 ledgerh=10
say "done: check.py needs events-a.jsonl, events-b.jsonl and events-c.jsonl here (--kills $wanted)"
