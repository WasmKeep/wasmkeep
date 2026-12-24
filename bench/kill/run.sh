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

say "start: $secs s, a kill every $every s"
"$KILL_BIN" --version >> run.log; sha256sum "$KILL_BIN" "$KILL_TOOLS/ledgerload" "$KILL_TOOLS/soak" >> run.log
python3 -I "$here/collect.py" owners --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --every 30 --out owners.jsonl & owners=$!
load=()
for c in ledger ledgerb ledgerh; do
  host=t; [ $c = ledgerh ] && host=held
  "$KILL_TOOLS/ledgerload" run "${h[@]}" --host $host --path actor/$c --actors 10 --rate 0.5 \
    --duration "$secs" --give-up-secs 120 --gen g --log logs/$c.log & load+=($!)
  python3 -I "$here/extra.py" tokens "${t[@]}" --host $host --class $c --actors 4 --rate 3 \
    --duration "$secs" --log logs/tokens-$c.log & load+=($!)
done
python3 -I "$here/extra.py" rooms "${t[@]}" --host t --rooms 4 --clients 3 --rate 1 \
  --duration "$secs" --log logs/rooms.log & load+=($!)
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

say "reading the bucket at once"
python3 -I "$here/collect.py" bucket --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --out read/bucket1 2>> run.log || say "bucket1: some actors not read"
say "reading the nodes"
python3 -I "$here/collect.py" nodes "${t[@]}" --actors read/bucket1/actors.json --out read/nodes 2>> run.log || say "nodes: some actors not read"
for n in "$KILL_A" "$KILL_B" "$KILL_C"; do say "$(ctl "$n" stop)"; done
say "reading the bucket with every node stopped"
python3 -I "$here/collect.py" bucket --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --out read/bucket2 2>> run.log || say "bucket2: some actors not read"
"$KILL_BIN" cluster verify --deep --bucket "$KILL_BUCKET" > verify.log 2>&1
echo "verify-exit=$?" >> verify.log
say "done: check.py needs events-a.jsonl, events-b.jsonl and events-c.jsonl here (--kills $wanted)"
