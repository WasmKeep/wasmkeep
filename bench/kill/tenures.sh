#!/usr/bin/env bash
# Nodes already running under node.py. Environment as run.sh, or KILL_NODES (README.md).
#
#   tenures.sh RUN_DIR SECONDS EVERY "900 kill a" "1860 kill b" ...
#   tenures.sh RUN_DIR --unused SECONDS EVERY "900 kill a" ...   and unused.py beside it
#   tenures.sh RUN_DIR six [--short]
set -uo pipefail
run=$1
here=$(cd "$(dirname "$0")" && pwd)
ids=abc unused=
if [[ ${2:-} == --unused ]]; then unused=1; set -- "$1" "${@:3}"; fi
ledgers=(ledger=24 ledgerb=24 hledger=24 hledgerb=24 ledgerh=48)
if [[ $2 == six ]]; then
  ids=abcdef
  ledgers=(ledger=6 ledgerb=6 hledger=6 hledgerb=6 ledgerh=48)
  case ${3:-} in
    '') set -- "$run" 1320 360 "600 kill a 60" "960 kill cd 60";;
    --short) set -- "$run" 195 75 "35 kill a 40" "110 kill cd 40";;
    *) exit 2;;
  esac
fi
secs=$2 every=$3; shift 3
nodes=() t=() metrics=() controls=()
if [[ -z ${KILL_NODES:-} ]]; then
  [[ $ids == abc ]] || { echo "six needs KILL_NODES" >&2; exit 2; }
  ports=$KILL_HTTP:$KILL_CTL:$KILL_METRICS
  KILL_NODES="a=$KILL_A:$ports b=$KILL_B:$ports c=$KILL_C:$ports"
fi
# collect.py and extra.py name the targets in letter order.
read -ra specs <<< "${KILL_NODES//$'\n'/ }"
declare -A seen
got=
while read -r spec; do
  [[ $spec =~ ^[a-z]=[a-zA-Z0-9._-]+:[0-9]+:[0-9]+:[0-9]+$ ]] || { echo "expected ID=ADDR:HTTP:CTL:METRICS" >&2; exit 2; }
  got+=${spec%%=*}
  IFS=: read -r addr http ctl_port port <<< "${spec#*=}"
  for p in "$http" "$ctl_port" "$port"; do
    (( 10#$p > 0 && 10#$p <= 65535 )) && [[ -z ${seen[$addr:$p]:-} ]] || { echo "invalid or repeated endpoint" >&2; exit 2; }
    seen[$addr:$p]=1
  done
  nodes+=(--node "$spec")
  t+=(--target "$addr:$http")
  controls+=("$addr:$ctl_port")
  metrics+=(--target "$addr:$port")
done < <(printf '%s\n' "${specs[@]}" | sort)
[[ $got == "$ids" ]] || { echo "expected nodes $ids" >&2; exit 2; }
mkdir -p "$run/logs" "$run/read"
cd "$run" || exit 2
say() { echo "$(date -u +%FT%TZ) $*" | tee -a run.log; }
ctl() { curl -fsS -m 70 -X POST "http://$1/$2"; }
do=(); for x in "$@"; do do+=(--do "$x"); done

. "$here/end.sh"
say "start: $secs s: $*"
"$KILL_BIN" --version >> run.log; sha256sum "$KILL_BIN" >> run.log
ruled
[[ -z $unused ]] || { python3 -I "$here/unused.py" load --out "$PWD" "${nodes[@]}" 2>> run.log & unused=$!; }
python3 -I "$here/tenures.py" --out "$PWD" "${nodes[@]}" --binary "$KILL_BIN" --bucket "$KILL_BUCKET" \
  --seconds "$secs" --every "$every" "${do[@]}" > tenures.log 2>&1
code=$?
[ $code = 0 ] || { say "tenures.py ended with $code"; echo "tenures.py ended with $code: $(tail -1 tenures.log)" > stopped; }
if [[ -n $unused ]] && ! { kill "$unused" && wait "$unused"; }; then echo "unused.py failed" >> stopped; fi
ending "${ledgers[@]}"
say "done: tenures_check.py needs events-[$ids].jsonl and node-[$ids].log here"
