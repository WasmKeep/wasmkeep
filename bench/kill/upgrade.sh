#!/usr/bin/env bash
# The upgrade in the middle of many deaths (run.sh, KILL_UPGRADE): the nodes began with
# an earlier version and each comes back as VERSION after its first death. Once all three
# run it, both apps are finalized, the load going on, and an app whose records carry no
# head is switched (docs/operate/upgrading.md). Its last line is `upgraded` then.
#
#   upgrade.sh VERSION SECONDS     from the environment, as run.sh
set -uo pipefail
version=$1 until=$((SECONDS + $2))
say() { echo "$(date -u +%FT%TZ) $*"; }
of() { curl -s -m 5 "http://$1:$KILL_METRICS/metrics" | sed -n 's/^wasmkeep_info{.*version="\([^"+]*\).*/\1/p' | head -1; }
seen=""
while true; do
  now="a=$(of "$KILL_A") b=$(of "$KILL_B") c=$(of "$KILL_C")"
  [ "$now" = "$seen" ] || say "versions: $now"
  seen=$now
  [ "$now" != "a=$version b=$version c=$version" ] || break
  [ $SECONDS -lt $until ] || { say "not all on $version in time"; exit 1; }
  sleep 1
done
for app in kill/main kill/held; do
  while true; do
    out=$("$KILL_BIN" cluster upgrade finalize --app $app --bucket "$KILL_BUCKET" --yes 2>&1) && break
    # Refused while a node is down, or still seen as the version before.
    say "$app: not yet: $(tail -1 <<< "$out" | cut -c1-200)"
    [ $SECONDS -lt $until ] || { say "$app was never finalized"; exit 1; }
    sleep 5
  done
  say "$app: $(tail -1 <<< "$out" | cut -c1-200)"
done
for app in kill/main kill/held; do
  while true; do
    out=$("$KILL_BIN" app format --enable --app $app --bucket "$KILL_BUCKET" 2>&1) &&
      [[ $out != *"not every node has followed"* ]] && break
    # It names the nodes that are not through yet: it is run again to look.
    say "$app: not switched yet: $(tail -1 <<< "$out" | cut -c1-300)"
    [ $SECONDS -lt $until ] || { say "$app was never switched"; exit 1; }
    sleep 5
  done
  say "$app: $(tail -1 <<< "$out" | cut -c1-300)"
done
echo upgraded
