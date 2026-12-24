#!/usr/bin/env bash
# Proves that the checks can fail (KILL_TAMPER of run.sh, in a run of 360 s):
# near its end, one actor of each kind is restored to 20 s before, which takes
# away writes that were acknowledged since. Writes tampered.txt, the actors.
set -uo pipefail
sleep 310
t=$("$KILL_BIN" actor list --bucket "$KILL_BUCKET" kill/main t | grep -- '-7$')
for x in "kill/main t/$t" "kill/main ledger/a3" "kill/main room/durable-1" "kill/held ledgerh/a2"; do
  echo "== $x $(date -u +%T)"
  "$KILL_BIN" actor restore --app "${x% *}" "${x#* }" --bucket "$KILL_BUCKET" --at -20s --wait 40 && echo "${x#* }" >> tampered.txt
done
