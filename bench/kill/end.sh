# What the ownership records say, all through a cell (rule.py): `ruled` begins it, and the end of a cell ends it.
ruled() {
  if ! declare -p controls &>/dev/null; then
    controls=("$KILL_A" "$KILL_B" "$KILL_C")
    metrics=(--target "$KILL_A:$KILL_METRICS" --target "$KILL_B:$KILL_METRICS" --target "$KILL_C:$KILL_METRICS")
  fi
  python3 -I "$here/rule.py" "${metrics[@]}" \
    --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --out rule.jsonl 2>> run.log & rule=$!
}

# The end of every cell (PLAN.md), sourced by run.sh and tenures.sh after the load:
# the bucket at once, every actor through each node, one more write to each ledger
# through each node, the nodes stopped, the bucket again and `cluster verify --deep`.
#
#   ending CLASS=ACTORS ...
ending() {
  local pair c host n
  say "reading the bucket at once"
  python3 -I "$here/collect.py" bucket --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --out read/bucket1 2>> run.log || say "bucket1: some actors not read"
  say "reading the nodes"
  python3 -I "$here/collect.py" nodes "${t[@]}" --actors read/bucket1/actors.json --out read/nodes 2>> run.log || say "nodes: some actors not read"
  say "one more write to each ledger through each node"
  for pair in "$@"; do
    c=${pair%=*}; host=held; case $c in ledger|ledgerb) host=t;; esac
    python3 -I "$here/extra.py" last "${t[@]}" --host $host --class "$c" --actors "${pair#*=}" --log "logs/last-$c.log" || say "$c: some last writes not acknowledged"
  done
  # The tamper of a dry run: the verdict must then be FAIL.
  [ -z "${KILL_TAMPER_END:-}" ] || bash -c "$KILL_TAMPER_END" >> run.log 2>&1
  # SIGTERM asks for one last sample while the nodes are still serving.
  if ! kill "$rule" || ! wait "$rule"; then echo "final look failed" >> stopped; fi
  for n in "${controls[@]}"; do say "$(ctl "$n" stop)"; done
  say "reading the bucket with every node stopped"
  python3 -I "$here/collect.py" bucket --binary "$KILL_BIN" --bucket "$KILL_BUCKET" --out read/bucket2 2>> run.log || say "bucket2: some actors not read"
  "$KILL_BIN" cluster verify --deep --bucket "$KILL_BUCKET" > verify.log 2>&1
  echo "verify-exit=$?" >> verify.log
}
