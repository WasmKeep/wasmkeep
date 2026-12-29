#!/usr/bin/env bash
# Offline check for ADR 0062. Build job_target with scripts/build-test-guests.sh.
# Use a CLI built as 0.26.0 (see scripts/mixed-version.sh) and a cached release.
# bash scripts/mixed-version/scheduled-jobs.sh NEW_CLI JOB_TARGET_WASM [OLD_ARCHIVE]
set -euo pipefail
cd "$(dirname "$0")/../.."
new=${1:?new CLI}
guest=${2:?job_target.wasm}
asset=wasmkeep-0.25.0-x86_64-unknown-linux-gnu
archive=${3:-target/mixed-version/cache/v0.25.0/$asset.tar.gz}
pin=$(sed -n 's/^  \[v0\.25\.0\]=//p' scripts/mixed-version.sh)
printf '%s  %s\n' "$pin" "$archive" | sha256sum -c -
dir=$(mktemp -d)
tar -xzf "$archive" -C "$dir" "$asset/wasmkeep"
old=$dir/$asset/wasmkeep
"$old" --version
"$new" --version
cp "$guest" "$dir/target.wasm"
declare -A pid
cleanup() {
  local rc=$? p
  for p in "${pid[@]}"; do kill "$p" 2>/dev/null || true; done
  wait || true
  if ((rc)); then echo "Logs in $dir" >&2; else rm -rf "$dir"; fi
}
trap cleanup EXIT
base=${MIXED_VERSION_PORT_BASE:-18100}
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:$base AWS_ALLOW_HTTP=true
moto_server -H 127.0.0.1 -p "$base" >"$dir/moto.log" 2>&1 &
pid[moto]=$!
app=default/reports
bucket=s3://scheduled-jobs
args=(--bucket "$bucket" --app "$app")
until_ok() {
  local end=$((SECONDS + $1))
  shift
  until "$@"; do
    if ((SECONDS >= end)); then echo "Timed out waiting for $*" >&2; return 1; fi
    sleep 0.3
  done
}
get() { curl -fs --max-time 3 "$1"; }
until_ok 15 get "$AWS_ENDPOINT/moto-api/" >/dev/null
kill -0 "${pid[moto]}"
curl -fs -X PUT -H 'Content-Length: 0' "$AWS_ENDPOINT/scheduled-jobs" >/dev/null

start() {
  local id=$1 bin=$2 port=$((base + $3))
  local url=http://127.0.0.1:$port
  mkdir -p "$dir/$id/data" "$dir/$id/cache"
  chmod 700 "$dir/$id" "$dir/$id/data" "$dir/$id/cache"
  "$bin" serve "${args[@]}" --node-id "$id" --data-dir "$dir/$id/data" \
    --cache-dir "$dir/$id/cache" --listen "127.0.0.1:$port" --advertise "$url" \
    --cluster-listen "127.0.0.1:$((port+10))" --cluster-advertise "https://127.0.0.1:$((port+10))" \
    >>"$dir/$id.log" 2>&1 &
  pid[$id]=$!
  until_ok 60 get "$url/_wasmkeep/ready" >/dev/null
  kill -0 "${pid[$id]}"
}
project=$dir/wasmkeep.toml
cat >"$project" <<'PROJECT'
[app]
tenant = "default"
name = "reports"
[classes.probe]
component = "target.wasm"
access = "open"
[classes.worker]
component = "target.wasm"
access = "internal"
PROJECT
deploy() { "$new" deploy --yes --no-build --project "$project" --bucket "$bucket"; }
"$old" deploy --no-project "${args[@]}" --actor "initial=$guest" --yes
start a "$old" 1
start b "$new" 2
deploy
probe() { [[ $(get "http://127.0.0.1:$((base+$1))/actor/probe/$1/calls") == '[]' ]]; }
for n in 1 2; do until_ok 45 probe "$n"; done
echo "Both releases serve the new class"
cat >>"$project" <<'PROJECT'
[jobs.digest]
cron = "*/2 * * * *"
actor = "worker/main"
path = "/hold-manual"
attempts = 1
timeout_seconds = 20
PROJECT
if deploy >"$dir/refused" 2>&1; then echo 'Mixed deploy accepted' >&2; exit 1; fi
grep -F 'wasmkeep-manifest 11 needs every node at 0.26' "$dir/refused"
for n in 1 2; do probe "$n"; done
kill -TERM "${pid[a]}"
wait "${pid[a]}"
unset 'pid[a]'
start a "$new" 1
"$new" cluster upgrade finalize "${args[@]}" --yes
deploy
echo "Finalized deploy accepted"

job() { "$new" app jobs "$1" digest "${args[@]}" --json "${@:2}"; }
sql() { "$new" actor sql "$app" "$1" "$2" --bucket "$bucket" --format tsv 2>>"$dir/sql.log" | tail -1; }
owner() { "$new" actor where _jobs/digest "${args[@]}" --json | jq -er '.[0].owner'; }
# Leave enough time for the lease to expire and the timeout to be visible.
ready() {
  job show >"$dir/show" && jq -e --argjson now "$(date +%s%3N)" \
    '.job.active == null and .job.wake_ms > $now + 60000' "$dir/show" >/dev/null
}
until_ok 150 ready
job run --request-id cut >"$dir/run"
run=$(jq -er '.job.active.run_id' "$dir/run")
next=$(jq -er '.job.next_ms' "$dir/run")
victim=$(owner)
[[ $victim == a || $victim == b ]]
entered() { [[ $(sql worker/main "SELECT count(*) FROM calls WHERE json_extract(body,'$.run_id')='$1'") == 1 ]]; }
until_ok 12 entered "$run"
# An acknowledged target write and a still unanswered start, both in the bucket.
deadline=$(sql _jobs/digest 'SELECT wake_ms FROM scheduler WHERE started_ms IS NOT NULL')
[[ $deadline =~ ^[0-9]+$ && $deadline -gt $(date +%s%3N) ]]
kill -KILL "${pid[$victim]}"
wait "${pid[$victim]}" || [[ $? == 137 ]]
unset 'pid[$victim]'
echo "Killed scheduler owner $victim while $run was in the target"
ended() { [[ $(sql _jobs/digest "SELECT last_finished_ms FROM scheduler WHERE last_kind='timeout' AND last_failed=1") == "$deadline" ]]; }
until_ok 80 ended
job show >"$dir/end"
jq -e --arg run "$run" --argjson deadline "$deadline" --argjson next "$next" '
  .job.active == null and .job.next_ms == $next and
  (.job.last | .kind == "timeout" and .finished_ms == $deadline and .failed and
    .run.run_id == $run and .run.manual and .run.attempt == 1)' "$dir/end"
survivor=$(owner)
[[ $survivor != "$victim" && ( $survivor == a || $survivor == b ) ]]
finished() { [[ $(sql _jobs/digest "SELECT last_kind FROM scheduler WHERE last_finished_ms > $deadline") == success ]]; }
until_ok 210 finished
job show >"$dir/finish"
jq -e --argjson next "$next" --arg run "$run" '
  .job.last.run | .scheduled_ms == $next and .run_id != $run and .manual == false and .attempt == 1' "$dir/finish"
entered "$run"
entered "$(jq -er '.job.last.run.run_id' "$dir/finish")"
[[ $(owner) == "$survivor" ]]
echo "Node $survivor closed the run at its saved deadline and delivered the next date"
