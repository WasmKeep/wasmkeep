#!/usr/bin/env bash
# The suites gated on an S3 bucket, which return at once without one: the
# lease and ownership tests on an S3 API, failover with production timings,
# two nodes over the cluster listener, `cluster status` and deploy
# configuration against a bucket, `cluster diagnose` (the bucket
# conformance check), `actor list`, data keys, the readers and the backup of an
# encrypted app, plus files, static asset
# deploy/collection and the feed.
#
# With WASMKEEP_TEST_S3_BUCKET and the AWS_* variables already set, they run
# against that bucket (R2, OVHcloud, AWS: see docs/deploy). Otherwise this
# starts moto's S3 server on 127.0.0.1:5055, as the CI does: moto_server
# from PATH, or the pinned moto through uvx. It installs nothing else.
# WASMKEEP_TEST_THREADS=N caps every nextest run here (default 4), as in
# scripts/check.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

MOTO_VERSION=5.2.5
moto_port=5055
moto_pid=
moto_group=false
# The server runs in a group of its own (where setsid exists), so that
# uvx's child goes down with it.
cleanup() {
  if [ -n "$moto_pid" ]; then
    if $moto_group; then kill -- "-$moto_pid" 2>/dev/null || true
    else kill "$moto_pid" 2>/dev/null || true; fi
    wait "$moto_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT

threads=${WASMKEEP_TEST_THREADS:-4}
case "$threads" in
  *[!0-9]*|0*) echo 'WASMKEEP_TEST_THREADS must be a positive integer' >&2; exit 2 ;;
esac
# scripts/drills/backup-restore.sh reads this one.
export NEXTEST_TEST_THREADS=$threads

if [ -n "${WASMKEEP_TEST_S3_BUCKET:-}" ]; then
  echo "S3 suites against the configured bucket ${WASMKEEP_TEST_S3_BUCKET}"
else
  if command -v moto_server >/dev/null 2>&1; then
    moto=(moto_server)
  elif command -v uvx >/dev/null 2>&1; then
    moto=(uvx --quiet --from "moto[server]==$MOTO_VERSION" moto_server)
  else
    echo "no S3 server: install moto[server]==$MOTO_VERSION (or uv), or set WASMKEEP_TEST_S3_BUCKET and the AWS_* variables" >&2
    exit 1
  fi
  # Another service on the port would answer the readiness check in place
  # of the server started here: refuse it.
  if (exec 3<>"/dev/tcp/127.0.0.1/$moto_port") 2>/dev/null; then
    echo "port $moto_port on 127.0.0.1 is already in use; stop that service, or set WASMKEEP_TEST_S3_BUCKET and the AWS_* variables" >&2
    exit 1
  fi
  log=$(mktemp -t wasmkeep-moto.XXXXXX)
  if command -v setsid >/dev/null 2>&1; then
    setsid "${moto[@]}" -p "$moto_port" >"$log" 2>&1 &
    moto_group=true
  else
    "${moto[@]}" -p "$moto_port" >"$log" 2>&1 &
  fi
  moto_pid=$!
  ready=false
  for _ in $(seq 1 60); do
    # The process must be alive before an answer counts as its own.
    if ! kill -0 "$moto_pid" 2>/dev/null; then cat "$log" >&2; exit 1; fi
    if curl -sf --connect-timeout 2 --max-time 5 -o /dev/null "http://127.0.0.1:$moto_port/moto-api/"; then ready=true; break; fi
    sleep 1
  done
  if ! $ready; then echo "moto did not answer on port $moto_port within 60 s" >&2; cat "$log" >&2; exit 1; fi
  curl -sf --connect-timeout 2 --max-time 10 -X PUT -H 'Content-Length: 0' "http://127.0.0.1:$moto_port/wasmkeep-test" >/dev/null
  export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1
  export AWS_ENDPOINT=http://127.0.0.1:$moto_port AWS_ALLOW_HTTP=true
  export WASMKEEP_TEST_S3_BUCKET=wasmkeep-test
  echo "S3 suites against moto $MOTO_VERSION"
fi

cargo nextest run --no-fail-fast --build-jobs 4 --test-threads "$threads" -p wasmkeep-cluster --test s3 --locked
cargo nextest run --no-fail-fast --build-jobs 4 --test-threads "$threads" -p wasmkeep-cli --locked \
  --test failover --test cluster_tls --test cluster_status --test deploy_config --test cluster_diagnose \
  --test actor_list --test state_keys --test sealed_readers --test sealed_backup --test serve_project \
  --test recreate_encrypted --test https

# Two at a time: each runs several nodes whose leases need the one server to answer in time.
cargo nextest run --no-fail-fast --build-jobs 4 --test-threads "$((threads > 2 ? 2 : threads))" -p wasmkeep-server --test cluster --locked -E 'test(::s3_)'
# The connector's own client, on an app's bucket.
cargo nextest run --no-fail-fast --build-jobs 4 --test-threads "$threads" -p wasmkeep-server --lib --locked -E 'test(/connect::s3::tests::s3_/)'
# An app's encrypted files, read and written with the ranges, conditions and parts of a real client.
cargo nextest run --no-fail-fast --build-jobs 4 --test-threads "$threads" -p wasmkeep-server --lib --locked -E 'test(/blobs::sealed::tests::(writing::)?s3_/)'

# Policies, last and one at a time: moto then checks every request of its
# server.
if [ -n "$moto_pid" ]; then
  WASMKEEP_TEST_MOTO_POLICY=1 cargo nextest run --no-fail-fast --build-jobs 4 --test-threads 1 -p wasmkeep-cli --locked \
    --test sealed_readers --test state_keys -E 'test(moto_)'
fi

# The same drill used by the soak, with a bounded fixture writer here.
./scripts/drills/backup-restore.sh
