#!/usr/bin/env bash
# The suites gated on a PostgreSQL and a Redis or Valkey: the connectors'
# (ADR 0032), in crates/wasmkeep-server/tests/connect_*.rs and the
# `connect` module of the cluster suite. `scripts/check.sh --connect` and
# CI's "connect (PostgreSQL)" job run this file; it is the one list of what
# runs against the servers.
#
# With WASMKEEP_TEST_POSTGRES_URL already set, they run against that
# database. Otherwise this starts PostgreSQL in a container (docker, or
# podman), published on a free port of 127.0.0.1, and removes it at the end.
# The same for WASMKEEP_TEST_REDIS_URL and a Valkey; under podman, which
# keeps a container's published port across a restart, it also gives the
# restart test its command (WASMKEEP_TEST_REDIS_RESTART).
# With neither a URL nor a runtime, it runs nothing and says so: the line
# goes to $CONNECT_SKIPPED, which check.sh lists as not run. It installs
# nothing.
# WASMKEEP_TEST_THREADS=N caps the nextest run here (default 4), as in
# scripts/check.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

# The image and version of CI's PostgreSQL service (ci.yml): fully
# qualified, since podman does not always resolve a short name.
POSTGRES_IMAGE=docker.io/library/postgres:18.4
VALKEY_IMAGE=docker.io/valkey/valkey:8.1.13
skipped_list=${CONNECT_SKIPPED:-/dev/null}
not_run() { echo "not run: $*"; echo "$*" >> "$skipped_list"; }

threads=${WASMKEEP_TEST_THREADS:-4}
case "$threads" in
  *[!0-9]*|0*) echo 'WASMKEEP_TEST_THREADS must be a positive integer' >&2; exit 2 ;;
esac

# The connect selector: each tests/connect_*.rs binary, and the `connect`
# module of the cluster suite.
tests=()
for suite in crates/wasmkeep-server/tests/connect_*.rs; do
  [ -e "$suite" ] && tests+=(--test "$(basename "$suite" .rs)")
done
if [ -e crates/wasmkeep-server/tests/cluster/connect.rs ]; then tests+=(--test cluster); fi
if [ "${#tests[@]}" -eq 0 ]; then
  # Nothing to run: no database is started or needed.
  not_run 'no connect suites yet'
  exit 0
fi

runtime=
container=
valkey=
cleanup() {
  if [ -n "$container" ]; then "$runtime" rm -f "$container" >/dev/null 2>&1 || true; fi
  if [ -n "$valkey" ]; then "$runtime" rm -f "$valkey" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT

if [ -z "${WASMKEEP_TEST_POSTGRES_URL:-}" ] || [ -z "${WASMKEEP_TEST_REDIS_URL:-}" ]; then
  # A runtime whose daemon does not answer counts as none.
  for candidate in docker podman; do
    if command -v "$candidate" >/dev/null 2>&1 && "$candidate" info >/dev/null 2>&1; then
      runtime=$candidate; break
    fi
  done
fi

if [ -n "${WASMKEEP_TEST_POSTGRES_URL:-}" ]; then
  # The URL is not printed: it may carry a real password.
  echo 'PostgreSQL suites against the database WASMKEEP_TEST_POSTGRES_URL names'
else
  if [ -z "$runtime" ]; then
    not_run 'the PostgreSQL suites (no docker or podman answering; or set WASMKEEP_TEST_POSTGRES_URL)'
    exit 0
  fi
  container=wasmkeep-connect-$$
  # Port 0 on the host side: the runtime picks a free port, read back below.
  "$runtime" run -d --rm --name "$container" \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=connect-test -e POSTGRES_DB=connect_test \
    -p 127.0.0.1::5432 "$POSTGRES_IMAGE" >/dev/null
  port=$("$runtime" port "$container" 5432/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -n 1)
  if [ -z "$port" ]; then echo "no host port published for $container" >&2; exit 1; fi
  # Over TCP, so the answer is the server's after its first-start setup
  # (which listens on the socket only).
  ready=false
  for _ in $(seq 1 60); do
    if "$runtime" exec "$container" pg_isready -q -h 127.0.0.1 -U postgres -d connect_test; then
      ready=true; break
    fi
    sleep 1
  done
  if ! $ready; then
    echo "PostgreSQL did not answer within 60 s" >&2
    "$runtime" logs "$container" >&2 || true
    exit 1
  fi
  export WASMKEEP_TEST_POSTGRES_URL="postgres://postgres:connect-test@127.0.0.1:$port/connect_test"
  echo "PostgreSQL suites against $POSTGRES_IMAGE ($runtime, 127.0.0.1:$port)"
fi

if [ -n "${WASMKEEP_TEST_REDIS_URL:-}" ]; then
  echo 'Redis suites against the server WASMKEEP_TEST_REDIS_URL names'
  if [ -z "${WASMKEEP_TEST_REDIS_RESTART:-}" ]; then
    not_run 'the Redis restart test (set WASMKEEP_TEST_REDIS_RESTART to a command that restarts that server)'
  fi
elif [ -z "$runtime" ]; then
  not_run 'the Redis suites (no docker or podman answering; or set WASMKEEP_TEST_REDIS_URL)'
else
  valkey=wasmkeep-connect-valkey-$$
  "$runtime" run -d --rm --name "$valkey" -p 127.0.0.1::6379 "$VALKEY_IMAGE" >/dev/null
  vport=$("$runtime" port "$valkey" 6379/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -n 1)
  if [ -z "$vport" ]; then echo "no host port published for $valkey" >&2; exit 1; fi
  ready=false
  for _ in $(seq 1 60); do
    if "$runtime" exec "$valkey" valkey-cli ping >/dev/null 2>&1; then
      ready=true; break
    fi
    sleep 1
  done
  if ! $ready; then
    echo "Valkey did not answer within 60 s" >&2
    "$runtime" logs "$valkey" >&2 || true
    exit 1
  fi
  export WASMKEEP_TEST_REDIS_URL="redis://127.0.0.1:$vport"
  if [ "$runtime" = podman ] && [ -z "${WASMKEEP_TEST_REDIS_RESTART:-}" ]; then
    export WASMKEEP_TEST_REDIS_RESTART="podman restart -t 0 $valkey >/dev/null"
  elif [ -z "${WASMKEEP_TEST_REDIS_RESTART:-}" ]; then
    not_run 'the Redis restart test (docker may publish another port after a restart; set WASMKEEP_TEST_REDIS_RESTART)'
  fi
  echo "Redis suites against $VALKEY_IMAGE ($runtime, 127.0.0.1:$vport)"
fi

cargo nextest run --build-jobs 4 --test-threads "$threads" -p wasmkeep-server --locked "${tests[@]}" \
  -E 'binary(/^connect_/) | (binary(=cluster) & test(/^connect::/))'
