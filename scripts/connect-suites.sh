#!/usr/bin/env bash
# The suites gated on a PostgreSQL, a Redis or Valkey, a MySQL and a NATS:
# the connectors'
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
# The failover test needs a primary and its streaming standby of its own
# (WASMKEEP_TEST_POSTGRES_PRIMARY_URL and WASMKEEP_TEST_POSTGRES_STANDBY_URL;
# the test promotes the standby, so the pair serves one run): without both,
# this starts the pair in two containers on a network of their own.
# The PostgreSQL suite then runs a second time through a PgBouncer in
# transaction mode (WASMKEEP_TEST_PGBOUNCER_URL, a PgBouncer in front of the
# database WASMKEEP_TEST_POSTGRES_URL names; without it, this starts one on
# the host's network, in front of that database).
# The Redis cluster suite needs a cluster of three primaries
# (WASMKEEP_TEST_REDIS_CLUSTER, its nodes as `host:port,host:port,...`; with
# WASMKEEP_TEST_REDIS_CLUSTER_KILL and _START, commands that stop a node at
# once and start it again, `{port}` standing for its port, for the failure
# test): without it, this starts three Valkey nodes on the host's network,
# each announcing 127.0.0.1 and its own port, and makes them a cluster.
# The Redis Sentinel suite needs a primary, its replica and sentinels
# watching it (WASMKEEP_TEST_REDIS_SENTINEL, the binding's URL with the
# sentinels as its hosts, and WASMKEEP_TEST_REDIS_SENTINEL_MASTER, the name
# they monitor): without them, this starts a Valkey primary, a replica and
# three sentinels on the host's network, all on 127.0.0.1 with one
# password; the failover test swaps the primary and the replica.
# The MySQL suite runs against a MySQL 8.4 (WASMKEEP_TEST_MYSQL_URL) and
# again against a MariaDB (WASMKEEP_TEST_MARIADB_URL), and its failover
# test against a MySQL and a MariaDB of its own, which it turns read-only
# (WASMKEEP_TEST_MYSQL_FIRST_URL and _SECOND_URL); each one this starts
# when its variable is unset. Each server started here gets one login over
# TLS first, which fills `caching_sha2_password`'s cache: the connector
# logs in over plain TCP only through it. A server started here also gets
# its client as an administrator's command (WASMKEEP_TEST_MYSQL_ADMIN,
# _FIRST_ADMIN, _SECOND_ADMIN: SQL on its standard input), for the tests
# that do what a guest may not (`KILL`, `SET GLOBAL`); without one they
# skip themselves.
# The NATS suite needs a server with JetStream and a user and password
# (WASMKEEP_TEST_NATS_URL, `nats://user:password@host:port`): without it,
# this starts a nats-server with `-js` in a container.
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
PGBOUNCER_IMAGE=docker.io/edoburu/pgbouncer:v1.25.1-p0
MYSQL_IMAGE=docker.io/library/mysql:8.4.6
MARIADB_IMAGE=docker.io/library/mariadb:11.8.9
NATS_IMAGE=docker.io/library/nats:2.12.2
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
pair_primary=
pair_standby=
pair_net=
pgbouncer=
vcluster=
vsentinel=
mysql_containers=()
nats_container=
cleanup() {
  # shellcheck disable=SC2086 # the cluster's containers, a list
  for c in "$container" "$valkey" "$pair_primary" "$pair_standby" "$pgbouncer" $vcluster $vsentinel \
    "${mysql_containers[@]}" "$nats_container"; do
    if [ -n "$c" ]; then "$runtime" rm -f "$c" >/dev/null 2>&1 || true; fi
  done
  if [ -n "$pair_net" ]; then "$runtime" network rm "$pair_net" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT

# A free TCP port of 127.0.0.1 (nothing answers on it), below Linux's
# ephemeral range (32768 and up): there, nothing answering is not enough,
# since a client's outgoing connection may hold the port and a server
# binding it fails.
free_port() {
  local p
  for p in $(shuf -i 20000-32000 -n 50); do
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then echo "$p"; return 0; fi
  done
  return 1
}

# Waits until `pg_isready` in container $1 answers on 127.0.0.1:$2.
wait_postgres() {
  local _
  for _ in $(seq 1 60); do
    if "$runtime" exec "$1" pg_isready -q -h 127.0.0.1 -p "$2" -U postgres; then return 0; fi
    sleep 1
  done
  echo "PostgreSQL in $1 did not answer within 60 s" >&2
  "$runtime" logs "$1" >&2 || true
  return 1
}

# Starts a MySQL (`mysql`) or a MariaDB (`mariadb`) named $2 and prints
# its URL once it answers over TCP, after one login over TLS (MySQL),
# which fills `caching_sha2_password`'s cache for root, then its client as
# an administrator's command. Run in a subshell: the caller lists the
# container for the cleanup first, and checks the URL came.
start_mysql() {
  local flavor=$1 name=$2 image client tls args=() port _
  if [ "$flavor" = mysql ]; then
    image=$MYSQL_IMAGE client=mysql tls=--ssl-mode=REQUIRED
    args=(--mysql-native-password=ON)
  else
    image=$MARIADB_IMAGE client=mariadb tls=
  fi
  "$runtime" run -d --rm --name "$name" -e MYSQL_ROOT_PASSWORD=connect-test \
    -e MYSQL_DATABASE=connect_test -p 127.0.0.1::3306 "$image" "${args[@]}" >/dev/null
  port=$("$runtime" port "$name" 3306/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -n 1)
  if [ -z "$port" ]; then echo "no host port published for $name" >&2; return 1; fi
  for _ in $(seq 1 120); do
    # shellcheck disable=SC2086 # $tls is one flag or none
    if "$runtime" exec "$name" "$client" -h 127.0.0.1 -uroot -pconnect-test $tls \
      -e 'SELECT 1' >/dev/null 2>&1; then
      echo "mysql://root:connect-test@127.0.0.1:$port/connect_test"
      echo "$runtime exec -i $name $client -h 127.0.0.1 -uroot -pconnect-test"
      return 0
    fi
    sleep 1
  done
  echo "$name did not answer within 120 s" >&2
  "$runtime" logs "$name" >&2 || true
  return 1
}

if [ -z "${WASMKEEP_TEST_POSTGRES_URL:-}" ] || [ -z "${WASMKEEP_TEST_REDIS_URL:-}" ] \
  || [ -z "${WASMKEEP_TEST_POSTGRES_STANDBY_URL:-}" ] || [ -z "${WASMKEEP_TEST_PGBOUNCER_URL:-}" ] \
  || [ -z "${WASMKEEP_TEST_REDIS_CLUSTER:-}" ] || [ -z "${WASMKEEP_TEST_REDIS_SENTINEL:-}" ] \
  || [ -z "${WASMKEEP_TEST_MYSQL_URL:-}" ] || [ -z "${WASMKEEP_TEST_MARIADB_URL:-}" ] \
  || [ -z "${WASMKEEP_TEST_MYSQL_FIRST_URL:-}" ] || [ -z "${WASMKEEP_TEST_NATS_URL:-}" ]; then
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

# The failover pair: a primary, and a standby streaming from it, which the
# failover test promotes.
if [ -n "${WASMKEEP_TEST_POSTGRES_PRIMARY_URL:-}" ] && [ -n "${WASMKEEP_TEST_POSTGRES_STANDBY_URL:-}" ]; then
  echo 'The failover test against the pair WASMKEEP_TEST_POSTGRES_PRIMARY_URL and _STANDBY_URL name'
elif [ -z "$runtime" ]; then
  not_run 'the PostgreSQL failover test (no docker or podman answering; or set WASMKEEP_TEST_POSTGRES_PRIMARY_URL and WASMKEEP_TEST_POSTGRES_STANDBY_URL)'
else
  pair_net=wasmkeep-connect-net-$$
  "$runtime" network create "$pair_net" >/dev/null
  pair_primary=wasmkeep-connect-primary-$$
  "$runtime" run -d --rm --name "$pair_primary" --network "$pair_net" \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=connect-test -e POSTGRES_DB=connect_test \
    -p 127.0.0.1::5432 "$POSTGRES_IMAGE" >/dev/null
  wait_postgres "$pair_primary" 5432
  # Replication connections from the network, with the password.
  "$runtime" exec "$pair_primary" bash -c \
    'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
  "$runtime" exec "$pair_primary" psql -q -U postgres -d connect_test -c 'SELECT pg_reload_conf()' >/dev/null
  pair_standby=wasmkeep-connect-standby-$$
  "$runtime" run -d --rm --name "$pair_standby" --network "$pair_net" --user postgres \
    -e PGPASSWORD=connect-test -p 127.0.0.1::5432 --entrypoint bash "$POSTGRES_IMAGE" -c \
    "pg_basebackup -h $pair_primary -U postgres -D /tmp/standby -R -X stream && chmod 700 /tmp/standby && exec postgres -D /tmp/standby" >/dev/null
  wait_postgres "$pair_standby" 5432
  pport=$("$runtime" port "$pair_primary" 5432/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -n 1)
  sport=$("$runtime" port "$pair_standby" 5432/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -n 1)
  if [ -z "$pport" ] || [ -z "$sport" ]; then echo "no host port published for the failover pair" >&2; exit 1; fi
  export WASMKEEP_TEST_POSTGRES_PRIMARY_URL="postgres://postgres:connect-test@127.0.0.1:$pport/connect_test"
  export WASMKEEP_TEST_POSTGRES_STANDBY_URL="postgres://postgres:connect-test@127.0.0.1:$sport/connect_test"
  echo "The failover test against a primary and its standby ($runtime, 127.0.0.1:$pport and :$sport)"
fi

# PgBouncer in transaction mode, in front of the database of the suites.
if [ -n "${WASMKEEP_TEST_PGBOUNCER_URL:-}" ]; then
  echo 'The PostgreSQL suite again through the PgBouncer WASMKEEP_TEST_PGBOUNCER_URL names'
elif [ -z "$runtime" ]; then
  not_run 'the PostgreSQL suite through PgBouncer (no docker or podman answering; or set WASMKEEP_TEST_PGBOUNCER_URL)'
else
  bport=$(free_port)
  pgbouncer=wasmkeep-connect-pgbouncer-$$
  # The host's network: the database may be a service of the host's
  # (CI's) or the container above, published on the loopback.
  "$runtime" run -d --rm --name "$pgbouncer" --network host \
    -e DATABASE_URL="$WASMKEEP_TEST_POSTGRES_URL" -e POOL_MODE=transaction \
    -e AUTH_TYPE=scram-sha-256 -e LISTEN_ADDR=127.0.0.1 -e LISTEN_PORT="$bport" \
    -e MAX_CLIENT_CONN=200 -e DEFAULT_POOL_SIZE=20 "$PGBOUNCER_IMAGE" >/dev/null
  ready=false
  for _ in $(seq 1 30); do
    if "$runtime" logs "$pgbouncer" 2>&1 | grep -q "listening on 127.0.0.1:$bport"; then
      ready=true; break
    fi
    sleep 1
  done
  if ! $ready; then
    echo "PgBouncer did not listen within 30 s" >&2
    "$runtime" logs "$pgbouncer" >&2 || true
    exit 1
  fi
  export WASMKEEP_TEST_PGBOUNCER_URL
  WASMKEEP_TEST_PGBOUNCER_URL=$(printf '%s' "$WASMKEEP_TEST_POSTGRES_URL" | sed -E "s#@[^/]+/#@127.0.0.1:$bport/#")
  echo "The PostgreSQL suite again through $PGBOUNCER_IMAGE in transaction mode ($runtime, 127.0.0.1:$bport)"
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

# A free port of 127.0.0.1 whose cluster bus port (10,000 above) is free
# too, both below the ephemeral range (see free_port).
free_cluster_port() {
  local p
  for p in $(shuf -i 20000-22000 -n 50); do
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null \
      && ! (exec 3<>"/dev/tcp/127.0.0.1/$((p + 10000))") 2>/dev/null; then
      echo "$p"; return 0
    fi
  done
  return 1
}

if [ -n "${WASMKEEP_TEST_REDIS_CLUSTER:-}" ]; then
  echo 'The Redis cluster suite against the nodes WASMKEEP_TEST_REDIS_CLUSTER names'
  if [ -z "${WASMKEEP_TEST_REDIS_CLUSTER_KILL:-}" ] || [ -z "${WASMKEEP_TEST_REDIS_CLUSTER_START:-}" ]; then
    not_run 'the Redis cluster failure test (set WASMKEEP_TEST_REDIS_CLUSTER_KILL and WASMKEEP_TEST_REDIS_CLUSTER_START)'
  fi
elif [ -z "$runtime" ]; then
  not_run 'the Redis cluster suite (no docker or podman answering; or set WASMKEEP_TEST_REDIS_CLUSTER)'
else
  # Three primaries, no replica: a node stopped takes its slots down with
  # it (the others go on serving theirs), and comes back with them from
  # its own files (`appendfsync always`: an acknowledged write survives).
  nodes=
  ports=
  for _ in 1 2 3; do
    p=$(free_cluster_port) || { echo 'no free port for a cluster node' >&2; exit 1; }
    name=wasmkeep-connect-vcluster-$$-$p
    "$runtime" run -d --name "$name" --network host "$VALKEY_IMAGE" valkey-server \
      --port "$p" --bind 127.0.0.1 --cluster-enabled yes --cluster-config-file nodes.conf \
      --cluster-node-timeout 2000 --cluster-require-full-coverage no \
      --cluster-announce-ip 127.0.0.1 --appendonly yes --appendfsync always --save '' >/dev/null
    vcluster="$vcluster $name"
    nodes="${nodes:+$nodes,}127.0.0.1:$p"
    ports="$ports $p"
  done
  first=${vcluster# }; first=${first%% *}
  for p in $ports; do
    ready=false
    for _ in $(seq 1 60); do
      if "$runtime" exec "$first" valkey-cli -p "$p" ping >/dev/null 2>&1; then ready=true; break; fi
      sleep 1
    done
    if ! $ready; then echo "a Valkey cluster node did not answer within 60 s" >&2; exit 1; fi
  done
  # shellcheck disable=SC2046 # one argument per node
  "$runtime" exec "$first" valkey-cli --cluster create $(echo "$nodes" | tr ',' ' ') \
    --cluster-replicas 0 --cluster-yes >/dev/null
  for p in $ports; do
    ready=false
    for _ in $(seq 1 60); do
      if "$runtime" exec "$first" sh -c "valkey-cli -p $p cluster info | grep -q cluster_state:ok"; then
        ready=true; break
      fi
      sleep 1
    done
    if ! $ready; then echo "the Valkey cluster was not ready within 60 s" >&2; exit 1; fi
  done
  export WASMKEEP_TEST_REDIS_CLUSTER=$nodes
  export WASMKEEP_TEST_REDIS_CLUSTER_KILL="$runtime kill -s KILL wasmkeep-connect-vcluster-$$-{port} >/dev/null"
  export WASMKEEP_TEST_REDIS_CLUSTER_START="$runtime start wasmkeep-connect-vcluster-$$-{port} >/dev/null"
  echo "The Redis cluster suite against three $VALKEY_IMAGE primaries ($runtime, $nodes)"
fi

# A Valkey primary, its replica and three sentinels, for the Sentinel
# suite. The sentinels fail over after 3 s without an answer, and
# rewrite their own files (in the container) as roles change.
if [ -n "${WASMKEEP_TEST_REDIS_SENTINEL:-}" ]; then
  echo 'The Redis Sentinel suite against the sentinels WASMKEEP_TEST_REDIS_SENTINEL names'
elif [ -z "$runtime" ]; then
  not_run 'the Redis Sentinel suite (no docker or podman answering; or set WASMKEEP_TEST_REDIS_SENTINEL and WASMKEEP_TEST_REDIS_SENTINEL_MASTER)'
else
  # A password no metric name holds: the suite checks it is in no log.
  spw=k2sentinelpw
  sp=$(free_port) || { echo 'no free port for the Sentinel primary' >&2; exit 1; }
  name=wasmkeep-connect-vsentinel-$$-primary
  "$runtime" run -d --name "$name" --network host "$VALKEY_IMAGE" valkey-server \
    --port "$sp" --bind 127.0.0.1 --requirepass "$spw" --masterauth "$spw" --save '' \
    --repl-diskless-sync-delay 0 >/dev/null
  vsentinel="$vsentinel $name"
  rp=$(free_port) || { echo 'no free port for the Sentinel replica' >&2; exit 1; }
  name=wasmkeep-connect-vsentinel-$$-replica
  "$runtime" run -d --name "$name" --network host "$VALKEY_IMAGE" valkey-server \
    --port "$rp" --bind 127.0.0.1 --requirepass "$spw" --masterauth "$spw" --save '' \
    --repl-diskless-sync-delay 0 \
    --replicaof 127.0.0.1 "$sp" >/dev/null
  vsentinel="$vsentinel $name"
  first=${vsentinel# }; first=${first%% *}
  ready=false
  for _ in $(seq 1 60); do
    if "$runtime" exec "$first" sh -c \
      "valkey-cli --no-auth-warning -a $spw -p $rp info replication | grep -q master_link_status:up"; then
      ready=true; break
    fi
    sleep 1
  done
  if ! $ready; then
    echo "the Sentinel replica did not follow its primary within 60 s" >&2
    # shellcheck disable=SC2086 # the containers, a list
    for c in $vsentinel; do "$runtime" logs "$c" 2>&1 | tail -n 20 >&2 || true; done
    exit 1
  fi
  sentinels=
  for _ in 1 2 3; do
    p=$(free_port) || { echo 'no free port for a sentinel' >&2; exit 1; }
    name=wasmkeep-connect-vsentinel-$$-s$p
    "$runtime" run -d --name "$name" --network host --entrypoint sh "$VALKEY_IMAGE" -c \
      "printf '%s\n' 'port $p' 'bind 127.0.0.1' 'requirepass $spw' \
        'sentinel monitor mymaster 127.0.0.1 $sp 2' 'sentinel auth-pass mymaster $spw' \
        'sentinel down-after-milliseconds mymaster 3000' 'sentinel failover-timeout mymaster 10000' \
        > /tmp/sentinel.conf && exec valkey-sentinel /tmp/sentinel.conf" >/dev/null
    vsentinel="$vsentinel $name"
    sentinels="${sentinels:+$sentinels,}127.0.0.1:$p"
  done
  # Ready once each sentinel knows the primary, its replica and the other
  # two sentinels.
  for s in $(echo "$sentinels" | tr ',' ' '); do
    ready=false
    for _ in $(seq 1 120); do
      if "$runtime" exec "$first" sh -c \
        "valkey-cli --no-auth-warning -a $spw -p ${s##*:} sentinel master mymaster | tr '\n' ' ' \
          | grep -q 'num-slaves 1 .*num-other-sentinels 2 '"; then
        ready=true; break
      fi
      sleep 1
    done
    if ! $ready; then
      echo "a sentinel did not see the primary, its replica and the others within 120 s" >&2
      "$runtime" exec "$first" valkey-cli --no-auth-warning -a "$spw" -p "${s##*:}" \
        sentinel master mymaster >&2 || true
      # shellcheck disable=SC2086 # the containers, a list
      for c in $vsentinel; do "$runtime" logs "$c" 2>&1 | tail -n 20 >&2 || true; done
      exit 1
    fi
  done
  export WASMKEEP_TEST_REDIS_SENTINEL="redis://:$spw@$sentinels"
  export WASMKEEP_TEST_REDIS_SENTINEL_MASTER=mymaster
  echo "The Redis Sentinel suite against a $VALKEY_IMAGE primary, its replica and three sentinels ($runtime, $sentinels)"
fi

# MySQL 8.4 and MariaDB, and the failover test's pair (a MySQL first, a
# MariaDB second, which the test turns read-only and back).
if [ -n "${WASMKEEP_TEST_MYSQL_URL:-}" ]; then
  echo 'MySQL suites against the server WASMKEEP_TEST_MYSQL_URL names'
elif [ -z "$runtime" ]; then
  not_run 'the MySQL suites (no docker or podman answering; or set WASMKEEP_TEST_MYSQL_URL)'
else
  mysql_containers+=("wasmkeep-connect-mysql-$$")
  { read -r WASMKEEP_TEST_MYSQL_URL; read -r WASMKEEP_TEST_MYSQL_ADMIN; } \
    < <(start_mysql mysql "wasmkeep-connect-mysql-$$")
  [ -n "$WASMKEEP_TEST_MYSQL_URL" ] || exit 1
  export WASMKEEP_TEST_MYSQL_URL WASMKEEP_TEST_MYSQL_ADMIN
  echo "MySQL suites against $MYSQL_IMAGE ($runtime)"
fi
if [ -n "${WASMKEEP_TEST_MARIADB_URL:-}" ]; then
  echo 'The MySQL suite again against the server WASMKEEP_TEST_MARIADB_URL names'
elif [ -z "$runtime" ]; then
  not_run 'the MySQL suite against MariaDB (no docker or podman answering; or set WASMKEEP_TEST_MARIADB_URL)'
else
  mysql_containers+=("wasmkeep-connect-mariadb-$$")
  { read -r WASMKEEP_TEST_MARIADB_URL; read -r WASMKEEP_TEST_MARIADB_ADMIN; } \
    < <(start_mysql mariadb "wasmkeep-connect-mariadb-$$")
  [ -n "$WASMKEEP_TEST_MARIADB_URL" ] || exit 1
  export WASMKEEP_TEST_MARIADB_URL WASMKEEP_TEST_MARIADB_ADMIN
  echo "The MySQL suite again against $MARIADB_IMAGE ($runtime)"
fi
if [ -n "${WASMKEEP_TEST_MYSQL_FIRST_URL:-}" ] && [ -n "${WASMKEEP_TEST_MYSQL_SECOND_URL:-}" ]; then
  echo 'The MySQL failover test against WASMKEEP_TEST_MYSQL_FIRST_URL and _SECOND_URL'
elif [ -z "$runtime" ]; then
  not_run 'the MySQL failover test (no docker or podman answering; or set WASMKEEP_TEST_MYSQL_FIRST_URL and _SECOND_URL)'
else
  mysql_containers+=("wasmkeep-connect-mysql-first-$$" "wasmkeep-connect-mariadb-second-$$")
  { read -r WASMKEEP_TEST_MYSQL_FIRST_URL; read -r WASMKEEP_TEST_MYSQL_FIRST_ADMIN; } \
    < <(start_mysql mysql "wasmkeep-connect-mysql-first-$$")
  { read -r WASMKEEP_TEST_MYSQL_SECOND_URL; read -r _; } \
    < <(start_mysql mariadb "wasmkeep-connect-mariadb-second-$$")
  [ -n "$WASMKEEP_TEST_MYSQL_FIRST_URL" ] && [ -n "$WASMKEEP_TEST_MYSQL_SECOND_URL" ] || exit 1
  export WASMKEEP_TEST_MYSQL_FIRST_URL WASMKEEP_TEST_MYSQL_FIRST_ADMIN WASMKEEP_TEST_MYSQL_SECOND_URL
  echo "The MySQL failover test against a MySQL and a MariaDB of its own ($runtime)"
fi

# A nats-server with JetStream, a user and a password. The user is a word
# no metric name holds: the suite checks the credentials are in none. The
# image has no shell: it is ready once its log says so.
if [ -n "${WASMKEEP_TEST_NATS_URL:-}" ]; then
  echo 'The NATS suite against the server WASMKEEP_TEST_NATS_URL names'
elif [ -z "$runtime" ]; then
  not_run 'the NATS suite (no docker or podman answering; or set WASMKEEP_TEST_NATS_URL)'
else
  nats_container=wasmkeep-connect-nats-$$
  "$runtime" run -d --rm --name "$nats_container" -p 127.0.0.1::4222 "$NATS_IMAGE" \
    -js --user k2natsuser --pass connect-test >/dev/null
  nport=$("$runtime" port "$nats_container" 4222/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -n 1)
  if [ -z "$nport" ]; then echo "no host port published for $nats_container" >&2; exit 1; fi
  ready=false
  for _ in $(seq 1 60); do
    if "$runtime" logs "$nats_container" 2>&1 | grep -q 'Server is ready'; then ready=true; break; fi
    sleep 1
  done
  if ! $ready; then
    echo "nats-server did not start within 60 s" >&2
    "$runtime" logs "$nats_container" >&2 || true
    exit 1
  fi
  export WASMKEEP_TEST_NATS_URL="nats://k2natsuser:connect-test@127.0.0.1:$nport"
  echo "The NATS suite against $NATS_IMAGE with JetStream ($runtime, 127.0.0.1:$nport)"
fi

cargo nextest run --build-jobs 4 --test-threads "$threads" -p wasmkeep-server --locked "${tests[@]}" \
  -E 'binary(/^connect_/) | (binary(=cluster) & test(/^connect::/))'

# The PostgreSQL suite through the pooler: the binding says
# `pooler = "transaction"` (WASMKEEP_TEST_POSTGRES_POOLER); the tests a
# pooler in transaction mode cannot hold skip themselves and say why.
if [ -n "${WASMKEEP_TEST_PGBOUNCER_URL:-}" ]; then
  WASMKEEP_TEST_POSTGRES_URL=$WASMKEEP_TEST_PGBOUNCER_URL WASMKEEP_TEST_POSTGRES_POOLER=transaction \
    WASMKEEP_TEST_POSTGRES_PRIMARY_URL='' WASMKEEP_TEST_POSTGRES_STANDBY_URL='' \
    cargo nextest run --build-jobs 4 --test-threads "$threads" -p wasmkeep-server --locked \
    --test connect_postgres
fi

# The MySQL suite against MariaDB (the failover test ran in the first pass).
if [ -n "${WASMKEEP_TEST_MARIADB_URL:-}" ]; then
  WASMKEEP_TEST_MYSQL_URL=$WASMKEEP_TEST_MARIADB_URL \
    WASMKEEP_TEST_MYSQL_ADMIN=${WASMKEEP_TEST_MARIADB_ADMIN:-} \
    WASMKEEP_TEST_MYSQL_FIRST_URL='' WASMKEEP_TEST_MYSQL_SECOND_URL='' \
    cargo nextest run --build-jobs 4 --test-threads "$threads" -p wasmkeep-server --locked \
    --test connect_mysql
fi
