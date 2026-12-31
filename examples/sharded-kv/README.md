# Sharded key-value store

A Rust app using the shard map in [ADR 0049](../../docs/adr/0049-sharding-on-the-directory.md).
The SDK moves ranges while clients keep writing. A shard serves only ranges
its own database owns; a stale route receives a refusal and refreshes the map.

| Class | Actors | Role |
| --- | --- | --- |
| [kv](kv) | `kv/users` | Keeper: one change at a time, grants and shard numbers |
| [kv](kv) | `kv/users.0`, `kv/users.1`, … | `kv::MappedShard`: rows, ranges and the change's alarm |
| [directory](directory) | `directory/shard:users` | Published map, owned by the keeper |
| [operator](operator) | `operator/users` | Checks and repairs the map after a restore |
| [app](app) | `app/main`, or any name | HTTP API, `MapClient` and operator calls |

## Build and run on one node

From the repository root:

```bash
(cd examples/sharded-kv/kv && cargo build --release --target wasm32-wasip2 --locked)
(cd examples/sharded-kv/directory && cargo build --release --target wasm32-wasip2 --locked)
(cd examples/sharded-kv/operator && cargo build --release --target wasm32-wasip2 --locked)
(cd examples/sharded-kv/app && cargo build --release --target wasm32-wasip2 --locked)
export ADMIN_TOKEN=$(openssl rand -hex 32)
mkdir -p .wasmkeep/sharded-kv
(umask 077; printf 'ADMIN_TOKEN=%s\n' "$ADMIN_TOKEN" > .wasmkeep/sharded-kv/app.env)
cargo run -p wasmkeep-cli -- serve \
  --actor kv=examples/sharded-kv/kv/target/wasm32-wasip2/release/sharded_kv_kv.wasm \
  --actor directory=examples/sharded-kv/directory/target/wasm32-wasip2/release/sharded_kv_directory.wasm \
  --actor operator=examples/sharded-kv/operator/target/wasm32-wasip2/release/sharded_kv_operator.wasm \
  --actor app=examples/sharded-kv/app/target/wasm32-wasip2/release/sharded_kv_app.wasm \
  --access kv=internal --access directory=internal --access operator=internal \
  --env app=.wasmkeep/sharded-kv/app.env --data-dir .wasmkeep/sharded-kv/one
```

In another terminal, set `ADMIN_TOKEN` to the same token and initialize the map:

```bash
A=http://localhost:8080/actor/app/main
curl --fail-with-body -X POST -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/setup"
curl --fail-with-body -X PUT "$A/kv/greeting" --data-binary hello
curl --fail-with-body "$A/kv/greeting"
curl --fail-with-body "$A/kv?prefix=g"
```

`PUT /kv/<key>` returns the new version; `DELETE` says whether the key was there; `GET /kv/<key>` returns the value,
or `404` when absent. Values are limited to 1 MiB. Keys in these URLs are
literal path text (the app does not percent-decode). `GET /kv?prefix=P&after=K`
returns at most 1,000 keys, one per line, sorted; use the last key as `after`
for the next page. Use simple URL-safe keys for this example.

All `/admin/` endpoints require `Authorization: Bearer <ADMIN_TOKEN>` and
are disabled when the token is absent. The data API is public. Put your
application's authentication in front of it before accepting private data.

## Split under writes, then merge back

Leave this writer running in a terminal. A failed or closed request is retried
with the **same value**; only a successful PUT is counted as acknowledged.

```bash
A=http://localhost:8080/actor/app/writer
for round in $(seq 1 200); do
  for key in $(seq 0 31); do
    until curl --fail --silent --show-error -X PUT "$A/kv/key-$key" \
      --data-binary "round-$round" >/dev/null; do sleep 0.1; done
  done
done
```

In another terminal (with the same token):

```bash
A=http://localhost:8080/actor/app/operator
curl --fail-with-body -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  "$A/admin/split?lo=0&at=9223372036854775808"
curl --fail-with-body -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/status"
curl --fail-with-body -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/map"
# Repeat status until it says idle, then move the upper half back to its left neighbour.
curl --fail-with-body -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  "$A/admin/merge?lo=9223372036854775808&keep=left"
curl --fail-with-body -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/status"
curl --fail-with-body -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/map"
curl --fail-with-body "$A/kv?prefix=key-"
```

The split and merge return an operation number once granted, before completion.
Status prints `op=N source=SHARD step=STEP target=SHARD` while a change runs
(the step is the source's, section 5 of the ADR) and `idle last_ended=N` once
it has ended. Poll status until `idle`; map prints `lo hi target`, with `max`
meaning 2^64.
`lo` and `at` are unsigned decimal hash points, not key strings. A merge takes
`keep=left` or `keep=right`. Other ranges continue serving during the move.
The moving range closes between fencing and activation; this API retries
refusals for 500 ms, then returns `503`. A failed call can have applied, so
retry PUT with the same value and inspect status before retrying an operator
command whose answer was lost.

The app uses `Route::Shape(n)`, deliberately stale after splitting, with `n`
from `SHARDS` in the app's environment (1 when unset; `MAP` names the map, `users` when unset): `admin/setup` makes
that many shards, and the route assumes them. A refusal
makes the SDK read the map and retry. `Route::Directory` is also available,
but puts every request through one directory actor. PUT is durable by default;
this example does not use local-only writes. Lists cover serving ranges once,
but are not a snapshot across shards.

`POST /admin/cancel?op=N` cancels that change, if the map has not changed yet: `true`, or
`false` when it is not in progress.

## After a restore

Before the restored app takes requests, hold the map: deploy the `kv` class
with `WASMKEEP_SHARD_HOLD=users` in its configuration. Then, with the
highest shard number `wasmkeep actor list TENANT/APP kv --map users` prints:

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/check?highest=7"
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" "$A/admin/repair?highest=7"
```

Each prints the report's lines and `clean` (`200`) or `not clean` (`409`). A repair can stop
with rows that the map would leave behind (`409`): export and compare them, then send the
text after `accept: ` as the body. If it says `again: `, call it once more with `&again=` that text.

Everything under `admin/` wants the token of `ADMIN_TOKEN`, and is refused without one (`403`): it is
for the operator, not for the app's users.

**Several maps,** as after a restore of the whole app: hold them all (`WASMKEEP_SHARD_HOLD=*`), and
send a line `MAP HIGHEST` for each. It repairs one after the other and prints a line for each. One
that stops needs `admin/check` and `admin/repair` of its own.

```bash
printf 'users 7\norders 3\n' |
  curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" --data-binary @- "$A/admin/repair-all"
```

Take the hold out and deploy with `--lift-hold kv` once every map is clean
([back up and restore](../../docs/operate/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).

## Run on three nodes

Build as above. Use a fresh bucket/prefix for this demo and the same
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` and optional
`AWS_ENDPOINT` on all nodes. For a local S3 service, also set
`AWS_ALLOW_HTTP=true`; see [Running a cluster](../../docs/operate/cluster.md).
The following local-only demo starts three processes with separate data
folders on one machine, sharing the bucket and token file:

```bash
cargo build -p wasmkeep-cli
export SHARDED_KV_BUCKET=s3://your-demo-bucket/sharded-kv
for n in 1 2 3; do
  target/debug/wasmkeep serve \
    --actor kv=examples/sharded-kv/kv/target/wasm32-wasip2/release/sharded_kv_kv.wasm \
    --actor directory=examples/sharded-kv/directory/target/wasm32-wasip2/release/sharded_kv_directory.wasm \
    --actor operator=examples/sharded-kv/operator/target/wasm32-wasip2/release/sharded_kv_operator.wasm \
    --actor app=examples/sharded-kv/app/target/wasm32-wasip2/release/sharded_kv_app.wasm \
    --access kv=internal --access directory=internal \
    --env app=.wasmkeep/sharded-kv/app.env \
    --data-dir ".wasmkeep/sharded-kv/node-$n" \
    --listen "127.0.0.1:808$n" --node-id "sharded-$n" \
    --advertise "http://127.0.0.1:808$n" --cluster-plaintext accept \
    --bucket "$SHARDED_KV_BUCKET" >".wasmkeep/sharded-kv/node-$n.log" 2>&1 &
  echo $! > ".wasmkeep/sharded-kv/node-$n.pid"
done
```

Repeat setup, writes, split and merge above with ports 8081, 8082 or 8083.
Use different app actor names for the writer and operator so they can run
concurrently. Every node can route to every actor; three nodes do not imply
three shards. For separate machines use reachable addresses and the
[mutual TLS cluster listener](../../docs/operate/cluster.md),
not this loopback plaintext configuration. Stop the demo processes with
`kill $(cat .wasmkeep/sharded-kv/node-*.pid)`.

## Tests

[sharded_kv.rs](../../crates/wasmkeep-server/tests/sharded_kv.rs) builds these
three components and checks the HTTP API, internal access and operator token.
[shard_cluster.rs](../../crates/wasmkeep-server/tests/shard_cluster.rs) reuses
the existing shard guest and this app's API, with hooks only in the fixture.
Eight cases pause inside P1 through P8, kill the source's node without a
release, resume on a survivor, then merge back with the same cut. Concurrent
writes use the mapped client; reads check the last acknowledged value, direct
probes check exclusive serving, and the final list checks all keys once.
Transport failures, closed ranges and the host error for an interrupted app
event are retried with a deadline; missing keys and wrong values fail.
[shard_target.rs](../../crates/wasmkeep-server/tests/cluster/shard_target.rs),
in the cluster suite (and again over mutual TLS), kills the **target's** node
at the same eight cuts instead, once in a split and once in a merge: the
source, keeper and directory run on another node, the source is held at the
cut, the target's node is killed, and the source goes on while it is dead.
The tests use an in-memory bucket and accelerated leases, not a real S3 soak.
[bench/shardload](../../bench/shardload/README.md) writes to this example
under load and checks it through every node.

```bash
cargo nextest run -j 4 -p wasmkeep-server --test sharded_kv --test shard_cluster
cargo nextest run -j 4 -p wasmkeep-server --test cluster --test cluster_over_tls -E 'test(/shard_target::/)'
```
