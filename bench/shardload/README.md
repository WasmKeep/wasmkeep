# shardload: writes under a split and a merge

A load generator, a poller and a checker for the
[sharded key-value example](../../examples/sharded-kv/README.md), to show
that a range moved while clients write ([ADR 0049](../../docs/adr/0049-sharding-on-the-directory.md))
loses no acknowledged write, doubles no key, and reads the same through
every node.

- `shardload run` writes keys through the example's data API and logs every
  value sent and acknowledged.
- `shardload status` polls the operator's status route (`admin/status`) and logs each
  new answer: which change runs, its source's step and its target shard.
- `bench/shardcheck.py` lists the store and reads every key through each
  node, and compares them with the logs. `bench/test_shardcheck.py` is its
  unit test.

## The writer

`shardload run --keys N --rate R --duration S` writes keys `PREFIX0` to
`PREFIX(N-1)` (`--key-prefix`, `key-` by default), one write in flight per
key and `R` writes a second over all keys, for `S` seconds. Write `n` of a
key carries the value `GEN-KEY-n` (`--gen`, `g0` by default), so every value
is unique and a key's values are ordered. Key `i` goes through the app actor
`writer(i % A)` (`--actors A`, `--actor-prefix`), starts on target `i` and
moves to the next target with each write.

A failed attempt (connection error, timeout, `5xx`) is sent again with the
**same value**, to the next target, after `--retry-ms`, until it is
acknowledged or `--give-up-secs` have passed. Any other answer is not
retried. Give each generator writing the same store its own `--gen` **and**
its own `--key-prefix`: the checker orders a key's writes by their number.

The log (`--log`, which must not exist) has one JSON object per line, times
in Unix seconds:

| `t` | Fields |
| --- | --- |
| `start` | the settings |
| `sent` | `key`, `n`, `value`: a write's first attempt |
| `ack` | `key`, `n`, `value`, `version` (the PUT's answer), `target`, `attempts` |
| `err` | `key`, `n`, `value`, `target`, `reason`: `http-503`, `connect:…`, `timeout`, `refused-STATUS` (not retried) or `gave-up` (the write ends unacknowledged) |
| `end` | counts: `sent`, `acked`, `errors`, `gave_up`, `refused` |

## The poller

`shardload status --target … --out FILE` asks `GET PATH/status/admin/status`
every `--interval-ms` (200 by default), going on to the next target when one
does not answer, and writes a line each time the answer changes, plus one
for each failed poll:

| `t` | Fields |
| --- | --- |
| `status` | `raw`, `step` (the source's step; `unknown` once the source has finished and before the keeper has ended the change; `idle`), `op`, `source`, `shard` (the target), `last_ended`, `target` (the node asked) |
| `poll-err` | `target`, `reason` |

The token is read from `--token-file` (the example's env file, or the token
alone) or from the variable `--token-env` names (`ADMIN_TOKEN`), never from
the command line, and is not logged. `--until STEP` exits with status 0 at
the first poll showing that step (`--until idle`, for example, once the
change has ended), for a script that acts inside a step, and with status 3
when `--duration` runs out first. A change on an idle node can finish
between two polls: then only `last_ended` moves. Take the source and target
from the `source` and `shard` fields: a new shard's number is the keeper's
next, not always `users.1`.

## The checker

```sh
python3 bench/shardcheck.py --log run.ndjson --target http://HOST:PORT [--target ...]
```

Through each target, with an app actor of its own (`check0`, `check1`, …), it
lists the keys (`kv?prefix=…`, page by page) and reads every key the
logs name. It fails when a node lists a key twice, lists a key never sent
or leaves out an acknowledged one; when two nodes' listings or two nodes'
values differ; when an acknowledged key reads `404`, cannot be read, or
holds a value never sent for it or older than its last acknowledged write;
and when a key's acknowledged versions do not grow. A key never
acknowledged may be absent or hold any value sent for it. Reads failing
with a `5xx` or no answer are retried for `--give-up` seconds.

It prints the problems, then one JSON line: `ok`, the counts (those in
`MUST_BE_ZERO` must be zero; `unacked_present` counts reads of a value whose
write was never acknowledged, which is allowed) and `longest_refusal`, the
longest time from a write's first failed attempt to its acknowledgement,
with the reasons of those attempts. Its `reasons` say what it measured:
refusals of a closed range (`http-503`) are the closed window as the
writers saw it; connection errors and timeouts are a node down. `--json FILE` writes the whole
report. Exit status 0 when it passes, 1 when it fails, 2 when it cannot run.

## A dry run on one node

Build the node, the tools and the example's three components:

```sh
cargo build --locked -p wasmkeep-cli -p wasmkeep-shardload
for c in kv directory app; do
  (cd examples/sharded-kv/$c && cargo build --release --target wasm32-wasip2 --locked)
done
```

Start a node (another port than 8080 if that one is taken), with the token
in an env file only the owner reads:

```sh
D=.wasmkeep/shardload; mkdir -p $D
(umask 077; printf 'ADMIN_TOKEN=%s\n' "$(openssl rand -hex 32)" > $D/app.env)
chmod 600 $D/app.env   # serve refuses an env file others can read (default ACLs too)
E=examples/sharded-kv
target/debug/wasmkeep serve \
  --actor kv=$E/kv/target/wasm32-wasip2/release/sharded_kv_kv.wasm \
  --actor directory=$E/directory/target/wasm32-wasip2/release/sharded_kv_directory.wasm \
  --actor app=$E/app/target/wasm32-wasip2/release/sharded_kv_app.wasm \
  --access kv=internal --access directory=internal \
  --env app=$D/app.env --data-dir $D/one --listen 127.0.0.1:18431 >$D/node.log 2>&1 &
echo $! > $D/node.pid
```

Once the node is ready, initialize the map, then start the poller and the
writer:

```sh
set -a; . $D/app.env; set +a
N=http://127.0.0.1:18431; A=$N/actor/app/operator; H="Authorization: Bearer $ADMIN_TOKEN"
until curl -sf $N/_wasmkeep/ready >/dev/null; do sleep 0.2; done
curl --fail-with-body -X POST -H "$H" "$A/admin/setup"
target/debug/shardload status --target $N --token-file $D/app.env \
  --interval-ms 50 --duration 120 --out $D/status.ndjson &
target/debug/shardload run --target $N --keys 256 --rate 100 --duration 75 \
  --log $D/run.ndjson & W=$!
```

About 15 seconds in, split the map in two; once the change has ended,
about 20 seconds later, merge it back:

```sh
idle() {
  target/debug/shardload status --target $N --token-file $D/app.env \
    --interval-ms 50 --until idle --duration 60 --out - >/dev/null
}
sleep 15
curl --fail-with-body -X POST -H "$H" "$A/admin/split?lo=0&at=9223372036854775808"
idle && curl -s -H "$H" "$A/admin/map"      # two entries
sleep 20
curl --fail-with-body -X POST -H "$H" "$A/admin/merge?lo=9223372036854775808&keep=left"
idle && curl -s -H "$H" "$A/admin/map"      # one entry
```

When the writer has ended (its last line is `"t":"end"`), check, then stop
the node and remove its data:

```sh
wait $W
python3 bench/shardcheck.py --log $D/run.ndjson --target $N
grep '"t":"status"' $D/status.ndjson
kill "$(cat $D/node.pid)"; rm -r $D
```

The status log then shows each change's steps (on one idle node a change
takes a fraction of a second: `copying`, `cleaning`, then `idle` with
`last_ended` one higher), and the checker passes with every key listed once
through the node.

On several nodes, give every node to the writer, the poller and the checker
(`--target` once for each), and use a bucket shared by the nodes as in the
example's README. `wasmkeep actor where --bucket … default/kv/users.0 default/kv/users.1`
(the implicit app; `--app TENANT/APP kv/users.0` for a deployed one)
says which node runs each shard, so the source's or the target's node can be
stopped while the poller shows a step.
