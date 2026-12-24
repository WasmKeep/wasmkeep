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
- `bench/shardwindow.py` reads the poller's log: each change's steps and its
  closed window.
- `bench/metrics_delta.py` compares the nodes' metrics pages read at the
  start and the end of a run (`--scrape`).

## The writer

`shardload run --keys N --rate R --duration S` writes keys `PREFIX0` to
`PREFIX(N-1)` (`--key-prefix`, `key-` by default), one operation in flight
per key and `R` operations a second over all keys, for `S` seconds. Write
`n` of a key carries the value `GEN-KEY-n` (`--gen`, `g0` by default),
padded with `.` to `--value-bytes` bytes, so every value is unique and a
key's values are ordered. With `--reads`, every second operation of a key
is a `GET` of it instead (logged `read`, never retried), so half the
operations are reads. Key `i` goes through the app actor `writer(i % A)`
(`--actors A`, `--actor-prefix`), starts on target `i` and moves to the next
target with each operation.

An app actor runs one request at a time, so with few of them one slow write
holds every later request of the keys behind it, and the run measures the
generator's queue rather than the store. `--actors-per-rate X` sets
`A = ceil(X * R)`; 4 to 8 keeps each actor's queue short at the knee. The
actors are then the generator's own (`writerg0-0`, `writerg0-1`, … for
`--gen g0`), so generators do not share them. Keep `X` the same over a
ladder's steps: a step that reaches new actors starts them cold.

Keys start `1/R` seconds apart, so one generator spreads its operations over
the interval. Several generators at the same rate would still send
together: give generator `g` of `G` the phase `g/G` written as a decimal
(`--phase 0`, `--phase 0.333`, `--phase 0.667` for three), or
`--phase random`.

A failed attempt (connection error, `5xx`, no answer) is sent again with the
**same value**, to the next target, until it is acknowledged, `--max-attempts`
(12) have failed (with the default waits, after about 30 to 55 s of
refusals) or `--give-up-secs` (120) have passed. The wait before a
retry doubles from `--retry-ms` (250) up to `--retry-max-ms` (8000), each
drawn between half and all of it, so writers refused together do not come
back together. An attempt not answered within `--timeout-ms` is logged
`timeout` and **then waited for** (up to the give-up time): no other attempt
of that write starts while the first may still be applied, and its late
answer counts (`"late": true` on the `ack`; for a knee, a late answer
was not answered in time). Any other answer is not
retried. Give each generator writing the same store its own `--gen` **and**
its own `--key-prefix`: the checker orders a key's writes by their number.

The generator raises its open-file limit to the hard limit (one connection
per request in flight; the `start` line says what it got). `--scrape URL`
(repeatable: each node's `http://HOST:9200/metrics`) reads the page at the
start and at the end of the run into `LOG.start-I.prom` and
`LOG.end-I.prom`, beside the log; `python3 bench/metrics_delta.py --log LOG`
then gives what each node counted during the run: a direct durable write's
time (`wasmkeep_durable_write_seconds`), the mailbox wait by class, events by
class and outcome, and bucket requests. Its percentiles are the bounds of
the histogram's buckets (0.25 s, 1 s, 5 s, …): they say where time went,
and are too coarse to set a bound's number.

The log (`--log`, which must not exist) has one JSON object per line, times
in Unix seconds:

| `t` | Fields |
| --- | --- |
| `start` | the settings |
| `sent` | `key`, `n`, `value`: a write's first attempt |
| `ack` | `key`, `n`, `value`, `version` (the PUT's answer), `target`, `attempts`, `ms` (since `sent`), `late` (the answer of an attempt logged `timeout`), `shard` and `map` (below) |
| `err` | `key`, `n`, `value`, `target`, `ms`, `reason`: `http-503`, `connect:…`, `timeout`, `late-…` (the attempt waited for after its timeout failed), `refused-STATUS` (not retried) or `gave-up` (the write ends unacknowledged) |
| `read` | `key`, `status` (or why there was none), `ms`, `target`, `shard`, `map` |
| `scrape` | `at` (`start`, `end`), `url`, `file` (or `reason`) |
| `end` | counts: `sent`, `acked`, `late`, `errors`, `timeouts`, `gave_up`, `refused`, `reads`, `read_ok` |

`shard` and `map` are the answer's `x-shard` and `x-shard-map` headers: the
shard that answered and the map version under which that shard served the
key (the shard's own, not the caller's snapshot), when the app sends them.
The checker fails when two shards answered one key under one map version,
or when a key was answered under a lower version after a higher one.
`examples/sharded-kv` sends them on every `PUT` and `GET` of a key
(`MapClient::last_answered`); a shard built with an SDK before 0.16.1 names
no map version, and then the answer has no `x-shard-map`.

## The poller

`shardload status --target … --out FILE` asks `GET PATH/status/admin/status`
every `--interval-ms` (200 by default), going on to the next target when one
does not answer, and writes a line each time the answer changes, plus one
for each failed poll. When no node answers a poll, the wait before the next
doubles, up to 5 s, so the poller does not add to the load of slow nodes:

| `t` | Fields |
| --- | --- |
| `status` | `raw`, `step` (the source's step; `unknown` once the source has finished and before the keeper has ended the change; `idle`), `op`, `source`, `shard` (the target), `last_ended`, `target` (the node asked), and any other `NAME=VALUE` of the answer (`pages`, `closed_ms`, `reopenings`, `delta`) |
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
when a key's acknowledged versions do not grow; and when two shards
answered one key under one map version, or a key was answered under a
lower map version after a higher one (the `shard` and `map` fields). The
report's `two_shards_checked` is false when no line had them;
`--require-shards` then fails the check. A key never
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

## The closed window

```sh
python3 bench/shardwindow.py --status status.ndjson --interval-ms 200
```

prints, for each change in the poller's log, its steps (when each was first
seen and how long until the next) and its closed window: from the first
poll showing the source `closed`, `sealed` or `committed` (its range refused
`503 closed`) to the first poll showing a later step or `idle`, each end
known to one poll interval. The source's own `closed_ms` and `reopenings`
are reported when the status answer carries them. A change that started
and ended between two polls only moves `last_ended`: it is counted in
`not_seen`, and `--require-window` exits 1 when a change was not seen or
ended without a measured window. Poll at 200 ms only a status call that
asks no shard: a poller of a call that reads every shard times out under
load, and on one idle node that call took about 300 ms a poll during a
copy, longer than the window itself. The example's `admin/status` asks only
the keeper, the map and the change's source (`Admin::source`).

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
