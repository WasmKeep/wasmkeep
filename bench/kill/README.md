# The kill test

Three nodes on three machines and a real bucket, one node killed with SIGKILL
every few minutes, and afterwards every acknowledged durable write looked for,
through each node and in the bucket alone. See the [test criteria](../results/2026-12-31-v0.31.0-kill-test/gates.md)
and [results for 0.31.0 on 2026-12-31](../results/2026-12-31-v0.31.0-kill-test/README.md).

- `crates/wasmkeep-cli/tests/soak.rs` drives the [main load and kills](../../docs/about/measurements.md#what-the-soak-measures).
- `bench/ledgerload` and `extra.py` add writes that carry an id, in a strict, a
  batched and a `peer-held` class, plain writes told apart, and WebSocket
  rooms.
- `node.py` runs the node on each machine, as its child, and kills it on
  request.
- `run.sh` runs all of it and the reads (`collect.py`); `check.py` gives the
  verdict.
- [`PLAN.md`](PLAN.md) says what a kill test must contain.
- `tamper.sh`, as `KILL_TAMPER` of a run of 360 s, takes acknowledged writes
  away near its end: the verdict must then be FAIL.

- `pairs.py` is another test on the same nodes: it kills an actor's node and its
  witness together, round after round, and `pairs_check.py` judges the rounds
  ([gates](../results/2026-12-29-v0.26.0-kill-test/gates.md)).
  Its rounds `hung` need `uploads.py` before each node's bucket: a relay that reads the
  requests, signs them again and holds only the uploads of segments
  ([gates](PLAN.md#uploads-that-hang-the-gates)). So do its rounds `told`, in which an upload of a
  dead node lands after another node answered a read ([gates](PLAN.md#what-a-read-said-stands-the-gates)).
- `rule.py` records app status and metrics in `rule.jsonl`. It takes a final
  sample before shutdown. Both apps must have every live node advertising
  `history-by-record`, and each node must return readable metrics for the check.
- `tenures.sh` runs the cells in which nodes hold their actors for long, and the one
  about starts: `tenures.py` makes the load, the deaths, the clean stops and the
  starts, and `tenures_check.py` judges. `pairs.sh` runs the rounds of `pairs.py` as
  a cell.
- `apps.sh` runs the cell of two apps that begin with the version under test, one of them
  encrypted: `apps.py` deploys nothing, but writes their project files, makes the load, the kills and
  the readings, and searches every object of the bucket for text in the clear;
  `apps_check.py` judges. Their component is `bench/keeper`.
- `pause.py` sets the pause after each kill of many deaths beside that of an earlier run.
- `unused.py`, beside the load of `tenures.sh RUN_DIR --unused ...`, writes actors that nobody uses after that, counts
  the local copies that each node removes, and judges whether every value is still there
  ([gates](PLAN.md#unused-copies-the-gates)).
- `leftover.py` looks at what a clean stop leaves on a witness when the bucket is slow,
  and `deletes.py` at how long the bucket takes to delete. Neither has gates.
- `end.sh` is the end that every cell has: every actor read from the bucket and
  through each node, one more write through each, and `cluster verify --deep`.
- `trouble.py` stops the bucket for a minute, again and again, while gated answers wait for it, and records each
  node's memory. `trouble_check.py` judges ([gates](PLAN.md#the-bucket-stops-under-gated-answers-the-gates)).
- `getprobe` (small GETs through the node's own bucket client), `sample.py` (its CPU
  limit and connections) and `reads.py` look for why a restore's reads get slower
  ([plan](../results/2026-12-24-v0.18.3-restore-reads/gates.md)).
- `relay.py` is a TCP relay to put before a test node's cluster port, or before
  the bucket: it can stall, reset or delay what one address sends, without a
  firewall rule. It sees no request, only bytes. `leftover.py` uses it.

## Run

1. Build `ledgerload`, the harness (`cargo test --release --no-run -p
   wasmkeep-cli --test soak`) and four guests (`bench/ledger`, `bench/room`,
   `bench/keeper` and the server's test actor) from the tag under test, so that they use its
   interface.
2. Set `KILL_BUCKET` to a fresh test prefix. Before starting any node, run
   `wasmkeep app format --enable --app kill/held --bucket "$KILL_BUCKET"`. Then deploy `kill/main` with `t` and `tb` (the test actor),
   `ledger`, `ledgerb` and `room` (`--writes ledgerb=batched --writes tb=batched`);
   deploy `kill/held` with `ledgerh`, `hledger` and `hledgerb`
   (`--writes hledgerb=batched`).
3. On each machine, `node.py` with `wasmkeep serve --node-file`: node ids `a`,
   `b`, `c` and hostname `t` for `kill/main`, `held-a`, `held-b`, `held-c` and
   hostname `held` for `kill/held`; `POST /start` to each.
4. Run `wasmkeep cluster upgrade finalize --app kill/held --bucket "$KILL_BUCKET" --yes`, then deploy
   `kill/held` again with `--writes ledgerh=peer-held` too.
5. `run.sh`, then copy each node's events file beside its results as
   `events-a.jsonl`, `events-b.jsonl`, `events-c.jsonl` and its log as `node-a.log`
   and so on, and run `check.py`.

## Six nodes on three machines

Run [the cell](PLAN.md#six-nodes-the-gates) once with the released binary
and a fresh prefix in a real bucket. It needs only the ledger guest. Enable
recorded heads for **both** apps before deploy. Deploy `kill/main` with
`ledger` and `ledgerb` (batched), `kill/held` with `hledger`, `hledgerb`
(batched) and `ledgerh` (peer-held), all open. Start six processes under
`node.py` as above, a/b together, c/d together, e/f together. Each serves
both apps, with ids `a` and `held-a` and so on. Give each its own data and
cache directories and listeners, including the TLS cluster port. Finalize
both apps with all six up.

Set `KILL_BIN` to the absolute path of the same binary on the driver,
`KILL_BUCKET` to the shared prefix and `AWS_ENDPOINT` (path style),
`AWS_REGION`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` as for
`pages.py`. Each entry below is `ID=ADDR:HTTP:CTL:METRICS`, where CTL is
the private control port of `node.py`. Only allow the driver there.

```sh
export KILL_NODES="a=$A b=$B c=$C d=$D e=$E f=$F"
bench/kill/tenures.sh "$run" six
# Copy events-a.jsonl through events-f.jsonl and the six node logs into "$run".
python3 -I bench/kill/tenures_check.py "$run" --six
python3 -I bench/test_tenures_check.py --six "$run"
```

The last command checks that damaged copies fail. For the loopback trial
use `six --short` with six separate addresses, the local binary and Moto.
It kills at 35 and 110 s, restarts after 40 s and ends load at 195 s.
The usual three-node commands still take `KILL_A`, `KILL_B`, `KILL_C`
and the three shared ports when `KILL_NODES` is unset.

## Paused owners and moving clocks

Run from the repository root on 64-bit Linux, with Python 3.11 or later,
`cc`, and `moto_server` on PATH (the version in `scripts/s3-suites.sh`).
The local runner uses only loopback, picks ports, runs one Moto and three
`wasmkeep serve` processes under `node.py`, and puts `uploads.py` in front of
node a. It takes a **new directory** for each cell. These commands use
cached build inputs.

```sh
cargo build --offline --locked -j8 -p wasmkeep-cli
(cd bench/ledger && cargo build --offline --locked -j8 --release --target wasm32-wasip2)
(cd crates/wasmkeep-server/tests/guests/test-actor && cargo build --offline --locked -j8 --release --target wasm32-wasip2)
python3 -IB bench/test_clock.py
python3 -IB bench/kill/live.py paused target/paused
python3 -IB bench/kill/live.py clock target/clock
python3 -IB bench/test_live_check.py target/paused/trial.json target/clock/trial.json
```

Each run invokes `live_check.py` and exits nonzero on failure. To replay, use
`python3 -IB bench/kill/live_check.py target/clock/trial.json`. The controls
in `test_live_check.py` require passing inputs and break copies in memory.
Without arguments they use the two runs in `recorded/`. The saved pause
lacks the bucket answer. The controls check that the judge rejects it.
A new trial must show a successful answer to a held upload between pause and resume.
Keep the run directory, including the node logs, events, data directories,
relay log, status samples, operations and exports in `trial.json`, and
`verify.log`. Moto itself is in memory. The [gates](PLAN.md#a-live-owner-the-gates)
apply to both sizes of installation.

### On three machines

Use the same driver with `--remote`, once per fresh prefix. Use the
`KILL_A`, `KILL_B`, `KILL_C`, `KILL_CTL`, `KILL_HTTP`, `KILL_BIN`,
`KILL_BUCKET` (include the prefix), `KILL_RELAY` and AWS settings of
`pairs.sh`. The driver and the relay need the bucket's path-style
`AWS_ENDPOINT`. Use a dedicated private test network and allow only the
driver on the controls. Leave all machines' own clocks synchronized.

1. Use **one** app, `kill/main`. Enable recorded heads with `app format
   --enable` before first deploy. Deploy `ledger`, `ledgerb`, `ledgerh` from
   the ledger guest and `t` from the test actor, all open, with
   `--writes ledgerb=batched --writes ledgerh=peer-held`.
2. On a, start `uploads.py` as for hung uploads. Use its listening address as
   the endpoint of a alone. The relay signs again on its own clock, so this
   measures leases and alarms without a provider rejecting old signatures.
   For the clock cell build
   `cc -O2 -fPIC -shared bench/kill/clock.c -o target/clock.so` there.
3. On each machine run `node.py` with a fresh log and events file, and on a
   alone in the clock cell add `--clock target/clock.so` before `--`.
   Give it `wasmkeep serve --app kill/main --no-placement --blob-links node`
   and the corresponding bucket, node id (a, b or c), fresh data and cache
   directories, listener and advertise flags, including the TLS cluster
   listener. Use the default text log with timestamps. Leave the children
   down. The driver starts and stops them. Keep the logs and events on each
   machine alongside the driver's results.

## Gated answers

Run [the cell](PLAN.md#gated-answers-the-gates) on an isolated test network
with three servers and a fresh bucket prefix. Allow only the driver to reach
the controls, the metrics and the open app. Allow only the three servers to
reach the driver's receiver. Set the usual bucket variables on all four.
Use the candidate as `BIN` everywhere. From 0.31 a new app starts at that
floor, with no test version or finalize step.

On the driver, from the root of the same checkout, set `DRIVER` to its
private IP and `RX` to an unused high port. Use the same values throughout.

```sh
(cd bench/ledger && cargo build --locked --release --target wasm32-wasip2 --features gated -j6)
guest=bench/ledger/target/wasm32-wasip2/release/ledger.wasm
printf 'RECEIVER=%s:%s\n' "$DRIVER" "$RX" >receiver.env
"$BIN" app format --enable --app kill/main --bucket "$BUCKET"
"$BIN" deploy --no-project --app kill/main --bucket "$BUCKET" --actor "ledger=$guest" \
  --config ledger=receiver.env --writes ledger=gated
```

On each server, with its own `ID` (a, b or c), `IP`, fresh directory and
absolute binary path, run the following. Keep the ports the same across
servers. Leave the child down. The driver starts it.

```sh
python3 -IB bench/kill/node.py --listen "$IP:$CTL" --allow "$DRIVER" \
  --events "$DIR/events-$ID.jsonl" --log "$DIR/node-$ID.log" -- \
  "$BIN" serve --app kill/main --bucket "$BUCKET" --node-id "$ID" \
  --data-dir "$DIR/data" --cache-dir "$DIR/cache" --no-placement --blob-links node \
  --listen "$IP:$HTTP" --advertise "http://$IP:$HTTP" --metrics-listen "$IP:$METRICS" \
  --cluster-listen "$IP:$TLS" --cluster-advertise "https://$IP:$TLS" --allow-outbound "$DRIVER"
```

On the driver, with Python 3.11 or later, give a new directory. Keep it and
the three sets of logs and events. The first command runs and judges, the
second replays. Exit 1 means a failure, 3 a void trial.

```sh
python3 -IB bench/kill/gated.py --out "$RUN" --binary "$BIN" --bucket "$BUCKET" \
  --node "a=$A" --node "b=$B" --node "c=$C" --http "$HTTP" --ctl "$CTL" \
  --metrics "$METRICS" --receiver "$DRIVER:$RX"
python3 -IB bench/kill/gated_check.py "$RUN"
```

For the short trial from the 0.30 tree only, build the same guest and use
the test version of `scripts/next-release-suites.sh`. Put `moto_server` on
PATH. The fixture creates its own bucket and controls, all on loopback.

```sh
WASMKEEP_TEST_VERSION=0.31.0 cargo build --offline --locked -j6 \
  -p wasmkeep-cli -p wasmkeep-cluster --features wasmkeep-cluster/test-version
python3 -IB bench/kill/gated.py --local --out target/gated --seconds 240 --kills 3
python3 -IB bench/test_gated_check.py
```

The rate for each actor counts successful load writes over elapsed load
time including recovery. The ratio counts the driver's numbered replies
during load, probes included, over successful segment uploads on all nodes
(including the receiving ledger). A last sample just before a kill can miss
an upload. Neither measurement is a gate. The test sees numbers received,
including those in the other ledger that survive until a read. It cannot
see messages lost in transit, calls leaving no record or a premature answer
whose upload beats the kill.

## The bucket stops under gated answers

Run [the cell](PLAN.md#the-bucket-stops-under-gated-answers-the-gates) alone on its three servers, with a fresh
bucket prefix. It takes 15 minutes at most. It needs version 0.31 or later, the ledger guest built with
`--features gated` as above, and the server's test actor. The driver can be a fourth machine or one of the three.
Allow only the driver to reach the controls, the relays' controls and the metrics. Set the usual bucket variables.

```sh
"$BIN" app format --enable --app kill/main --bucket "$BUCKET"
"$BIN" deploy --no-project --app kill/main --bucket "$BUCKET" --actor ledger="$LEDGER" --actor strict="$LEDGER" \
  --actor big="$TEST_ACTOR" --writes ledger=gated --writes big=gated
```

On each server, the relay first. It takes the bucket's own `AWS_ENDPOINT`, path style:

```sh
python3 -IB bench/kill/uploads.py --listen "$IP:$S3" --control "$IP:$RELAY" --allow "$DRIVER" \
  --events "$DIR/uploads-$ID.jsonl"
```

Then `node.py`, as for [gated answers](#gated-answers) but without `--allow-outbound`, and with
`AWS_ENDPOINT=http://$IP:$S3 AWS_ALLOW_HTTP=true`. Leave the node down. The driver starts it. On the driver,
which talks to the bucket itself:

```sh
python3 -IB bench/kill/trouble.py --out "$RUN" --binary "$BIN" --bucket "$BUCKET" \
  --node "a=$A" --node "b=$B" --node "c=$C" --http "$HTTP" --ctl "$CTL" --metrics "$METRICS" --relay "$RELAY"
python3 -IB bench/kill/trouble_check.py "$RUN"
python3 -IB bench/kill/trouble_check.py "$RUN" --bound 67108864
```

The first command runs and judges, the others judge again. `--bound` is the most bytes of answers that a node
may hold. Without it the most is only reported. Exit 1 means a failure, 3 a void trial.

For one machine, add `--short`: about 3 minutes. Give each node its own loopback address with the same ports,
put a local S3 server behind the relays, and leave at least 8 cores to all of it. Its figures show that the
test works. They measure nothing: nodes, relays, bucket and callers share the cores.
