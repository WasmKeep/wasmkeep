# The kill test

Three nodes on three machines and a real bucket, one node killed with SIGKILL
every few minutes, and afterwards every acknowledged durable write looked for,
through each node and in the bucket alone. See the [test criteria](../results/2026-12-30-v0.28.0-kill-test/gates.md)
and [results for 0.28.0 on 2026-12-30](../results/2026-12-30-v0.28.0-kill-test/README.md).

- `crates/wasmkeep-cli/tests/soak.rs` drives the [main load and kills](../../docs/benchmarks.md#what-the-soak-measures).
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
  sample before shutdown. Both apps must have three live nodes advertising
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
- `leftover.py` looks at what a clean stop leaves on a witness when the bucket is slow,
  and `deletes.py` at how long the bucket takes to delete. Neither has gates.
- `end.sh` is the end that every cell has: every actor read from the bucket and
  through each node, one more write through each, and `cluster verify --deep`.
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
