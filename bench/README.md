# Benchmarks: how to run them

What was measured is in [docs/about/benchmarks.md](../docs/about/benchmarks.md); this page is
how to run it again. Results go to `bench/results/`, and a number in the docs comes
from a file there.

| Harness | What it measures |
| --- | --- |
| [`measure.py`](#release-comparison) | Four workloads for a tagged release |
| `run.sh`, `bucket.sh`, `cluster.sh` ([below](#reproduce)) | The suites on one machine, and the comparisons with workerd and celld |
| `soak.sh` | Three nodes on a real bucket, killed in turn ([what it does](../docs/about/benchmarks.md#when-a-server-dies)) |
| [`kill/`](kill/README.md), [`ledger/`](ledger/README.md) | The kill test, and writes that each carry an id |
| `room.sh` ([below](#one-big-room)) | One room actor and its sockets |
| `room-group.mjs` ([below](#reconnecting-room-harness)) | A room past one actor, through the SDK's client |
| `idle-requests.py` ([below](#bucket-requests-at-rest)) | What an idle cluster asks of its bucket |
| [`nodes.py`](nodes.py) | With the release CLI, `(cd bench/ledger && cargo build --release --target wasm32-wasip2 --features durable --target-dir target/durable)` and local Moto, run `python3 -I bench/nodes.py --endpoint http://127.0.0.1:5055 --output nodes.csv` for 3, 6 and 9 nodes. Add `--smoke` for a short run. |
| [`restart.py`](restart.py) | How long a restarted node of three takes to be ready (`--down-s 0`: right after its stop), and what its peers get from it right after |
| [`fronts.py`](fronts.py) | What a front costs for each request, in each language |
| [`channelsload/`](channelsload/README.md), [`aggload/`](aggload/README.md), [`shardload/`](shardload/README.md) | Channels, aggregation trees, sharded maps |

## Node counts

`nodes.py` schedules up to 100 writes per second. Latency starts when each
write is due, including any wait for a worker. The summary divides completed
writes by the longer of the scheduled duration and the time to the last
reply. A star marks a rate below target. Idle request rates use the time
between the midpoints of each node's two metrics requests.

In earlier runs, queueing could make the reported median and p99 too low
and hide a missed rate. Omitting scrape time could inflate idle requests
per second, both per node and in total. A late sample could also report an
even split outside the restart window. These calculations do not change
the measured CPU time, memory, forwarding share, takeover or readiness times.

## Release comparison

Run from the repository root on a quiet Linux x86-64 machine. Use Python
3.11 or later, Node, npm, esbuild and the workspace Rust toolchain.
Keep the same disk, CPU allowance and loopback bucket for every product.
The [settings](measure/settings.json) give the load, order and write policy.

WasmKeep, workerd, celld and Rivet each run **one server** for `hot`,
`many`, `room` and `wake`, including modes that use a bucket. Restate runs
`hot` and `many` on one server. Only `failover` uses **three servers** per product.

Fetch these dependencies before going offline. Keep the npm lock files.
The celld fetch needs a signed-in GitHub CLI. It verifies the release attestation.

```bash
npm ci --prefix bench/workerd
npm ci --prefix bench/rivet
npm ci --prefix bench/restate
bash bench/celld/fetch.sh v0.6.3
uvx --from 'moto[server]==5.2.5' moto_server --help
```

The pins are [workerd](workerd/package.json) 1.20261227.1, celld 0.6.3,
[RivetKit](rivet/package.json) and its engine 3.1.7, and ws 8.23.4.
The native engine comes with the RivetKit install. Keep optional packages.
One of them, `@rivet-dev/services`, has no open licence. Nothing here uses it.
[Restate](restate/package.json) uses server 1.8.2 and JS SDK 1.19.1.
The server uses the Business Source License 1.1. It is not open source.

Use the cached Moto server for smoke only. The driver also accepts
`moto_server` on PATH. Smoke builds debug binaries and release guests.
It reports checks and saves no timings. Run the products in sequence.
On a machine with CPUs 0 to 3 available, use this loop.

```bash
for product in wasmkeep workerd celld rivet restate; do
  taskset -c 0-3 env CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=4 UV_OFFLINE=1 \
    python3 -I bench/measure.py smoke --product "$product"
done
```

For one smoke round of the gated hot counter alone, with Moto and the
build dependencies cached, run

```bash
CARGO_NET_OFFLINE=true UV_OFFLINE=1 python3 -I bench/measure.py smoke --system wasmkeep-gated --case hot
```

Allow roughly 20–30 seconds after the build. The single server waits
about 15 seconds on its first start. The two clients write to
one actor for half a second. The rest includes calibration, two deploys and
checks. Repeat `--system` or `--case` to select more. The smoke cases are
`hot`, `many`, `room`, `wake` and `failover`. Use `--product wasmkeep` for
all three WasmKeep modes. A local-only selection starts no bucket.

### Record on the release commit

Use a clean checkout. HEAD must carry the tag `v` followed by the version
in `[workspace.package]` in the root Cargo.toml. Only `bench/results` is
excluded from the clean check. Use a disposable local S3 bucket.
The [Compose example](../deploy/compose/compose.yaml) pins a MinIO image.
Set `WASMKEEP_COMPARE_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and `AWS_ENDPOINT` in the environment. Only a loopback
endpoint such as `http://127.0.0.1:9000` is accepted. A fresh prefix per
trial keeps writes separate. Remove the disposable bucket after the run.

Choose the same machine class each time. The choices are `dedicated-disk`,
`dedicated-tmpfs`, `vm-disk` and `vm-tmpfs`. Run one workload at a time.
The counter command includes both cases.

```bash
python3 -I bench/measure.py counter --machine dedicated-disk
python3 -I bench/measure.py room --machine dedicated-disk
python3 -I bench/measure.py wake --machine dedicated-disk
python3 -I bench/measure.py failover --machine dedicated-disk
python3 -I bench/measure.py table bench/results/*-"$(git rev-parse --short=12 HEAD)"-measure-*.csv
```

To record a subset, add one `--system` per mode to a workload command, for
example `--system wasmkeep-bucket --system wasmkeep-gated`. The same release
checks and five rounds apply. Give the table command one CSV per workload,
all recorded with the same selection. It prints Markdown.
Each raw row records a run, including failures. The table checks all five
rounds and their order. It rejects mixed inputs and repeated suites.
Counters have eight modes. Room, wake and failover each have seven.
Rotate one place each round. Each mode occupies five positions in a full
run. Running first or last can still affect the comparison.
The table also checks older rotations from before Restate and before `wasmkeep-gated`.
One failed run replaces that row's median and range with a failure.
An interrupted run leaves a partial file. Never use it as evidence.

### What a run checks

- **Counters.** Warm each actor with a write. Then write for a fixed
  time to one actor or to many. Check every ID and sequence number against
  the final export. Include the warm writes in the audit only.
- **Room.** Open 50 sockets a second. Then one of them sends at a fixed rate.
  Check every frame on every socket, including the writer. Check the stored
  messages too. Report the longest time from send to last receipt.
- **Wake.** Save one ID per actor. Set a mark in memory and read it back.
  After the idle wait, the first read must find the saved ID and a cold
  mark on every actor. Never retry a warm result. Keep the wait outside
  the timer. The settings list the idle options for this case only.
- **Failover.** Use actors owned by the first node.
  Require both peers to see their warm marks (for Restate see below).
  Write through the peers. Kill the owner after the replies. Poll through
  the survivors until every actor answers cold. Time ends at the last
  such read. Audit all IDs, write again and check both peers. This tests
  process loss between writes.

The first write to an actor is setup, not part of a time. A refused one is
sent again with the same ID, up to five times in all. The table counts the
refusals even in failed rounds. A refusal in the measured part fails the run.

[ledgerload](ledgerload/src/measure.rs) opens one HTTP connection per client.
Each client waits for its answer before sending the next request. Counters
and wake report requests per second and the median and 99th percentile of
individual request times. The client keeps replies in memory for the
[Python audit](measure_load.py). Python also handles setup and recovery polls.

For each of these HTTP cases in each release round, run the same client
against an empty loopback server. Check plain requests and Rivet JSON.
For counters also check Restate JSON. The slowest must reach three times
the fastest audited rate in that case and round. Otherwise mark every
successful run in that group “limited by the client”. The table checks
this again. It shows no summary for a row with a failed or limited round.

### Storage and deployment

Each local mode must keep an acknowledged write across a kill and restart.
Run that check once before each suite that includes it, in separate storage.

- WasmKeep uses the [ledger](ledger/src/lib.rs) and [room](room/src/lib.rs).
  The local mode waits for a disk flush. Both bucket modes use mutual TLS.
  `wasmkeep-bucket` runs `strict`. The 0.31 preview
  `wasmkeep-gated` lets events share an upload while replies wait for the
  bucket. Both run the same guest and the same audits.
  A first deploy under a temporary class name creates the app. Before the
  gated deploy the driver checks recorded heads, an upgrade floor of at
  least 0.31 and every live node's `gated` and `history-by-record` words.
  It checks the deployed manifest and sends a separate durable write to
  each node. The node must count the write, count a gated reply only in
  gated mode and return the stored row. In failover the victim starts
  alone. The two peers join after seeding and pass the same checks before
  the kill.
- [workerd](measure/worker.capnp) and [celld](measure/wrangler.jsonc) run
  the same [SQLite Durable Objects](measure/objects.mjs). Both wait for
  storage before sending. workerd runs on local disk and in its experimental
  bucket cluster. The latter uses one node or three and waits for upload.
  celld runs in bucket mode on one or three nodes. Its separate fleet test
  uses three nodes. Only the first skips the fleet readiness wait.
- [RivetKit](rivet/server.mjs) uses SQLite. One engine uses file system
  storage for a single-machine trial. Ledger requests go straight to the
  engine's HTTP actions. Only the room includes a WebSocket bridge. A new
  engine splits its storage into partitions first. Wait until that is done.
  The cluster test uses three engines and a shared bucket. Start the first
  application alone to seed its actors. Start one application beside each
  remaining engine before the kill. Kill the first application and engine
  together.
- [Restate](restate/server.mjs) runs one Virtual Object per key. Clients
  wait for ingress replies. The server calls a shared HTTP/2 handler.
  There are no WebSockets or resident objects to wake after idle.
  A write preloads the counter's value alone. By default it would carry all
  of the object's state, which grows with each write here.
  The default log flushes before reply on one server. With
  `default-replication = 2`, at least two of three servers flush before
  reply. The config dump shows WAL fsync enabled. The bucket holds snapshots.
  For failover, use the first server's completed invocation count to pick
  keys and check ownership through the last write. Kill that server.
  The handler stays up. Check recovered state without a cold mark.

“Not measured by us” marks a configuration we have not validated. It says
nothing about what a product supports. A missing binary or a failed audit
is an error. Resolve failures before publishing.

## Reproduce

Both entry points require Bash. Full comparisons and `bench/run.sh` require
a soft open-file limit of at least 4096; `compare --quick` requires 1024
(or unlimited). They stop before building,
clearing previous Criterion output or starting a server if the limit is
too low. The floor is the smallest power of two at which the server keeps
every actor of the workload resident: the server sizes its resident-actor
cap from its limit, 256 descriptors reserved, the harness's
`--max-connections 64`, and three per actor (`256 + 64 + 3 * (actors + 2)`).
Below it the benchmark would measure evictions. Full runs create 1,000
actors; quick runs create 100.
Check `ulimit -Sn` and `ulimit -Hn`, then explicitly
raise only the soft limit in a subshell if the hard limit allows it:

```bash
(ulimit -Sn 65536 && ./bench/run.sh)
```

The benchmark harnesses leave their inherited limits unchanged. On Unix,
`wasmkeep serve` separately attempts to raise its own soft limit within the
inherited hard limit, then sizes its connection and resident-actor caps from
the effective limit. This does not replace the harness preflight.
`compare`'s `startup_to_first_response` runs from starting the server to
its first answer to a request, asked every millisecond, with an empty
component cache, so it includes compiling the component. The harness
reads the server's binary once before starting it, so the row does not
depend on whether the binary is in the page cache. Before #725 it asked
every 50 ms and did not read the binary first: those rows read about
51 ms for a server ready in about 26 ms, and about 103 ms when the binary
was read from disk (a fresh copy, or one an earlier bench evicted).
Choose `TMPDIR` deliberately:
RAM-backed storage and disk have very different creation and write costs.
Record the filesystem type with results, using relative paths or placeholders
for local directories.
`bench/run.sh` records the kernel's transparent huge page setting
(`/sys/kernel/mm/transparent_hugepage/enabled`) in a last `thp` column,
`unknown` where there is none. Earlier files (up to `351ea57`) lack it, so
check the machine by hand for those. Since commit `351ea57`
the server turns them off for itself, so its numbers no longer depend on
it, but runs before that on a kernel set to `always` read about twice the
memory per actor (the workstation files `cd48f41` to `dec1a82`). Do not
compare memory across that boundary.

```bash
./bench/run.sh                     # criterion suites + the comparison (if npm is installed)
WASMKEEP_TEST_S3_BUCKET=... ./bench/run.sh   # also failover, with AWS_* pointing at an S3 API
WASMKEEP_COMPARE_BUCKET=s3://... ./bench/run.sh   # also the comparison on a bucket (compare-bucket/ rows)
WASMKEEP_COMPARE_BUCKET=s3://... BUCKET_LABEL=minio-tmpfs ./bench/bucket.sh     # that comparison alone, in a file of its own
WASMKEEP_COMPARE_BUCKET=s3://... CLUSTER_LABEL=minio-tmpfs ./bench/cluster.sh   # three nodes of WasmKeep and celld, with takeovers
target/release/compare --quick wasmkeep-rust workerd   # just the comparison, smaller
```

`compare --bucket` runs each WasmKeep target as a one-node cluster on the
bucket `WASMKEEP_COMPARE_BUCKET` names, each run under a prefix of its own,
so every write is also replicated: its rows are `compare-bucket/...`. Its
`startup_to_first_response` includes the 15 s a cluster node's first start
waits before it listens ([cluster](../docs/operate/cluster.md#flags)). For a local bucket,
the MinIO image the [Compose example](../deploy/compose/compose.yaml) pins
serves on loopback; give it a RAM-backed or a disk-backed data directory
deliberately, as with `TMPDIR`, and record which. `wasmkeep-rust-durable`
is the same counter with its `POST` durable before it returns
(`exec-durable`): fsynced on one node, in the bucket with `--bucket`.
The `celld` target (bucket runs only) is the workerd counter deployed to
one [celld](https://github.com/denoland/celld) node on the same bucket
(`celld-fleet` and `celld-bucket` are its three-node targets);
`bench/celld/fetch.sh` downloads the pinned release and checks its build
provenance with `gh attestation verify` first.

Before publishing evidence, replace personal directory paths and generated
scratch paths with repository-relative paths, `[repo]` or `[scratch]`. Stage
only the intended artifacts, then run `python3 -I scripts/check-benchmark-paths.py`.
It checks the staged Git blobs under all of `bench/` and `docs/`,
so redacting only the working copy cannot conceal an unsafe staged version.
Reviewed system paths, product routes and documentation-site links are allowed;
test files are scanned too. The check recognizes named-home paths and paths
wrapped in Markdown emphasis, validates IPv6 CIDRs, and limits regex/printf
escape exceptions to complete quoted patterns or reviewed printf examples. Adjacent private paths still
fail. An [optional pre-commit hook](../CONTRIBUTING.md#pull-requests)
runs this check locally. CI checks files added or changed by every introduced
commit with `--range BASE..HEAD`, including paths removed before the final commit.
Unchanged files inherited from an old base are not attributed to the PR.
CI runs after publication, so it cannot prevent the initial push. This checks local paths; review logs
for other private information before staging them.

## Regression check on pull requests

A pull request labelled `bench` that changes the runtime, the server or the
benchmarked examples runs [`scripts/bench-ab.py`](../scripts/bench-ab.py) in
CI: the
base it merges into and the change are built and measured on the same
runner, three rounds of the `instantiate`, `http` and `actors` Criterion
suites with the two sides back to back. Each round gives a ratio per
benchmark; the check fails if a benchmark's median ratio is more than 20%
slower. Three rounds at that threshold catch large regressions, not small
ones, and numbers from shared CI runners are not comparable with each
other or with the files in `bench/results/`: only the ratio between the two
sides of one run is, and the job's summary shows it.

`hello/request/raw-hyper` (plain hyper, no WasmKeep code) never fails the
check; if it moved by more than 15%, the runner was too noisy and the run
only reports. A base that cannot be built or measured is reported, not
failed. To run it locally against any revision (it keeps its builds and
results under `target/bench-ab/`):

```bash
python3 -I scripts/bench-ab.py main
```

## Speed check before a release

[`bench/speed.py`](speed.py) compares two versions in a little more than a
minute, on Linux. Both servers run side by side and get the same requests by
turns: a page without an actor, a read, a write, a call from actor to actor,
a new actor, and the replay of a workflow of 2,000 steps. It judges the
server's CPU time per request, because other programs on the machine disturb
it less than they disturb the time of an answer. A case that costs more than
10% extra is measured again, and if it does so twice the check fails.

```bash
python3 -I bench/speed.py BEFORE AFTER
```

Each folder holds the `wasmkeep` of one version and the guests built from that
version's source: `test_actor.wasm` and `wf_bench.wasm` from
`scripts/build-test-guests.sh FOLDER test_actor wf_bench`, `hello.wasm` and
`counter.wasm` from `examples/`. Take both programs from the same place, two
releases for example: two builds with other settings differ by themselves.

A version against itself stays within 5% on a small virtual machine. Numbers
of two runs are not comparable with each other, and none of them belongs in
the docs.

## Bucket requests at rest

[`idle-requests.py`](idle-requests.py) starts three nodes and a loopback proxy for
each, and counts every request by key and status. Build the CLI and the counter
first:

```sh
# Separate terminal; the existing S3 test fixture, no new project dependency:
uvx --from 'moto[server]==5.2.5' moto_server -H 127.0.0.1 -p 5055
python3 bench/idle-requests.py --endpoint http://127.0.0.1:5055 \
  --wasm examples/counter/target/wasm32-wasip2/release/counter.wasm \
  --output bench/results/idle-bucket-requests-repeat.csv   # --apps 1,2,5,10 by default
```

A read once a minute, which a two-minute window catches once to three times by
where it starts, fails when a key is more than one read away from its share.

## One big room

`./bench/room.sh` writes `bench/results/<date>-<commit>-room-<label>.csv`, a row per
measure, named `room/n<sockets>/<mode>/r<rate>/<measure>`. What the room does, and
what was measured: [One big room](../docs/about/measurements.md#one-big-room).

**The load** (`bench/roomload`): `roomload run` opens N sockets, at most
`--ramp` new ones a second, over the `--source-ip` addresses; its first
`--senders` sockets send `--rate` messages a second in all, about 200 bytes
each, carrying the sender and the send time. The sends are open loop
(message k is due at k / rate, whatever the room answers), so a room that
cannot keep up shows as latency and unacknowledged messages, not as a lower
offered rate. Every socket checks the numbers it receives for gaps,
duplicates and order. `roomload sample` reads the node's CPU time, memory
and descriptors from `/proc` and its open sockets and refusals from the
[metrics page](../docs/operate/monitoring.md#metrics). `roomload merge` takes, for each
message, the last socket to receive it over every process, and prints:

| Rows | Meaning |
| --- | --- |
| `latency_last_p50`, `_p99`, `_max` | From the send to the last socket's receipt, over the messages delivered |
| `latency_first_p50` | To the first socket's receipt |
| `delivered_per_s` | Receipts per second, over all sockets, from the first send to the last receipt |
| `sent`, `acked`, `unacked` | Messages sent; acknowledged (seen back by their sender, stored and broadcast, or with HTTP senders answered 200 or 202); not acknowledged before the end |
| `late_messages`, `late_start` | Messages the last socket had more than a second after they were sent (the room fell behind, even if it caught up in the drain); processes that were still connecting at the start time |
| `lost_deliveries`, `duplicates`, `reordered`, `incomplete_messages` | Per socket, numbers it should have had and did not; received twice; out of order; messages some open socket missed |
| `lost_acked` | Acknowledged numbers past the highest the room stored, plus holes in what it stored |
| `room_backpressure` | The room's sends dropped because a client fell 256 messages (or 4 MiB) behind ([WebSockets](../docs/build/concepts.md#websockets)) |
| `handshake_<status>`, `server_close_<code>`, `http_<status>` | Upgrades by answer (`101`, `503` past a limit), closes from the server (`1013`, `1011`), and `POST` answers with `ROOM_HTTP_SENDERS=1` (`429` when the actor's queue is full) |
| `node_cpu_pct`, `node_rss_peak`, `node_fds_peak`, `node_websockets_open_peak`, `node_refused_*` | The node, from `/proc` and its metrics page |
| `load_cpu_pct` | The load processes' own CPU: near a core per process, they measure themselves |
| `outcome_<kind>` | `ok`, or how it broke: `refused` (a 503, 1013, 429: documented limits), `stall` (unacknowledged or undelivered messages, client queues full, 1011), `loss` (a gap, a duplicate, an acknowledged message not stored) or `crash` (the node exited) |

### Run it on one machine

```bash
ROOM_LABEL=workstation BENCH_HOST=workstation ./bench/room.sh
ROOM_SIZES="10 100 1000" ROOM_RATES="100 1000" ROOM_MODES="plain durable batch" \
  ROOM_SECS=10 ROOM_LABEL=workstation ./bench/room.sh
```

Each cell (a size, a mode, a rate) gets a fresh node and a fresh room. The
script checks the soft descriptor limit first (about four per socket on the
node, and one per socket for the load) and changes no system setting.

### Run it on several machines

One load machine reaches one node address with at most its ephemeral port
range per source address (about 28,000 with the default
`net.ipv4.ip_local_port_range` of `32768 60999`), and every socket costs a
descriptor on both sides. For 10,000 sockets and more, set on every
machine, as root and deliberately (these change the system):

```bash
sysctl -w fs.file-max=2097152 fs.nr_open=2097152
sysctl -w net.ipv4.ip_local_port_range="10240 65535"   # load machines
sysctl -w net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535   # the node
ulimit -Hn 1048576; ulimit -Sn 1048576   # in the shell that runs the script
```

and give each load machine several source addresses (`ROOM_SOURCE_IPS`)
when one machine opens more than about 25,000 sockets. Clocks must agree:
latency is measured across machines, so run NTP (chrony) everywhere and
check `chronyc tracking`; its offset is the error on every latency row.

With one node and two load machines, for 10,000 and 100,000 sockets (the
same `ROOM_*` values on every machine; `ROOM_T0` one Unix time, in seconds,
a few minutes ahead, computed once and given to both load machines):

```bash
# node machine
WASMKEEP_ROOM_BUCKET=s3://BUCKET/PREFIX ROOM_LISTEN=0.0.0.0:8080 ROOM_ADVERTISE=http://NODE:8080 \
  ROOM_SIZES="10000 100000" ROOM_RUN=r1 ROOM_DIR=room-r1 ./bench/room.sh node
# each load machine, ROOM_CLIENT=0 and ROOM_CLIENT=1
ROOM_URL=ws://NODE:8080 ROOM_SECS=60 ROOM_CLIENTS=2 ROOM_CLIENT=0 ROOM_PROCS=4 \
  ROOM_SIZES="10000 100000" ROOM_RATES="1 10 100 1000" ROOM_RUN=r1 \
  ROOM_T0=T0 ROOM_DIR=room-r1 ./bench/room.sh client
# then, on one machine, with every client's cell directories and the
# node's sample.txt copied into room-r1
ROOM_SIZES="10000 100000" ROOM_RATES="1 10 100 1000" ROOM_DIR=room-r1 \
  ROOM_LABEL=fleet-3 ./bench/room.sh merge
```

Each machine takes its share of the sockets, senders and rate
(`ROOM_CLIENTS` times `ROOM_PROCS` processes), and the cells start on a
schedule from `ROOM_T0` (`ROOM_CELL_SECS` apart), so every process of a cell
sends at the same moment (`late_start` counts processes that were not
connected in time: raise `ROOM_START_DELAY`). Use the same `ROOM_SECS` on
every machine, long enough that the lowest rate gives each cell a few
hundred messages. The node serves every cell, in rooms named by
`ROOM_RUN`; `merge` counts only the node's samples from each cell's
ramp-up to its last receipt.

## Reconnecting-room harness

[`bench/room-group.mjs`](room-group.mjs) drives the SDK's actual
`RoomClient` against a deployed [ts-big-room](../examples/ts-big-room/README.md)
front. It is separate from the historical single-actor `bench/room.sh` matrix.
It starts no cluster and performs no deployment or failure injection. Run
fleet measurements on a load host, with a dedicated lobby and its real bucket:

```bash
(cd sdks/typescript && npm ci)
node bench/room-group.mjs --url https://room.example.net \
  --clients 10000 --duration 120 --rate 20 --publishers 2 \
  --metrics-url https://node-a.example.net/metrics \
  --metrics-url https://node-b.example.net/metrics \
  --out room-group-r1.json
```

`--rate` is aggregate offered messages per second, shared by paced publishers;
there are no catch-up bursts after slow requests. Unknown publish outcomes
retry the same id (at most three attempts). Clients ramp at at most 500/s,
then wait up to 30 seconds for admission before the timed publishing phase.
`--reconnect-every 5` drops one socket every five seconds to exercise rejoin.
Natural close codes and SDK backoff/recovery are always observed. Custom SDK
fronts must expose the example's join/publish/history/stats JSON contract.

Options for the 10,000-client run ([ADR 0040](../docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md)):

| Option | Meaning |
|---|---|
| `--payload-bytes N` | Message text size. The example front accepts at most 2,000 |
| `--publish-rate R` | Publishes per second per publisher, replacing the aggregate `--rate`. `--publishers 0` makes a clients-only process, which checks completeness against the room head from the front's `stats` call |
| `--ramp STEPS` | Comma list of `join:N:SECONDS`, `hold:SECONDS`, `leave:M:SECONDS`, run from the publishing start, for example `join:8000:60,hold:30,leave:8000:60`. Joins are evenly spaced, leaves take the newest clients first, and `--duration` defaults to the ramp length. Each step is a phase of the results |
| `--stalled-readers K` | The last K initial clients stop reading (their socket is paused, so the server sees a slow client) at `--stall-after` seconds for `--stall-for` seconds, then resume and catch up. They report to their own histograms, not the phases |
| `--url` (repeated) | Clients and publishers take the targets round robin, to reach every node |
| `--history-concurrency N` | History requests in flight per process (256); queue wait is reported |

The generator's own load is in every sample and in `generator`: CPU in cores,
resident memory, event-loop delay, sockets and open descriptors. The result is
marked `generator.valid: false` (and the run exits 1) when at least 10% of
samples show event-loop delay p99 of 100 ms or more or CPU of 0.9 core or more,
or history requests queued for a second: then the load generator, not the room,
was the limit, and the run proves nothing about the room. Add processes (each
with its own artifact) until it is valid. The run also stops at the start if the
open-file soft limit is below peak clients plus history concurrency plus 64.
`phases` hold per-step percentiles and counters; `topology` is the edge/relay
count over time.

The JSON includes the harness Git revision (dirty when applicable), Node
version, settings, admitted clients, delivery/repeat/void/reset counters,
reconnect attempts and times, 4801/4802 counts, publish failures and retries,
and one-second topology samples (sampling can slip while endpoints time out).
`gaps_recovered` counts nonempty history pages requested with an `after`
position, not distinct outages; `recovered_messages` counts items applied
from those pages. `repeats` counts numbers the SDK handed the application
(`onMessage`) at or below one it already had, without a void range or a
reset in between: it must be 0, and a nonzero count fails the run. Delivery
is at least once on the wire (ADR 0040, client rule 3), and the SDK discards
what arrives twice; `discarded_catchup` counts its discards (`onRepeat`) of
numbers at or below the highest one a history page of that client carried
(the live frames held while a page was in flight, the rows a page repeated),
which a stalled reader's
catch-up produces under steady publishing. `discarded_live` counts any other
discard, a live re-send with no history page involved. Before schema 3,
`repeats` counted the SDK's discards. Reconnect latency runs from disconnect
detection to the next ready frame, not to completion of history recovery. Delivery latency
runs from the originating publisher's monotonic timestamp to each recipient,
including HTTP replay; it needs no synchronized server clock. Percentiles
are bounded-memory logarithmic histogram upper bounds within 1% or 1 ms;
all deliveries count, but only this process's tagged messages enter latency.
Separate load processes must keep their own artifacts; do not average their
percentiles. A successful run is not proof that every client saw every number.

Samples report persisted edge/relay counts and, if exposed at each optional
Prometheus URL, `process_cpu_seconds_total` and
`process_resident_memory_bytes`. CPU is cumulative seconds; derive utilization
from consecutive samples. Missing metrics are `null`, never zero. URLs,
credentials, response bodies and local filenames are not included in results.
Add reviewed deployment revision, hardware, bucket, storage and confirm-mode
metadata before comparing runs; the driver cannot infer those remotely.

For a bounded local correctness smoke, install the SDK dependencies and use
prebuilt CLI and components (`examples/ts-big-room`, and `examples/sharded-kv/directory` and
`examples/patterns/big-room` with `cargo build --release --target wasm32-wasip2`), then run:

```bash
python3 -I scripts/check-room-bench.py
```

The script starts a temporary loopback node without a bucket, runs 16 clients
that grow to 24 and shrink to 18 over a short ramp, with one stalled reader,
1,500-byte messages at four messages/s and forced reconnects, drops one
received frame to exercise HTTP gap recovery, checks the
delivery/reconnect/recovery/phase/topology/generator output and that the
application saw no repeat, and removes its
data and results. A 4802 close is not required: a paused loopback socket does
not fill its buffers in that time.
Its total timeout is under 30 seconds. `WASMKEEP_BIN` selects a prebuilt CLI.
Direct `--smoke` runs require loopback URLs, at most 32 clients in total, 15
publishing seconds, five messages/s, two publishers, two stalled readers and
64 KiB messages. Neither smoke is fleet evidence.
`node --test bench/test/*.test.mjs` checks the harness itself against a
mocked transport, including a stalled reader whose held live frame overlaps
its history page (a discard, not a repeat); `./scripts/check.sh` runs it when
the harness, its tests or the SDK's room client change.

Output goes only to the explicitly supplied `--out`, written through a
partial file on completion. Keep raw runs in scratch storage. Publish only
reviewed, redacted evidence under `bench/results/`, named
`<date>-<commit>-room-group-<label>.json`, following the publication-path rules
[above](#reproduce). See the [three-node test on 0.10.0](../docs/about/measurements.md#a-big-room-on-three-nodes-0100)
from 2026-11-30.
