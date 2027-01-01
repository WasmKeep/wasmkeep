# More measurements

Measurements of single parts: languages, workflows, large rooms, restores,
requests to the bucket. Each names the build and the machine that it was made
on, and its raw file. They show how the parts compare, not how fast today's
release is. For that, see [Benchmarks](benchmarks.md).

## The same counter in every language

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01.** The [workstation run](../../bench/results/2027-01-01-c683dd6d0.csv)
used one client program for all servers. Each server ran separately.
Eight clients wrote to 1,000 actors for the CPU and throughput measurements.
TinyGo could not build the example because `runtime.Pinner` was missing.
See [Languages](../build/languages.md) for build paths and supported features.

| Counter | Rust | Zig | C | Standard Go | C# | TypeScript, QuickJS | TypeScript, StarlingMonkey | Python |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Component | 99 KB | 157 KB | 69 KB | 2.79 MB | 929 KB | 2.10 MB | 13.73 MB | 18.72 MB |
| **Server CPU per write** (8 clients) | 137.5 µs | 140.2 µs | 140.0 µs | 215.2 µs | 146.5 µs | 315.9 µs | 506.0 µs | 335.1 µs |
| Writes/s, 8 clients, 1,000 actors | 54,831 | 53,977 | 54,088 | 36,006 | 51,697 | 24,803 | 15,718 | 23,456 |
| Read, resident actor (p50 / p99) | 77.2 / 104.0 µs | 78.8 / 104.6 µs | 88.5 / 114.0 µs | 144.4 / 201.5 µs | 83.2 / 112.4 µs | 190.0 / 308.2 µs | 305.1 / 417.8 µs | 190.0 / 237.8 µs |
| Write, resident actor (p50 / p99) | 85.3 / 115.7 µs | 90.1 / 126.1 µs | 90.5 / 122.5 µs | 156.8 / 271.4 µs | 96.1 / 129.5 µs | 191.4 / 260.4 µs | 314.7 / 398.0 µs | 202.3 / 243.8 µs |
| Memory per resident actor | 261 KB | 316 KB | 251 KB | 1.90 MB | 13.18 MB | 1.20 MB | 3.69 MB | 8.97 MB |
| Server memory, 1,000 resident actors | 328.80 MB | 386.65 MB | 317.41 MB | 2.02 GB | 13.30 GB | 1.32 GB | 3.98 GB | 9.17 GB |
| First request to a new actor (p50) | 0.598 ms | 0.665 ms | 0.609 ms | 0.980 ms | 3.538 ms | 0.950 ms | 1.459 ms | 2.718 ms |
| Process start to first response | 28.2 ms | 43.7 ms | 32.5 ms | 184.8 ms | 109.8 ms | 168.3 ms | 1,048.9 ms | 810.2 ms |

### How to read it

- Rust, C and Zig were within 2% of each other on server CPU per write.
  Keep [Zig's stack setting](../../sdks/zig/README.md) at `--stack 1048576`.
  Its 16 MiB default reserves memory in every actor.
- Standard Go reads took 1.39 times as long at p99 as at the median.
  Writes took 1.73 times as long.
- C# used the most memory per resident actor. With 1,000 resident actors,
  the server used 13.30 GB for C# and 9.17 GB for Python.

## Standard Go against TinyGo and Rust

**WasmKeep 0.16.0 development build `3f8f7b56`, 2026-12-18.**

The same Go counter ([`examples/go-counter`](../../examples/go-counter)),
one source built twice: with TinyGo (`build.sh` there) and with standard
Go through componentize-go
([`examples/go-std-counter`](../../examples/go-std-counter)), next to the
Rust counter, in one run of `bench/run.sh`. From
[`bench/results/2026-12-18-3f8f7b56.csv`](../../bench/results/2026-12-18-3f8f7b56.csv),
on a shared cloud VM with 4 vCPUs (Intel Haswell), not the workstation
of the tables above: compare ratios within this table, not across them.
Go 1.27.4, componentize-go 0.5.4 and TinyGo 0.45.0, installed as CI
installs them (`scripts/install-standard-go.sh`). This run used the
`wit-bindgen-go` bindings for TinyGo.

| Counter | Rust | Go (TinyGo) | Go (standard) |
| --- | --- | --- | --- |
| Component | 99 KB | 116 KB | 2.75 MB |
| **Server CPU per request** (8 clients) | 343 µs | 412 µs | **526 µs** |
| Throughput, 8 clients, 1,000 actors | 9,582 req/s | 8,434 req/s | 6,787 req/s |
| Read, resident actor (p50 / p99) | 375 / 603 µs | 417 / 1,897 µs | 582 / 1,028 µs |
| Write, resident actor (p50 / p99) | 468 / 1,001 µs | 456 / 2,499 µs | 650 / 2,092 µs |
| **Memory per resident actor** | 252 KB | 368 KB | **1.89 MB** |
| Server memory, 1,000 resident actors | 307 MB | 457 MB | 2.03 GB |
| First request to a new actor (p50) | 2.9 ms | 2.7 ms | 4.1 ms |
| Process start to first response (empty compile cache) | 106 ms | 203 ms | 1.38 s |

Reproduce on Linux x86_64 with Go, TinyGo and componentize-go installed
(`export $(scripts/install-standard-go.sh DIR)` for the two standard-Go
tools); `--bench instantiate` keeps the Criterion part to one short
benchmark, the comparison is the same:

```bash
(ulimit -Sn 65536 && ./bench/run.sh --bench instantiate)
```

### How to read it

- **Standard Go costs 1.5× Rust's CPU per request** (526 µs against
  343 µs) and 1.3× TinyGo's; its throughput is 71% of Rust's.
- **Its tail is shorter than TinyGo's.** Reads at p99 take 1.0 ms
  against 1.9 ms on TinyGo, writes 2.1 ms against 2.5 ms: Go's
  garbage collector runs concurrently, while TinyGo's stops the request
  it runs in (the likely cause).
  Its medians are higher (Go's runtime does more per call).
- **Memory per resident actor is 7.5× Rust's and 5× TinyGo's** (1.89 MB):
  every actor has its own Go runtime and heap. 1,000 resident actors took
  2 GB on this machine.
- **Starting is slower.** The 2.75 MB component takes 1.4 s to compile
  on a node's first start (cached afterwards), and a new actor's first
  request 4.1 ms against 2.9 ms for Rust.
- Prefer TinyGo for many small actors or tight memory; standard Go when
  the code needs Go's full standard library or packages TinyGo does not
  build.

## TypeScript on QuickJS against StarlingMonkey

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01.**

The [workstation run](../../bench/results/2027-01-01-c683dd6d0.csv)
compared the [TypeScript counter](../../examples/ts-counter) on QuickJS
and StarlingMonkey with the Rust counter. The `js_work` rows time one
[`/work` request](../../examples/ts-counter/src/work.ts) at a time. Each
request runs four rounds of building 200 records, converting them to JSON
and back, filtering, sorting, formatting, matching a regex and hashing.

| Counter | Rust | TypeScript, QuickJS | TypeScript, StarlingMonkey |
| --- | --- | --- | --- |
| Component | 99 KB | 2.10 MB | 13.73 MB |
| **Server CPU per write** (8 clients) | 137.5 µs | 315.9 µs | 506.0 µs |
| Writes/s, 8 clients, 1,000 actors | 54,831 | 24,803 | 15,718 |
| JavaScript work (p50 / p99) |  | 6.86 / 7.96 ms | 4.30 / 4.71 ms |
| Memory per resident actor | 261 KB | 1.20 MB | 3.69 MB |
| Server memory, 1,000 resident actors | 328.80 MB | 1.32 GB | 3.98 GB |
| First request to a new actor (p50) | 0.598 ms | 0.950 ms | 1.459 ms |
| Process start to first response | 28.2 ms | 168.3 ms | 1,048.9 ms |

### How to read it

QuickJS used 37.6% less server CPU per counter write than StarlingMonkey.
StarlingMonkey used 3.08 times as much memory per resident actor.
For `/work`, the median request took 1.60 times as long on QuickJS.
See [Languages](../build/languages.md#quickjs-or-starlingmonkey)
for the Web APIs available on each engine.

## Between nodes: plain HTTP against mutual TLS

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01.** The `cluster/*` rows in the
[workstation run](../../bench/results/2027-01-01-c683dd6d0.csv) compare
[mutual TLS](../adr/0011-node-to-node-mtls.md) with plain HTTP.

The [test](../../crates/wasmkeep-server/benches/cluster.rs) runs two
pairs of nodes over loopback. Each pair shares an in-memory bucket.
One pair uses plain HTTP. The other accepts only TLS between nodes.
One client sends one request at a time. The nodes reuse connections,
so the times exclude the TLS handshake.

| One request, median | Plain | Mutual TLS | TLS adds |
| --- | --- | --- | --- |
| Counter GET sent to the owner (no hop) | 81.878 µs | | |
| Forwarded GET | 140.180 µs | 154.790 µs | 14.610 µs |
| `actors.call` from one node to the other | 185.189 µs | 200.438 µs | 15.249 µs |

Forwarding a GET added 58.302 µs over plain HTTP and 72.912 µs over TLS
compared with a direct GET. A real network adds its round trip.

## Restore against history length

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01.** The `restore/*` and `list/*`
rows in the [workstation run](../../bench/results/2027-01-01-c683dd6d0.csv)
measure the time to restore an actor on a node that has never run it.
The bucket is in memory.

The suite ([`benches/restore.rs`](../../crates/wasmkeep-server/benches/restore.rs))
runs two nodes sharing the bucket over loopback. A writer gives one
counter N replicated writes. Each write adds one segment, and `on-init`
adds one. The listing tests use the writer's history. For each restore,
the test copies that history and adds one segment for the new actor's
address. The timed request takes the lease, lists the prefix, plans the
restore, downloads and applies the chain, and answers a counter GET.

- **As written.** The writer takes a snapshot every 64 segments and keeps
  every segment and snapshot.
- **Without periodic snapshots.** The test keeps only the initial snapshot
  and replays every segment.
- **After [garbage collection](../adr/0012-bucket-garbage-collection.md).**
  The test keeps the latest snapshot, the segment at its position and
  all later segments.

| Writes (N) | Objects, as written | Segments replayed on restore | Restore, as written | Restore, no periodic snapshots (replays N+2) | Listing, as written | Objects, collected | Restore, collected | Listing, collected |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none | 0 | 0 | 1.135 ms | | | | | |
| 10 | 12 | 12 | 1.286 ms | 1.289 ms | 1.027 µs | 12 | 1.288 ms | 1.055 µs |
| 100 | 103 | 38 | 2.213 ms | 4.548 ms | 9.244 µs | 39 | 2.163 ms | 3.423 µs |
| 1,000 | 1,017 | 42 | 3.172 ms | 35.806 ms | 90.048 µs | 43 | 2.325 ms | 3.744 µs |
| 10,000 | 10,158 | 18 | 9.323 ms | 347.773 ms | 926.083 µs | 19 | 1.460 ms | 1.682 µs |

Medians. With no history to copy, the first request took 1.135 ms before
the other tests and 1.136 ms after them. At 10 writes the writer had
taken only the initial snapshot.

### How to read it

- The writer leaves at most 63 segments after its last snapshot. The
  restore also replays the address change. At 10,000 writes it replayed
  18 segments both before and after collection. Collection cut the
  writer's listing from 10,158 objects to 19.
- Without periodic snapshots the largest restore replayed all 10,002
  segments. Each counter write changed one page.
- A real bucket can require many round trips. At 1,000 keys per page,
  10,158 objects take 11 requests to list. This test did not measure
  remote request counts, peak RSS, larger databases or simultaneous
  restores. The collected rows use copies of histories after applying
  the collection rule. The server's own passes (`--history-retention-secs`, an hour by
  default) are tested in `tests/cluster/`, not timed here.

## Restart and alarm recovery against actor count

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01.** The `restart/*` and
`alarm_recovery/*` rows in the [workstation run](../../bench/results/2027-01-01-c683dd6d0.csv)
use local storage and an in-memory bucket. The three-node restart
test below uses a separate setup.

### Restarting a node

The [restart test](../../crates/wasmkeep-server/benches/restart.rs)
sets an alarm an hour ahead for each actor on one standalone node.
It stops the node abruptly and restarts it on the same directory.

| Actors on disk | Start-up alarm scan | Start to first answer from an actor | Start until every overdue alarm ran |
| --- | --- | --- | --- |
| 1,000 | 123.67 ms | 5.31 ms | 285.52 ms |
| 10,000 | 1.231 s | 5.60 ms | 3.207 s |
| 100,000 | 12.359 s | 5.69 ms | not measured |

Medians. The scan column is `Storage::pending_alarms` alone (the node
runs it at start-up on a blocking thread, then arms what it found). The
last column makes every actor's alarm overdue while the node is down, and
counts until each has run `on-alarm` once (it includes the scan).

The listener does not wait for the scan. At 100,000 actors the first
answer took 5.69 ms. An alarm due at startup could wait about 12.4 s
for the scan. At the same rate a million actors would take about
124 s to scan. That is an extrapolation.

### Restarting a node of three

On 2026-12-24 [`bench/restart.py`](../../bench/restart.py) restarted one of
three nodes ten times per build on a busy workstation. Both builds were
between 0.18.3 and 0.18.4. The nodes used mutual TLS
and a local S3 server with 90 ms added to every request. For one second
after readiness, peers received requests for an actor on the restarted node.

| Build and time between stop and start | Start to ready, median | Range | Requests through peers refused |
| --- | --- | --- | --- |
| [`33288611`, 16 s](../../bench/results/2026-12-24-33288611-restart.csv) | 4.3 s | 4.2–4.5 s | 0 of 50,472 |
| [`17d2f893`, immediate](../../bench/results/2026-12-24-17d2f893-restart-at-once.csv) | 4.1 s | 4.1–4.4 s | 0 of 51,908 |

A complete stop releases the lease. A live peer that does not answer can
still add a 4.5 s wait for the new certificate ([ADR 0011](../adr/0011-node-to-node-mtls.md)).

### Alarm recovery after a node dies

The [test](../../crates/wasmkeep-server/benches/alarm_recovery.rs)
sends all requests to set alarms to one of three nodes. All alarms are
due at the same time. Once the bucket holds the alarm index entries and
uploads have settled, the test kills that node without releasing its
leases. It times recovery from the due time until the number of successful
alarm runs reaches the number set and the index is empty.

The lease lasts 1 s, grace lasts 0.5 s, heartbeats run every 0.3 s and
the sweep interval is 1 s while there is a backlog. An alarm is eligible
for takeover after the lease period plus grace (1.5 s here, 15 s by default).

| Alarms set | Recovery, median | Median × 10 |
| --- | --- | --- |
| 100 | 1.523 s | 15.23 s |
| 1,000 | 1.598 s | 15.98 s |
| 10,000 | 19.648 s | 196.48 s |

The default lease, grace, heartbeat and sweep intervals are ten times
as long. The last column scales the whole time, including delivery work
that does not scale with those intervals. Recovery at the defaults was
not measured.

Each survivor delivers at most 256 alarms per sweep
([`SWEEP_DELIVER`](../../crates/wasmkeep-server/src/actor/alarm_delivery.rs)).
It gives its own shard priority and reserves an eighth of the capacity for
entries overdue by three lease periods including grace. That lets another
node cover a missing survivor
([`plan_sweep`](../../crates/wasmkeep-cluster/src/alarm_index.rs)).
`sim/tests/madsim_alarm_sweep.rs` checks the rate and delivery when views
disagree or a node never delivers its shard.

### Not measured

These tests did not cover a real bucket at this scale, a slower disk,
peak RSS, a cold cache after reboot, more than 100,000 actors or 10,000
alarms, recovery at default timings, or failing or self-rearming handlers.

## Workflow replay against recorded steps

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01.**

Each event that advances a workflow replays the recorded steps from
the start ([ADR 0019](../adr/0019-workflows-as-an-sdk-pattern.md)).
The [workstation run](../../bench/results/2027-01-01-c683dd6d0.csv)
used one Rust guest on one node. A driver calls the workflow through
`actors.call`. The runner loads the steps, replays their integer results,
reaches the sleep and sets the alarm. The zero-step run includes HTTP,
the call and the runner's own reads.

| Recorded steps | One run (median) | Above zero-step median | Average per step above baseline |
| --- | --- | --- | --- |
| 0 | 0.303 ms | | |
| 10 | 0.332 ms | 0.029 ms | 2.89 µs |
| 100 | 0.544 ms | 0.241 ms | 2.41 µs |
| 1,000 | 3.159 ms | 2.856 ms | 2.86 µs |
| 5,000 | 24.749 ms | 24.446 ms | 4.89 µs |

### How to read it

- The average per step varies. It was lowest at 100 steps and highest
  at 5,000. Each average subtracts the zero-step median before dividing
  by the number of steps.
- The [test](../../crates/wasmkeep-server/benches/workflow.rs) measures
  elapsed time for a successful replay. It does not measure guest CPU
  against the 50 ms budget. It records the steps before timing starts,
  over as many events as needed. It does not test TypeScript.
- If each step wakes the workflow once, 5,000 steps replay about
  12.5 million step positions in total.

## A cluster against a real bucket

### What the soak measures

[`crates/wasmkeep-cli/tests/soak.rs`](../../crates/wasmkeep-cli/tests/soak.rs),
run by `bench/soak.sh`: three `wasmkeep serve` nodes with the default lease
timings, eight clients making durable writes (`exec-durable`) to 60
actors through random nodes, and every 3 minutes one node
killed with `kill -9`, kept down 75 s, then restarted. Before
each kill, alarms are set on 8 of its actors, due at the moment it dies.
Each of its other actors then gets a client of its own, retrying a write
every 100 ms until one is acknowledged.
Two more clients write with a plain `exec` (answered before its upload)
to 20 actors of their own: the acknowledged increments lost are reported
(`plain_lost`: values handed out again, as later writes re-cover a lost
one, plus what the actors no longer hold at the end), not judged, since a
plain write may be lost with its node. For 30 s after each kill, four
readers read the killed node's actors through the live nodes every
100 ms (`takeover_reads_*`: answers, failures, latency).

A run fails if an acknowledged write is lost (at the end, or in a read
during a takeover), a value is handed out twice,
an alarm never fires, or the 99th percentile of "writable again after the
kill" passes 30 s (`WASMKEEP_SOAK_FAILOVER_P99_SECS`; the worst is
reported, not judged).
`WASMKEEP_SOAK_ACTORS` changes the number of actors. Each run keeps
`samples.csv`, one row per write, probe, alarm, kill and restart, which
`bench/soak_samples.py` turns into a line per kill, and every node's
metrics page at each kill.

<a id="a-nodes-death-under-many-actors-before-and-after-reading-during-the-wait"></a>

### Takeover under load

**Build [`f524e576`](../../bench/results/2026-12-24-f524e576-takeover-load.csv) between 0.18.3 and 0.18.4, 2026-12-24.**
`cargo bench -p wasmkeep-server --bench takeover_load -- --delay 90`
ran two nodes in one process on a busy development machine. The dead
node held 40 strict actors with a snapshot and 37 segments each. The
in-memory bucket added 90 ms to every request. One client per actor
retried a write every 100 ms on the survivor, which reads during the wait.

| Time | Run 1 | Run 2 | Run 3 |
| --- | --- | --- | --- |
| Restore, median of 40 | 0.19 s | 0.18 s | 0.18 s |
| Restore, longest | 0.26 s | 0.24 s | 0.26 s |
| Death to acknowledged write, median | 16.4 s | 16.3 s | 13.8 s |

In the third run the node died about two seconds later in its lease.
The restore still needed one listing and one read. A real bucket may
page the listing and take longer under load.

### A node coming back, with and without placement

**WasmKeep 0.6.0 (`14f7ea2`), 2026-11-18.** Placement at wake-up
([ADR 0041](../adr/0041-placement-at-wake-up.md)) sends an actor nobody holds
to a lighter node when it wakes. Three OVH VPS behind a load balancer that
hashes the actor's path, one node taken down and brought back while
clients write, once with placement on (the default) and once with
`--no-placement`; one run each.

| | Placement on | Placement off |
| --- | --- | --- |
| Acknowledged writes lost | **0** | **0** |
| Values acknowledged twice | **0** | **0** |
| Actors that flapped between nodes | **0** | **0** |
| Writes acknowledged | 33,477 | 29,130 |
| HTTP 5xx answers | 84 | 78 |
| Node down until ready again | 101.7 s | 111.4 s |
| Ready until the returned node held 80 % of its share | **9.3 s** | **18.4 s** |
| Actors placed on the returned node | 35 | 0 |
| p99 latency before / while down / after | 635 / 1,250 / 631 ms | 669 / 1,390 / 723 ms |
| Slowest request | 4.39 s | 5.64 s |

From
[`…-14f7ea2-placement-return-hash-lb-ovh-bhs-3vps.csv`](../../bench/results/2026-11-18-14f7ea2-placement-return-hash-lb-ovh-bhs-3vps.csv)
(the 80 % row is `fill_80pct_after_ready`).

- **The returning node took its share in half the time.** 9.3 s with
  placement against 18.4 s without: 35 actors that woke elsewhere were
  sent to it, where without placement it got only what the balancer sent.
- **Nothing lost, nothing flapped.** No acknowledged write was lost or
  acknowledged twice, and no actor moved back and forth, with a hashing
  balancer: the condition ADR 0041 set for keeping placement on by
  default. It stays on by default.
- One run per side: the 5xx counts (84 and 78) and the latency rows are
  not shown to differ beyond run-to-run noise.

### Bucket requests at rest

**2026-12-29, `7213284c3` with shared scheduled reads.** Three processes
on one machine ran the counter with no actor traffic and the default
periods, with 1, 2, 5 and 10 apps in each process, 120 s for each.
[`bench/idle-requests.py`](../../bench/idle-requests.py) counts every request
on the wire by key and status, beside the server's own metrics. It rejects
requests outside the [model](../operate/cluster.md#what-an-idle-cluster-asks-of-the-bucket).
For each key it allows 10% of the expected count or one request per loop
that uses the key, whichever is larger ([how to run it](../../bench/README.md#bucket-requests-at-rest)).

The [wire counts](../../bench/results/2026-12-29-7213284c-dirty-idle-requests/after.csv)
below are requests per second per process, averaged over the three.
They include the collector and any usage work in the window.

| Apps | GET of `nodes/*` | Other GET | PUT | LIST | HEAD | All |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1.125 | 0.783 | 0.508 | 0.156 | 0.003 | 2.575 |
| 2 | 2.250 | 1.233 | 1.017 | 0.228 | 0.003 | 4.731 |
| 5 | 5.583 | 2.583 | 2.528 | 0.442 | 0.003 | 11.139 |
| 10 | 11.000 | 4.833 | 5.000 | 0.794 | 0 | 21.628 |

With ten apps, each process reads 30 heartbeats every 3 s and reads
the same 30 once more at discovery every 30 s. In the
[paired runs](../../bench/results/2026-12-29-7213284c-dirty-idle-requests/README.md),
sharing discovery saved 9 GET/s per process and sharing `control/changed`
saved another 3 GET/s. Each app still writes its node lease every 2 s.

These are local counts. Retries and pagination add requests on a remote
bucket. The raw file shows wire counts and metrics separately. Do not
add the two views.

### Single operations behind a delay

The [request trace](../../bench/results/2026-12-29-7213284c-dirty-idle-requests/README.md#one-operation-at-a-time)
counts 16 turns for the first actor of an app. The two format checks start
together. The [request ledger](../../crates/wasmkeep-server/tests/request_ledger.md)
gives the requests each operation waits for in sequence. A test checks it
at every pull request.

**2026-12-23, `5d1a9a01`.** A separate run measured what one operation
costs when the bucket is far. Each ran alone, with a fixed delay on
every request to the bucket.

From [`…-5d1a9a01-single-operations-delayed-bucket.csv`](../../bench/results/2026-12-23-5d1a9a01-single-operations-delayed-bucket.csv):
five repeats (three for the first actor of an app), median and range in
milliseconds.

| Operation | 0 ms | 20 ms | 200 ms |
| --- | --- | --- | --- |
| create, the first actor of an app | 2.9 (2.6 to 7.2) | 365.3 (364.0 to 370.3) | 3426.3 (3424.6 to 3430.8) |
| create | 4.4 (2.5 to 8.1) | 154.8 (152.1 to 157.2) | 1416.3 (1413.2 to 1427.6) |
| read, resident | 0.6 (0.6 to 0.6) | 0.7 (0.5 to 3.9) | 0.8 (0.7 to 0.9) |
| read, forwarded, over 1 s after the last | 0.9 (0.6 to 1.1) | 22.3 (22.0 to 26.5) | 203.7 (201.4 to 205.9) |
| read, forwarded, under 1 s after the last | 0.6 (0.5 to 0.7) | 0.5 (0.5 to 1.2) | 0.5 (0.4 to 4.3) |
| write, strict, plain | 0.8 (0.7 to 1.3) | 2.1 (0.7 to 6.3) | 1.2 (0.6 to 2.1) |
| write, strict, durable | 7.1 (1.2 to 17.4) | 24.4 (21.8 to 24.7) | 206.4 (202.2 to 232.1) |
| write, batched, plain | 0.7 (0.5 to 0.8) | 0.8 (0.6 to 2.3) | 0.8 (0.6 to 2.6) |
| sleep, after a write | 0.3 (0.3 to 0.9) | 65.2 (64.3 to 67.9) | 609.0 (604.8 to 613.9) |
| wake, released, same node | 5.1 (3.2 to 12.3) | 89.9 (88.2 to 93.0) | 807.3 (805.6 to 811.5) |
| sleep, nothing written | 0.0 (0.0 to 0.0) | 21.2 (20.3 to 21.5) | 201.5 (200.5 to 201.7) |
| wake, released, other node | 8.2 (3.3 to 9.5) | 118.3 (116.0 to 121.9) | 1014.6 (1013.3 to 1024.0) |
| sleep, a socket open (parked) | 0.1 (0.0 to 0.1) | 42.4 (41.4 to 43.3) | 402.6 (401.7 to 411.6) |
| wake, parked | 2.3 (1.8 to 3.0) | 67.9 (66.0 to 98.7) | 613.0 (609.5 to 648.4) |
| takeover, its node fenced | 3.2 (2.3 to 21.0) | 131.7 (129.8 to 140.4) | 1214.8 (1211.6 to 1222.7) |

**How to read it.** Two nodes in one process and an in-memory bucket, on an
AMD Ryzen 9 7950X workstation that was running other work: the 0 ms column
is only indicative. The others are the requests in sequence times the delay,
and little else: 7 for a new actor, 4 to 5 for a wake, 6 for a takeover. An
actor going to sleep keeps nobody waiting; its time is that of its own
requests. A takeover is timed once the dead node is fenced: the up to 15 s
its lease takes to run out come before. A plain write answers before the
bucket has it ([what saved means](../build/what-saved-means.md)). The delay is the
whole answer time of a request: a real bucket also has a spread, and a body
to carry.

```sh
cargo bench -p wasmkeep-server --bench operations -- \
  --delays 0,20,200 --repeats 5 --output bench/results/DATE-COMMIT-single-operations.csv
```

## The change feed at 100,000 actors

**WasmKeep 0.6.0 (`14f7ea2`), 2026-11-18.**

How long one poll of [the change feed](../operate/change-feed.md)
([ADR 0039](../adr/0039-the-change-feed.md)) takes on a large app. From
[`bench/results/2026-11-18-14f7ea2-feed-100k-actors-ovh-bucket.csv`](../../bench/results/2026-11-18-14f7ea2-feed-100k-actors-ovh-bucket.csv)
(commit `14f7ea2`), run from one OVH VPS-2 in Beauharnois (4 vCPU) against
the OVHcloud bucket next to it: an app of 100,000 actors holding 200,000
history objects (two per actor), polled three times.

| Poll | Time | Memory peak | Actors left for the next poll |
| --- | --- | --- | --- |
| First (every actor new to the feed) | 541 s (9.0 min) | 530 MB | 0 |
| At rest (nothing changed) | **51.4 s** | 57.6 MB | |
| After 1 % of the actors changed (1,000) | 79.9 s | 80.1 MB | 0 |

### How to read it

- **A poll at rest is the listing.** With nothing to write, the poll
  lists the app's history once (200 pages of 1,000 keys here) and compares
  every head with the one it recorded: 51.4 s. A thousand changed actors
  add 28.5 s.
- **At 20 history objects per actor it would take about 8.6 minutes.**
  The listing grows with the objects, not the actors: 2,000,000 objects
  are 2,000 pages, ten times this run, so a poll at rest would take about
  514 s, if it stays linear (an estimate from this row, not measured).
  That is longer than the one-minute interval
  [the guide](../operate/change-feed.md) uses for its cost example: on an app that
  size, a poll does not finish before the next is due.
- The measurement used sequential listing. A [poll after the first](../operate/change-feed.md)
  can list several ranges at once. Parallel listing has no real-bucket
  measurement here.
- The first poll writes every actor's state once and holds more in
  memory (530 MB at its peak); later polls hold about a tenth of that.

## A restore drill against a real bucket

**WasmKeep 0.6.0 (`14f7ea2`), 2026-11-18.**

How long [the automated restore drill](../operate/backup-and-restore.md#the-drill-that-tests-wasmkeep)
takes against a real bucket: a backup of a small fixture app made while it
takes writes, verified, restored into an empty prefix, and a node started
on the copy. From
[`…-14f7ea2-restore-drill-ovh-bucket-debug-build.csv`](../../bench/results/2026-11-18-14f7ea2-restore-drill-ovh-bucket-debug-build.csv)
and
[`…-14f7ea2-restore-drill-ovh-bucket-release-build.csv`](../../bench/results/2026-11-18-14f7ea2-restore-drill-ovh-bucket-release-build.csv)
(commit `14f7ea2`, the OVHcloud bucket), once with each build.

| Step | Debug build | Release build |
| --- | --- | --- |
| `backup create` | 3.37 s | 1.88 s |
| `backup verify` | 1.46 s | 1.23 s |
| `backup restore` | **85.4 s** | **93.7 s** |
| Restored node started, until it answered | 17.6 s | 18.4 s |
| Files backup created / restored | 2.52 s / 84.9 s | 1.34 s / 84.4 s |
| Writes acknowledged during the backup / during the drill | 16 / 369 | 11 / 505 |
| Actors checked against the acknowledged floor | 4 of 4 | 4 of 4 |
| Bucket errors on the restored node | 0 | 0 |

### How to read it

- The restore times include two fixed waits of 40 s each. Do not use
  them to estimate the time for a [restore](../operate/backup-and-restore.md)
  into an empty prefix today. There is only one run per build.
- **Starting on the copy took about 18 s** (17.6 and 18.4 s). The drill
  does not split it; a node replacing a lease the copy says is `live`
  waits about 15 s for the start check
  ([what a restore brings back](../operate/backup-and-restore.md)).
- Every acknowledged write the drill checked was in the restored copy, and
  the restored node's bucket requests had no errors (2 conditional PUTs
  answered `precondition`, 28 GETs answered not found).

## The allocator: system against mimalloc

**WasmKeep pre-0.1.0 builds `6063067` and `59f01e8`, 2026-11-07.**

The same suite on the same workstation, twice in a row: `main` as it is
(commit `6063067`, glibc's allocator) and with mimalloc as the server's
global allocator (commit `59f01e8`, an experiment that was not adopted).
From [`2026-11-07-6063067.csv`](../../bench/results/2026-11-07-6063067.csv)
and [`2026-11-07-59f01e8.csv`](../../bench/results/2026-11-07-59f01e8.csv).

| Server CPU per request (8 clients) | System | mimalloc |
| --- | --- | --- |
| Rust | 102 µs | 99 µs |
| Zig | 105 µs | 102 µs |
| C | 105 µs | 102 µs |
| TypeScript (QuickJS) | 228 µs | 224 µs |
| Python | 260 µs | 254 µs |

- **No change worth a dependency.** CPU per request moved 1 to 3%, and
  throughput 1 to 2%: within what one run of this suite varies on its
  own. Memory per resident actor moved under 2%, except TypeScript's,
  which fell 4%; the server's total resident memory grew 4 to 7% for
  Rust, Zig, C and TypeScript, and fell 2% for Python.
- **Latency moves both ways between two runs of the same code.** The
  Rust counter's median write was 77.5 µs in the first run and 67.4 µs
  in the second, its median read 59.5 µs and 67.8 µs: a single run's
  latency rows differ by up to about 15% without any change.
- **What it means for packaging**: a static `musl` build would need a
  faster allocator than musl's own to match glibc, and mimalloc brings
  nothing measurable on glibc; a glibc build linked against an older
  glibc stays the simpler way to one portable binary. Measured below
  ([Portable builds](#portable-builds)): it is.

## Portable builds

**WasmKeep pre-0.1.0 build `529fd96`, 2026-11-07.**

One commit (`529fd96`) built four ways, each run as the Rust counter's
server by `bench/compare`, interleaved, three rounds; medians, from
[`2026-11-07-529fd96-portable-builds.csv`](../../bench/results/2026-11-07-529fd96-portable-builds.csv).
Native is `cargo build --release` on the workstation (it needs glibc
2.39); glibc 2.28 and musl come from
[`scripts/build-portable.sh`](../../scripts/build-portable.sh).

| Rust counter | Native | glibc 2.28 | musl | musl + mimalloc |
| --- | --- | --- | --- | --- |
| Server CPU per request | 104 µs | 104 µs | 243 µs | 118 µs |
| Throughput (8 clients) | 61,300/s | 61,400/s | 27,400/s | 53,000/s |
| Startup to first response | 51 ms | 51 ms | 102 ms | 52 ms |
| Memory per resident actor | 249 KB | 250 KB | 265 KB | 264 KB |

- **The glibc 2.28 build is as fast as the native one**, on every row
  within the rounds' spread, and runs on any x86_64 Linux with glibc 2.28
  or newer (RHEL 8, Debian 10, Ubuntu 20.04 and later). Release binaries
  use this glibc 2.28-compatible build.
- **A static musl build is slower**: 2.3 times the CPU per request, under
  half the throughput, twice the startup. musl's own allocator is most of
  it: with mimalloc the gap narrows to 14% more CPU per request and 13%
  less throughput, with 8% more resident memory, still behind glibc.
- The musl + mimalloc row is from a second set of rounds against native
  again (104 µs, 61,200/s there). The workstation had other work running
  (load average 7 to 14); the builds were interleaved, so it weighs on
  all of them alike.

## WasmKeep on its own

**WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01**, on the
[workstation](../../bench/results/2027-01-01-c683dd6d0.csv).

| Workstation | Median |
| --- | --- |
| Instantiate a component (store + instance) | 1.606 µs |
| Instantiate the hello component without calling its handler | 8.779 µs |
| Stateless hello, raw hyper | 8.492 µs |
| Stateless hello, WasmKeep | 48.810 µs |
| HTTP overhead over raw hyper (difference of medians) | 40.318 µs |
| Request to a resident actor (counter GET) | 70.121 µs |
| Wake a hibernated actor | 313.940 µs |
| First request to a new actor | 515.794 µs |
| Write, single node | 84.169 µs |
| Write, replicated (in-memory bucket) | 209.566 µs |
| Durable write, `exec-durable` (in-memory bucket) | 264.330 µs |

A real bucket adds a PUT round trip to the durable write. See [durable writes and wakes](#durable-counter-writes-and-wake-from-idle)
and [failover on three servers](benchmarks.md#when-a-server-dies).

## One big room

To measure the capacity of one room actor, `./bench/room.sh`
writes `bench/results/<date>-<commit>-room-<label>.csv`, one row per
measurement named `room/n<sockets>/<mode>/r<rate>/<measure>`.

**The room** (`bench/room`, an actor for this benchmark only) accepts every
socket, numbers each message it is sent (`seq`), stores it and broadcasts
`<seq> <text>` to every socket. It sends nothing else (no history, no
join notices: those make a ramp-up of N sockets cost N² sends, which
`examples/chat-room` does). Its name says how it stores a message:
`plain-` with `exec`, `durable-` with `exec-durable` (in the bucket before
it is broadcast), `batch-` in memory, committed with one `exec-durable` 50
ms after the first, then broadcast as one frame per socket. Every mode runs
on the same one-node cluster on a bucket (moto through `uvx` locally, as
`scripts/s3-suites.sh` does, or `WASMKEEP_ROOM_BUCKET` and `AWS_*`), so
they differ only in how the room writes. `GET` on the room returns its
counters, sends dropped for backpressure included.

Clients connect at `/actor/room/<name>`, not through a front: the front
runs only when a socket opens ([ADR 0027](../adr/0027-sockets-through-the-front.md));
after the hand-off the socket belongs to the host as any other
([ADR 0003](../adr/0003-websockets-wit-v0.2.md)), so broadcasting costs the same
either way, and the plain address leaves the front's slots out of the
ramp-up.

**The load** is `bench/roomload`, open loop: a room that cannot keep up shows as
latency and unacknowledged messages, not as a lower offered rate. What it does, what
each row means and how to run it on one machine or several is in
[bench/README.md](../../bench/README.md#one-big-room).

The actor's queue depth is not on the metrics page; a socket's messages
never fill it anyway (its reader waits for each message's event before
reading the next frame), so overload from WebSocket senders shows as
latency and unacknowledged messages. Only `POST` senders can be answered
429.

**Limits that decide the large sizes.** By default a node takes at most
1,000 sockets per actor and 50,000 in all, subject to the file descriptor budget
([WebSockets](../build/concepts.md#websockets)), and answers the rest `503`, which the
rows record as `handshake_503`. `bench/room.sh` raises both past the cell's
size (`--max-sockets-per-actor`, `--max-sockets-per-node`; set
`ROOM_MAX_SOCKETS_PER_ACTOR` or `ROOM_MAX_SOCKETS_PER_NODE` for another
limit). The trial below had a fixed limit of 1,000 sockets per actor.

### A workstation trial

**Measured on 2026-11-15 with build `699ebec` between 0.4.1 and 0.5.0.**

These are workstation figures that prove the harness works, not fleet
results: one desktop (16 cores) ran the node, moto and the load over
loopback, with the node's data on tmpfs, 10 s of sending per cell and 10
senders, in
[`2026-11-15-699ebec-room-workstation.csv`](../../bench/results/2026-11-15-699ebec-room-workstation.csv)
(on moto) and
[`2026-11-15-699ebec-room-workstation-nobucket.csv`](../../bench/results/2026-11-15-699ebec-room-workstation-nobucket.csv)
(`ROOM_BUCKET=none`), plus one cell with HTTP senders in
[`2026-11-15-699ebec-room-workstation-http-senders.csv`](../../bench/results/2026-11-15-699ebec-room-workstation-http-senders.csv).
The node and the load shared the machine. What they show, in shape:

- No cell lost, duplicated or reordered a message, and no acknowledged
  message was missing from the room's table.
- On a bucket, the room's `plain` and `durable` modes both stopped at a
  few hundred messages a second, whatever the room's size (10 sockets as
  1,000) and with the node mostly idle (15% of a core with 10 sockets),
  while the same room without a bucket took 1,000 a second: on a bucket,
  as observed, a room that writes on every message runs about one
  message per bucket round trip, plain writes included. At 1,000 messages a second the rest queued in the
  senders' sockets (`outcome_stall`: unacknowledged, latency growing for
  the whole run). `batch` took every rate, 32 to 36 ms of latency at the
  median (within its 50 ms window) and under 70 ms at p99, about a million
  deliveries a second into 1,000 sockets at a third of a core.
- Without a bucket (and with the data on tmpfs, where an fsync is free, so
  `durable` costs what `plain` does), the limit moves to the broadcast itself: a room of
  1,000 sockets kept up at 100 messages a second and fell behind at 1,000
  (its sends to 1,000 sockets per message: about 800,000 deliveries a
  second, latency growing to seconds), where `batch`, one frame per socket
  per batch, did not.
- 10,000 sockets: 1,000 accepted, 9,000 answered `503` (`refused`), at the
  default limit. The workstation did not need any system change for it.
- With 2,000 HTTP senders at 1,000 messages a second, more requests waited
  than the actor's queue holds, and the node answered `429` (`http_429`,
  `node_refused_overloaded`): a clean refusal, where WebSocket senders
  only queue.

## Reconnecting-room harness

[`bench/room-group.mjs`](../../bench/room-group.mjs) drives the SDK's own `RoomClient`
against a deployed [ts-big-room](../../examples/ts-big-room/README.md) front. The three-node tests below used it. Its options, what it checks and what makes a
run count are in [bench/README.md](../../bench/README.md#reconnecting-room-harness).

<a id="a-big-room-on-three-nodes-preview"></a>

## A big room on three nodes, 0.10.0

On 2026-11-30 the 0.10.0 release candidate (`f8d577a`) ran one lobby
on three 4-vCPU nodes with a real bucket, one node per machine, two apps per
process, six generators of the [harness](#reconnecting-room-harness) (two
per machine, each aimed at the other two nodes, so clients arrive through
all three), 600 s join, 900 s hold with 17 stalled readers for 60 s, a
300 s leave (600 clients per generator, 350 at 3,000), a 60 s hold, and
six closed-loop publishers offering 10 messages/s of 256 bytes in total.
One fresh room
per step: 4,500, then 6,000, then 3,000. The room app is
[ts-big-room](../../examples/ts-big-room/README.md) built from the same
commit, with its edge capacity of 150. **Default placement, no `actor
move`**, checked with `actor where` during the join, early in the hold and
near its end. The target, set before the run for the 4,500-client step:
delivery p99 under 1 s on every generator and at least 9.9 of the 10
messages/s acknowledged, with no message lost, repeated or left
unacknowledged. The other steps are reported against the same figures.
[Results](../../bench/results/2026-11-30-f8d577a-room-group-ovh-bhs-3vps-r010.json).

During the 900 s hold (ranges across the six generators):

| Clients | Ready | Delivery p50 | Delivery p99 | Publishes acknowledged/s | Unacknowledged after 30 s | Incomplete clients | Repeats | Target met |
|---|---|---|---|---|---|---|---|---|
| 3,000 | 3,000 | 83-93 ms | 523-619 ms | 9.98 | 0 | 0 | 0 | within it (not gated) |
| 4,500 | 4,500 | 136-165 ms | 650-711 ms | 9.93 | 0 | 0 | 0 | yes |
| 6,000 | 6,000 | 123-170 ms | 433-512 ms | 10.00 | 0 | 0 | 0 | within it (not gated) |

Where the actors were (`actor where`, early in the hold and near its end):

| Clients | Room | Pusher | Edges per node (a / b / c) |
|---|---|---|---|
| 3,000 | a | b | 10 / 14 / 8 |
| 4,500 | c | b | 24 / 17 / 22 |
| 6,000 | c | b | 27 / 16 / 21 |

Every edge was on its home node at each check, and the room and its
pusher stayed on the same nodes from the join to the end of the hold. At 3,000
one edge was moved to its home node during the join (5 sockets closed),
and none after. All six generators were valid in every step, and the
stalled readers caught up (102 of 102) in every step.

### Durable counter writes and wake from idle

On the same nodes, a separate app serving
[`examples/counter`](../../examples/counter) built with its `durable`
feature: every `POST` is one `exec-durable` write and answers once the
bucket holds it. Three generators, one per machine; each client owns its
own counter and sends one `POST` every 2 s, the next only after the
answer. Requests rotate over the three nodes, so about two in three are
forwarded to the counter's owner. Steps of 120 s, back to back; latency
is measured by the client, successful writes only.
[Results](../../bench/results/2026-11-30-f8d577a-counter-writes-wake-ovh-bhs-3vps-r010.json).

| Writes/s offered | Clients | Writes/s acknowledged | p50 | p99 | Failed | Values out of sequence |
|---|---|---|---|---|---|---|
| 90 | 180 | 88.6 | 68 ms | 576 ms | 0 | 0 |
| 180 | 360 | 175.3 | 71 ms | 2,627 ms | 0 | 0 |
| 270 | 540 | 259.1 | 73 ms | 4,142 ms | 0 | 0 |
| 360 | 720 | 319.5 | 988 ms | 6,973 ms | 4 (time-outs) | 0 |

Then 300 counters, each written once, were left idle for 120 s (the
default idle timeout is 30 s) and read once each (cold), then once more
(warm), 8 requests at a time over the three nodes, a new connection per
request:

| Read | Answered | p50 | p99 |
|---|---|---|---|
| Cold, after 120 s idle | 300 of 300 | 116 ms | 785 ms |
| Warm | 300 of 300 | 1.9 ms | 8.9 ms |

### How to read it

- **4,500 clients met the target with default placement.** Delivery p99
  was 650–711 ms. Twelve
  publishes failed during the hold (network errors, 2 per generator);
  none went unacknowledged.
- **3,000 and 6,000 clients also stay within the target**: delivery p99
  523-619 ms at 3,000 (one publish failed in the join and was retried) and
  433-512 ms at 6,000 with all 10 messages/s acknowledged.
  Both steps were reported, not
  gated, and each step is one run on a fresh room, so the lower p99 at
  6,000 than at 3,000 and 4,500 is not read as a trend; delivery p50 is
  lowest at 3,000 (83-93 ms). In the 60 s hold after the 6,000-client
  step's leave, with 2,400 clients left, delivery p99 was 1.17-1.32 s.
- **Durable counter writes**: about 260 writes/s were acknowledged with a
  p50 near 70 ms; past 180/s the p99 grows to seconds, and at 360 writes/s
  offered only 319.5/s were acknowledged, with a p50 of 988 ms and 4
  requests that got no answer within the client's 15 s. No counter ever
  skipped or repeated a value.
- **Wake from idle**: a counter read after 120 s idle answered in 116 ms
  at p50 (785 ms at p99), a warm one in 1.9 ms, both measured end to end
  from a client on one of the machines.
- Not measured: node memory, a killed node or a rolling restart under this
  load, 10,000 clients.

<a id="a-big-room-on-three-nodes-080"></a>

### Rolling restart and memory

The [2026-11-23 test](../../bench/results/2026-11-23-28f83b9-room-group-ovh-bhs-3vps-r08-default-placement.json)
on the 0.8.0 release candidate (`28f83b9`) also measured a rolling restart
and node memory. Three 4-vCPU nodes shared a real bucket. Writes were
batched for the room and pusher. Six generators offered 10 messages/s.

- At 4,500 clients, after the hold, each node was restarted in turn (the next only once the last was
  serving again and one heartbeat later). The room moved to another node,
  stayed apart from its pusher, and the edges stayed on all three nodes,
  most of them on the room's new node. During the restarts delivery p99
  rose to 18.8-33.5 s, 271 publishes failed and 2 went unacknowledged for
  30 s; no client saw a gap or a repeat, and all 4,500 were back before
  the leave.
- During the hold, nodes used 393–469 MB at 4,500 clients and 400–621 MB
  at 6,000. Five minutes after clients left, usage was 100–120 MB.
  The test did not isolate the effects of trimming and the arena cap.
- The 10,000-client step was invalid because two generators were saturated
  for 14–16% of the run. No killed node or two-node placement was tested.

## Sharded maps and aggregation trees, 0.16.0

Results reported on 2026-12-17 for 0.16.0, on three 2-vCPU servers with
Wasmtime 50.0.4 and one S3-compatible bucket. The bucket's own durable
write took 0.42 s at p99. Both patterns remain in preview.

| Run | Result |
|---|---|
| Sharded map, 16 shards (M1) | 100 % answered up to 48 ops/s (half reads, half durable writes), p50 60-116 ms; 99.4 % at 114 ops/s and 98.0 % at 135 ops/s (p99 3.95-4.38 s); 84.3 % at 192 ops/s |
| One shard (M0) | No valid baseline: the generators fired in phase into one shard's mailbox. No ratio is stated |
| Split and merge of a 101 MiB shard under load (M3) | Every check passed: no key lost or doubled, every durable write readable. Split 304 s, merge 113 s, no operator |
| Splits and merges, source killed at three points each (M4s) | 126,413 acknowledged writes, 0 lost or doubled. Each change completed in 141-321 s, no operator |
| Aggregation tree, 5 node kills (T3s) | Durable totals at or above the acknowledged adds. Plain adds short by about 32, against a bound of 1,143 |
| Aggregation tree knees (T0, T1) | Not stated |

### How to read it

- **No step of the sharded-map ramp had p99 at or below 500 ms.** The
  lowest was 842 ms at 12 ops/s. The knee is a lower bound: the
  harness's app actors served one request at a time.
- **During a split's copy, the source shard's whole range was slow**
  while the other shards kept answering reads: 95 % answered, p50 173 ms
  against 148 ms before. The load generator's retries lengthened the
  split ([#727](https://github.com/WasmKeep/wasmkeep/issues/727)).
- Neither aggregation-tree run established a throughput limit. The
  TypeScript root exhausted its CPU budget in both runs
  ([#728](https://github.com/WasmKeep/wasmkeep/issues/728)).
  These runs did not measure the release's Rust component.

## Local room-memory recovery

A baseline diagnostic on 2026-11-20 at `7b0b544` (0.7.0) on Linux/glibc attributed retained room
memory to the allocator: `malloc_info` reported about **222 MiB free inside
32 arenas**. A manual `malloc_trim(0)` reduced RSS from approximately
**225 to 90 MiB**. This diagnoses allocator retention; it does not prove
the absence of live-allocation leaks or establish a long-run plateau.
[Raw baseline and diagnostic data](../../bench/results/2026-11-20-7b0b544-room-memory.json).

The workstation paged during the follow-up runs, so they do not establish RSS.
See [the controls and their limits](../reference/socket-limits.md#room-memory-after-clients-leave).
