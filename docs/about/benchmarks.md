# Benchmarks

These measurements describe the builds, workloads and machines listed here.
They are not performance estimates for WasmKeep 0.31.0. The short hashes
identify the builds in the [raw results](../../bench/results). Some predate
the public repository and cannot be checked out here.

Publish only numbers backed by a result file. See [how to run the
suites](../../bench/README.md#reproduce) with `./bench/run.sh`, `./bench/bucket.sh`,
`./bench/cluster.sh` and `./bench/soak.sh`. Use dedicated hardware for
comparisons. Results on shared VMs can vary widely between runs.

- [What happens when a node dies](#three-nodes-against-a-real-bucket)
- [One counter in different languages](#the-same-counter-in-every-language)
- [A large room on three nodes](#a-big-room-on-three-nodes-0100)
- [How to reproduce the measurements](#reproduce) and the
  [invitation to compare systems independently](../../ROADMAP.md#wanted-an-independent-benchmark)

## WasmKeep against workerd, the same counter

**WasmKeep 0.2.0 code (`e3856a5`, 2026-11-10) and pre-release build `ae5416c` (2026-11-05) against workerd 1.20261016.1.**

The same actor in three runtimes: one counter object per name, its value in
SQLite, `GET` reads and `POST` increments.

- **WasmKeep, Rust**: [`examples/counter`](../../examples/counter), compiled ahead of time.
- **WasmKeep, TypeScript**: [`examples/ts-counter`](../../examples/ts-counter) on QuickJS, the default engine, embedded in the component.
- **workerd**: Cloudflare's open-source Workers runtime with a SQLite-backed Durable Object, [`bench/workerd/counter.js`](../../bench/workerd/counter.js).

Each runtime runs as its own server process, and the same client
([`bench/compare`](../../bench/compare)) drives it over loopback HTTP/1.1
keep-alive. Server memory and CPU time come from `/proc/<pid>`.

The [workstation run](../../bench/results/2026-11-10-e3856a5.csv) used an AMD
Ryzen 9 7950X (16 cores, 32 threads) and Rust 1.99.1. The client and
servers shared the machine. The [workerd package](../../bench/workerd/package.json)
pins the runtime version.

| Counter | WasmKeep, Rust | WasmKeep, TypeScript | workerd |
| --- | --- | --- | --- |
| Read, resident actor (p50 / p99) | 70 / 103 µs | 144 / 272 µs | 161 / 230 µs |
| Write, resident actor (p50 / p99) | 81 / 108 µs | 154 / 273 µs | 174 / 205 µs |
| First request to a new actor (p50) | 0.51 ms | 0.78 ms | 0.41 ms |
| Memory per resident actor | 250 KB | 742 KB | 277 KB |
| **Server CPU per request** (8 clients) | 109 µs | 249 µs | 130 µs |
| Throughput, 8 clients, 1,000 actors | 66,335 req/s | 28,221 req/s | 7,597 req/s |
| Process start to first response | 51 ms | 153 ms | 51 ms |

**Throughput measures one process.** workerd runs one thread per process.
Use CPU per request to compare how much work the servers did.

The same comparison on a shared 4-vCPU cloud VM
([`2026-11-05-ae5416c.csv`](../../bench/results/2026-11-05-ae5416c.csv)) gave
a different picture:

| On the 4-vCPU VM | WasmKeep, Rust | workerd |
| --- | --- | --- |
| Server CPU time per request | 215 µs | 555 µs |
| Memory per resident actor | 251 KB | 267 KB |
| Read, resident actor (p50) | 213 µs | 411 µs |

### How to read it

- **The machine changes the answer.** Rust used about 84% of workerd's
  CPU per request on the workstation and 39% on the shared VM. Quote both
  results together. Memory per resident actor was similar on both machines.
- **TypeScript on QuickJS** used about 1.9 times workerd's CPU per
  request on the workstation. Each actor carries a JavaScript interpreter.
  See [the engine comparison](#typescript-on-quickjs-against-starlingmonkey).
- **The writes have different guarantees.** A Durable Object can wait
  for disk. WasmKeep's plain `exec` commits without an fsync.
- These tests did not compare idle memory after hibernation, wake latency
  across runtimes, or workerd with several processes.

## WasmKeep against celld, every write in a bucket

**WasmKeep 0.2.0 code (`488369d`) against celld v0.6.3 on 2026-11-11.**

[celld](https://github.com/denoland/celld) runs Durable Objects on a
bucket: each object's SQLite changes go to S3, much like WasmKeep's
replication. Here both runtimes serve the same counter on the same local
bucket:

- **WasmKeep, durable**: [`examples/counter`](../../examples/counter) built
  with its `durable` feature, so `POST` commits with `exec-durable` and
  answers once the write is in the bucket. WasmKeep runs as a one-node
  cluster, since a node with a bucket is a cluster node.
- **WasmKeep, plain `exec`**: the default build of the same counter. Its
  `POST` answers before the write reaches the bucket, so it is **not
  equivalent** to the other two columns and is shown apart.
- **celld**: the workerd counter
  ([`bench/workerd/counter.js`](../../bench/workerd/counter.js), unchanged),
  deployed with `celld deploy` to one celld node. One node waits for the
  bucket on every write (`CELLD_DURABILITY=bucket`, set explicitly).

Run by [`bench/bucket.sh`](../../bench/bucket.sh) (`compare --bucket`,
`compare-bucket/` rows) at commit `488369d`, a clean tree, five times with
the runtimes' data on tmpfs and five times on disk (btrfs on an encrypted
NVMe SSD), each run on an emptied bucket. Each cell is the median of five
runs, with the lowest and highest in brackets; the files are
[`…-data-tmpfs-r1.csv`](../../bench/results/2026-11-11-488369d-bucket-minio-tmpfs-data-tmpfs-r1.csv)
to `-r5.csv` and
[`…-data-disk-r1.csv`](../../bench/results/2026-11-11-488369d-bucket-minio-tmpfs-data-disk-r1.csv)
to `-r5.csv`. **Hardware:** the AMD Ryzen 9 7950X workstation above, Rust
1.99.1, Wasmtime 50.0.1, celld v0.6.3 (the release binary, its build
provenance checked by [`bench/celld/fetch.sh`](../../bench/celld/fetch.sh)).
The bucket is MinIO on loopback with its data on tmpfs, so a write to it
costs a local round trip and no disk. Transparent huge pages are off for
both servers, as `wasmkeep serve` sets for itself and the harness sets for
celld.

| Counter on a bucket, data on tmpfs | WasmKeep, durable | celld | WasmKeep, plain `exec` (not equivalent) |
| --- | --- | --- | --- |
| Write, resident actor, p50 | **0.53 ms** (0.53–0.54) | 0.93 ms (0.93–0.94) | 0.46 ms (0.46–0.46) |
| Write, p99 | 1.15 ms (1.12–1.24) | 1.25 ms (1.24–1.29) | 1.33 ms (1.16–1.49) |
| Read, resident actor, p50 | **64 µs** (61–71) | 117 µs (114–128) | 64 µs (59–66) |
| First request to a new actor, p50 | 3.10 ms (3.08–3.13) | 2.99 ms (2.95–3.05) | 2.62 ms (2.59–2.64) |
| Memory per resident actor | **272 KB** (272–274) | 293 KB (292–294) | 247 KB (247–248) |
| Server memory, 1000 resident actors | **333 MB** (332–335) | 395 MB (393–396) | 308 MB (308–309) |
| **Server CPU time per request** (8 clients) | **393 µs** (389–397) | 475 µs (465–485) | 382 µs (373–385) |
| Throughput, 8 clients, 1000 actors | **10,823 req/s** (10,750–10,903) | 6,650 req/s (6,514–6,776) | 25,712 req/s (24,746–26,016) |
| Process start to first response | 15.08 s* | **79 ms** (77–79) | 15.08 s* |

| Counter on a bucket, data on disk | WasmKeep, durable | celld | WasmKeep, plain `exec` (not equivalent) |
| --- | --- | --- | --- |
| Write, resident actor, p50 | **2.31 ms** (2.23–2.32) | 2.55 ms (2.49–2.57) | 0.54 ms (0.53–0.54) |
| Write, p99 | 6.02 ms (5.95–6.14) | **3.64 ms** (3.20–4.26) | 5.81 ms (5.78–5.84) |
| Read, resident actor, p50 | **63 µs** (62–66) | 116 µs (113–130) | 64 µs (60–67) |
| First request to a new actor, p50 | 19.4 ms (19.3–19.6) | 17.1 ms (16.9–17.2) | 16.9 ms (16.6–16.9) |
| Memory per resident actor | **273 KB** (273–274) | 289 KB (288–290) | 247 KB (246–248) |
| Server memory, 1000 resident actors | **334 MB** (333–334) | 388 MB (387–390) | 308 MB (308–310) |
| **Server CPU time per request** (8 clients) | **683 µs** (661–691) | 800 µs (775–835) | 692 µs (686–708) |
| Throughput, 8 clients, 1000 actors | 1,980 req/s (1,974–2,032) | 2,087 req/s (2,003–2,198) | 9,520 req/s (9,459–9,670) |
| Process start to first response | 15.09 s* | **94 ms** (94–97) | 15.09 s* |

\* Includes the 15 s the WasmKeep node waited on first start before it
listened, checking that no other process runs with its node id
([cluster](../operate/cluster.md#flags)); a restart after a fence or a clean stop
waits less. celld does not wait.

### How to read it

- **Durable against durable, WasmKeep answers a write sooner at p50, on
  tmpfs and on disk.** 0.53 against 0.93 ms on tmpfs and 2.31 against
  2.55 ms on disk. At p99 the two are close on tmpfs (1.15 against
  1.25 ms) and celld is ahead on disk (3.64 against 6.02 ms). Without a
  bucket the durable counter took 99 µs at p50 in the
  [2026-11-10 workstation run](../../bench/results/2026-11-10-e3856a5.csv).
- **On disk a write takes 1.6 to 1.8 ms longer in both, and throughput is
  close, celld about 5% ahead.** Eight clients completed 1,980 writes per
  second on WasmKeep against 2,087 on celld at the median; the runs of
  each overlap (1,974 to 2,032 against 2,003 to 2,198). On tmpfs WasmKeep completed 1.6×
  celld's (10,823 against 6,650); celld runs as one multi-threaded
  process, and this row measures that process.
- **A real bucket changes the scale again.** MinIO on tmpfs and loopback
  answers in well under a millisecond. A remote S3 bucket takes tens of
  milliseconds per write, which would dominate both durable write rows;
  the read, memory and CPU rows do not touch the bucket.
- **WasmKeep uses about 85% of celld's CPU per request** (83% on tmpfs,
  85% on disk), 93 to 95% of its memory per resident actor and 84 to 86% of its
  process memory at 1000 actors, and reads about twice as fast at p50.
- **Plain `exec` on a bucket is barely faster per actor than durable on
  tmpfs, and much faster on disk.** Its response does not wait for the
  bucket, but an actor uploads an event's changes before it runs its next
  event, so the next request to the same actor waits instead. Across many
  actors the uploads overlap: its throughput is 2.4× the durable build's
  on tmpfs and 4.8× on disk.
- **One node only.** With two or more nodes, celld by default
  (`CELLD_DURABILITY=fleet`) acknowledges a write once a follower node has
  it on disk, or once the bucket has it, whichever comes first.
  WasmKeep's [`peer-held` mode](../build/what-saved-means.md#peer-held-writes)
  was not measured against celld. The three-node comparison is [below](#three-nodes-wasmkeep-against-celld).
- **Start time is a design difference.** celld answers 77 to 97 ms after
  it starts, with its wait for the rest of a fleet turned off for this
  one-node run (`CELLD_READY_FLEET_GATE_MS=0`); a WasmKeep cluster node's
  first start took 15 s in this comparison. A single node without a bucket does
  not wait (51 ms above).

## Three nodes: WasmKeep against celld

**WasmKeep 0.2.0 code (`c556110`) against celld v0.6.3 on 2026-11-11.**

Three nodes of each runtime sharing one bucket, run by
[`bench/cluster.sh`](../../bench/cluster.sh) (`compare --cluster`): the same
counter for the steady-state rows, then each node in turn killed under
writes. Rows are `cluster3/...`, `cluster3-wipe/...` for the takeovers
repeated with the killed node's directory removed, and
`cluster3-control/...` for a run that must lose writes. Durable here means
what each runtime means by it:

- **WasmKeep, durable** (`exec-durable`): a write answers once the bucket
  holds it, on any number of nodes.
- **celld, fleet** (`CELLD_DURABILITY=fleet`, celld's default with two or
  more nodes): a write answers once a follower node has it on disk, or once
  the bucket has it, whichever comes first. Up to two followers per
  object; the bucket upload follows.
- **celld, bucket** (`CELLD_DURABILITY=bucket`): a write answers once the
  bucket holds it, as on WasmKeep.
- **WasmKeep, plain `exec`**: answers before its upload, **not equivalent**,
  shown apart.

Both runtimes keep their default lease timings (a dead node's actors move
after 15 s on WasmKeep, 10 s on celld) and talk plain HTTP between nodes,
since celld has no TLS between peers. Every request goes to a node picked
at random, so two in three are forwarded to the actor's owner. WasmKeep
nodes run with `--max-instances 2000`, `--max-connections 512` and
`--idle-timeout-secs 3600`, so no actor hibernates during a run; celld
nodes run with transparent huge pages off, as WasmKeep turns them off for
itself.

**The check for lost writes.** After the steady-state rows, each node in
turn is killed with SIGKILL while 90 actors are written every 20 ms, one
client per actor retrying every 100 ms through a random node. These
actors are ledgers, not counters: every attempt writes a token of its own,
never sent twice. After each restart, and once more at the end, every
ledger's tokens are read back: an acknowledged token that is missing is a
lost write, and a token held twice was applied twice. An actor whose
longest wait between two acknowledgements after the kill is over a second
was on the dead node, and the end of that wait is when it was writable
again. Three more runs go with it:

- **The killed node's disk removed** (`cluster3-wipe/`): the same kills,
  with the node's directory deleted before it restarts, so nothing that
  node alone held survives.
- **A control that must lose writes** (`cluster3-control/`): plain `exec`
  on nodes that reach the bucket through a relay; half a second before the
  kill the relay cuts the node off, so each of its actors acknowledges a
  write the bucket never gets, then the node is killed and its directory
  removed. If this run loses nothing, the script fails and writes no file.
- **Five runs of everything**, each on an emptied bucket, once with every
  node's data on disk (btrfs on an encrypted NVMe SSD) and once on tmpfs,
  where an fsync costs nothing.

**Hardware:** the workstation above, the three nodes of a target as
processes on it, one target at a time; the bucket is the same local MinIO,
its data on tmpfs. Commit `c556110`, a clean tree. Each cell is the median
of five runs, with the lowest and highest in brackets; the files are
[`…-nodes-disk-r1.csv`](../../bench/results/2026-11-11-c556110-cluster-minio-tmpfs-nodes-disk-r1.csv)
to `-r5.csv` and
[`…-nodes-tmpfs-r1.csv`](../../bench/results/2026-11-11-c556110-cluster-minio-tmpfs-nodes-tmpfs-r1.csv)
to `-r5.csv`.

### Lost writes

The same in both sets of five runs, on disk and on tmpfs:

| Per run: 3 kills, 90 ledgers written through each | WasmKeep, durable | celld, fleet | celld, bucket | WasmKeep, plain `exec` (may lose, by design) |
| --- | --- | --- | --- | --- |
| Acknowledged writes checked (data on disk) | about 71,700 | about 41,700 | about 60,500 | about 86,400 |
| **Acknowledged writes lost** | **0 in every run** | **0 in every run** | **0 in every run** | 0 to 3 a run |
| **Lost, the killed node's disk removed** | **0 in every run** | **0 in every run** | **0 in every run** | not run |
| Writes applied twice | 0 | 0 | 0 | 0 |
| Ledgers that could not be read back | 0 | 0 | 0 | 0 |
| Control: lost, of about 86,000 to 89,000 (must not be 0) | | | | 86 to 90 a run |

### Timings, every node's data on disk

| Three nodes, data on disk | WasmKeep, durable | celld, fleet | celld, bucket | WasmKeep, plain `exec` (not equivalent) |
| --- | --- | --- | --- | --- |
| Write, through a random node, p50 | **2.30 ms** (2.29–2.31) | 5.24 ms (5.22–5.30) | 2.68 ms (2.63–2.72) | 0.55 ms (0.55–0.56) |
| Write, p99 | 5.89 ms (5.85–6.20) | 13.5 ms (12.2–22.9) | **4.17 ms** (3.31–4.49) | 5.93 ms (5.81–6.05) |
| Read, through a random node, p50 | **92 µs** (91–93) | 218 µs (215–224) | 220 µs (211–221) | 93 µs (91–96) |
| First request to a new actor, p50 | 19.1 ms (19.1–19.4) | 20.6 ms (20.5–21.0) | 17.6 ms (17.2–18.1) | 17.2 ms (16.8–17.4) |
| Memory, three nodes, 1000 resident actors | **459 MB** (455–461) | 519 MB (514–544) | 520 MB (518–524) | 432 MB (432–435) |
| Server CPU time per request (8 clients) | 952 µs (938–975) | 1,630 µs (1,628–1,846) | 958 µs (951–967) | 709 µs (681–716) |
| Throughput, 8 clients, 1000 actors | 1,710 req/s (1,700–1,733) | 373 req/s (353–381) | **1,857 req/s** (1,822–1,888) | 13,416 req/s (12,205–14,695) |
| Writable again after its node died, p50 | 15.0 s (14.7–15.3) | **9.1 s** (7.6–9.6) | 9.4 s (9.3–9.5) | 14.9 s (13.8–15.0) |
| Writable again, the slowest actor | 16.3 s (16.2–16.4) | 10.1 s (9.8–10.1) | **9.7 s** (9.7–9.9) | 17.0 s (15.2–17.0) |
| Actors that were on the dead node (of 270) | 90 | 90 | 90 | 90 to 91 |
| Restarted node ready (at most) | 1.56 s | 0.15 s (0.14–0.18) | **0.13 s** (0.13–0.19) | 1.56 s |
| Cluster start to first response | 15.1 s* (15.1–18.1) | 0.12 s (0.11–0.14) | 0.12 s (0.11–0.27) | 15.2 s* (15.1–18.1) |

\* Includes the 15 s node-id check of a first start
([cluster](../operate/cluster.md#flags)). A node restarted after a kill waits less:
the surviving nodes have fenced the old process by then.

### Timings, every node's data on tmpfs

The same runs with only the nodes' data directories moved to tmpfs. An
fsync costs nothing there, so this is not a durability setup: it shows
what is left of each write once the disk is taken out.

| Three nodes, data on tmpfs | WasmKeep, durable | celld, fleet | celld, bucket | WasmKeep, plain `exec` (not equivalent) |
| --- | --- | --- | --- | --- |
| Write, through a random node, p50 | **0.59 ms** (0.58–0.60) | 0.68 ms (0.61–0.70) | 1.04 ms (1.04–1.07) | 0.49 ms (0.48–0.50) |
| Write, p99 | 1.55 ms (1.16–2.21) | **1.16 ms** (1.04–1.38) | 1.41 ms (1.36–1.48) | 1.07 ms (1.02–1.25) |
| Read, through a random node, p50 | **95 µs** (92–96) | 217 µs (213–226) | 218 µs (215–231) | 94 µs (93–97) |
| First request to a new actor, p50 | 3.21 ms (3.18–3.32) | **2.66 ms** (2.59–2.85) | 3.17 ms (3.13–3.24) | 2.73 ms (2.71–2.76) |
| Memory, three nodes, 1000 resident actors | **460 MB** (460–461) | 545 MB (540–548) | 533 MB (531–534) | 433 MB (430–435) |
| Server CPU time per request (8 clients) | **509 µs** (504–516) | 1,288 µs (1,117–1,299) | 627 µs (625–634) | 460 µs (456–463) |
| Throughput, 8 clients, 1000 actors | **9,137 req/s** (8,967–9,161) | 4,238 req/s (4,193–4,532) | 5,888 req/s (5,806–5,907) | 21,331 req/s (20,770–21,622) |
| Writable again after its node died, p50 | 15.0 s (13.3–15.1) | 9.7 s (7.5–9.9) | **9.2 s** (9.1–9.5) | 14.1 s (14.1–15.1) |

### How to read it

- **No acknowledged durable write was lost, in ten runs of each target.**
  Sixty kills each for WasmKeep durable, celld fleet and celld bucket (three
  with the node's files kept and three with them removed, in each run),
  every acknowledged token found afterwards. The control lost writes in
  every run, so the check does find a loss; and plain `exec`, which may
  lose writes with its node, lost 0 to 3 of about 86,000 in a run without
  any help from the relay.
- **What the check still does not test.** Removing the killed node's
  files tests what that node alone held; the followers on the surviving
  nodes keep their page cache, so an acknowledgement that relies on a
  follower's fsync (celld fleet) is not tested against a power loss. All
  three nodes are processes on one machine. The
  [soak](#three-nodes-against-a-real-bucket) checks WasmKeep's durable
  writes on separate machines, over hours.
- **Some unacknowledged writes were applied, which is allowed.** A write
  whose client got no answer (the request failed or timed out during a
  takeover) may still have been applied: 8 to 25 a run on WasmKeep
  durable, 13 to 26 on celld bucket and 34 to 100 on celld fleet, with
  data on disk. The client retries with a new token, so none is counted
  twice.
- **Waiting for the bucket in both, on disk, the two are close and celld
  is ahead on throughput.** WasmKeep answers a write sooner at p50 (2.30
  against 2.68 ms) and later at p99 (5.89 against 4.17 ms); eight clients,
  each waiting for its answer, completed 1,710 writes per second against
  1,857, about 8% apart where runs of one target differ by 2 to 4%, at the
  same CPU per write (952 against 958 µs).
- **Where the nodes keep their data changes the order.** With data on
  tmpfs WasmKeep completed 9,137 durable writes per second against 5,888
  for celld in bucket mode, at 509 against 627 µs of CPU. A durable write
  takes 1.75 ms longer than a plain one on disk (2.30 against 0.55 ms) and
  0.10 ms longer on tmpfs (0.59 against 0.49 ms). These runs change only
  where the data is; they do not say which step of a write the disk slows.
- **celld's fleet mode is its slowest on a shared disk, and that is not
  explained.** 5.24 ms at p50 and 373 writes per second, against 2.68 ms
  and 1,857 in bucket mode, the same in five runs. An acknowledgement that
  takes whichever of the followers and the bucket comes first should not
  be slower than waiting for the bucket. Here the owner and its followers
  share one device; whether that is the cause is not measured, and nodes
  with a disk each would tell. On tmpfs fleet mode answers a write sooner
  than bucket mode (0.68 against 1.04 ms) but completes fewer (4,238
  against 5,888 a second) at twice the CPU.
- **WasmKeep reads faster and holds less memory.** Reads take 92 against
  about 220 µs at p50 (both forwarded two times in three), and three nodes
  hold 1000 actors in 459 against about 520 MB.
- **Takeover is close to each one's lease timing.** A dead node's actors are writable
  again after about 15 s on WasmKeep and 9 to 10 s on celld, close to each
  one's default (15 s and 10 s). Neither side was tuned. A restarted celld
  node is ready in about 0.15 s; a WasmKeep node in 1.6 s.
- **Not measured here:** nodes on separate machines, each with its own
  disk (here the network between nodes is loopback and the disk is
  shared), a cloud bucket, and mutual TLS between WasmKeep nodes
  ([measured separately](#between-nodes-plain-http-against-mutual-tls)).

## The same counter in every language

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10.** The [workstation run](../../bench/results/2026-11-10-e3856a5.csv)
used the same client as the workerd comparison. Each server ran on its own.
The Go column uses direct host calls without the SDK wrapper. The C build
used the WASI 0.1 adapter. See [Languages](../build/languages.md) for current build
paths, sizes and supported features.

| Counter | Rust | Zig | C | Go (TinyGo) | TypeScript | TS on StarlingMonkey | Python |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Component | 81 KB | 30 KB | 170 KB | 151 KB | 1.7 MB | 13.4 MB | 18.6 MB |
| **Server CPU per request** (8 clients) | 109 µs | 119 µs | 114 µs | 278 µs | 249 µs | 394 µs | 283 µs |
| Throughput, 8 clients, 1,000 actors | 66,335 req/s | 51,961 req/s | 60,877 req/s | 26,528 req/s | 28,221 req/s | 19,139 req/s | 26,142 req/s |
| Read, resident actor (p50 / p99) | 70 / 103 µs | 86 / 540 µs | 74 / 155 µs | 72 / 753 µs | 144 / 272 µs | 239 / 485 µs | 148 / 212 µs |
| Write, resident actor (p50 / p99) | 81 / 108 µs | 89 / 201 µs | 90 / 166 µs | 85 / 3388 µs | 154 / 273 µs | 250 / 334 µs | 159 / 208 µs |
| Memory per resident actor | 250 KB | 241 KB | 244 KB | 388 KB | 742 KB | 3.46 MB | 8.0 MB |
| First request to a new actor (p50) | 0.51 ms | 0.58 ms | 0.61 ms | 0.72 ms | 0.78 ms | 1.24 ms | 1.83 ms |
| Process start to first response | 51 ms | 52 ms | 51 ms | 51 ms | 153 ms | 705 ms | 705 ms |

On the [shared 4-vCPU VM](../../bench/results/2026-11-05-ae5416c.csv)
(pre-release build `ae5416c`, 2026-11-05), CPU per request was 215 µs
for Rust, 214 for Zig, 222 for C, 364 for Go, 855 for StarlingMonkey and
859 for Python. QuickJS was not measured on the VM.

### How to read it

- Rust, Zig and C were within 10% of each other on the workstation.
  Keep [Zig's stack setting](../../sdks/zig/README.md) at `--stack 1048576`.
  Its 16 MiB default reserves memory in every actor.
- TinyGo's p99 latency was about 10 times its median for reads and
  40 times for writes. Its garbage collector runs inside the request.
- Each embedded runtime adds an engine or interpreter to every actor.
  The 1,000 resident Python actors took 8.64 GB including the server.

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

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10.**

We built the [TypeScript counter](../../examples/ts-counter) with QuickJS
(`npm run build`) and StarlingMonkey (`npm run build:starlingmonkey`),
alongside Rust in the [workstation run](../../bench/results/2026-11-10-e3856a5.csv).
The `js_work` rows time the counter's `/work` path
([`work.ts`](../../examples/ts-counter/src/work.ts)): plain JavaScript
(building 200 records, a JSON round trip, filtering, sorting, string
formatting, a regex, a hash; four rounds), one request at a time, so its
latency is the engine's time.

| Counter | Rust | TypeScript, QuickJS | TypeScript, StarlingMonkey |
| --- | --- | --- | --- |
| Component | 81 KB | 1.7 MB | 13.4 MB |
| Memory per resident actor | 250 KB | 742 KB | 3.46 MB |
| Server memory, 1,000 resident actors | 301 MB | 927 MB | 4.25 GB |
| **Server CPU per request** (8 clients) | 109 µs | 249 µs | 394 µs |
| Throughput, 8 clients, 1,000 actors | 66,335 req/s | 28,221 req/s | 19,139 req/s |
| Plain JavaScript work, `js_work` (p50 / p99) |  | 5.77 / 7.18 ms | 3.76 / 5.04 ms |
| First request to a new actor (p50) | 0.51 ms | 0.78 ms | 1.24 ms |
| Process start to first response | 51 ms | 153 ms | 705 ms |

### How to read it

QuickJS used 37% less CPU per counter request. StarlingMonkey used
about 4.7 times the memory per resident actor but ran the JavaScript
workload about 1.5 times as fast. See [Languages](../build/languages.md#quickjs-or-starlingmonkey)
for the Web APIs available on each engine.

## Between nodes: plain HTTP against mutual TLS

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10.** The `cluster/*` rows in the
[workstation run](../../bench/results/2026-11-10-e3856a5.csv) compare
[mutual TLS](../adr/0011-node-to-node-mtls.md) with plain HTTP.

The suite ([`benches/cluster.rs`](../../crates/wasmkeep-server/benches/cluster.rs))
runs two pairs of nodes in one process over loopback, each pair sharing an
in-memory bucket: one pair plain, one with cluster listeners. In the TLS
pair every node publishes a plain address nobody listens on, so a hop in
plaintext fails the run instead of being measured. One client, one
request at a time, kept alive; nodes pool their connections to each other.

| One request, median | Plain | Mutual TLS | TLS adds |
| --- | --- | --- | --- |
| Counter GET sent to the owner (no hop) | 64.8 µs | | |
| Forwarded GET | 104.1 µs | 116.8 µs | 12.7 µs |
| `actors.call` from one node to the other | 137.2 µs | 153.8 µs | 16.6 µs |

A hop added about 39 µs in plain HTTP and 52 µs over TLS. A real network
adds its round trip. TLS includes encryption both ways, a check of the
peer's pin on each request and a check of the reply. The call includes
the signature and body hash with either transport.

- **Not measured: a new connection.** Each row reuses a pooled connection,
  so a full TLS 1.3 handshake (with a client certificate, and no session
  resumption by design) is not in these numbers. Connections are pooled
  and kept alive, also for clients that send `Connection: close`
  (forwarding drops hop-by-hop headers); they are rebuilt when a peer's
  pin changes or its heartbeat lapses.
- Only one request at a time: throughput and CPU per request between
  nodes, and many clients at once, are not measured yet.

## Restore against history length

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10.** The `restore/*` and `list/*`
rows in the [workstation run](../../bench/results/2026-11-10-e3856a5.csv)
measure the time to restore an actor on a node that has never run it.
The bucket is in memory.

The suite ([`benches/restore.rs`](../../crates/wasmkeep-server/benches/restore.rs))
runs two nodes sharing the bucket over loopback. A writer gives one
counter N replicated writes (one segment each, plus one for `on-init`); a
restorer is then asked for fresh actors whose prefix holds a copy of that
history. Each timed request takes the lease, lists the prefix, plans,
downloads and applies the chain, and answers a counter GET. Three shapes
of the same history:

- **As written**: the owner uploads a snapshot every 64 segments, so a
  restore replays fewer than 64 segments, but nothing is ever deleted, so
  the prefix keeps every segment and snapshot.
- **Without periodic snapshots** (removed from the copy, the first kept):
  every segment is replayed. This is what an actor whose periodic
  snapshots kept failing would leave (a failed one is counted and tried
  again one segment and 30 s later, then less and less often, down to
  once every 64 segments).
- **After garbage collection** ([ADR 0012](../adr/0012-bucket-garbage-collection.md)):
  what the server's rule (`collectable`) leaves after the last periodic
  snapshot once the retention window has passed: that snapshot, the
  segment at its position and the segments after it.

| Writes (N) | Objects, as written | Replayed | Restore, as written | Restore, no periodic snapshots (replays N+1) | Listing, as written | Objects, collected | Restore, collected | Listing, collected |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none | 0 | 0 | 0.79 ms | | | | | |
| 10 | 12 | 11 | 1.16 ms | 1.15 ms | 1.0 µs | 12 | 1.32 ms | 1.0 µs |
| 100 | 103 | 37 | 2.16 ms | 4.64 ms | 8.9 µs | 39 | 1.96 ms | 3.4 µs |
| 1,000 | 1,017 | 41 | 2.78 ms | 34.9 ms | 88.8 µs | 43 | 2.11 ms | 3.6 µs |
| 10,000 | 10,158 | 17 | 7.58 ms | 365 ms | 1.73 ms | 19 | 1.30 ms | 1.6 µs |

Medians. The empty-history baseline measured 0.79 ms both before and
after the other rows. At 10 writes there is no periodic snapshot yet.

### How to read it

- Periodic snapshots limit replay to at most 63 segments in this workload.
  Without collection the listing still grows with each write. At 10,000
  writes, collection reduced the listing from 10,158 objects to 19.
- Without periodic snapshots the actor replayed all 10,001 segments in
  the largest case. Each write changed one page. Larger changes cost more.
- A real bucket can require many round trips. At 1,000 keys per page,
  10,158 objects take 11 requests to list. This test did not measure
  remote request counts, peak RSS, larger databases or simultaneous
  restores. The collected rows use copies of histories after applying
  the collection rule. The server's own passes (`--history-retention-secs`, an hour by
  default) are tested in `tests/cluster/`, not timed here.

## Restart and alarm recovery against actor count

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10.** The `restart/*` and
`alarm_recovery/*` rows in the [workstation run](../../bench/results/2026-11-10-e3856a5.csv)
use local storage and an in-memory bucket. The three-node restart
test below uses a separate setup.

### Restarting a node

[`benches/restart.rs`](../../crates/wasmkeep-server/benches/restart.rs): one
standalone node holds N test actors, each created by a request that set
an alarm an hour out, so each database is as an actor leaves it (36 KB
on disk per actor with its WAL files: 3.7 GB at 100,000). The node is
stopped as a crash stops it and started again on the same directory.

| Actors on disk | Start-up alarm scan | Start to first answer from an actor | Start until every overdue alarm ran |
| --- | --- | --- | --- |
| 1,000 | 104 ms | 3.7 ms | 252 ms |
| 10,000 | 1.07 s | 3.9 ms | 3.73 s |
| 100,000 | 10.7 s | 3.9 ms | not measured |

Medians. The scan column is `Storage::pending_alarms` alone (the node
runs it at start-up on a blocking thread, then arms what it found). The
last column makes every actor's alarm overdue while the node is down, and
counts until each has run `on-alarm` once (it includes the scan).

The listener does not wait for the scan. At 100,000 actors the first
answer took about 4 ms, but an alarm due during the scan could be about
11 seconds late. A slower disk adds time per database. A million actors
would take about two minutes to scan at this rate, an extrapolation.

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

[`benches/alarm_recovery.rs`](../../crates/wasmkeep-server/benches/alarm_recovery.rs):
three nodes share the bucket. Node `a` creates N test actors, each with
an alarm at the same instant `T`, and is killed once the bucket holds
them and their alarm index entries (no lease released). Nodes `b` and `c`
never ran those actors: their sweeps find the alarms in the bucket's
index, and each delivery takes the actor over, restores it and runs
`on-alarm`. The time is from `T` until every alarm has run and the index
is empty. The test used a 1 s lease, 0.5 s grace, a 0.3 s heartbeat
and a sweep every second. An alarm can be
delivered by another node once it is overdue by a lease period plus
grace (1.5 s here, 15 s by default).

| Alarms left behind | Until all ran | Estimate at default timings (×10) |
| --- | --- | --- |
| 100 | 2.37 s | about 24 s |
| 1,000 | 3.54 s | about 35 s |
| 10,000 | 23.64 s | about 3.9 min |

These are medians. Multiplying by ten approximates the effect of the lease
and sweep periods. It also scales the work of each delivery, which takes
a few milliseconds and does not depend on those periods.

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

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10.**

Every event that moves a workflow forward replays its recorded steps from
the top ([ADR 0019](../adr/0019-workflows-as-an-sdk-pattern.md)), so its cost
grows with them, against the event's 50 ms CPU budget.
`crates/wasmkeep-server/benches/workflow.rs` times one run of an instance
with `n` recorded steps (each returning an integer), parked on a sleep:
the runner loads the steps, replays them, finds the park and sets the
alarm. It is reached through an `actors.call` from a driver actor, so
`n = 0` is the floor (HTTP, the call, the runner's own reads). From
the [workstation run](../../bench/results/2026-11-10-e3856a5.csv), one Rust
guest on one node, with unpaged history.

| Recorded steps | One run (median) | Over the floor |
| --- | --- | --- |
| 0 | 0.22 ms | |
| 10 | 0.23 ms | 0.02 ms |
| 100 | 0.37 ms | 0.16 ms |
| 1,000 | 1.69 ms | 1.47 ms |
| 5,000 | 7.53 ms | 7.32 ms |

### How to read it

- **About 1.5 µs a recorded step**, steady from 100 to 5,000 steps.
  A workflow with thousands of steps replays in a few milliseconds of
  wall clock, well inside the 50 ms CPU budget (which counts the guest's
  share of that time only).
- **Recording is not measured here**: the first run of each size recorded
  all its steps in one event, a durable write each.
- **A Rust guest.** TypeScript replays through JSON and an interpreter
  (QuickJS or StarlingMonkey). This test did not measure TypeScript replay.
- Over a workflow's life replay is O(n²): 5,000 steps that each wake the
  workflow once replay about 12.5 million positions in all.

## Three nodes against a real bucket

<a id="two-hours-on-0182-killing-a-node-every-three-minutes"></a>
<a id="two-hours-strict-and-batched"></a>

**WasmKeep 0.30.0, 2026-12-31.** Three servers (4 vCPUs and 8 GB each)
in the same region as an OVHcloud Object Storage bucket ran [seven tests](../../bench/results/2026-12-31-v0.30.0-kill-test/README.md).
**No test lost a write that it had promised to keep,** by the readings at its end, through every node
and in the bucket alone. The [criteria](../../bench/results/2026-12-31-v0.30.0-kill-test/gates.md) distinguish
losing one server from losing both copies of a [peer-held write](../build/what-saved-means.md#peer-held-writes).

| Test | Result |
| --- | --- |
| 39 process kills in two hours, upgrading from 0.29.0 under load | 896,175 acknowledged durable writes, none lost or duplicated. No stale takeover reads or missed alarms. The ledgers lost 1 of 240,363 plain writes. |
| Six nodes, two on each server: one killed, then both of one server at once | 94,524 acknowledged writes, none lost. One actor had its owner and its witness on that server: it answered again after 66 s, once they were back. |
| Two new apps, one encrypted, 12 kills | 26,083 acknowledged writes survived, 1,640 files were intact and 765 scheduled runs were recorded once per ID. Kills interrupted 10 runs that were delivered again. The apps missed 138 dates. Only the latest missed date runs after an outage. |
| A node and its witness killed together | No loss in four rounds when the second holder returned in time. **138 acknowledged writes lost** across eight rounds when the second holder was lost or returned too late. |
| Uploads stalled for six rounds | 996 acknowledged writes held only by a peer when the owner gave up its actors. None lost. |
| Uploads of a dead node that land after a read, four rounds | What the read had answered stood for all 64 actors, through each node and in the bucket. |
| Six stops and three kills | All three stops within 40 s of startup completed. One other stop was incomplete under load. |
| Nodes that own actors for longer than the bucket keeps their history, six kills in 115 minutes | All 922,510 acknowledged writes survived with [300 s retention](../../bench/results/2026-12-31-v0.30.0-kill-test/verdict-short.txt). |

Two of the tests were [judged a second time](../../bench/results/2026-12-31-v0.30.0-kill-test/README.md#what-our-scripts-did-wrong):
our scripts had written their logs after those of an earlier test. We cut the logs where this test began.
The test of a node and its witness was run twice, for the same reason: this is the second run.
Whether the restore of a sleeping actor failed was looked at in the test with 300 s retention only. In the others no node had gone
through its sleeping actors, which one node does every half hour.

**Losing both copies can also cause a number to be issued twice.** In
the [double failures](../../bench/results/2026-12-31-v0.30.0-kill-test/pairs.csv),
14 actors lost writes. Later writes received 109 sequence numbers that
had already been acknowledged. The oldest lost write was 1.9 s old at
the first kill. The lost writes of any one actor spanned at most 1.8 s.

An actor that needs a missing witness returns `503`. Use `wasmkeep cluster verify`
to identify affected actors. Wait for the witness to return with its data
or [accept the loss](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness)
with `wasmkeep actor accept-loss`. **Once you accept the loss, returning the
disks does not bring those writes back.**

The [recovery times](../../bench/results/2026-12-31-v0.30.0-kill-test/pause.txt)
pool **837 ledger recoveries and 145 room recoveries from 37 of 39 kills**.
Each time runs from the kill to one actor's first acknowledged write.
Both survivors had to be running the final version. We counted only actors
whose fence, takeover, restore and answer matched within the observation windows.
The median was **17.4 s for ledgers** (slowest 22.1 s) and **18.4 s for rooms**
(slowest 22.7 s). 118 of the ledger recoveries took more than 20 s. Other tests ran on the
same servers for most of that time.

The test killed processes and left the machines powered on. During the
upgrade from 0.29.0, each node restarted on the new version after its first kill. The test did not cover rollback, network partitions,
a bucket deliberately slowed or refusing requests, other buckets or
encrypting an app, or its files, that is there already.

The [test plan](../../bench/kill/PLAN.md) calls for a separate test when a
node owns actors longer than the bucket retains their history. The row with
300 s retention covers that case.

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

**WasmKeep 0.2.0 code (`e3856a5`), 2026-11-10**, on the
[workstation](../../bench/results/2026-11-10-e3856a5.csv). The shared
[4-vCPU VM](../../bench/results/2026-12-18-3f8f7b56.csv) measured store and
instance creation at 3.89 µs on 2026-12-18 (build `3f8f7b56`).

| Workstation | Median |
| --- | --- |
| Instantiate a component (store + instance) | 1.65 µs |
| Instantiate the hello component without calling its handler | 8.12 µs |
| HTTP overhead over raw hyper (stateless hello) | 31.2 µs |
| Request to a resident actor (counter GET) | 59.3 µs |
| Wake a hibernated actor | 256 µs |
| First request to a new actor | 442 µs |
| Write, single node | 68 µs |
| Write, replicated (in-memory bucket) | 164 µs |
| Durable write, `exec-durable` (in-memory bucket) | 225 µs |

A real bucket adds the PUT round trip. See [durable writes and wakes](#durable-counter-writes-and-wake-from-idle)
and [failover on three servers](#three-nodes-against-a-real-bucket).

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

## Reproduce

How to run each measurement, what it needs, and how to publish a result:
[bench/README.md](../../bench/README.md).

## Regression check on pull requests

A pull request labelled `bench` is measured in CI against the base it merges into:
[bench/README.md](../../bench/README.md#regression-check-on-pull-requests).
