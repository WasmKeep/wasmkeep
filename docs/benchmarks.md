# Benchmarks

Every number here comes from a file written by `./bench/run.sh`
(`./bench/bucket.sh` and `./bench/cluster.sh` for the comparisons on a
bucket, `./bench/soak.sh` for a real bucket), named in its section; sections that name no file use
[`bench/results/2026-11-04-db85998.csv`](../bench/results/2026-11-04-db85998.csv)
(commit `db85998`), except the failover row, which needs an S3 API and comes
from [`2026-11-03-7060271.csv`](../bench/results/2026-11-03-7060271.csv).
The short hash in a measurement file's name (and in the text below)
identifies the build that was measured; it is a label, not a commit in this
repository. Anyone can rerun it and get their own file; numbers that do not come from
such a file do not belong in the docs.

**Which release.** Each section names the build it measured and the
release that build belongs to. Most single-node rows predate the first
release (0.1.0, tagged on 2026-11-10); the kill soak on a real bucket was
last run on [0.18.2](#two-hours-on-0182-killing-a-node-every-three-minutes);
the latest big room and counter runs are on
[0.10.0](#a-big-room-on-three-nodes-0100).

**Hardware:** a shared cloud container (KVM, 4 vCPU Xeon @ 2.10 GHz, 16 GB),
Rust 1.99.1, Wasmtime 50.0.1, Node 22, workerd 2026-10-16. A shared VM is
noisy (we saw ±30% between runs on some rows), so read these as orders of
magnitude, not decimals. Compared with the previous file
([`2bfc65f`](../bench/results/2026-11-04-2bfc65f.csv)), workerd's CPU per
request moved 2%, so the machine was comparable; WasmKeep's Rust counter
went from 295 to 203 µs of CPU per request and from 9,897 to 15,356 req/s,
after the host stopped hopping to the blocking pool for its own
bookkeeping. The wake row came out slower (1.07 to 1.39 ms), but three
interleaved runs of both commits on the same machine overlapped (1.47 to
1.98 ms after, 1.73 to 1.87 ms before): that row is noise, not a change.
Publishable comparisons belong on dedicated
hardware: see the [benchmark showdown](../ROADMAP.md#stretch-goal-the-benchmark-showdown).

## WasmKeep against workerd, the same counter

**Measured before 0.1.0** (builds `ae5416c`, `351ea57` and `dec1a82`,
2026-11-05 and 06).

The same actor in three runtimes: one counter object per name, its value in
SQLite, `GET` reads and `POST` increments.

- **WasmKeep, Rust**: [`examples/counter`](../examples/counter), compiled ahead of time.
- **WasmKeep, TypeScript**: [`examples/ts-counter`](../examples/ts-counter) on QuickJS, the default engine, embedded in the component.
- **workerd**: Cloudflare's open-source Workers runtime with a SQLite-backed Durable Object, [`bench/workerd/counter.js`](../bench/workerd/counter.js).

Each runtime runs as its own server process, and the same client
([`bench/compare`](../bench/compare)) drives it over loopback HTTP/1.1
keep-alive. Server memory and CPU time come from `/proc/<pid>`.

From [`bench/results/2026-11-06-351ea57.csv`](../bench/results/2026-11-06-351ea57.csv)
(commit `351ea57`, a clean tree, the first run with transparent huge
pages off for the server, see below; the previous run,
[`dec1a82`](../bench/results/2026-11-06-dec1a82.csv), was within a few
percent on every row but memory). **Hardware:** an AMD Ryzen 9 7950X
workstation (16 cores, 32 threads), Rust 1.99.1, Wasmtime 50.0.1, Node 26,
workerd 1.20261016.1. Nothing else was running. Both runtimes kept their
actor data on tmpfs (`/tmp`), so no disk is involved on either side.

| Counter | WasmKeep, Rust | WasmKeep, TypeScript | workerd |
| --- | --- | --- | --- |
| Read, resident actor (p50 / p99) | 61 / 87 µs | 139 / 269 µs | 156 / 212 µs |
| Write, resident actor (p50 / p99) | 67 / 92 µs | 146 / 262 µs | 177 / 225 µs |
| First request to a new actor (p50) | 0.49 ms | 0.77 ms | 0.41 ms |
| Memory per resident actor | 250 KB | 741 KB | 277 KB |
| **Server CPU time per request** (8 clients) | **104 µs** | 230 µs | 128 µs |
| Throughput, 8 clients, 1000 actors | 61,963 req/s | 29,712 req/s | 7,681 req/s* |
| Process start to first response | 51 ms | 202 ms | 51 ms |

\* **workerd runs one thread per process by design**: Cloudflare scales it with
many processes. Its throughput row measures one process, which is not a fair
comparison. **CPU time per request** is the fair efficiency comparison, and
the best proxy for energy we can measure here.

The same comparison on a shared 4-vCPU cloud VM
([`2026-11-05-ae5416c.csv`](../bench/results/2026-11-05-ae5416c.csv)) gave
a different picture:

| On the 4-vCPU VM | WasmKeep, Rust | workerd |
| --- | --- | --- |
| Server CPU time per request | 215 µs | 555 µs |
| Memory per resident actor | 251 KB | 267 KB |
| Read, resident actor (p50) | 213 µs | 411 µs |

### How to read it

- **The machine changes the answer.** On the workstation, WasmKeep with Rust
  uses about 81% of workerd's CPU per request; on the 4-vCPU VM it used 39%.
  workerd gains much more from fast cores (555 to 128 µs) than WasmKeep
  does (215 to 104 µs). A claim like "less than half the CPU" holds on one
  machine and not on the other, so quote both or neither.
- **WasmKeep with Rust is still the fastest per request here.** Reads and
  writes at p50 are about 2.6× faster than workerd's, and the p99 gap is
  2.4×.
- **Memory per resident actor is about workerd's**: 250 KB against
  277 KB, as on the VM (251 KB). Earlier workstation runs read 571 to
  577 KB (files `cd48f41` to `dec1a82`), for every native language alike:
  this machine's kernel has transparent huge pages set to `always`, so
  each actor's memory was backed by 2 MiB pages it mostly did not use.
  `wasmkeep serve` now turns them off for its own process
  (`--transparent-huge-pages system` keeps the kernel's setting); CPU per
  request and latency did not move (three runs each way, within 2%).
- **TypeScript on WasmKeep costs more than Rust.** On QuickJS, the default
  engine, it uses about 2.2× the CPU of Rust and 3× the memory per
  resident actor (1,000 resident actors: 936 MB), and about 1.8×
  workerd's CPU. Every actor carries its own JavaScript engine, without
  V8's JIT: for JavaScript-heavy workloads, workerd is the better home
  (QuickJS takes 5.8 ms for the `js_work` load below). TypeScript on
  WasmKeep is for teams that want WasmKeep's model in their language. It is
  not a speed play. StarlingMonkey costs more, see below.
- **Writes are not exactly equivalent.** A Durable Object's storage may wait
  for the disk before answering a write, while WasmKeep's plain `exec` commits
  without an fsync. On tmpfs neither waits for a disk, so the write row is
  closer to fair here than on a real disk. A durable write on WasmKeep
  (`exec-durable`, replicated) costs under 2 ms with an in-memory bucket and
  its data on tmpfs, see below.
- **Not measured yet:** idle memory after hibernation (WasmKeep's idle actors
  hold none), wake latency per runtime, and workerd with several processes.

## WasmKeep against celld, every write in a bucket

**Measured on 0.2.0 code** (`488369d` and `e3856a5`, both in 0.2.0); the
figure that names `f163ba0` is a build of 2026-11-10, between 0.1.0 and
0.2.0.

[celld](https://github.com/denoland/celld) runs Durable Objects on a
bucket: each object's SQLite changes go to S3, much like WasmKeep's
replication. Here both runtimes serve the same counter on the same local
bucket:

- **WasmKeep, durable**: [`examples/counter`](../examples/counter) built
  with its `durable` feature, so `POST` commits with `exec-durable` and
  answers once the write is in the bucket. WasmKeep runs as a one-node
  cluster, since a node with a bucket is a cluster node.
- **WasmKeep, plain `exec`**: the default build of the same counter. Its
  `POST` answers before the write reaches the bucket, so it is **not
  equivalent** to the other two columns and is shown apart.
- **celld**: the workerd counter
  ([`bench/workerd/counter.js`](../bench/workerd/counter.js), unchanged),
  deployed with `celld deploy` to one celld node. One node waits for the
  bucket on every write (`CELLD_DURABILITY=bucket`, set explicitly).

Run by [`bench/bucket.sh`](../bench/bucket.sh) (`compare --bucket`,
`compare-bucket/` rows) at commit `488369d`, a clean tree, five times with
the runtimes' data on tmpfs and five times on disk (btrfs on an encrypted
NVMe SSD), each run on an emptied bucket. Each cell is the median of five
runs, with the lowest and highest in brackets; the files are
[`…-data-tmpfs-r1.csv`](../bench/results/2026-11-11-488369d-bucket-minio-tmpfs-data-tmpfs-r1.csv)
to `-r5.csv` and
[`…-data-disk-r1.csv`](../bench/results/2026-11-11-488369d-bucket-minio-tmpfs-data-disk-r1.csv)
to `-r5.csv`. **Hardware:** the AMD Ryzen 9 7950X workstation above, Rust
1.99.1, Wasmtime 50.0.1, celld v0.6.3 (the release binary, its build
provenance checked by [`bench/celld/fetch.sh`](../bench/celld/fetch.sh)).
The bucket is MinIO on loopback with its data on tmpfs, so a write to it
costs a local round trip and no disk. Transparent huge pages are off for
both servers, as `wasmkeep serve` sets for itself and the harness sets for
celld: a run that left celld on the kernel's `always`
([`e3856a5`](../bench/results/2026-11-10-e3856a5.csv)) read 609 MB at 1000
actors instead of 395 MB.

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

\* Includes the 15 s a WasmKeep cluster node's first start waits before it
listens, checking that no other process runs with its node id
([cluster](cluster.md#flags)); a restart after a fence or a clean stop
waits less. celld does not wait.

### How to read it

- **Durable against durable, WasmKeep answers a write sooner at p50, on
  tmpfs and on disk.** 0.53 against 0.93 ms on tmpfs and 2.31 against
  2.55 ms on disk. At p99 the two are close on tmpfs (1.15 against
  1.25 ms) and celld is ahead on disk (3.64 against 6.02 ms). Without a
  bucket the same durable write takes 102 µs
  (`compare/wasmkeep-rust-durable` in
  [`2026-11-10-f163ba0.csv`](../bench/results/2026-11-10-f163ba0.csv)).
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
  it on disk, or once the bucket has it, whichever comes first. The
  WasmKeep measured here had no such mode; since 0.12 a class may opt in
  to one ([`peer-held`](what-saved-means.md#opt-in-to-writes-held-by-a-peer)),
  not compared with celld. Three
  nodes are measured [below](#three-nodes-wasmkeep-against-celld).
- **Start time is a design difference.** celld answers 77 to 97 ms after
  it starts, with its wait for the rest of a fleet turned off for this
  one-node run (`CELLD_READY_FLEET_GATE_MS=0`); a WasmKeep cluster node's
  first start waits 15 s, by design. A single node without a bucket does
  not wait (51 ms above).

## Three nodes: WasmKeep against celld

**Measured on 0.2.0 code** (`c556110`, in 0.2.0); the figure that names
`d2dea43` is a build of 2026-11-10, between 0.1.0 and 0.2.0.

Three nodes of each runtime sharing one bucket, run by
[`bench/cluster.sh`](../bench/cluster.sh) (`compare --cluster`): the same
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
[`…-nodes-disk-r1.csv`](../bench/results/2026-11-11-c556110-cluster-minio-tmpfs-nodes-disk-r1.csv)
to `-r5.csv` and
[`…-nodes-tmpfs-r1.csv`](../bench/results/2026-11-11-c556110-cluster-minio-tmpfs-nodes-tmpfs-r1.csv)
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
([cluster](cluster.md#flags)). A node restarted after a kill waits less:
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
  ([measured below](#between-nodes-plain-http-against-mutual-tls)). An
  earlier single run with a weaker check for lost writes is in
  [`2026-11-10-d2dea43-cluster-minio-tmpfs.csv`](../bench/results/2026-11-10-d2dea43-cluster-minio-tmpfs.csv).

## The same counter in every language

**Measured before 0.1.0** (builds `ae5416c` and `351ea57`, 2026-11-05 and
06).

The same actor contract (read, increment, persist) in every guest language
WasmKeep supports, each runtime its own server process driven by the same
client as above. From
[`bench/results/2026-11-06-351ea57.csv`](../bench/results/2026-11-06-351ea57.csv)
(commit `351ea57`, the workstation and run of the workerd table above).
TypeScript is on QuickJS, the default engine; StarlingMonkey is the
`--engine starlingmonkey` build of the same source.

| Counter | Rust | Zig | C | Go (TinyGo) | TypeScript | TS on StarlingMonkey | Python |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Component | 81 KB | 30 KB | 170 KB | 151 KB | 1.7 MB | 13.4 MB | 18.7 MB |
| Server CPU per request (8 clients) | 104 µs | 107 µs | 110 µs | 248 µs | 230 µs | 368 µs | 259 µs |
| Throughput, 8 clients | 61,963 req/s | 59,649 req/s | 58,840 req/s | 28,160 req/s | 29,712 req/s | 19,708 req/s | 26,751 req/s |
| Read, resident actor (p50 / p99) | 61 / 87 µs | 72 / 116 µs | 65 / 114 µs | 73 / 742 µs | 139 / 269 µs | 227 / 334 µs | 142 / 212 µs |
| Write, resident actor (p50 / p99) | 67 / 92 µs | 76 / 111 µs | 72 / 124 µs | 85 / 3,375 µs | 146 / 262 µs | 241 / 329 µs | 151 / 214 µs |
| Memory per resident actor | 250 KB | 242 KB | 244 KB | 390 KB | 741 KB | 3.4 MB | 7.8 MB |
| First request to a new actor (p50) | 0.49 ms | 0.51 ms | 0.51 ms | 0.70 ms | 0.77 ms | 1.2 ms | 1.8 ms |
| Process start to first response | 51 ms | 51 ms | 51 ms | 52 ms | 202 ms | 704 ms | 705 ms |

The Go column is the counter from before the Go SDK (151 KB; 162 KB with
it): the same host calls without the wrapper.

The same table on the shared 4-vCPU cloud VM
([`2026-11-05-ae5416c.csv`](../bench/results/2026-11-05-ae5416c.csv),
without QuickJS) had the same order at 1.5 to 3.4× this machine's CPU per
request: Rust 215 µs, Zig 214, C 222, Go 364, TypeScript on StarlingMonkey
855, Python 859.

### How to read it

- **Rust, Zig and C cost the same.** Their CPU per request is within 6% of
  each other, which is run-to-run noise here: most of a request's cost is
  the host (HTTP, entering and leaving Wasmtime, SQLite), not the guest.
  Zig's smaller component changes deploys and the first compile, not
  requests.
- **Zig needs its stack set.** Zig's default wasm stack is 16 MiB, and a
  component reserves it in every actor's memory: the Zig counter took
  2.66 MB per resident actor in an earlier run (with huge pages on),
  against 0.57 MB for C. The examples now build with `--stack 1048576`, as
  Rust's 1 MiB ([`sdks/zig`](../sdks/zig/README.md)).
- **TinyGo costs about 2.4× the CPU of the native three, with long tails.**
  Its median latency is close to theirs, but its p99 is 10× (reads) to 40×
  (writes) its median: TinyGo's garbage collector runs inside the request.
  Memory per actor is 1.6× theirs.
- **The embedded runtimes cost 2.2 to 3.5× the CPU.** QuickJS (230 µs) and
  CPython (259 µs) land close together, StarlingMonkey (368 µs) above them.
  Memory per resident actor is 3× (QuickJS), 14× (StarlingMonkey) and
  31× (CPython) Rust's: each actor carries its own engine or interpreter.
  1,000 resident Python actors took 8.4 GB.
- **Python's CPU per request fell the most from the VM** (859 to 259 µs,
  3.4×, against 2.1× for Rust): CPython's interpreter loop gains more from
  this machine's caches and clock than the host does.
- Component sizes are from each example's `build.sh` ([languages](languages.md)).

## Standard Go against TinyGo and Rust

**Measured after 0.16.0** (build `3f8f7b56`, 2026-12-18).

The same Go counter ([`examples/go-counter`](../examples/go-counter)),
one source built twice: with TinyGo (`build.sh` there) and with standard
Go through componentize-go
([`examples/go-std-counter`](../examples/go-std-counter)), next to the
Rust counter, in one run of `bench/run.sh`. From
[`bench/results/2026-12-18-3f8f7b56.csv`](../bench/results/2026-12-18-3f8f7b56.csv),
on a shared cloud VM with 4 vCPUs (Intel Haswell), not the workstation
of the tables above: compare ratios within this table, not across them.
Go 1.27.4, componentize-go 0.5.4 and TinyGo 0.45.0, installed as CI
installs them (`scripts/install-standard-go.sh`). The TinyGo column is the
SDK on its earlier `wit-bindgen-go` bindings, before it moved to
`wit-bindgen go` (185 KB then, 192 KB since it frees what the host writes).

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

**Measured before 0.1.0** (builds `351ea57` and `dec1a82`, 2026-11-06).

The same TypeScript counter ([`examples/ts-counter`](../examples/ts-counter)),
one source file built twice: with QuickJS, the default engine since
[ADR 0018](adr/0018-quickjs-the-default-typescript-engine.md)
(`npm run build`), and with StarlingMonkey (`npm run build:starlingmonkey`,
see [languages](languages.md#typescript-on-quickjs)), next to the Rust
counter. From the same file and run as the tables above,
[`2026-11-06-351ea57.csv`](../bench/results/2026-11-06-351ea57.csv). The
`js_work` rows time the counter's `/work` path
([`work.ts`](../examples/ts-counter/src/work.ts)): plain JavaScript
(building 200 records, a JSON round trip, filtering, sorting, string
formatting, a regex, a hash; four rounds), one request at a time, so its
latency is the engine's time.

| Counter | Rust | TypeScript, QuickJS | TypeScript, StarlingMonkey |
| --- | --- | --- | --- |
| Component | 81 KB | 1.7 MB | 13.4 MB |
| **Memory per resident actor** | 250 KB | **741 KB** | 3.4 MB |
| Server memory, 1,000 resident actors | 301 MB | 936 MB | 4.17 GB |
| **Server CPU per request** (8 clients) | 104 µs | **230 µs** | 368 µs |
| Throughput, 8 clients, 1,000 actors | 61,963 req/s | 29,712 req/s | 19,708 req/s |
| **Plain JavaScript work, `js_work` (p50 / p99)** | | 5.76 / 6.23 ms | **3.76 / 4.21 ms** |
| First request to a new actor (p50) | 0.49 ms | 0.77 ms | 1.22 ms |
| Process start to first response (empty compile cache) | 51 ms | 202 ms | 704 ms |

The comparison that decided the default
([`2026-11-06-dec1a82.csv`](../bench/results/2026-11-06-dec1a82.csv),
with huge pages on: 1.06 MB against 3.7 MB per actor) had the same CPU
and `js_work` rows within 7%.

### How to read it

- **QuickJS takes 4.6× less memory per resident actor** than StarlingMonkey
  (741 KB against 3.4 MB), 3× Rust's. A node holding 1,000 TypeScript
  actors needs 936 MB instead of 4.17 GB.
- **It costs less CPU on the counter:** 230 µs per request against 368 µs
  (37% less), 2.2× Rust instead of 3.5×. Each request's cost here is
  mostly entering a fresh instance, the host and SQLite, and a smaller
  engine is cheaper to instantiate.
- **StarlingMonkey is 1.5× faster on plain JavaScript work** (3.76 ms
  against 5.76 ms). Neither engine has a JIT; SpiderMonkey's interpreter
  is faster than QuickJS's. An actor that spends milliseconds computing in
  JavaScript per event is the case for `--engine starlingmonkey` (or for
  Rust).
- **Components are 8× smaller** (1.7 MB), which shortens deploys and the
  first compile on a node (202 ms against 704 ms from start to first
  response with an empty cache).
- What QuickJS does not provide (Web APIs such as `fetch`, `URL`, `crypto`,
  timers) is listed in [languages](languages.md#typescript-on-quickjs).

## Between nodes: plain HTTP against mutual TLS

**Measured before 0.1.0** (builds `b07a9d7` and `d8e9ab7`, 2026-11-05).

What a hop between two nodes costs, and what [mutual TLS between
nodes](cluster.md) adds to it
([ADR 0011](adr/0011-node-to-node-mtls.md)). From
[`bench/results/2026-11-05-d8e9ab7.csv`](../bench/results/2026-11-05-d8e9ab7.csv)
(commit `d8e9ab7`, the `cluster/*` rows), with an earlier run of the same
suite,
[`2026-11-05-b07a9d7.csv`](../bench/results/2026-11-05-b07a9d7.csv), for
the spread, both on **different hardware** from the sections above: a
workstation (AMD Ryzen 9 7950X, 16 cores / 32 threads, 64 GB), Rust
1.99.1, data in a RAM-backed `/tmp` (tmpfs). Compare
these rows with each other, not with the tables above.

The suite ([`benches/cluster.rs`](../crates/wasmkeep-server/benches/cluster.rs))
runs two pairs of nodes in one process over loopback, each pair sharing an
in-memory bucket: one pair plain, one with cluster listeners. In the TLS
pair every node publishes a plain address nobody listens on, so a hop in
plaintext fails the run instead of being measured. One client, one
request at a time, kept alive; nodes pool their connections to each other.

| One request, median | Plain | Mutual TLS | TLS adds (earlier run) |
| --- | --- | --- | --- |
| Counter GET sent to the owner (no hop) | 63.2 µs | | |
| The same GET sent to the other node, which forwards it | 106.3 µs | 115.1 µs | 8.8 µs (11.8 µs) |
| `actors.call` from an actor on one node to an actor on the other | 133.7 µs | 155.1 µs | 21.4 µs (15.0 µs) |

The earlier run predates the change that made forwarding drop hop-by-hop
headers, which only adds a header filter to these kept-alive rows. Between the runs, rows moved by up to 7 µs
either way: read the TLS cost as a range, not a decimal.

### How to read it

- **A hop costs about 40 µs on loopback** in plain HTTP (106.3 against
  63.2 µs), **about 50 µs over TLS**. On a real network the round trip
  between the nodes comes on top, the same with or without TLS.
- **TLS adds about 10 to 20 µs per hop** (9 to 12 µs to a forwarded
  request, 15 to 21 µs to a call, across the two runs): encryption both ways, and the checks
  ADR 0011 makes on every request (the peer's pin checked again, and the
  answer checked before it is delivered). The call row also carries the
  signature and the body's hash, plain or not.
- **Not measured: a new connection.** Each row reuses a pooled connection,
  so a full TLS 1.3 handshake (with a client certificate, and no session
  resumption by design) is not in these numbers. Connections are pooled
  and kept alive, also for clients that send `Connection: close`
  (forwarding drops hop-by-hop headers); they are rebuilt when a peer's
  pin changes or its heartbeat lapses.
- Only one request at a time: throughput and CPU per request between
  nodes, and many clients at once, are not measured yet.

## Restore against history length

**Measured before 0.1.0** (builds `4c8b21a` and `cd48f41`, 2026-11-05).

How long a node takes to restore an actor it has never run (as on
failover, or when an actor wakes on another node) as the actor's history
in the bucket grows, and what garbage collection changes. From
[`bench/results/2026-11-05-4c8b21a.csv`](../bench/results/2026-11-05-4c8b21a.csv)
(commit `4c8b21a`, the `restore/*` and `list/*` rows; the first run,
before collection existed, is
[`2026-11-05-cd48f41.csv`](../bench/results/2026-11-05-cd48f41.csv)), on the same
workstation as the section above (AMD Ryzen 9 7950X, 16 cores / 32
threads), Rust 1.99.1, data in a RAM-backed `/tmp` (tmpfs), and an
**in-memory bucket**. Compare these rows with each other, not with the
tables above.

The suite ([`benches/restore.rs`](../crates/wasmkeep-server/benches/restore.rs))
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
- **After garbage collection** ([ADR 0012](adr/0012-bucket-garbage-collection.md)):
  what the server's rule (`collectable`) leaves after the last periodic
  snapshot once the retention window has passed: that snapshot, the
  segment at its position and the segments after it.

| Writes (N) | Objects, as written | Replayed | Restore, as written | Restore, no periodic snapshots (replays N+1) | Listing, as written | Objects, collected | Restore, collected | Listing, collected |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none | 0 | 0 | 0.78 ms | | | | | |
| 10 | 12 | 11 | 1.06 ms | 1.06 ms | 1.1 µs | 12 | 1.06 ms | 1.1 µs |
| 100 | 103 | 37 | 1.93 ms | 4.26 ms | 9.1 µs | 39 | 1.92 ms | 3.4 µs |
| 1,000 | 1,017 | 41 | 2.56 ms | 35.0 ms | 94.8 µs | 43 | 2.07 ms | 3.7 µs |
| 10,000 | 10,158 | 17 | 6.13 ms | 342 ms | 1.72 ms | 19 | 1.23 ms | 1.7 µs |

Medians. The baseline with no history, run again after all the other
restore rows, was 0.78 ms both times: restored actors piling up on the
node do not inflate the later rows. At 10 writes nothing is collected:
the only snapshot is the first one, with no segment at its position.

### How to read it

- **Periodic snapshots bound the replay, collection bounds the listing.**
  As written, a restore replays at most 63 segments whatever the history's
  length, but the prefix grows by one object per write and one per 64
  writes: at 10,000 writes a restore takes 6.1 ms against 2.6 ms at 1,000
  while replaying fewer segments (17 against 41), because it lists the
  whole prefix twice and listing 10,158 objects takes 1.7 ms in memory
  (restores now list the prefix once; not remeasured).
- **After collection the prefix holds at most 65 objects**, whatever the
  history's length (a snapshot and up to 64 segments): at 10,000 writes
  the restore takes 1.2 ms instead of 6.1 ms, and listing takes 1.7 µs
  instead of 1.7 ms. The collected rows stay within the range of small
  histories (1.1 to 2.1 ms here, depending on how many segments follow the
  last snapshot). On S3 or R2 the difference is larger: one listing page
  instead of eleven.
- **A replayed segment costs about 34 µs** here (342 ms for 10,001
  segments): one GET, decoding and applying it. Each counter write changes
  one page, so this is the fixed cost per segment; segments with more
  pages cost more.
- **Not measured: a real bucket.** The in-memory bucket answers a listing
  in one call; S3 and R2 page listings by 1,000 keys, so at 10,158 objects
  each listing is 11 requests (22 per restore in the version measured
  above, which listed twice), before the first download.
  At 20 to 50 ms per request that would add about 0.4 to 1.1 s to a
  restore (an estimate from the request count, not a measurement), and
  every replayed segment is one more GET: 82 ms each at the median next
  to OVHcloud Object Storage, so 1 to 6 s for up to 64 segments
  ([measured](#three-nodes-against-a-real-bucket)). LIST and GET counts against a
  real bucket, peak RSS during restore, larger databases and pages per
  segment, and many actors at once are not measured either. The
  collected rows are histories collected by the rule, copied into the
  bucket; the server's own passes (`--history-retention-secs`, an hour by
  default) are tested in `tests/cluster/`, not timed here.

## Restart and alarm recovery against actor count

**Measured before 0.1.0** (builds `4c10a33` and, for alarm recovery,
`9c495b4`, 2026-11-05).

How a node's restart and the recovery of a dead node's alarms scale with
the number of actors. From
[`bench/results/2026-11-05-4c10a33.csv`](../bench/results/2026-11-05-4c10a33.csv)
(commit `4c10a33`, the `restart/*` and `alarm_recovery/*` rows), on a
workstation (AMD Ryzen 9 7950X, 16 cores / 32 threads, 64 GB), Rust
1.99.1, data in a RAM-backed `/tmp` (tmpfs), an **in-memory bucket**,
and other work running on the machine at the same time. Compare these
rows with each other, not with the tables above.

### Restarting a node

[`benches/restart.rs`](../crates/wasmkeep-server/benches/restart.rs): one
standalone node holds N test actors, each created by a request that set
an alarm an hour out, so each database is as an actor leaves it (36 KB
on disk per actor with its WAL files: 3.7 GB at 100,000). The node is
stopped as a crash stops it and started again on the same directory.

| Actors on disk | Start-up alarm scan | Start to first answer from an actor | Start until every overdue alarm ran |
| --- | --- | --- | --- |
| 1,000 | 108 ms | 3.9 ms | 257 ms |
| 10,000 | 1.06 s | 3.9 ms | 3.36 s |
| 100,000 | 11.5 s | 4.0 ms | not measured |

Medians. The scan column is `Storage::pending_alarms` alone (the node
runs it at start-up on a blocking thread, then arms what it found). The
last column makes every actor's alarm overdue while the node is down, and
counts until each has run `on-alarm` once (it includes the scan).

- **A restart serves at once, whatever the population.** The listener
  does not wait for the scan: 4 ms from start to an actor's answer at
  100,000 actors as at 1,000.
- **The scan is linear, about 110 µs per database, on one thread.** It
  opens every database (with the same set-up as an actor's: WAL mode,
  pragmas, the host's tables) to read one row. Until it finishes, no
  alarm from before the restart is armed: at 100,000 actors an alarm due
  during the first 11.5 s fires up to 11.5 s late. At this rate a million databases would take about two
  minutes (an extrapolation; not measured, and 37 GB at this size). A
  slower disk than tmpfs adds its own cost per open.
- **Overdue alarms after a restart run at about 3,000 a second** (10,000
  in 3.4 s, of which 1.1 s is the scan): each one wakes its actor, runs
  the event, and the actor stays resident until the pool needs room.

### Restarting a node of three

[`bench/restart.py`](../bench/restart.py), 2026-12-24, from
[`bench/results/2026-12-24-33288611-restart.csv`](../bench/results/2026-12-24-33288611-restart.csv):
three nodes over mutual TLS on the same workstation, other work running, against a
local S3 server with 90 ms added to every request. One node is stopped cleanly and
started again 16 s later, ten times. Its peers are asked for an actor it holds for a
second from the moment it says it is ready.

| | Start to ready, median | Range | Requests through its peers refused |
| --- | --- | --- | --- |
| Before (`d9d6bbf8`), all three nodes | 10.2 s | 10.1-10.5 s | 0 of 43,596 |
| After (`33288611`), all three nodes | 4.3 s | 4.2-4.5 s | 0 of 50,472 |
| After, beside two nodes of 0.18.3 | 4.4 s | 4.3-4.7 s | 0 of 29,941 |

- A node used to wait 4.5 s for its peers to read its new certificate. It now asks
  them, and is ready once each has it
  ([ADR 0011](adr/0011-node-to-node-mtls.md), amendment of 2026-12-24). The start
  check also slept 1.5 s with nothing to wait for.
- Started again sooner than 15 s after its stop, a node of these builds also waited until
  its earlier lease was 15 s old.

**Started again right after its stop**, the ordinary restart, on the same day, from
[`bench/results/2026-12-24-17d2f893-restart-at-once.csv`](../bench/results/2026-12-24-17d2f893-restart-at-once.csv):

| All three nodes | Start to ready, median | Range | Requests through its peers refused |
| --- | --- | --- | --- |
| 0.18.3 | 19.7 s | 19.6-19.9 s | 0 of 55,029 |
| `17d2f893` | 4.1 s | 4.1-4.4 s | 0 of 51,908 |

A complete stop now leaves nothing to wait for
([ADR 0020](adr/0020-one-lease-per-node.md), amendment of the same day).
- Beside a live peer that does not answer, the 4.5 s remain.

### Alarm recovery after a node dies

[`benches/alarm_recovery.rs`](../crates/wasmkeep-server/benches/alarm_recovery.rs):
three nodes share the bucket. Node `a` creates N test actors, each with
an alarm at the same instant `T`, and is killed once the bucket holds
them and their alarm index entries (no lease released). Nodes `b` and `c`
never ran those actors: their sweeps find the alarms in the bucket's
index, and each delivery takes the actor over, restores it and runs
`on-alarm`. The time is from `T` until every alarm has run and the index
is empty. **Timings are a tenth of the defaults** (lease ttl 1 s, grace
0.5 s, heartbeat 0.3 s, sweep every 1 s instead of 10 s): an alarm can be
delivered by another node once it is overdue by a lease period plus
grace (1.5 s here, 15 s by default).

| Alarms left behind | Until all ran, at a tenth of the defaults | At the defaults (estimate: ×10) |
| --- | --- | --- |
| 100 | 1.92 s | about 19 s |
| 1,000 | 3.08 s | about 31 s |
| 10,000 | 23.2 s (38.2 s before the fix below) | about 3.9 min |

Medians. The 10,000 row is from
[`bench/results/2026-11-05-9c495b4.csv`](../bench/results/2026-11-05-9c495b4.csv)
(commit `9c495b4`, same machine, after the sweep fix; its samples ranged
from 23.19 to 23.23 s, and 100 and 1,000 measured the same as before);
38.2 s is the `4c10a33` run (37.2 to 38.2 s). The estimate scales the
whole time by ten, since the sweep interval and the lease timings set
nearly all of it (the work of a delivery is a few milliseconds and does
not scale); it was not measured at the defaults.

- **Recovery is capped by the sweep, not by the work.** Each node
  delivers at most 256 alarms per sweep (`SWEEP_DELIVER` in
  [`alarm_delivery.rs`](../crates/wasmkeep-server/src/actor/alarm_delivery.rs)),
  split between the live nodes by a hash of the address. 1,000 alarms
  take two sweeps after the 1.5 s wait, as two nodes at 256 each predict.
- **Fixed: past three overdue periods, the survivors delivered the same
  alarms.** An entry overdue three times longer than a lease period plus
  grace (4.5 s here, 45 s by default) is anyone's, so that a node nobody
  else sees can still be covered. The sweep used to walk first come, first
  served: both survivors' cursors sat on the same key and delivered the
  same 256 a sweep, so 10,000 took 38.2 s (the model: 1.5 s wait, three
  sharded sweeps at 512, then 33 sweeps of 256 for the remaining 8,464:
  37.5 s), one node's rate however many survive. Now each node delivers
  its own shard first and keeps an eighth of the cap (32) for anyone's
  entries ([`plan_sweep`](../crates/wasmkeep-cluster/src/alarm_index.rs)):
  224 own a sweep each, 448 for two, plus whichever reserved picks the
  other node has not reached. The model: 1.5 s, three sweeps at 512,
  then 8,464 / 448 = 19 sweeps: 23.5 s, against 23.2 s measured. Two
  nodes at the full 256 each would take about 21 s; the reserve, which
  keeps anyone's entries moving when a node's own entries never leave the
  index, costs the difference. At the defaults that is about 45 alarms a
  second for two survivors, and recovery now grows with the node count.
  `sim/tests/madsim_alarm_sweep.rs` checks the rate and that every entry
  is still delivered when views disagree or a live node never delivers
  its shard.
- No alarm ran twice in these runs; 14 alarm events were refused by
  admission and retried, over all samples (25 in the `9c495b4` run).

### Not measured

A real bucket at this scale (each delivery restores an actor: listings
and GETs with real round trips; the sweep lists the alarm index in pages
of 1,000; a handful of alarms at the default timings, on R2, is
[measured](#three-nodes-against-a-real-bucket)), an
SSD or slower disk, peak RSS, a cold page cache after a reboot, a node
restarting in a cluster (it also waits for a heartbeat and writes each
actor's ownership record on first use), more than 100,000 actors on a node or
10,000 alarms at once, recovery at the default timings, and alarms whose
handler fails or re-arms itself.

## Workflow replay against recorded steps

**Measured before 0.1.0** (build `30e68a8`, 2026-11-06).

Every event that moves a workflow forward replays its recorded steps from
the top ([ADR 0019](adr/0019-workflows-as-an-sdk-pattern.md)), so its cost
grows with them, against the event's 50 ms CPU budget.
`crates/wasmkeep-server/benches/workflow.rs` times one run of an instance
with `n` recorded steps (each returning an integer), parked on a sleep:
the runner loads the steps, replays them, finds the park and sets the
alarm. It is reached through an `actors.call` from a driver actor, so
`n = 0` is the floor (HTTP, the call, the runner's own reads). From
[`bench/results/2026-11-06-30e68a8.csv`](../bench/results/2026-11-06-30e68a8.csv)
(commit `30e68a8`, the AMD Ryzen 9 7950X workstation, a Rust guest, one
node, tmpfs).

| Recorded steps | One run (median) | Over the floor |
| --- | --- | --- |
| 0 | 0.21 ms | |
| 10 | 0.24 ms | 0.03 ms |
| 100 | 0.37 ms | 0.16 ms |
| 1,000 | 1.72 ms | 1.51 ms |
| 5,000 | 7.74 ms | 7.53 ms |

### How to read it

- **About 1.5 µs a recorded step**, steady from 100 to 5,000 steps.
  A workflow with thousands of steps replays in a few milliseconds of
  wall clock, well inside the 50 ms CPU budget (which counts the guest's
  share of that time only).
- **Recording is not measured here**: the first run of each size recorded
  all its steps in one event, a durable write each.
- **A Rust guest.** TypeScript replays through JSON and an interpreter
  (QuickJS is 1.5× slower than StarlingMonkey on plain JavaScript); not
  measured yet.
- Over a workflow's life replay is O(n²): 5,000 steps that each wake the
  workflow once replay about 12.5 million positions in all.

## Three nodes against a real bucket

Last run on [0.18.2](#two-hours-on-0182-killing-a-node-every-three-minutes);
releases between 0.6.0 and it were measured on the
[big room](#a-big-room-on-three-nodes-0100) and
[counter](#durable-counter-writes-and-wake-from-idle) runs.

[`crates/wasmkeep-cli/tests/soak.rs`](../crates/wasmkeep-cli/tests/soak.rs),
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

The runs before 0.18.2 are in the archive: [the first ones](benchmarks-archive.md#three-nodes-against-a-real-bucket-before-010)
(30 minutes and twelve hours, 2026-11-07 and 08), and
[two hours on 0.5.0](benchmarks-archive.md#two-hours-strict-and-batched-050) and
[on 0.6.0](benchmarks-archive.md#two-hours-on-060-two-apps-per-process), each with
strict and with batched classes. None lost an acknowledged durable write or
handed out a value twice. Two things they show were not measured again since:

- **A durable write takes what the bucket takes:** 81 ms at the median from a
  desktop to OVHcloud and 587 ms from there to R2, against 54 ms from a server next
  to the OVHcloud bucket.
- **A `batched` class loses more plain writes with a node:** 20 a kill on 0.5.0 and
  14 on 0.6.0, against 2 and 1 in the whole run for `strict` ones.

### Five cells on 0.26.0: all pass

On 2026-12-29, on the same three servers: two hours with 39 kills and an upgrade from 0.25.0 (845,811 acknowledged durable
writes, none lost, none doubled); two new apps with jobs, files and limits, one of them encrypted, with 12 kills; a node and its
witness; uploads that hang; and starts, where a stop soon after a start is now complete. After a kill a ledger answered again
after 16.4 s in the median (17.2 s on 0.25.0) and a room after 18.0 s (20.6 s), on a bucket that was faster this time
([results](../bench/results/2026-12-29-v0.26.0-kill-test/README.md)).

### Five cells on 0.25.0: four pass, startup coverage incomplete

On 2026-12-28, the two-hour cell passed with 39 kills and an upgrade from 0.24.0.
The short-history, node-and-witness and hanging-upload cells passed too. The startup
cell was **inconclusive**: none of its three requested stops met the complete-stop
coverage criterion, where two were required. The node-and-witness cell deliberately
loses both peer-held copies; its expected losses are reported separately from the
single-node durability checks. [The results and numeric records](../bench/results/2026-12-28-v0.25.0-kill-test/README.md)
state each cell's coverage and limitations. This is not a performance comparison.

### Two hours on 0.23.1, one cell of the test, with an upgrade in it

A node killed every three minutes, 39 in all, on 2026-12-27 on the same three servers, which went from 0.22.0 to 0.23.1
under the load: 424,630 acknowledged durable writes, none lost, none doubled; no actor went without an acknowledgement
for longer than 28 s. Fewer writes than on 0.21.0, on a bucket that answered more slowly, already before the upgrade; a
part of the version is not excluded. The other four cells of the test were not run on 0.23.1
([results](../bench/results/2026-12-27-v0.23.1-kill-test/README.md)).

### Two hours on 0.21.0, one cell of the test, with an upgrade in it

A node killed every three minutes, 39 in all, on 2026-12-26 on the same three servers, which went from 0.20.2 to 0.21.0
under the load: 603,721 acknowledged durable writes, none lost, none doubled; no actor went without an acknowledgement
for longer than 24 s. The other four cells of the test were not run on 0.21.0
([results](../bench/results/2026-12-26-v0.21.0-kill-test/README.md)).

### Two hours on 0.20.1, one cell of the test

A node killed every three minutes, 39 in all, on 2026-12-26 on the same three servers: 647,561 acknowledged durable writes,
none lost, none doubled; no actor went without an acknowledgement for longer than 24 s. The other four cells of the
test were not run on 0.20.1 ([results](../bench/results/2026-12-26-v0.20.1-kill-test/README.md)).

### Eight runs on 0.19.0

Servers killed, stopped and started again, actors held for longer than their history is kept, and a node killed together
with its witness, in eight runs on 2026-12-25 on the same three servers: no acknowledged durable write was lost by itself, and none
doubled. Four runs passed, two failed and two are void; each is listed with its reason, and with what the runs
say about a bucket in trouble and the quick restart
([results](../bench/results/2026-12-25-v0.19.0-kill-test/README.md)).

### Two hours on 0.18.2, killing a node every three minutes

**Measured on the published 0.18.2 binary** (2026-12-24, `b5cccf0`), on the
same kind of machines and bucket as the earlier runs: three OVH VPS-2, one node
each, OVHcloud Object Storage in the same region, two apps per process, 7,202 s,
39 kills with `kill -9`, each node down 75 s. What counts as a pass was
[written down and committed first](../bench/results/2026-12-24-v0.18.2-kill-test/gates.md),
and the checks were shown to fail before they were trusted
([README](../bench/results/2026-12-24-v0.18.2-kill-test/README.md)).

**It passed: no acknowledged durable write was lost or doubled**, in any class,
asked through each of the three nodes and read from the bucket alone.

The harness of the earlier runs, unchanged, made the same main load. Beside
0.4.2 (one app per process) and the strict run on 0.6.0:

| | 0.4.2 | 0.6.0 | 0.18.2 |
| --- | --- | --- | --- |
| Acknowledged durable writes lost | **0** | **0** | **0** |
| Values handed out twice | **0** | **0** | **0** |
| Durable writes acknowledged | 378,472 | 464,219 | 690,350 |
| Durable write, as a client sees it (p50 / p99 / max) | 81.4 ms / 1.02 s / 15.13 s | 61.3 ms / 993 ms / 14.17 s | 60.1 ms / 290 ms / 8.50 s |
| Writes that returned an error | 33,667 | 17,078 | 46,728 |
| Actors taken over, none never writable again | 1,264 | not recorded | 1,223 |
| Writable again after its node died (p50 / p99 / max) | 17.4 / 22.5 / 29.0 s | not recorded | 20.8 / 23.8 / 24.5 s |
| Alarms delivered | 312 of 312 | not recorded | 312 of 312 |
| Alarm, after its node died (p50 / max) | 20.0 / 32.9 s | not recorded | 22.2 / 24.1 s |
| Restarted node ready | not measured (see below) | not measured (see below) | 9.06 s at most |
| Plain writes acknowledged | 202,535 | 263,182 | 529,918 |
| Plain increments lost | 1 | 1 | 1 |
| Takeover reads: answered / failed / stale | 7,304 / 15 / 0 | not recorded | 11,639 / 27 / 0 |

The run on 0.18.2 carried more load at the same time, which the earlier ones
did not have: writes that each carry an id, so that one lost cannot hide behind
another, in three classes, and four WebSocket rooms of three clients.

| Class | `strict` | `batched` | `peer-held` | WebSocket rooms (`strict`) |
| --- | --- | --- | --- | --- |
| Acknowledged durable writes | 33,759 | 33,820 | 33,990 | 76,882 |
| Lost / doubled | **0 / 0** | **0 / 0** | **0 / 0** | **0 / 0** |
| Time to the acknowledgement (p50 / p99) | 76 ms / 1.31 s | 77 ms / 1.21 s | **19 ms** / 1.46 s | 106 ms / 681 ms |
| Actors on a node when it was killed | 283 | 275 | 268 | 149 |
| First write acknowledged after the kill (p50 / p99 / max) | 21.2 / 23.8 / 24.5 s | 21.1 / 23.6 / 24.8 s | 20.8 / 23.5 / 23.8 s | 21.8 / 24.5 / 24.6 s |
| Plain writes acknowledged / lost | 78,498 / 1 | 78,819 / 0 | 77,601 / 0 | not sent |

From [`2026-12-24-b5cccf0-soak-ovh-bhs-3vps-2h-0.18.2.csv`](../bench/results/2026-12-24-b5cccf0-soak-ovh-bhs-3vps-2h-0.18.2.csv).

#### How to read it

- **The latencies are not a strict before and after.** The extra load, the two
  apps, a limit of 2.5 CPUs a node, another small service on the machines and
  the night differ from the earlier runs. Each ran once.
- **Failover got slower during the run**, from 16 s at the median of the first
  kill to about 22 s after an hour, where it stayed
  ([per kill](../bench/results/2026-12-24-v0.18.2-kill-test/per-kill-2h.csv)).
  The restores began at the same time throughout, about 15.5 s after the kill;
  what grew is the restore, from 0.7 s at the median to about 6 s. It was not
  replaying more: about 37 segments early and late. A survivor restored 30 to
  50 actors at once, with some 50 reads each, and a node makes at most 32 such
  reads at a time; one read took 34 ms at the first kill and 90 ms on average
  after the first hour. Listing the longer histories (5,300 objects for an
  actor with 1.6 durable writes a second, one hour's worth, the default
  `--history-retention-secs`) looks like the smaller part. Why the reads got
  slower is not known. A busy node's death should be expected to cost 21 to
  25 s, not 16.
- **A restarted node is ready after 7.5 to 9 s, and that is not new.** It needs
  about 3.5 s to start, then says "not ready" until its new certificate has been
  in the bucket for 4.5 s, so that the other nodes know it; 0.6.0 had the same
  rule. The 0.2 s of the 0.6.0 run is not a restart: its nodes' counters show
  that they were back about 30 s after each kill, by their service manager, and
  not after the 75 s intended, so the harness timed a node already running. The
  same is likely of 0.4.2 and 0.5.0, whose figures are as small. It does not
  touch what those runs say about lost writes. The first runs (7.2 to 10.4 s)
  and this one kept the node down.
- **`peer-held` was at its level, and its hard case came up once.** At every
  kill the dying node held actors at that level, and 388 takeovers first sealed
  the dead node's witness to fetch what it alone might hold. In 387 the bucket
  already had everything; in one, the witness gave back 2 segments. The bucket
  was healthy and close, so this says little about a slow one. It acknowledges
  in a quarter of the time at the median and no faster at p99, where the
  takeovers are.
- **Batched plain writes lost none here, which proves little**: each actor got
  three a second. The runs on 0.5.0 and 0.6.0 pushed far more and lost 14 to 20
  a kill. The harness's batched mode was not run on 0.18.2.
- **Ids sent again**: a ledger write that failed was retried with the same id
  until it was acknowledged; all of them were. Of the rooms' messages, sent once
  only, 65 got no answer when their socket broke.
- **Not covered**: one region and one bucket; no network partition, no slow or
  failing bucket, no full disk or clock step; one node down at a time, so never
  an actor's node and its witness together; processes killed, not machines; no
  upgrade or deploy during the run; no large room, file, queue, sharded map or
  connector.

### A node's death under many actors, before and after reading during the wait

Measured on one development machine that was busy with other builds, with two
nodes in one process (2026-12-24,
`cargo bench -p wasmkeep-server --bench takeover_load -- --delay 90`): 40 actors
of a strict class with a snapshot and 37 segments each, on a node that dies. The
bucket is in memory, and answers every request 90 ms later. A client an actor
writes to the other node every 100 ms until it is acknowledged. Three runs each.

| | Before (`4bb1f98c`) | A survivor reads during the wait (`f524e576`) |
| --- | --- | --- |
| Restore, median of 40 (each run) | 4.20, 4.23, 4.16 s | 0.19, 0.18, 0.18 s |
| Restore, longest | 4.49, 4.56, 4.47 s | 0.26, 0.24, 0.26 s |
| Actor takes a write again, median after the death | 20.2, 20.3, 20.1 s | 16.4, 16.3, 13.8 s |

From [`2026-12-24-f524e576-takeover-load.csv`](../bench/results/2026-12-24-f524e576-takeover-load.csv)
(the two commits were made one on the way to `main`). In the third run after the
change, the node died some 2 s later after its last lease write, so its actors
were free that much sooner. What is left of a restore here is one listing and one
read. A real bucket lists a long history in several pages and
answers slower under load, so its restores will take longer than this: the kill
test above has not been run again yet.

### A node and its witness lost together, 0.18.3

**Measured on the published 0.18.3 binary** (2026-12-24), on the same servers and
bucket, by [gates written first](../bench/results/2026-12-24-v0.18.3-two-nodes-lost/gates.md):
30 rounds, each killing the node of some
[`peer-held`](what-saved-means.md#opt-in-to-writes-held-by-a-peer) actors together
with the witness that held their last writes.

| | Both disks come back | Both disks lost, loss accepted | Loss accepted, then the disks come back |
| --- | --- | --- | --- |
| Rounds | 10 | 10 | 10 |
| Acknowledged writes that only the two held | 477 | 600 | 548 |
| Lost | **0** | 600 | 548 |
| Lost beyond what the contract says | **0** | **0** | **0** |
| Doubled, or back after being given up | **0** | **0** | **0** |

The actors refused every request (503) until the disks returned or the loss was
accepted, and then held exactly what the bucket held. The lost writes were the
newest of each actor and spanned at most 1.9 s. Actors that lost one node only lost
nothing. What an operator is told meanwhile is too little, and `cluster verify`
says "whole": [the results](../bench/results/2026-12-24-v0.18.3-two-nodes-lost/README.md)
quote it, say where writes given up too early can still be found, and list what was
not covered.

### A node coming back, with and without placement

**Measured on `14f7ea2` (0.6.0).** Placement at wake-up
([ADR 0041](adr/0041-placement-at-wake-up.md)) sends an actor nobody holds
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
[`…-14f7ea2-placement-return-hash-lb-ovh-bhs-3vps.csv`](../bench/results/2026-11-18-14f7ea2-placement-return-hash-lb-ovh-bhs-3vps.csv)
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

The [0.27.0 comparison](../bench/results/2026-12-29-7213284c-dirty-idle-requests/README.md)
measures the same three processes before and after sharing scheduled reads.
With ten apps the discovery reads alone fall from 10 to 1 GET/s per
process. The [current model](cluster.md#what-an-idle-cluster-asks-of-the-bucket)
keeps the same discovery and control periods.

**Measured on `d542bfc6` (0.18.0).** Three processes on one machine with the
counter deployed, no actor traffic and the default periods, with 1, 2, 5 and 10
apps in each process, 120 s for each. [`bench/idle-requests.py`](../bench/idle-requests.py)
counts every request on the wire, by key and status, beside the server's own
metrics. It fails on a request that its
[model](cluster.md#what-an-idle-cluster-asks-of-the-bucket) does not have, and on a
key more than 10% off its rate
([how to run it](../bench/README.md#bucket-requests-at-rest))
([raw counts](../bench/results/2026-12-23-d542bfc6-idle-bucket-requests-loopback-3nodes-2min.csv)).
Requests a second of one process, the mean of the three; every key of every
node was within the model:

| Apps | GET of `nodes/*` | Other GET | PUT | LIST | All | Each app more |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1.10 | 0.78 | 0.50 | 0.14 | 2.53 |  |
| 2 | 2.40 | 1.57 | 1.00 | 0.28 | 5.25 | +2.72 |
| 5 | 7.49 | 3.92 | 2.50 | 0.72 | 14.63 | +3.13 |
| 10 | 20.01 | 7.83 | 5.00 | 1.44 | 34.28 | +3.93 |

Two changes of 0.17 are in it: the process reads each node once a period for
all its apps, and an app's change marker replaces six reads a period. One app
asks for 1.88 GET/s where 0.7.0 asked for 3.35, two for 3.97
instead of 8.70. In 0.18.0 each app listed `nodes/` every 30 s and read
every node of every app again. That cost 0.1 GET/s with one app and 10
with ten, half of the GETs of `nodes/*` there. Each app writes a node
lease every 2 s. Before 0.10 it was every 3 s.

This counts requests on one machine. It says nothing of a remote bucket's latency
or bill: retries and pagination add requests. The earlier counts, on 0.4.1, 0.6.0,
0.7.0 and 0.16, are in the
[archive](benchmarks-archive.md#bucket-requests-at-rest-041-to-016).

### Single operations behind a delay

The [current request trace](../bench/results/2026-12-29-7213284c-dirty-idle-requests/README.md#one-operation-at-a-time)
counts 16 turns for the first actor, with two format reads together.
The latency figures below are historical.

**Measured on 0.18.0** (the bench's own commit, `5d1a9a01`, changes nothing
in the server). What one operation costs when the bucket is far: each runs
alone, with a fixed delay on every request to the bucket. The operations,
and how many requests each waits for one after the other, are those of the
[request ledger](../crates/wasmkeep-server/tests/request_ledger.md), which a
test checks at every pull request.

From [`…-5d1a9a01-single-operations-delayed-bucket.csv`](../bench/results/2026-12-23-5d1a9a01-single-operations-delayed-bucket.csv):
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
bucket has it ([what saved means](what-saved-means.md)). The delay is the
whole answer time of a request: a real bucket also has a spread, and a body
to carry.

```sh
cargo bench -p wasmkeep-server --bench operations -- \
  --delays 0,20,200 --repeats 5 --output bench/results/DATE-COMMIT-single-operations.csv
```

## The change feed at 100,000 actors

**Measured on `14f7ea2` (0.6.0).**

How long one poll of [the change feed](change-feed.md)
([ADR 0039](adr/0039-the-change-feed.md)) takes on a large app. From
[`bench/results/2026-11-18-14f7ea2-feed-100k-actors-ovh-bucket.csv`](../bench/results/2026-11-18-14f7ea2-feed-100k-actors-ovh-bucket.csv)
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
  [the guide](change-feed.md) uses for its cost example: on an app that
  size, a poll does not finish before the next is due.
- **The listing was sequential.** The build measured here listed the app
  one page after another. Since 0.7.0 a poll after the first lists several
  ranges at once ([the guide](change-feed.md)); that is not measured on a
  real bucket yet.
- The first poll writes every actor's state once and holds more in
  memory (530 MB at its peak); later polls hold about a tenth of that.

## A restore drill against a real bucket

**Measured on `14f7ea2` (0.6.0).**

How long [the automated restore drill](deploy/backup-and-restore.md#automated-fixture-drill)
takes against a real bucket: a backup of a small fixture app made while it
takes writes, verified, restored into an empty prefix, and a node started
on the copy. From
[`…-14f7ea2-restore-drill-ovh-bucket-debug-build.csv`](../bench/results/2026-11-18-14f7ea2-restore-drill-ovh-bucket-debug-build.csv)
and
[`…-14f7ea2-restore-drill-ovh-bucket-release-build.csv`](../bench/results/2026-11-18-14f7ea2-restore-drill-ovh-bucket-release-build.csv)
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

- **This restore was mostly two fixed waits**, which 0.7.0 removed. In
  0.6.0 `backup restore` waited 40 s before writing history and 40 s before
  releasing its lock: up to 80 s of the 85 to 94 s; the copy itself is the
  rest. It now waits only for what may still be in flight, so a restore into
  an empty prefix does not wait
  ([backup and restore](deploy/backup-and-restore.md)); the drill was not
  measured again. The drill's second
  restore, of files and assets, took about as long (84 to 85 s).
- **The build does not matter here.** The release build restored slower
  (93.7 s) than the debug build (85.4 s), one run each: the waits and the
  bucket set the time, not the code.
- **Starting on the copy took about 18 s** (17.6 and 18.4 s). The drill
  does not split it; a node replacing a lease the copy says is `live`
  waits about 15 s for the start check
  ([what a restore brings back](deploy/backup-and-restore.md)).
- Every acknowledged write the drill checked was in the restored copy, and
  the restored node's bucket requests had no errors (2 conditional PUTs
  answered `precondition`, 28 GETs answered not found).

## The allocator: system against mimalloc

**Measured before 0.1.0** (builds `6063067` and `59f01e8`, 2026-11-07).

The same suite on the same workstation, twice in a row: `main` as it is
(commit `6063067`, glibc's allocator) and with mimalloc as the server's
global allocator (commit `59f01e8`, an experiment that was not adopted).
From [`2026-11-07-6063067.csv`](../bench/results/2026-11-07-6063067.csv)
and [`2026-11-07-59f01e8.csv`](../bench/results/2026-11-07-59f01e8.csv).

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

**Measured before 0.1.0** (build `529fd96`, 2026-11-07).

One commit (`529fd96`) built four ways, each run as the Rust counter's
server by `bench/compare`, interleaved, three rounds; medians, from
[`2026-11-07-529fd96-portable-builds.csv`](../bench/results/2026-11-07-529fd96-portable-builds.csv).
Native is `cargo build --release` on the workstation (it needs glibc
2.39); glibc 2.28 and musl come from
[`scripts/build-portable.sh`](../scripts/build-portable.sh).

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

**Measured before 0.1.0** (build `db85998`, 2026-11-04; the failover row
`7060271`, 2026-11-03).

| | Median |
| --- | --- |
| Instantiate a component (store + instance) | 2.4 µs |
| Instantiate the hello component (without calling its handler) | 19 µs |
| HTTP overhead over raw hyper (stateless hello) | 108 µs |
| Request to a resident actor (counter GET) | 233 µs |
| Wake a hibernated actor (reopen SQLite + instantiate) | 1.39 ms |
| First request to a new actor (create database + `on-init`) | 3.5 ms |
| Write, single node | 243 µs |
| Write, replicated (in-memory bucket) | 0.87 ms |
| Durable write, `exec-durable` (in-memory bucket) | 1.67 ms |
| Failover: owner killed with `kill -9`, another node serves (3 runs, previous file, per-actor leases before ADR 0020) | 14.0, 14.2, 14.0 s |

A real bucket adds its PUT round trip to durable writes: 54 ms next to
OVHcloud Object Storage, 587 ms from a desktop to R2
([measured](#three-nodes-against-a-real-bucket)).
Failover is set by the node lease timings (15 to about 16 s, and up to about 21 s before 0.26, after the
node's last heartbeat) plus a restore; see
[Running a cluster](cluster.md#how-it-works).

## One big room

How far one room actor goes, to size a fan-out pattern (several rooms
relaying to each other) before anyone writes one. `./bench/room.sh`
writes `bench/results/<date>-<commit>-room-<label>.csv` in the columns
above, a row per measure, named `room/n<sockets>/<mode>/r<rate>/<measure>`.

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
runs only when a socket opens ([ADR 0027](adr/0027-sockets-through-the-front.md));
after the hand-off the socket belongs to the host as any other
([ADR 0003](adr/0003-websockets-wit-v0.2.md)), so broadcasting costs the same
either way, and the plain address leaves the front's slots out of the
ramp-up.

**The load** is `bench/roomload`, open loop: a room that cannot keep up shows as
latency and unacknowledged messages, not as a lower offered rate. What it does, what
each row means and how to run it on one machine or several is in
[bench/README.md](../bench/README.md#one-big-room).

The actor's queue depth is not on the metrics page; a socket's messages
never fill it anyway (its reader waits for each message's event before
reading the next frame), so overload from WebSocket senders shows as
latency and unacknowledged messages. Only `POST` senders can be answered
429.

**Limits that decide the large sizes.** By default a node takes at most
1,000 sockets per actor and 50,000 in all
([WebSockets](concepts.md#websockets)), and answers the rest `503`, which the
rows record as `handshake_503`. `bench/room.sh` raises both past the cell's
size (`--max-sockets-per-actor`, `--max-sockets-per-node`; set
`ROOM_MAX_SOCKETS_PER_ACTOR` or `ROOM_MAX_SOCKETS_PER_NODE` for another
limit). The trial below ran before those flags existed.

### A workstation trial

**Measured on `699ebec`**, a build of 2026-11-14 between 0.4.1 and 0.5.0.

These are workstation figures that prove the harness works, not fleet
results: one desktop (16 cores) ran the node, moto and the load over
loopback, with the node's data on tmpfs, 10 s of sending per cell and 10
senders, in
[`2026-11-15-699ebec-room-workstation.csv`](../bench/results/2026-11-15-699ebec-room-workstation.csv)
(on moto) and
[`2026-11-15-699ebec-room-workstation-nobucket.csv`](../bench/results/2026-11-15-699ebec-room-workstation-nobucket.csv)
(`ROOM_BUCKET=none`), plus one cell with HTTP senders in
[`2026-11-15-699ebec-room-workstation-http-senders.csv`](../bench/results/2026-11-15-699ebec-room-workstation-http-senders.csv).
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
- 10,000 sockets: 1,000 accepted, 9,000 answered `503` (`refused`), the
  limits then being fixed in the server. The workstation did not need any system change for it.
- With 2,000 HTTP senders at 1,000 messages a second, more requests waited
  than the actor's queue holds, and the node answered `429` (`http_429`,
  `node_refused_overloaded`): a clean refusal, where WebSocket senders
  only queue.

## Reconnecting-room harness

[`bench/room-group.mjs`](../bench/room-group.mjs) drives the SDK's own `RoomClient`
against a deployed [ts-big-room](../examples/ts-big-room/README.md) front. The runs
on three nodes below were made with it. Its options, what it checks and what makes a
run count are in [bench/README.md](../bench/README.md#reconnecting-room-harness).

## A big room on three nodes, 0.7.0

One [ts-big-room](../examples/ts-big-room/README.md) lobby, as in the
[0.6.0 run](benchmarks-archive.md#a-big-room-on-three-nodes-060), on 0.7.0
(`43119bd`) at the default 50 ms CPU budget, on
three 4-vCPU nodes with a real bucket, one node per machine, two apps per
process, writes batched for the room and the pusher. Six generators of the
[harness](#reconnecting-room-harness), two aimed at each of the other
nodes, each joined clients over 600 s, held 900 s (17 stalled readers for
60 s), then left. Six closed-loop publishers offered 10 messages/s of 256
bytes in total. One fresh room per step, 6,000 first, the room and its
pusher on different nodes, moved by hand with `actor move` and checked
with `actor where` (0.7.0 did not keep them apart by itself). The target,
set before the run: delivery p99 under 1 s on every generator and all 10
messages/s acknowledged.
[Results](../bench/results/2026-11-22-43119bd-room-group-ovh-bhs-3vps-r07-room-apart.json).

During the 900 s hold (ranges across the six generators):

| Clients | Ready | Delivery p50 | Delivery p99 | Publishes acknowledged/s | Unacknowledged after 30 s | Incomplete clients | Repeats | Target met |
|---|---|---|---|---|---|---|---|---|
| 6,000 | 6,000 | 165-211 ms | 1.06-1.18 s | 9.83 | 0 | 0 | 0 | no |
| 4,500 | 4,500 | 103-131 ms | 644-763 ms | 9.97 | 0 | 0 | 0 | yes |
| 3,000 | 3,000 | 88-101 ms | 690-733 ms | 9.97 | 0 | 0 | 0 | yes |

No node trapped, and the stalled readers caught up (102 of 102 at 6,000).
At 6,000 clients the pusher's node held 895-914 MB during the hold and the
room's node 357-362 MB.

### How to read it

- **4,500 clients met the target; 6,000 is the measured edge**, where
  delivery p99 passed 1 s and 12 publishes failed.
- **The figures are with the room and its pusher apart.** Not measured:
  the default placement (both on one node), a killed node, 10,000 clients
  (0.8.0 places them apart by default: see [below](#a-big-room-on-three-nodes-080)).


## A big room on three nodes, 0.8.0

The same lobby on 0.8.0's release candidate (`28f83b9`), set up as for
[0.7.0](#a-big-room-on-three-nodes-070): the default 50 ms CPU budget,
three 4-vCPU nodes with a real bucket, one node per machine, two apps per
process, writes batched for the room and the pusher, six generators of the
[harness](#reconnecting-room-harness) (two per machine, each aimed at the
other two nodes, so clients arrive through all three), 600 s join, 900 s
hold with 17 stalled readers for 60 s, 300 s leave, and six closed-loop
publishers offering 10 messages/s of 256 bytes in total. One fresh room
per step. **Default placement, no `actor move`**: the room, its pusher and
its edges went where 0.8.0 wakes them, checked with `actor where` during
the join, early in the hold and near its end. The target, set before the
run: delivery p99 under 1 s on every generator and at least 9.9 of the 10
messages/s acknowledged, with no message lost or repeated.
[Results](../bench/results/2026-11-23-28f83b9-room-group-ovh-bhs-3vps-r08-default-placement.json).

During the 900 s hold (ranges across the six generators):

| Clients | Ready | Delivery p50 | Delivery p99 | Publishes acknowledged/s | Unacknowledged after 30 s | Incomplete clients | Repeats | Target met |
|---|---|---|---|---|---|---|---|---|
| 4,500 | 4,500 | 130-149 ms | 894-978 ms | 9.95 | 0 | 0 | 0 | yes |
| 6,000 | 6,000 | 151-186 ms | 0.99-1.04 s | 9.90 | 0 | 0 | 0 | no |
| 10,000 (not valid) | 10,002 | 250-331 ms | 1.01-1.27 s | 9.97 | 0 | 0 | 0 | not counted |

Where the actors were (`actor where`):

| Clients | Room | Pusher | Edges per node (a / b / c) |
|---|---|---|---|
| 4,500 | a | c | 18 / 24 / 20 |
| 4,500, after the rolling restart | b | c | 3 / 40 / 19 |
| 6,000 | c | b | 29 / 22 / 14 |
| 10,000 | a | b | 45 / 39 / 44 |

The same layout early in the hold and near its end, in every step.

No node trapped, and the stalled readers caught up (102 of 102) in every
step. Every node's memory came back after the leave: the nodes held
393-469 MB during the 4,500 hold, 400-621 MB at 6,000 and 786-877 MB at
10,000, and 100-120 MB five minutes after the leave.

### How to read it

- **4,500 clients meet the target with no hand placement.** 0.7.0 needed
  `actor move` for the same result. The margin is smaller: delivery p99
  894-978 ms against 644-763 ms with the hand layout, as the room's node now
  also runs about a third of the edges.
- **The layout survives a rolling restart.** At 4,500 clients, after the
  hold, each node was restarted in turn (the next only once the last was
  serving again and one heartbeat later). The room moved to another node,
  stayed apart from its pusher, and the edges stayed on all three nodes,
  most of them on the room's new node. During the restarts delivery p99
  rose to 18.8-33.5 s, 271 publishes failed and 2 went unacknowledged for
  30 s; no client saw a gap or a repeat, and all 4,500 were back before
  the leave.
- **6,000 is still the edge**: delivery p99 0.99-1.04 s, just over the
  target.
- **10,000 is not counted**: the two generators on the room node's
  machine were saturated for 14-16 % of the run, so the step is shown for
  reference only (delivery p99 1.01-1.27 s, 9.97 messages/s).
- Not measured: a killed node, the apart and spread rules on two nodes.


## A big room on three nodes, 0.10.0

The same lobby on 0.10.0's release candidate (`f8d577a`), on the same
three 4-vCPU nodes with a real bucket as for
[0.8.0](#a-big-room-on-three-nodes-080): one node per machine, two apps per
process, six generators of the [harness](#reconnecting-room-harness) (two
per machine, each aimed at the other two nodes, so clients arrive through
all three), 600 s join, 900 s hold with 17 stalled readers for 60 s, a
300 s leave (600 clients per generator, 350 at 3,000), a 60 s hold, and
six closed-loop publishers offering 10 messages/s of 256 bytes in total.
One fresh room
per step: 4,500, then 6,000, then 3,000. The room app is
[ts-big-room](../examples/ts-big-room/README.md) built from the same
commit, with its edge capacity of 150. **Default placement, no `actor
move`**, checked with `actor where` during the join, early in the hold and
near its end. The target, set before the run for the 4,500-client step:
delivery p99 under 1 s on every generator and at least 9.9 of the 10
messages/s acknowledged, with no message lost, repeated or left
unacknowledged. The other steps are reported against the same figures.
[Results](../bench/results/2026-11-30-f8d577a-room-group-ovh-bhs-3vps-r010.json).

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
[`examples/counter`](../examples/counter) built with its `durable`
feature: every `POST` is one `exec-durable` write and answers once the
bucket holds it. Three generators, one per machine; each client owns its
own counter and sends one `POST` every 2 s, the next only after the
answer. Requests rotate over the three nodes, so about two in three are
forwarded to the counter's owner. Steps of 120 s, back to back; latency
is measured by the client, successful writes only.
[Results](../bench/results/2026-11-30-f8d577a-counter-writes-wake-ovh-bhs-3vps-r010.json).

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

- **4,500 clients meet the target with default placement**, with more
  margin than 0.8.0: delivery p99 650-711 ms against 894-978 ms. 12
  publishes failed during the hold (network errors, 2 per generator);
  none went unacknowledged.
- **3,000 and 6,000 clients also stay within the target**: delivery p99
  523-619 ms at 3,000 (one publish failed in the join and was retried) and
  433-512 ms at 6,000 with all 10 messages/s acknowledged, where 0.8.0 was
  just over it at 6,000 (0.99-1.04 s). Both steps were reported, not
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


## Sharded maps and aggregation trees, 0.16.0

The acceptance runs of 0.16 on three small VPS (2 vCPU) and one
S3-compatible bucket, with Wasmtime 50.0.4. 0.16 measured for
regressions only: none was found on the workstation suite. The bucket's
own durable write is 0.42 s at p99. Both patterns keep "preview"
([roadmap](../ROADMAP.md#now)).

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
- **The aggregation-tree knees are not stated.** The TypeScript root's
  CPU budget broke both runs, and T1's root stopped applying from 480
  adds/s
  ([#728](https://github.com/WasmKeep/wasmkeep/issues/728)).

## Local room-memory recovery

A baseline diagnostic at `7b0b544` (0.7.0) on Linux/glibc attributed retained room
memory to the allocator: `malloc_info` reported about **222 MiB free inside
32 arenas**. A manual `malloc_trim(0)` reduced RSS from approximately
**225 to 90 MiB**. This diagnoses allocator retention; it does not prove
the absence of live-allocation leaks or establish a long-run plateau.
[Raw baseline and diagnostic data](../bench/results/2026-11-20-7b0b544-room-memory.json).

The patched workstation runs paged and are not accepted RSS measurements.
On three nodes, the [0.8.0 room run](#a-big-room-on-three-nodes-080) saw the
nodes back at 100-120 MB five minutes after the clients left; the peak-drop
trim and the arena cap were not measured one without the other.
See [the controls and their limits](reference/socket-limits.md#room-memory-after-clients-leave).

## Earlier runs

Runs of a version before 0.7.0 that a later run on this page replaces
are kept, unchanged, in the [benchmark archive](benchmarks-archive.md),
and so are the older counts of requests at rest:

- the kill soaks [before 0.1.0](benchmarks-archive.md#three-nodes-against-a-real-bucket-before-010),
  <a id="two-hours-strict-and-batched"></a>[on
  0.5.0](benchmarks-archive.md#two-hours-strict-and-batched-050) and
  <a id="two-hours-on-060-two-apps-per-process"></a>[on
  0.6.0](benchmarks-archive.md#two-hours-on-060-two-apps-per-process), replaced by
  the run on [0.18.2](#two-hours-on-0182-killing-a-node-every-three-minutes);
- [requests at rest, 0.4.1 to 0.16](benchmarks-archive.md#bucket-requests-at-rest-041-to-016),
  replaced by the count on [0.18.0](#bucket-requests-at-rest);
- <a id="a-big-room-on-three-nodes-preview"></a><a id="a-big-room-on-three-nodes-060"></a>[A
  big room on three nodes, 0.6.0](benchmarks-archive.md#a-big-room-on-three-nodes-060),
  replaced by the runs on [0.7.0](#a-big-room-on-three-nodes-070) and
  [0.8.0](#a-big-room-on-three-nodes-080);
- <a id="060-against-v051"></a>[0.6.0 against
  v0.5.1](benchmarks-archive.md#060-against-v051), a regression check run
  by hand before that release.

A run that is still the latest of its measurement stays on this page,
whatever version it ran on.

## Reproduce

How to run each measurement, what it needs, and how to publish a result:
[bench/README.md](../bench/README.md).

## Regression check on pull requests

A pull request labelled `bench` is measured in CI against the base it merges into:
[bench/README.md](../bench/README.md#regression-check-on-pull-requests).
