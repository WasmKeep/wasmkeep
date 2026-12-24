# Benchmark archive

Runs moved here from [Benchmarks](benchmarks.md), unchanged. The rule: a
run of a version before 0.7.0 goes here once a later run of the same
measurement is on the main page, or when it compared two releases that
are both older than 0.7.0; so do the older counts of requests at rest. A run that is still the latest of its
measurement stays on the main page, whatever version it ran on. The
result files stay where they were, under `bench/results/`.


<a id="a-big-room-on-three-nodes-preview"></a>
## A big room on three nodes, 0.6.0

One [ts-big-room](../examples/ts-big-room/README.md) lobby on 0.6.0
(`cac4826`) at the default 50 ms CPU budget, on three 4-vCPU nodes with a
real bucket, two apps per process. Six generators of the
[harness](benchmarks.md#reconnecting-room-harness), two per node, each joined clients
over 600 s, held 900 s (with 17 stalled readers for 60 s), then left. Six
closed-loop publishers offered 10 messages/s of 256 bytes in total. The
steps ran back to back on one room, 10,000 first, so later steps carry the
earlier history. Every generator was valid at every step.
[Results](../bench/results/2026-11-19-cac4826-room-group-ovh-bhs-3vps-r4-default-budget.json).

During the 900 s hold:

| Clients | Ready | Delivery p50 | Delivery p99 | Publishes acknowledged/s | Unacknowledged after 30 s (run) | Incomplete clients | Traps | Room node memory |
|---|---|---|---|---|---|---|---|---|
| 10,000 | 9,934 | 2.1-2.3 s | 10.2-15.4 s | 2.35 | 161 | 0 | 12, room actor | 1.75-2.44 GB |
| 6,000 | 6,000 | 1.7-1.8 s | 10.7-11.2 s | 2.63 | 40 | 0 | 0 | 2.25-2.56 GB |
| 4,500 | 4,500 | 1.3 s | 5.0-5.6 s | 4.25 | 61 | 0 | 0 | 2.39-2.50 GB |
| 3,000 | 2,977 | 0.9-1.0 s | 8.0-11.7 s | 3.78 | 11 | 1 | 4, front | 2.39-2.46 GB |

Ranges are across the six generators. The other two nodes stayed under
310 MB.

### How to read it

- **Big rooms were a preview in 0.6.0, with no supported client count** (0.7.0 changed that: see [below](benchmarks.md#a-big-room-on-three-nodes-070)).
  No step met the targets set before the run: a delivery p99 of 1 s and
  all 10 messages/s acknowledged.
- **The room no longer wedges at the default budget.** One client at
  3,000 ended without every message; none did at the larger steps.
- **The publish path is the limit, not the sockets or the edges.** A
  publish took 1 to 2.3 s to be acknowledged; the publishers wait for each
  acknowledgement, so the rate and delivery latency follow it.
- **The room's node kept its memory** after the 10,000 step and never gave
  it back.
- After the 10,000 step's leave, the room served nothing for 60 s at 2,000
  clients, then served again.
- Not measured: a killed edge node, a fresh room per step, bucket requests.

## 0.6.0 against v0.5.1

The [regression check](benchmarks.md#regression-check-on-pull-requests) run by hand
on one OVH VPS-2 (4 vCPU, Haswell): `14f7ea2` against the `v0.5.1` tag,
three interleaved rounds of the `instantiate`, `http` and `actors`
suites. From
[`bench/results/2026-11-18-14f7ea2-bench-ab-v0.5.1-3rounds.csv`](../bench/results/2026-11-18-14f7ea2-bench-ab-v0.5.1-3rounds.csv):
the median over the rounds of each round's ratio, as a change in time
(positive: `14f7ea2` takes longer).

| Benchmark | Change |
| --- | --- |
| `actor/create` (first request to a new actor) | −1.9 % |
| `actor/wake` (wake a hibernated actor) | +5.5 % |
| `actor/warm` (request to a resident actor) | +8.6 % |
| `hello/instantiate` | +5.7 % |
| `hello/request/wasmkeep` | +4.7 % |
| `hello/request/raw-hyper` (plain hyper, no WasmKeep code) | −4.0 % |
| `instantiate/store+instance` | +1.4 % |
| `instantiate/store+instance+call` | +0.2 % |

### How to read it

- **No regression past the check's threshold.** Every row is within
  ±9 %, far from the 20 % the check fails on.
- **The control moved 4 %.** Plain hyper, which runs no WasmKeep code,
  came out 4.0 % faster, so the machine drifted by about that much between
  sides. Most rows are within a few percent of it.
- **The largest change is a request to a resident actor, +8.6 %**, then
  the hello component's instantiation (+5.7 %) and a wake (+5.5 %). Three
  rounds on a shared VPS catch large regressions, not changes of this
  size; they are worth watching, not shown to be real.

## Three nodes against a real bucket, before 0.1.0

**Measured before 0.1.0** (builds `0f2986f`, `c3d50ba`, `a72fbac` and
`82dab617`, 2026-11-07 and 08; each run below says whether it used
per-actor or node leases), with the
[harness](benchmarks.md#three-nodes-against-a-real-bucket) of the later runs: 30
minutes and 9 kills unless a run says otherwise, judged by the worst time to be
writable again.

Three runs of the same commit (`0f2986f`: per-actor leases, before
[ADR 0020](adr/0020-one-lease-per-node.md); the node-lease runs follow
below):

- **R2 from a desktop:** the three nodes as processes on a workstation,
  over a residential connection, to an R2 bucket in
  Eastern North America.
- **OVH from a desktop:** the same, to OVHcloud Object Storage in
  Beauharnois (Standard, One Zone).
- **OVH from three VPS:** one node per OVH VPS-2 (4 vCPU, 8 GB, Debian 13)
  in Beauharnois, next to the bucket, installed as in
  [Three nodes](deploy/three-nodes.md) (systemd, `--app`, mutual TLS
  between nodes); the clients run on the first VPS. The deployment to
  expect.

| | R2, desktop | OVH, desktop | OVH, three VPS |
| --- | --- | --- | --- |
| Acknowledged durable writes lost | **0** | **0** | **0** |
| Values handed out twice (two live owners would) | **0** | **0** | **0** |
| Alarms delivered | **72 of 72** | **72 of 72** | **72 of 72** |
| Writes acknowledged in 30 minutes | 21,260 | 129,577 | 171,050 |
| Durable write, as a client sees it (p50 / p99) | 587 ms / 2.0 s | 81 ms / 0.49 s | **54 ms / 0.42 s** |
| Writable again after its node died (p50 / max) | 21.2 / 29.1 s | 16.6 / 25.9 s | 16.6 / **32.0 s** |
| Alarm, after its node died (p50 / max) | 30.2 / 33.6 s | 21.2 / 33.8 s | 19.7 / 25.1 s |
| Restarted node ready | 3.0 s at most | 2.8 s at most | 7.2 s at most |

From [`…-0f2986f-soak-r2.csv`](../bench/results/2026-11-07-0f2986f-soak-r2.csv),
[`…-0f2986f-soak-ovh-bhs.csv`](../bench/results/2026-11-07-0f2986f-soak-ovh-bhs.csv) and
[`…-0f2986f-soak-ovh-bhs-3vps.csv`](../bench/results/2026-11-07-0f2986f-soak-ovh-bhs-3vps.csv)
(the VPS run failed the soak's 30 s check, see below).

### How to read it

- **Nothing lost or duplicated in any run**, over 27 kills under load.
  Both stores enforce the conditional writes leases and replication rely
  on. One difference from moto: R2 returns a version id with a write and
  none with a read, so the two tokens for one object differ. WasmKeep only
  hands them back to the bucket, never compares them; the test that did
  is fixed.
- **A durable write costs one conditional PUT**, so its latency is the
  bucket's: 54 ms next to the bucket, 81 ms from the desktop to the same
  store, 587 ms from the desktop to R2. The long
  tails (seconds) are writes that reached an actor while it was being
  taken over.
- **Failover is the lease, then a restore.** Takeovers start about 12 s
  after the kill (10 s ttl + 5 s grace, from the last renewal). The new
  owner then downloads the actor's history one object at a time: a
  snapshot and up to 64 segments, 82 ms each at the median from the VPS
  (237 ms at p90), so most restores take 1 to 6 s.
- **One actor in 267 missed the 30 s target on the VPS (32.0 s).** Its
  restore took 19.8 s, while 21 other restores of similar size on the
  same node at the same time took 2 to 6 s: one GET hung. The bucket
  client keeps `object_store`'s defaults (30 s per request, then a
  retry), and a restore waits for each object in turn, so one slow
  request held the whole restore. Since then a restore gives up a read
  after 5 s of silence and sends it again (ADR 0007, restore step 5).
  With it, the same soak on the VPS passed: writable again 15.5 s after
  the kill at the median, 24.6 s at worst, over 269 actors; durable
  write p50 49 ms, worst 8.1 s; nothing lost or duplicated, 72 of 72
  alarms
  ([`…-c3d50ba-soak-ovh-bhs-3vps.csv`](../bench/results/2026-11-07-c3d50ba-soak-ovh-bhs-3vps.csv)).
  That run logged no read given up three times, and logged nothing for
  single retries then, so it does not show whether a stall was cut or
  none happened; every read given up is logged since.
- **Twelve hours on the VPS** (the same three nodes, a kill every 20
  minutes, commit `a72fbac`: per-actor leases, before ADR 0020): nothing
  lost or duplicated over 5,024,032 acknowledged writes, 35 kills and
  1,129 actors taken over; 280 alarms fired, none missed. Durable write
  47 ms at the median, 375 ms at p99, 18.8 s at worst (a write reaching
  an actor being taken over). Writable again after its node died: 17.0 s
  at the median, **31.6 s at worst**, so the run failed the soak's 30 s
  check once in 1,129. The nodes' logs show why: after one kill, a
  surviving node took over 19 actors within 3 s (16 s after the
  kill, the lease and its grace from the last renewal), and restored them
  in parallel; one of them, 63 segments, took 17.5 s, while another of 63
  on the same node at the same moment took 4.2 s. No read stalled long
  enough to be cut and sent again (5 s of silence), so it was slow reads,
  not a hung one; reads are not timed one by one. Alarms after their node died: 22.5 s at the median, 34.1 s
  at worst; a restarted node was ready within 8.6 s
  ([`…-a72fbac-soak-ovh-bhs-3vps-12h.csv`](../bench/results/2026-11-07-a72fbac-soak-ovh-bhs-3vps-12h.csv)).
- **Twelve hours on the VPS, on node leases** (the same nodes, bucket and
  cadence, the next night, commit `82dab61`: ADR 0020, before the bounded
  segment uploads): nothing lost or duplicated over 3,659,687
  acknowledged writes, 35 kills and 1,072 actors taken over; 279 alarms
  fired, none missed. Writable again after its node died: 18.2 s at the
  median, 24.4 s at p99 (the soak's judged bound is 30 s), **89.6 s at
  worst**, once: that actor's restore (a listing and 55 reads, one after
  another) took 56 s, each read slow but never silent for 5 s, so none was
  cut; the 11 requests whose clients had given up meanwhile then ran,
  16 s more. Nothing bounded a restore's total time then; reads have
  since been made eight at a time, and a restore's reads have one deadline
  ([cluster](cluster.md)), not measured here. Alarms after their
  node died: 24.0 s at the median, 35.9 s at worst; a restarted node was
  ready within 10.4 s. Durable write 57 ms at the median, 674 ms at p99,
  29.4 s at worst. The writers wait for each answer, so the 27 % fewer
  writes than the night before are slower writes (a mean of 93 ms
  against 69 ms), most of it inside the owner's durable write; the
  per-actor runs all ran one night and these the next, so the bucket's
  speed and the design are not told apart here. Renewals are gone: PUTs
  other than segments fell from 3.1 to 7.4 per node and second to 0.80
  (node lease writes, 0.33), 1.03 PUTs per durable write against 1.17
  ([`…-82dab617-soak-ovh-bhs-3vps-12h-nodelease.csv`](../bench/results/2026-11-08-82dab617-soak-ovh-bhs-3vps-12h-nodelease.csv)).
- **Both designs on the same night** (the same three VPS and bucket):
  four 30-minute blocks, a kill every 3
  minutes, alternating node leases (`82dab61`) and per-actor leases
  (`a72fbac`, its own bucket prefix and data directories), the harness
  of `82dab61` for all four. Nothing lost or duplicated, every alarm
  fired, in all four.

  | Block | Leases | Writes | Durable p50 / p99 | Writable again p50 / p99 / worst |
  | --- | --- | --- | --- | --- |
  | 1 | per node | 144,727 | 53 / 666 ms | 17.4 / 23.6 / 34.3 s |
  | 2 | per actor | 185,012 | 50 / 419 ms | 15.5 / 19.1 / 25.4 s |
  | 3 | per node | 126,974 | 62 / 747 ms | 16.7 / 26.3 / 37.6 s |
  | 4 | per actor | 186,427 | 50 / 367 ms | 15.6 / 21.4 / 26.2 s |

  On one night, node leases made 27 % fewer writes (the writers wait for
  each answer, so that is slower writes, mostly in the tail: p99 about
  1.7 times), and actors were writable again 1 to 2 s later at the
  median. So the 12-hour runs' gap is mostly the design, not the night.
  Both node-lease blocks ran `82dab61`, before the bounded uploads and
  restore fixes; where in the durable write the time goes is not yet
  measured
  ([`…-ab1-nodelease.csv`](../bench/results/2026-11-08-82dab617-soak-ovh-bhs-3vps-ab1-nodelease.csv),
  [`…-ab2-peractor.csv`](../bench/results/2026-11-08-82dab617-soak-ovh-bhs-3vps-ab2-peractor.csv),
  [`…-ab3-nodelease.csv`](../bench/results/2026-11-08-82dab617-soak-ovh-bhs-3vps-ab3-nodelease.csv),
  [`…-ab4-peractor.csv`](../bench/results/2026-11-08-82dab617-soak-ovh-bhs-3vps-ab4-peractor.csv);
  the file names carry the harness's commit).
- **Alarms after their node died:** another node may deliver an alarm
  once it is overdue by the lease plus grace (15 s); then comes the next
  sweep (every 10 s), a restore and the deliveries in turn: 20 to 30 s at
  the median.
- **Lease renewals were most of the requests** (per-actor leases, before
  ADR 0020, which removed them). Each actor in memory renewed
  its lease 3.3 s (a third of the ttl) after its previous renewal
  returned. In the R2 run, Cloudflare counted 47,083 PUT, 4,432 LIST and
  47,762 GET for the bucket
  ([`…-soak-r2-requests.csv`](../bench/results/2026-11-07-0f2986f-soak-r2-requests.csv)):
  about 23,000 of the PUTs were renewals, more than the 21,260 writes.
  On R2 that is about $0.23 of Class A requests beyond the free tier per
  30 minutes, and a cluster's bill grew with how long actors stay in
  memory, not with what they do. OVHcloud does not bill requests.
  [ADR 0020](adr/0020-one-lease-per-node.md) replaced them with one lease
  per node. That R2 workload has not been remeasured with node leases;
  later OVHcloud runs above report PUT counts, and the idle measurement
  below records requests separately.

## Two hours, strict and batched, 0.5.0

**Measured on `57b76c2` (0.5.0).** The same
three OVH VPS and bucket as above, commit `57b76c2`, two hours each
(7,203 s), 39 kills each, one run with every class strict and one with
the soak's class batched (`SOAK_WRITES=batched`,
[ADR 0034](adr/0034-batched-plain-writes.md)). Plain writes are the two
clients' `exec` writes described above; in the batched run they are
batched too.

| | Strict | Batched |
| --- | --- | --- |
| Acknowledged durable writes lost | **0** | **0** |
| Values handed out twice | **0** | **0** |
| Durable writes acknowledged | 386,488 | 404,324 |
| Durable write, as a client sees it (p50 / p99 / max) | 78.8 ms / 999 ms / 9.66 s | 76.8 ms / 920 ms / 11.60 s |
| Writes that returned an error | 31,775 | 32,362 |
| Actors taken over, none never writable again | 1,234 | 1,263 |
| Writable again after its node died (p50 / p99 / max) | 18.15 / 22.48 / 24.93 s | 16.82 / 21.86 / 24.47 s |
| Alarms delivered | **312 of 312** | **312 of 312** |
| Alarm, after its node died (p50 / max) | 20.7 / 27.5 s | 19.4 / 31.0 s |
| Restarted node ready | 0.40 s at most | 0.39 s at most |
| Plain writes acknowledged | 208,101 | 1,237,008 |
| Plain increments lost (values handed out again) | 2 (2) | 785 (785) |
| Reads of a killed node's actors during takeover: answered / failed | 7,995 / 20 | 8,496 / 15 |
| Takeover read, 99th percentile | 17.77 s | 16.86 s |
| Takeover reads that were stale | **0** | **0** |

From
[`…-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv`](../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv)
and
[`…-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv`](../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv).

- **Durable writes are never lost, in either mode.** No acknowledged
  durable write was lost or handed out twice, every alarm fired, and no
  actor stayed unwritable, in both runs.
- **Plain writes are not durable acknowledgements.** The strict run lost 2
  of its 208,101 acknowledged plain increments, the batched run 785 of
  1,237,008: about 20 per kill, within what a batched class says a node's death can
  lose. These are counts over all actors
  and kills, so they are evidence about the cost of batching, not a proof
  of the per-actor bound stated in the
  [changelog](changelog/0.5.0.md). The batched run acknowledged about six
  times as many plain writes in the same time.
- **Durable writes cost the same.** The medians and 99th percentiles of the
  two runs are within 2 ms and 80 ms of each other, and the longest
  takeover within half a second. Each mode ran once, so these differences
  are not shown to be more than the run-to-run noise.

## Two hours on 0.6.0, two apps per process

**Measured on `14f7ea2` (0.6.0).** The same three OVH VPS and bucket, the
same
cadence (two hours, 7,203 s, 39 kills each), one strict run and one
batched run as above, but every node serving **two apps in one process**
([ADR 0038](adr/0038-several-apps-per-process.md)).

| | Strict | Batched |
| --- | --- | --- |
| Acknowledged durable writes lost | **0** | **0** |
| Values handed out twice | **0** | **0** |
| Durable writes acknowledged | 464,219 | 470,272 |
| Durable write, as a client sees it (p50 / p99 / max) | 61.3 ms / 993 ms / 14.17 s | 63.5 ms / 869 ms / 11.59 s |
| Writes that returned an error | 17,078 | 16,292 |
| Restarted node ready | 0.22 s at most | 0.45 s at most |
| Plain writes acknowledged | 263,182 | 1,340,782 |
| Plain increments lost (values handed out again) | 1 (1) | 558 (558) |
| Plain increments lost per kill | 0.03 | 14.3 |

From
[`…-14f7ea2-soak-ovh-bhs-3vps-2h-strict-two-apps.csv`](../bench/results/2026-11-18-14f7ea2-soak-ovh-bhs-3vps-2h-strict-two-apps.csv)
and
[`…-14f7ea2-soak-ovh-bhs-3vps-2h-batched-two-apps.csv`](../bench/results/2026-11-18-14f7ea2-soak-ovh-bhs-3vps-2h-batched-two-apps.csv).

### How to read it

- **Durable writes are never lost, with two apps per process.** No
  acknowledged durable write was lost or handed out twice in either run:
  0 of 464,219 strict, 0 of 470,272 batched.
- **Not recorded in these runs: takeovers, alarms and takeover reads.**
  Their rows (`failover_*`, `alarms_*`, `takeover_reads_*`,
  `probe_attempts`) are 0 in both files, so these runs say nothing about
  how fast actors were writable again or whether alarms fired; the
  one-app runs above do.
- **Batched plain writes lost about 14 per kill, above the healthy-bucket
  bound and inside the stalled-bucket one.** The batched run lost 558 of
  1,340,782 acknowledged plain increments over 39 kills: 14.3 per kill.
  The bounds below are derived from the same file and the documented
  defaults, not measured rows. The run acknowledged 186 plain writes a
  second across the cluster, so about 62 a second on the node that was
  killed (a third). With a healthy bucket, a node's death loses about two
  upload round trips plus one event (`2r + e`,
  [ADR 0034](adr/0034-batched-plain-writes.md), section 3): with `r` the
  durable write's median, 63.5 ms (one PUT), that is about 127 ms of
  writes, **about 8 per kill**. With a stalled bucket it may lose up to
  `--max-unsent-age` (500 ms by default) plus two events: **about 31 per
  kill**. 14.3 is inside the second and almost twice the first, so on
  average these kills lost more than a healthy bucket explains; what held
  the uploads back is not measured here. The count is over all actors and
  kills, so it is evidence about the bound, not a proof of it. The
  one-app run of `57b76c2` above lost about 20 per kill against the same
  kind of bounds.
- **Strict plain writes lost 1 of 263,182.** A plain write is answered
  before its upload, so a node's death may lose one even in strict mode.
  The batched run acknowledged about five times as many plain writes in
  the same two hours.
- **Not compared with the one-app runs.** Two apps per process change the
  load on each node, so the durable medians (61 to 64 ms here, 77 to 79 ms
  on `57b76c2`) are not a before and after of one change.

## Bucket requests at rest, 0.4.1 to 0.16

**Measured on 0.4.1.** The same three VPS and bucket, on `0bf0547`
(the 0.4.1 code), with no requests for ten minutes (602 s), read from
`wasmkeep_bucket_requests_total` on each node
([`…-0bf0547-idle-bucket-requests-ovh-bhs-3vps-10min.csv`](../bench/results/2026-11-14-0bf0547-idle-bucket-requests-ovh-bhs-3vps-10min.csv)).
Per node and second: 0.334 PUT (the node lease), 1.10 LIST and 1.33 GET.
One node also ran an alarm every 15 s, which added about 0.27 PUT and
0.07 DELETE per second there.

They follow from fixed periods in the code: the heartbeat lists `nodes/`
and reads each node's record, and lists the drain and move intents, every
3 s (1.0 LIST, 1.0 GET); the alarm sweep lists due alarms every 10 s
(0.1 LIST); the deploy and secrets pointers are read every 3 s (0.67 GET).
The secrets read was not counted when this was measured, so the GETs
requested were about 1.67 per second; it is counted since.

Extrapolating this 0.4.1 scenario to three nodes at rest gives about
2.6 million PUTs, 8.6 million LISTs and 13 million GETs in a 30-day month.
A bucket that bills per request bills a LIST like a PUT, so this is a
floor under the bill before
any traffic in that version and scenario; a bucket that does not bill
requests charges nothing for it.

**The old model and the 0.6.0 measurement.** The earlier
[documented cadence](cluster.md#what-an-idle-cluster-asks-of-the-bucket)
predicted 0.333 PUT, about 0.1 LIST and 2.333 GET per node-second.
Three nodes on `14f7ea2` (0.6.0), with a bucket on loopback, were measured for ten
minutes (600 s) at rest, once with one app per process and once with two,
using `wasmkeep_bucket_requests_total`
([`…-14f7ea2-idle-bucket-requests-loopback-3nodes-10min.csv`](../bench/results/2026-11-18-14f7ea2-idle-bucket-requests-loopback-3nodes-10min.csv)).
Per process and second, nodes a / b / c:

| | One app | Two apps | Old model, one app |
| --- | --- | --- | --- |
| PUT | 0.333 / 0.333 / 0.333 | 0.667 / 0.667 / 0.667 | 0.333 |
| LIST | 0.133 / 0.117 / 0.117 | 0.250 / 0.233 / 0.233 | about 0.1 |
| GET | 3.300 / 3.088 / 3.307 | 8.543 / 8.242 / 8.382 | 2.333 |
| GET answered not found | 1.978 / 1.805 / 1.982 | 3.903 / 3.665 / 3.773 | |
| DELETE | 0 | 0 | 0 |

**Source accounting on `3b94b1c` (0.7.0): the model omitted safety reads.**
The original CSV's producing script is not in the repository. The repeat
uses [`bench/idle-requests.py`](../bench/idle-requests.py): three local
processes, a disposable moto 5.2.5 bucket, the counter deploy, default
periods, no actor traffic, and one then two apps in sequential windows.
After readiness and a 40-second warmup, each window lasts 120 seconds.
A loopback proxy per process counts every request by exact key and HTTP
status, alongside before/after server metrics. The node-file path is
used for both cases, with TLS between nodes and secrets following enabled.
Startup probes and deploy uploads are outside the windows.

The [raw counts](../bench/results/2026-11-20-3b94b1c-idle-bucket-requests-loopback-3nodes-2min.csv)
contain `wire` and `metric` rows separately: do not add these two views.
The harness fails on an unknown GET key or a source more than 10% away
from its modeled rate; a read once a minute (file usage), which a
two-minute window catches once to three times by where it starts, fails
when a key is more than one read away from its share. Reproduce after building the CLI and counter:

```sh
# Separate terminal; the existing S3 test fixture, no new project dependency:
uvx --from 'moto[server]==5.2.5' moto_server -H 127.0.0.1 -p 5055
python3 bench/idle-requests.py --endpoint http://127.0.0.1:5055 \
  --wasm examples/counter/target/wasm32-wasip2/release/counter.wasm \
  --output bench/results/idle-bucket-requests-repeat.csv   # --apps 1,2,5,10 by default
```

Rates per process-second; all three processes had identical GET counts.
Measured/model values agree to the shown precision (402 and 1,044 GETs
per process per window, wire counts exactly equal to summed metrics).

| GET source | One app measured / model | Two apps measured / model | Code source |
| --- | --- | --- | --- |
| `nodes/*` (own node included) | 1.000 / 1.000 | 4.000 / 4.000 | `Cluster::list_and_refresh` → `Transport::{list_nodes,read_nodes}` |
| `control/changed` | 0.333 / 0.333 | 0.667 / 0.667 | `Cluster::refresh_control_if_changed` |
| `apps/.../current` | 0.333 / 0.333 | 0.667 / 0.667 | `AppRef::follow` → `update` → `current` |
| `apps/.../deleted` | 0.333 / 0.333 | 0.667 / 0.667 | `AppRef::still_ours` → `tombstone` |
| `apps/.../restoring` | 0.333 / 0.333 | 0.667 / 0.667 | `AppRef::still_ours` |
| `apps/.../recreated` | 0.333 / 0.333 | 0.667 / 0.667 | `AppRef::still_ours` |
| `apps/.../restored` | 0.333 / 0.333 | 0.667 / 0.667 | `AppRef::still_ours` |
| `apps/.../secrets/current` | 0.333 / 0.333 | 0.667 / 0.667 | `SecretStore::follow` → `current` |
| `state/.../blob-usage` | 0.017 / 0.017 | 0.033 / 0.033 | `blob_sweeps::sweep_loop` → `Blobs::read_usage` |
| **All GETs** | **3.350 / 3.350** | **8.700 / 8.700** | |
| Of those, not found | 2.017 / 2.017 | 4.033 / 4.033 | 242 / 484 negative reads per window |
| Lease-renewal extra GETs; unchanged manifests/components; empty alarms; readiness; node files | 0 / 0 | 0 / 0 | See below |

PUTs were 0.333 and 0.667 per process-second. LISTs were 0.133 / 0.117 /
0.117 with one app and 0.267 / 0.233 / 0.233 with two: process a collected
files for both apps, adding one empty `blob-sweeps/` LIST per app per minute.
No HEAD, DELETE, retry or failed request other than the expected 404s
appeared in either steady-state window.

The main missing 1 GET/s is exactly `restoring`, `recreated` and `restored`.
`AppRef::update` calls `still_ours` before reading `current`; the four
safety markers guard app deletion, recreation and whole-app restore.
They are retained: a cached absence would change the time at which the
node observes a fence or invalidates its local files. The initial
`app_check`, and its repeat after a lease lapse, are additional reads
outside this healthy steady state. An unchanged deploy reads no manifest
or component. Readiness reads flags, and node files are local startup
configuration. Lease renewal succeeds with a PUT and no extra GET; the
own-node GET is already in membership (including the twin check).
An empty alarm sweep lists but reads no objects. File maintenance adds
`blob-usage` once a minute on every app/node, plus `blob-sweeps/` LISTs
on the collector. The source-accounting assertion first rejected
`blob-usage` as unmodeled; the corrected model includes it.

On the measured build, each app's membership loop reads every logical
node heartbeat, even for other apps. With three processes, a second app
doubles both the loops and the number of heartbeats: membership grows
from 1 to 4 GET/s per process. The other seven reads per app per 3 seconds
double from 2.333 to 4.667. File-usage reads add 0.017 and 0.033
respectively. Thus **3.350 → 8.700 GET/s**, about a 2.6× ratio; there is no
unexplained multi-app GET source. On that build a shared transport did not
coalesce these independently timed membership observations. No polling or
safety timing is changed by this investigation.

**The harness since.** It has one model of every request a process sends at
rest, GETs, PUTs and LISTs, key by key, and fails on a request the model does
not have or a key more than 10% off its rate (a slow one: more than one
request of each loop that sends it). It also reads every request by key
family: the server's `family` label on `wasmkeep_bucket_requests_total`
against the family of each key on the wire, by operation and status, and
fails when they differ by more than the snapshot boundary or when the server
put any request under `other`. The CSV gains a `family` column and `model`
rows. No figure above was measured with it.

**Not-found is a subset of GET.** The server labels each request once
with `operation` and `status` (`counted_store::get_opts`); total GET is the
sum across all statuses. With no secrets or markers, six negative reads
per app per period, plus file usage once a minute, give 2.017 GET/s
until the collector publishes usage. The repeat verifies the sum against
the wire, not just against another derived counter. The old CSV alone does
not preserve its extraction expression, so its aggregation cannot be
proved retrospectively; its GET and not-found rates are consistent with
this inclusive definition, not two disjoint totals.

The corrected model is **3.350 GET/s, 0.333 PUT/s and 0.117 LIST/s** per
process with one app, plus 0.017 LIST/s on the file collector. LIST now
includes the fourth intent prefix, actor restores: 0.067 for intents + 0.033 membership + 0.017 empty alarms.
Hourly file maintenance on the collector adds four marker GETs, two LISTs
and one usage PUT for an empty app (code-derived, not reached by these
windows). Including it, three idle processes over 30 days ask for about
**26.05 million GETs**, not 18.1 million. Both the original and repeated
GET rates are within 10% of the corrected model. Follow loops sleep after their reads, so latency
can lower their rates; membership schedules from the start of its period.
This is a local request-count measurement, not a remote-bucket latency or
billing measurement (client retries and pagination can add wire calls).

**The lease remover's listings, on `f717859` (0.16).** Since 0.10 the
lowest-id live node of each app also removes released node leases: one
LIST of the keys of `nodes/` every ttl plus grace (15 s), with no body
reads at rest. The same harness, counting by key family
([raw counts](../bench/results/2026-12-18-f717859-idle-bucket-requests-loopback-3nodes-2min.csv)),
saw in 120 s, nodes a / b / c, LISTs of `nodes/`: 12 / 4 / 4 with one app
and 24 / 8 / 8 with two. Node a, the lowest id, makes the 4 scheduled
listings of each app (every ten periods) plus 8 remover rounds per app;
b and c make only the scheduled ones. The GET model held on every node.
[The idle model](cluster.md#what-an-idle-cluster-asks-of-the-bucket) now
counts it: +0.067 LIST/s on the remover, per app.
